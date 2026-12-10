import argparse
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from checks import compare_reference, verify_versions, write_sql_output
from warehouse import (
    BRONZE, CATALOG, GOLD, GOLD_SCHEMA, JARS, NAMESPACE, SILVER, arrow_result, bronze,
    catalog_at, create_silver, create_table, enable_wal, json_output, make_archive, table_info,
)


def spark_at(root, jars):
    jar_files = [jars / name for name in JARS]
    for path in jar_files:
        if not path.is_file():
            raise FileNotFoundError(path)
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    return (
        SparkSession.builder.master("local[4]").appName("Java vacancies on Iceberg")
        .config("spark.jars", ",".join(path.as_uri() for path in jar_files))
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.session.timeZone", "Europe/Moscow")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.uri", f"jdbc:sqlite:{root / 'catalog.sqlite'}")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", (root / "warehouse").as_uri())
        .config(f"spark.sql.catalog.{CATALOG}.jdbc.schema-version", "V1")
        .config(f"spark.sql.catalog.{CATALOG}.jdbc.busy_timeout", "30000")
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .getOrCreate()
    )


def build_silver(spark, table, as_of):
    # Keep ASCII word boundaries and whitespace semantics of hw3/vac.py for the title filter.
    java = F.col("name").rlike(r"(?i)(?<![A-Za-z0-9_])java(?![A-Za-z0-9_])")
    excluded = F.col("name").rlike(r"(?i)javascript|java\s+script")
    frame = spark.table(BRONZE).where(java & ~excluded).select(
        F.expr("try_cast(vacancy_id as bigint)").alias("vacancy_id"), "name", "area", "employer_id",
        F.expr("try_cast(published_at as date)").alias("published_at"),
        F.expr("try_cast(snapshot_date as date)").alias("snapshot_date"), "currency",
        F.when(F.lower(F.trim("gross")) == "true", True)
        .when(F.lower(F.trim("gross")) == "false", False).alias("gross"),
        F.expr("try_cast(salary_from as double)").alias("salary_from"),
        F.expr("try_cast(salary_to as double)").alias("salary_to"),
        "salary_from", "salary_to",
        F.array_sort(F.array_distinct(F.filter(
            F.transform(F.split("key_skills", ";"), lambda s: F.regexp_replace(s, r"(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+$", "")),
            lambda s: s != "",
        ))).alias("normalized_skills"),
    ).toDF(
        "vacancy_id", "name", "area", "employer_id", "published_at", "snapshot_date", "currency",
        "gross", "salary_from", "salary_to", "raw_from", "raw_to", "skills",
    )
    low, high = F.col("salary_from"), F.col("salary_to")
    midpoint = F.coalesce((low + high) / 2, low, high)
    net = midpoint * F.when(F.col("gross"), 0.87).otherwise(1.0)
    has_salary_text = (F.coalesce(F.col("raw_from"), F.lit("")) != "") | (
        F.coalesce(F.col("raw_to"), F.lit("")) != ""
    )
    cutoff = F.lit(as_of)
    flags = {
        # A missing or unreadable ID cannot identify a vacancy. Drop the row.
        "invalid_id": F.col("vacancy_id").isNull() | (F.col("vacancy_id") <= 0),
        # A missing, invalid or future publication date cannot enter a monthly partition. Drop the row.
        "invalid_publication": F.col("published_at").isNull(),
        # A future publication also cannot enter Silver. Count it separately and drop the row.
        "future_publication": F.col("published_at") > cutoff,
        # A blank or all-delimiter skill field contributes zero stacks. Keep the vacancy and its empty array.
        "empty_skills": F.size("skills") <= 0,
        # A supplied boundary with an invalid number is ignored. A valid opposite boundary can still be used.
        "unparseable_salary_bound": ((F.col("raw_from") != "") & low.isNull()) |
        ((F.col("raw_to") != "") & high.isNull()),
        # No exchange rate exists in HW3. Keep the vacancy but exclude non-RUR offers from salary statistics.
        "non_rur_with_amount": has_salary_text & (F.coalesce(F.col("currency"), F.lit("")) != "RUR"),
        # Outliers and non-finite amounts do not affect the median. Keep the vacancy with null salary.
        "out_of_range_rur_net": (F.col("currency") == "RUR") & net.isNotNull() & ~net.between(10_000, 1_500_000),
        # Inverted numeric endpoints are reported. HW3 still averages them, so retain that calculation.
        "inverted_salary_bounds": low > high,
    }
    for name, expression in flags.items():
        frame = frame.withColumn(name, F.coalesce(expression, F.lit(False)))
    frame = (frame.withColumn("skills", F.coalesce(F.col("skills"), F.array().cast("array<string>")))
             .withColumn("salary_net", F.when((F.col("currency") == "RUR") & net.between(10_000, 1_500_000), net))
             .withColumn("drop_row", F.col("invalid_id") | F.col("invalid_publication") |
                         F.col("future_publication")).cache())
    counts = frame.agg(
        F.count("*").alias("segment_rows_before"),
        *[F.count(F.when(F.col(name), 1)).alias(name) for name in (*flags, "drop_row")],
    ).first().asDict()
    clean = frame.where(~F.col("drop_row"))
    metrics = clean.agg(
        F.count("*").alias("silver_rows"),
        F.countDistinct("vacancy_id").alias("distinct_ids"),
        F.count(F.when(
            F.col("skills").isNull() | (F.col("skills") != F.array_sort(F.array_distinct("skills"))) |
            F.exists("skills", lambda skill: skill.isNull() | (skill == "")), 1
        )).alias("malformed_normalized_arrays"),
        F.count("salary_net").alias("vacancies_with_salary"),
        F.count(F.when(F.size("skills") > 0, 1)).alias("vacancies_with_skills"),
        F.count(F.when((F.size("skills") > 0) & F.col("salary_net").isNotNull(), 1)).alias("vacancies_with_skills_and_salary"),
        F.count(F.when((F.size("skills") > 0) & F.col("salary_net").isNull(), 1)).alias("vacancies_with_skills_without_salary"),
        F.median(F.when(F.size("skills") > 0, F.col("salary_net"))).alias("segment_median_with_skills"),
    ).first().asDict()
    # Repeated IDs would double-count stacks. Reject the run so they can be investigated.
    if metrics["distinct_ids"] != metrics["silver_rows"]:
        raise ValueError(f"Duplicated vacancy IDs in Silver: {metrics}")
    # A null, unsorted, repeated, or empty element indicates a normalization failure. Reject the run.
    if metrics["malformed_normalized_arrays"]:
        raise ValueError(f"Malformed normalized skill arrays: {metrics}")
    if counts["segment_rows_before"] - counts["drop_row"] != metrics["silver_rows"]:
        raise ValueError("Silver row balance failed")
    table.append(arrow_result(clean, table))
    frame.unpersist()
    return {"as_of": as_of.isoformat(), **counts, **metrics, "duplicate_ids": 0}


def aggregate_gold(silver, minimum):
    first = silver.select("skills", "salary_net", F.posexplode("skills").alias("i", "a"))
    pairs = first.select("*", F.posexplode(F.slice("skills", F.col("i") + 2, F.size("skills"))).alias("j", "b"))
    triples = pairs.select(
        "*", F.explode(F.slice("skills", F.col("i") + F.col("j") + 3, F.size("skills"))).alias("c")
    )
    stacks = first.select(F.array("a").alias("skills"), "salary_net").unionByName(
        pairs.select(F.array("a", "b").alias("skills"), "salary_net")
    ).unionByName(triples.select(F.array("a", "b", "c").alias("skills"), "salary_net"))
    return (
        stacks.groupBy("skills").agg(
            F.count("*").alias("vacancies"), F.count("salary_net").alias("n_salary"),
            F.median("salary_net").alias("exact_median"),
        )
        .withColumn("stack_size", F.size("skills"))
        .withColumn("median_salary", F.when(F.col("n_salary") >= minimum, F.col("exact_median")))
    )


def run(args):
    if (args.root / "catalog.sqlite").exists() or (args.root / "warehouse").exists():
        raise FileExistsError("Use a fresh warehouse directory for a new run")
    args.root.mkdir(parents=True, exist_ok=True)
    args.output.mkdir(parents=True, exist_ok=True)
    catalog = catalog_at(args.root)
    catalog.create_namespace(NAMESPACE)
    enable_wal(args.root)
    print("Writing Bronze", flush=True)
    bronze_info = bronze(catalog, args.dataset)
    json_output(args.output / "bronze.json", bronze_info)
    silver = create_silver(catalog)
    gold = create_table(catalog, "gold", GOLD_SCHEMA)
    spark = spark_at(args.root, args.jars)
    try:
        if spark.table(BRONZE).count() != bronze_info["csv_records"]:
            raise ValueError("Spark Bronze row count differs from CSV")
        print("Building Silver", flush=True)
        json_output(args.output / "quality.json", build_silver(spark, silver, args.as_of))
        json_output(args.output / "silver_iceberg.json", table_info(silver, include_partitions=True))
        # A fresh Spark catalog session sees the metadata committed by the other SQLite client.
        spark = spark.newSession()
        print("Writing and tagging Gold at threshold 30", flush=True)
        gold.append(arrow_result(aggregate_gold(spark.table(SILVER), 30), gold))
        gold.manage_snapshots().create_tag(gold.current_snapshot().snapshot_id, "hw3").commit()
        spark = spark.newSession()
        compare_reference(spark, args.reference, args.output)
        print("Overwriting Gold from Silver at threshold 10", flush=True)
        spark = spark.newSession()
        revised = aggregate_gold(spark.table(SILVER), 10).select(*(field.name for field in GOLD_SCHEMA.fields))
        revised.writeTo(GOLD).option("check-nullability", "false").overwrite(F.lit(True))
        gold.refresh()
        spark = spark.newSession()
        json_output(args.output / "gold_iceberg.json", table_info(gold))
        json_output(args.output / "versions.json", verify_versions(spark, catalog, args.output))
        write_sql_output(spark, args.output / "spark_sql.txt")
    finally:
        spark.stop()
    make_archive(args.root, args.archive)
    print(f"Archive written to {args.archive}", flush=True)


def restore_check(args):
    catalog = catalog_at(args.root)
    if set(catalog.list_tables(NAMESPACE)) != {(NAMESPACE, "gold"), (NAMESPACE, "silver")}:
        raise ValueError("Restored catalog must contain exactly Silver and Gold")
    spark = spark_at(args.root, args.jars)
    try:
        import json

        expected = json.loads(args.expected.read_text(encoding="utf-8"))
        restored = verify_versions(spark, catalog)
        if restored != expected:
            raise ValueError("Restored Silver or Gold differs from the original warehouse")
        json_output(args.output, {"status": "MATCH", **restored})
    finally:
        spark.stop()


def main():
    from datetime import date

    parser = argparse.ArgumentParser(description="Build or verify the local Java Iceberg lakehouse")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--jars", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build")
    build.add_argument("--dataset", type=Path, required=True)
    build.add_argument("--reference", type=Path, required=True)
    build.add_argument("--output", type=Path, required=True)
    build.add_argument("--archive", type=Path, required=True)
    build.add_argument("--as-of", type=date.fromisoformat, required=True)
    restore = commands.add_parser("verify-restored")
    restore.add_argument("--expected", type=Path, required=True)
    restore.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.root = args.root.resolve()
    args.jars = args.jars.resolve()
    if args.command == "build":
        run(args)
    else:
        restore_check(args)


if __name__ == "__main__":
    main()
