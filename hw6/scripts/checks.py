import csv
import hashlib
import json
import math
from pathlib import Path

from warehouse import GOLD, NAMESPACE, SILVER, json_output


def gold_index(rows):
    rows = list(rows)
    index = {}
    for row in rows:
        key = tuple(row["skills"])
        if row["stack_size"] != len(key) or tuple(sorted(set(key))) != key:
            raise ValueError(f"Invalid Gold stack: {row}")
        index[key] = (row["vacancies"], row["n_salary"], row["median_salary"])
    if len(index) != len(rows):
        raise ValueError("Gold has repeated stack keys")
    return index


def gold_in_spark(spark, version=""):
    return gold_index(row.asDict() for row in spark.sql(f"SELECT * FROM {GOLD} {version}").collect())


def same_salary(left, right):
    if left is None or right is None:
        return left is right
    return math.isclose(left, right, rel_tol=0, abs_tol=1e-8)


def json_key(key):
    return json.dumps(key, ensure_ascii=False)


def compare_reference(spark, reference_dir, output):
    actual = gold_in_spark(spark, "VERSION AS OF 'hw3'")
    summary = {}
    for size in (1, 2, 3):
        reference_file = reference_dir / f"skills_k{size}.csv"
        ref = {}
        with reference_file.open(encoding="utf-8-sig", newline="") as stream:
            for row in csv.DictReader(stream):
                key = tuple(row[f"skill_{i + 1}"] for i in range(size))
                ref[key] = (
                    int(row["vacancies"]), int(row["n_salary"]),
                    float(row["median_salary"]) if row["median_salary"] else None,
                )
        current = {key: value for key, value in actual.items() if len(key) == size}
        ref_order = sorted(ref, key=lambda key: (-ref[key][0], key))
        current_order = sorted(current, key=lambda key: (-current[key][0], key))
        ref_rank = {key: i for i, key in enumerate(ref_order, 1)}
        actual_rank = {key: i for i, key in enumerate(current_order, 1)}
        count_diffs = median_diffs = 0
        examples = []
        for key in sorted(ref.keys() | current.keys()):
            old, new = ref.get(key), current.get(key)
            if old is None or new is None or old[:2] != new[:2]:
                count_diffs += 1
                if len(examples) < 10:
                    examples.append({"skills": key, "hw3": old, "gold": new})
                continue
            expected = old[2] if old[1] >= 30 else None
            # The original MapReduce CSV rounds the exact median to two decimals.
            actual_median = round(new[2], 2) if new[2] is not None else None
            if not same_salary(expected, actual_median):
                median_diffs += 1
                if len(examples) < 10:
                    examples.append({"skills": key, "hw3": old, "gold": new})
        top_keys = dict.fromkeys(ref_order[:10] + current_order[:10])
        with (output / f"top10_k{size}.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([
                "skills", "hw3_rank", "gold_rank", "hw3_vacancies", "gold_vacancies",
                "hw3_n_salary", "gold_n_salary", "hw3_median_salary", "gold_median_salary",
            ])
            for key in top_keys:
                old = ref.get(key, (None, None, None))
                new = current.get(key, (None, None, None))
                writer.writerow([
                    json_key(key), ref_rank.get(key), actual_rank.get(key),
                    old[0], new[0], old[1], new[1], old[2], new[2],
                ])
        summary[size] = {
            "reference_sha256": hashlib.sha256(reference_file.read_bytes()).hexdigest(),
            "reference_stacks": len(ref), "gold_stacks": len(current),
            "total_vacancies_across_stacks": sum(value[0] for value in current.values()),
            "count_mismatches": count_diffs, "median_mismatches": median_diffs,
            "top10_positions_match": ref_order[:10] == current_order[:10],
            "available_gold_medians": sum(value[2] is not None for value in current.values()),
            "mismatch_examples": examples,
        }
    json_output(output / "reference_check.json", summary)
    if any(row["count_mismatches"] or row["median_mismatches"] or not row["top10_positions_match"]
           for row in summary.values()):
        raise ValueError("Gold differs from the original MapReduce outputs; see reference_check.json")


def fingerprint(rows):
    digest = hashlib.sha256()
    for row in rows:
        digest.update((json.dumps(row, ensure_ascii=False, default=str) + "\n").encode("utf-8"))
    return digest.hexdigest()


def verify_versions(spark, catalog, output=None):
    gold = catalog.load_table((NAMESPACE, "gold"))
    silver = catalog.load_table((NAMESPACE, "silver"))
    tagged = gold.snapshot_by_name("hw3")
    latest = gold.current_snapshot()
    if tagged is None or gold.refs()["hw3"].snapshot_ref_type.value != "tag":
        raise ValueError("Missing Iceberg tag hw3")
    if tagged.snapshot_id == latest.snapshot_id:
        raise ValueError("hw3 and current must be different snapshots")
    old = gold_in_spark(spark, "VERSION AS OF 'hw3'")
    new = gold_in_spark(spark)
    if old.keys() != new.keys():
        raise ValueError("Gold stack coverage changed")
    for label, rows, snapshot_id in (("hw3", old, tagged.snapshot_id), ("current", new, latest.snapshot_id)):
        from_arrow = gold_index(gold.scan(snapshot_id=snapshot_id).to_arrow().to_pylist())
        if rows != from_arrow:
            raise ValueError(f"{label} differs between Spark SQL and PyIceberg")
    by_size = {str(size): {"stacks": 0, "hw3_medians": 0, "current_medians": 0, "new_medians": 0, "examples": []}
               for size in (1, 2, 3)}
    appeared = []
    for key in sorted(old, key=lambda key: (len(key), -old[key][0], key)):
        old_count, old_salary_count, old_median = old[key]
        count, salary_count, median = new[key]
        if not (0 <= salary_count <= count) or (old_count, old_salary_count) != (count, salary_count):
            raise ValueError(f"Invalid or changed vacancy counts for {key}")
        if (old_median is not None) != (salary_count >= 30) or (median is not None) != (salary_count >= 10):
            raise ValueError(f"Invalid median threshold for {key}")
        if old_median is not None and not same_salary(old_median, median):
            raise ValueError(f"Published median changed for {key}")
        summary = by_size[str(len(key))]
        summary["stacks"] += 1
        summary["hw3_medians"] += old_median is not None
        summary["current_medians"] += median is not None
        if old_median is None and median is not None:
            summary["new_medians"] += 1
            example = {"stack_size": len(key), "skills": json_key(key), "vacancies": count,
                       "n_salary": salary_count, "hw3_median": old_median, "current_median": median}
            appeared.append(example)
            if len(summary["examples"]) < 3:
                summary["examples"].append(example)
    if output is not None:
        with (output / "new_medians.csv").open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=[
                "stack_size", "skills", "vacancies", "n_salary", "hw3_median", "current_median",
            ])
            writer.writeheader()
            writer.writerows(appeared)
    silver_arrow = silver.scan().to_arrow().sort_by("vacancy_id")
    silver_rows = spark.table(SILVER).orderBy("vacancy_id").collect()
    silver_digest = fingerprint(tuple(row) for row in silver_rows)
    if silver_digest != fingerprint(tuple(row.values()) for row in silver_arrow.to_pylist()):
        raise ValueError("Silver differs between Spark SQL and PyIceberg")
    return {
        "tag": "hw3", "hw3_snapshot_id": tagged.snapshot_id, "current_snapshot_id": latest.snapshot_id,
        "silver_snapshot_id": silver.current_snapshot().snapshot_id, "silver_rows": len(silver_rows),
        "silver_sha256": silver_digest,
        "hw3_sha256": fingerprint(sorted(old.items())), "current_sha256": fingerprint(sorted(new.items())),
        "counts_unchanged": True, "old_medians_unchanged": True, "new_medians_only_for_10_to_29": True,
        "by_stack_size": by_size,
    }


def write_sql_output(spark, path):
    statements = Path(__file__).with_name("gold.sql").read_text(encoding="utf-8").split(";")
    with path.open("w", encoding="utf-8", newline="\n") as stream:
        stream.write(f"Spark {spark.version} / Iceberg Spark runtime 1.10.1 / SQLite JDBC 3.50.3.0\n")
        for statement in statements:
            if statement.strip():
                frame = spark.sql(statement)
                stream.write(f"\n{statement.strip()};\n")
                stream.write(frame._jdf.showString(50, 0, False) + "\n")
