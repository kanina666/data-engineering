import csv
import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import (
    BooleanType, DateType, DoubleType, IntegerType, ListType, LongType, NestedField, StringType,
)

CATALOG = "lake"
NAMESPACE = "vacancies"
GOLD = f"{CATALOG}.{NAMESPACE}.gold"
SILVER = f"{CATALOG}.{NAMESPACE}.silver"
BRONZE = f"{CATALOG}.{NAMESPACE}.bronze"
JARS = ("iceberg-spark-runtime-3.5_2.12-1.10.1.jar", "sqlite-jdbc-3.50.3.0.jar")

SILVER_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "name", StringType(), required=True),
    NestedField(3, "published_at", DateType(), required=True),
    NestedField(4, "snapshot_date", DateType()),
    NestedField(5, "area", StringType()),
    NestedField(6, "employer_id", StringType()),
    NestedField(7, "currency", StringType()),
    NestedField(8, "gross", BooleanType()),
    NestedField(9, "salary_from", DoubleType()),
    NestedField(10, "salary_to", DoubleType()),
    NestedField(11, "skills", ListType(12, StringType(), element_required=True), required=True),
    NestedField(13, "salary_net", DoubleType()),
)
GOLD_SCHEMA = Schema(
    NestedField(1, "stack_size", IntegerType(), required=True),
    NestedField(2, "skills", ListType(3, StringType(), element_required=True), required=True),
    NestedField(4, "vacancies", LongType(), required=True),
    NestedField(5, "n_salary", LongType(), required=True),
    NestedField(6, "median_salary", DoubleType()),
)


def catalog_at(root):
    return SqlCatalog(
        CATALOG,
        uri=f"sqlite:///{(root / 'catalog.sqlite').as_posix()}",
        warehouse=(root / "warehouse").as_uri(),
    )


def enable_wal(root):
    # Spark JDBC may hold a read transaction open while PyIceberg commits metadata.
    with closing(sqlite3.connect(root / "catalog.sqlite")) as connection:
        mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()[0]
        if mode != "wal":
            raise RuntimeError(f"SQLite did not enable WAL: {mode}")


def create_table(catalog, name, schema, partition_spec=PartitionSpec()):
    return catalog.create_table(
        (NAMESPACE, name), schema, partition_spec=partition_spec,
        properties={"format-version": "2", "write.parquet.compression-codec": "zstd"},
    )


def create_silver(catalog):
    partition_spec = PartitionSpec(
        PartitionField(source_id=3, field_id=1000, transform=MonthTransform(), name="published_month")
    )
    return create_table(catalog, "silver", SILVER_SCHEMA, partition_spec)


def json_output(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def bronze(catalog, path):
    """Parse CSV logical records, preserving empty strings and embedded line breaks."""
    csv.field_size_limit(1 << 28)
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, delimiter=",", quotechar='"', doublequote=True, strict=True)
        columns = next(reader)
        if len(set(columns)) != len(columns):
            raise ValueError("CSV headers must be unique")
        schema = Schema(*(NestedField(i, col, StringType()) for i, col in enumerate(columns, 1)))
        table = create_table(catalog, "bronze", schema)
        arrow_schema = schema_to_pyarrow(table.schema(), include_field_ids=False)
        buffer = [[] for _ in columns]
        rows = multiline = 0
        with table.transaction() as transaction:
            for record in reader:
                if len(record) != len(columns):
                    raise ValueError(f"CSV record ending on line {reader.line_num} has {len(record)} fields")
                rows += 1
                multiline += any("\n" in value or "\r" in value for value in record)
                for values, value in zip(buffer, record):
                    values.append(value)
                if len(buffer[0]) == 8192:
                    transaction.append(pa.Table.from_arrays(buffer, schema=arrow_schema))
                    buffer = [[] for _ in columns]
            if buffer[0]:
                transaction.append(pa.Table.from_arrays(buffer, schema=arrow_schema))
    with path.open("rb") as stream:
        source_hash = hashlib.file_digest(stream, "md5").hexdigest()
    files = [task.file for task in table.scan().plan_files()]
    stored = sum(file.record_count for file in files)
    formats = sorted({str(file.file_format.value) for file in files})
    if stored != rows or formats != ["PARQUET"]:
        raise ValueError(f"Bronze validation failed: {rows=}, {stored=}, {formats=}")
    return {
        "source_file": path.name, "source_bytes": path.stat().st_size, "source_md5": source_hash,
        "encoding": "UTF-8", "delimiter": ",", "quote": '"',
        "csv_records": rows, "records_with_line_breaks": multiline, "iceberg_records": stored,
        "parquet_files": len(files), "file_formats": formats,
        "schema": table.schema().model_dump(mode="json", by_alias=True),
        "snapshot_id": table.current_snapshot().snapshot_id,
    }


def arrow_result(frame, table):
    # Only the selected Silver rows and the aggregated Gold rows cross the driver.
    schema = schema_to_pyarrow(table.schema(), include_field_ids=False)
    return pa.Table.from_pylist([row.asDict() for row in frame.select(*schema.names).collect()], schema=schema)


def table_info(table, include_partitions=False):
    info = {
        "table_uuid": str(table.metadata.table_uuid),
        "current_snapshot_id": table.current_snapshot().snapshot_id,
        "snapshots": table.inspect.snapshots().to_pylist(),
        "refs": table.inspect.refs().to_pylist(),
        "partition_spec": table.spec().model_dump(mode="json", by_alias=True),
        "metadata_file": table.metadata_location.rsplit("/", 1)[-1],
    }
    if include_partitions:
        info["partitions"] = table.inspect.partitions().to_pylist()
    return json.loads(json.dumps(info, default=str))


def make_archive(root, destination):
    """Copy the catalog and both complete table trees, including historical files."""
    if destination.exists():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as temporary:
        catalog_copy = Path(temporary) / "catalog.sqlite"
        with closing(sqlite3.connect(root / "catalog.sqlite")) as source, closing(sqlite3.connect(catalog_copy)) as copy:
            source.backup(copy)
            copy.execute(
                "DELETE FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = ? AND table_name = ?",
                (CATALOG, NAMESPACE, "bronze"),
            )
            copy.commit()
        with ZipFile(destination, "x", ZIP_DEFLATED, compresslevel=3) as archive:
            archive.write(catalog_copy, "catalog.sqlite")
            for name in ("silver", "gold"):
                directory = root / "warehouse" / NAMESPACE / name
                for path in sorted(directory.rglob("*")):
                    if path.is_file():
                        archive.write(path, path.relative_to(root).as_posix())
            archive.writestr("restore.json", json.dumps({
                "warehouse_root": root.as_posix(), "warehouse_uri": (root / "warehouse").as_uri(),
                "tables": [SILVER, GOLD],
            }, indent=2) + "\n")
    with ZipFile(destination) as archive:
        broken = archive.testzip()
        if broken:
            raise ValueError(f"Archive CRC check failed for {broken}")
