import csv
import json
import time

import pyarrow as pa
from confluent_kafka import TopicPartition
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from common import ANSWERS, SINK_GROUP, WORK, consumer, log, payload, validator
from lake import ANSWERS_TABLE, catalog

SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=True),
    NestedField(2, "grade", StringType(), required=True),
    NestedField(3, "work_format", StringType(), required=True),
    NestedField(4, "model", StringType(), required=True),
    NestedField(5, "answered_at", StringType(), required=True),
)
ARROW_SCHEMA = pa.schema([
    pa.field(field.name, pa.int64() if field.name == "vacancy_id" else pa.string(), nullable=False)
    for field in SCHEMA.fields
])
FIELDS = ARROW_SCHEMA.names


def index(rows):
    results = {row["vacancy_id"]: row for row in rows}
    if len(results) != len(rows):
        raise ValueError("Duplicate vacancy IDs in Iceberg")
    return results


def main():
    batch = json.loads((WORK / "batch.json").read_text(encoding="utf-8"))
    expected = {row["vacancy_id"] for row in batch}
    warehouse = catalog()
    table = warehouse.create_table_if_not_exists(ANSWERS_TABLE, SCHEMA, properties={"format-version": "2"})
    stored = index(table.scan().to_arrow().to_pylist())
    if stored.keys() - expected:
        raise ValueError("Use a catalog with an empty answers table for a new run")
    schema = validator(ANSWERS)
    reader = consumer(ANSWERS, SINK_GROUP)
    pending = {}
    offset = None
    deadline = None
    replayed = 0
    try:
        while stored.keys() != expected or offset is not None:
            message = reader.poll(0.5)
            if message is not None:
                row = payload(message, schema)
                key = row["vacancy_id"]
                if key not in expected:
                    raise ValueError(f"Unexpected vacancy {key}")
                previous = pending.get(key) or stored.get(key)
                if previous is not None:
                    if previous != row:
                        raise ValueError(f"Conflicting answers for {key}")
                    replayed += 1
                else:
                    pending[key] = row
                offset = TopicPartition(ANSWERS, message.partition(), message.offset() + 1)
                if deadline is None:
                    deadline = time.monotonic() + 2
            complete = len(stored) + len(pending) == len(expected)
            if offset is not None and (len(pending) >= 10 or complete or time.monotonic() >= deadline):
                if pending:
                    table.append(pa.Table.from_pylist(list(pending.values()), schema=ARROW_SCHEMA))
                    stored.update(pending)
                    pending.clear()
                    log("iceberg_commit", rows=len(stored), next_answer_offset=offset.offset)
                # If interrupted after the append, the next run checks IDs already present before writing.
                committed = reader.commit(offsets=[offset], asynchronous=False)
                if any(partition.error for partition in committed):
                    raise RuntimeError(f"Offset commit failed: {committed}")
                offset = deadline = None
    finally:
        reader.close()
    table.refresh()
    rows = table.scan().to_arrow().to_pylist()
    written = index(rows)
    if written.keys() != expected:
        raise ValueError("Iceberg IDs differ from the input batch")
    with (WORK / "answers.csv").open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row["vacancy_id"]))
    log("verified", table="vacancies.answers", snapshot=table.current_snapshot().snapshot_id,
        sent=len(expected), rows=len(rows), duplicates=len(rows) - len(written),
        missing=len(expected - written.keys()), replayed=replayed)


if __name__ == "__main__":
    main()
