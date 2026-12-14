import json
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator

BROKER = "kafka:9092"
WORK = Path("/work")
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = "hw7-decision"
SINK_GROUP = "hw7-sink"
SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def log(event, **fields):
    print(json.dumps({"at": timestamp(), "event": event, **fields}, ensure_ascii=False), flush=True)


def validator(topic):
    return Draft202012Validator(
        json.loads((SCHEMAS / f"{topic}.json").read_text(encoding="utf-8")),
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def producer(**properties):
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, **properties})


def consumer(topic, group):
    client = Consumer({
        "bootstrap.servers": BROKER, "group.id": group, "enable.auto.commit": False,
        "auto.offset.reset": "earliest", "isolation.level": "read_committed",
        "max.poll.interval.ms": 900_000,
    })
    client.subscribe([topic])
    return client


def payload(message, schema):
    if message.error():
        raise RuntimeError(message.error())
    value = json.loads(message.value())
    schema.validate(value)
    if message.key() != str(value["vacancy_id"]).encode():
        raise ValueError(f"Unexpected message key at offset {message.offset()}")
    return value


def publish(client, topic, record, schema, on_delivery=None):
    schema.validate(record)
    client.produce(
        topic, key=str(record["vacancy_id"]), value=json.dumps(record, ensure_ascii=False),
        on_delivery=on_delivery,
    )
