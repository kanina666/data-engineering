import json

from common import VACANCIES, WORK, log, producer, publish, timestamp, validator


def main():
    batch = json.loads((WORK / "batch.json").read_text(encoding="utf-8"))
    client = producer()
    schema = validator(VACANCIES)
    deliveries = []

    def delivered(error, message):
        deliveries.append((error, message.offset()))

    for row in batch:
        vacancy = {field: row[field] for field in ("vacancy_id", "name", "description")}
        publish(client, VACANCIES, {**vacancy, "sent_at": timestamp()}, schema, delivered)
        client.poll(0)
    remaining = client.flush(60)
    if remaining or len(deliveries) != len(batch) or any(error for error, _ in deliveries):
        raise RuntimeError("Kafka did not acknowledge the entire input batch")
    log("sent", count=len(deliveries), first_offset=min(offset for _, offset in deliveries),
        last_offset=max(offset for _, offset in deliveries))


if __name__ == "__main__":
    main()
