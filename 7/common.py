"""Общие настройки, схемы JSON и операции с Kafka."""
import json
from datetime import datetime, timezone
from pathlib import Path
from confluent_kafka import Consumer, Producer
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parent
BROKER = "127.0.0.1:19092"
GROUP = "java-decision-v1"
SINK = "java-iceberg-v1"
TABLE = "stream.answers"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def read(path):
    return json.loads((ROOT / path).read_text(encoding="utf-8-sig"))


def save(path, data):
    (ROOT / path).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def log(**fields):
    print(json.dumps({"time": now(), **fields}, ensure_ascii=False), flush=True)


def batch():
    with (ROOT / "data/batch.jsonl").open(encoding="utf-8") as src:
        return [json.loads(line) for line in src]


schemas = {t: Draft202012Validator(read(f"schemas/{t}.json"), format_checker=FormatChecker())
           for t in ("vacancies", "answers")}


def reader(group):
    return Consumer({"bootstrap.servers": BROKER, "group.id": group,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "isolation.level": "read_committed",
                     "session.timeout.ms": 10000, "heartbeat.interval.ms": 3000,
                     "max.poll.interval.ms": 300000})


def writer(**extra):
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                     "acks": "all", "linger.ms": 0, "message.timeout.ms": 30000, **extra})


def send(producer, topic, row):
    schemas[topic].validate(row)
    receipt = []
    producer.produce(topic, key=str(row["vacancy_id"]),
                     value=json.dumps(row, ensure_ascii=False).encode("utf-8"),
                     on_delivery=lambda err, msg: receipt.append((err, msg.offset())))
    if producer.flush(35) or not receipt or receipt[0][0]:
        raise RuntimeError(receipt)
    return receipt[0][1]


def messages(consumer, topic):
    consumer.subscribe([topic])
    while True:
        msg = consumer.poll(1)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        row = json.loads(msg.value())
        schemas[topic].validate(row)
        assert msg.key().decode() == str(row["vacancy_id"])
        yield msg, row