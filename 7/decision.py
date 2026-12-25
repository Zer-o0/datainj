"""Одна Kafka-транзакция объединяет ответ и смещение входной группы."""
import argparse
import time
from confluent_kafka import TopicPartition
from common import GROUP, log, messages, now, read, reader, send, writer
from model import MODEL, ask, classify_format

parser = argparse.ArgumentParser()
parser.add_argument("--barrier", type=int, help="Остановиться на границе для теста отказа")
args = parser.parse_args()
limit = read("logs/selection.json")["selected"]
split = read("results/experiment.json")["use_chunks"]
consumer = reader(GROUP)
producer = writer(**{"transactional.id": "java-decisions-7", "transaction.timeout.ms": 60000})
producer.init_transactions(60)
log(event="ready", group=GROUP, split=split, model=MODEL)
try:
    for msg, job in messages(consumer, "vacancies"):
        started = time.perf_counter()
        grade = ask(job["name"], job["description"], "grade")
        fmt, parts = classify_format(job, split)
        answer = dict(vacancy_id=job["vacancy_id"], grade=grade, work_format=fmt,
                      model=MODEL, answered_at=now())
        next_offset = msg.offset() + 1
        producer.begin_transaction()
        try:
            offset = send(producer, "answers", answer)
            producer.send_offsets_to_transaction(
                [TopicPartition(msg.topic(), msg.partition(), next_offset)],
                consumer.consumer_group_metadata(), 45)
            producer.commit_transaction(45)
        except Exception:
            producer.abort_transaction(45)
            raise
        log(event="commit", vacancy_id=answer["vacancy_id"], input_offset=msg.offset(),
            answer_offset=offset, next_offset=next_offset, grade=grade, work_format=fmt,
            calls=1+len(parts), elapsed_ms=round((time.perf_counter()-started)*1000, 3))
        if next_offset == args.barrier:
            # Контроллер действительно завершает процесс, без вызова close().
            log(event="barrier", next_offset=next_offset)
            time.sleep(60)
            raise RuntimeError("Контроллер не остановил процесс")
        if next_offset == limit:
            break
finally:
    consumer.close()