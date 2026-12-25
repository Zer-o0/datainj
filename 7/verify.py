"""Проверка двух топиков, входного списка, таблицы и итоговой выгрузки."""
import csv
import json
import sys
import time
from collections import Counter
from datetime import datetime
from confluent_kafka import Consumer, KafkaError, TopicPartition, OFFSET_BEGINNING

from common import BROKER, ROOT, TABLE, batch, read, save, schemas
from run import events
from lake import catalog


def scan(topic):
    # Отдельный читатель без auto.commit не изменяет смещения двух рабочих групп.
    reader = Consumer({"bootstrap.servers": BROKER, "group.id": "hw7-audit",
                       "enable.auto.commit": False, "enable.partition.eof": True,
                       "isolation.level": "read_committed"})
    reader.assign([TopicPartition(topic, 0, OFFSET_BEGINNING)])
    rows = []
    limit = time.monotonic() + 60
    try:
        while time.monotonic() < limit:
            msg = reader.poll(1)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    return rows
                raise RuntimeError(msg.error())
            obj = json.loads(msg.value())
            schemas[topic].validate(obj)
            assert str(obj["vacancy_id"]) == msg.key().decode()
            rows.append(obj)
        raise TimeoutError(topic)
    finally:
        reader.close()


def dt(row):
    return datetime.fromisoformat(row["time"])


def commit_log(name):
    return [r for r in events(name) if r["event"] == "commit"]


def check():
    source = batch()
    ids = [r["vacancy_id"] for r in source]
    jobs, answers = scan("vacancies"), scan("answers")
    cat = catalog()
    table = cat.load_table(TABLE)
    data = table.scan().to_arrow()
    fields = schemas["answers"].schema["required"]
    assert fields == data.column_names
    rows = data.to_pylist()
    for row in rows:
        schemas["answers"].validate(row)
    received = Counter(r["vacancy_id"] for r in rows)
    stats = dict(input_rows=len(source), kafka_vacancies=len(jobs), kafka_answers=len(answers),
                 iceberg_rows=len(rows), unique_ids=len(received),
                 duplicates=sum(v-1 for v in received.values()),
                 missing=sorted(set(ids)-received.keys()), extra=sorted(received.keys()-set(ids)),
                 columns=fields, snapshots=len(table.snapshots()), current=table.current_snapshot().snapshot_id,
                 silver_snapshot=cat.load_table("silver.java_jobs").current_snapshot().snapshot_id,
                 grades=dict(Counter(r["grade"] for r in rows)),
                 formats=dict(Counter(r["work_format"] for r in rows)))
    print(json.dumps(stats, ensure_ascii=False))
    assert len(source) == len(set(ids)) == len(jobs) == len(answers) == len(rows) == 150
    assert Counter(ids) == received
    assert all(all(j[k] == ref[k] for k in ("vacancy_id", "name", "description"))
               for j, ref in zip(jobs, source))
    assert [r["vacancy_id"] for r in answers] == ids
    index = {r["vacancy_id"]: r for r in rows}
    ordered = [index[i] for i in ids]
    assert ordered == answers
    with (ROOT / "results/long.csv").open(encoding="utf-8-sig") as f:
        sample = list(csv.DictReader(f))
    mode = "split" if read("results/experiment.json")["use_chunks"] else "whole"
    stats["same_as_experiment"] = sum(index[int(r["vacancy_id"])]["work_format"] == r[mode] for r in sample)
    with (ROOT / "results/answers.csv").open("w", newline="", encoding="utf-8-sig") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        writer.writerows(ordered)
    with (ROOT / "results/answers.csv").open(encoding="utf-8-sig") as f:
        exported = list(csv.DictReader(f))
        for row in exported:
            row["vacancy_id"] = int(row["vacancy_id"])
        assert exported == answers
    stats["csv_matches_kafka"] = True
    stats["iceberg_schema"] = str(table.schema())
    save("results/integrity.json", stats)
    run = events("run")
    one, two = commit_log("decision-1"), commit_log("decision-2")
    assert [r["input_offset"] for r in one+two] == list(range(len(source)))
    assert [r["vacancy_id"] for r in one+two] == ids
    assert one[-1]["next_offset"] == two[0]["input_offset"] == 75
    start, restart = [dt(r) for r in run if r.get("process", "").startswith("decision-")]
    kill = next(dt(r) for r in run if r.get("event") == "killed")
    finish = dt(events("sink")[-1])
    first_sent = datetime.fromisoformat(jobs[0]["sent_at"])
    # Длительность берём с монотонных часов контроллера. UTC в JSON округлено до мс.
    pause = next(r["seconds"] for r in run if r.get("event") == "resume")
    assert abs((restart-kill).total_seconds() - pause) < 1
    assert pause >= 120
    active = (dt(one[-1])-start + dt(two[-1])-restart).total_seconds()
    elapsed = (finish-first_sent).total_seconds()
    processing = sum(r["elapsed_ms"] for r in one+two)/1000
    lag = [r for r in run if "lag" in r]
    assert lag[-1]["pending"] == lag[-1]["lag"] == 0
    assert {r["lag"] for r in lag if r["phase"] == "pause"} == {75}
    metrics = dict(start=start, stopped=kill, resumed=restart, last_write=finish,
        before=one[-1], after=two[0], pause_s=pause, active_s=active,
        decision_per_min=len(ids)*60/active, total_s=elapsed, including_pause_per_min=len(ids)*60/elapsed,
        processing_s=processing, calls=sum(r["calls"] for r in one+two),
        initial_lag=lag[0]["lag"], final_lag=lag[-1]["lag"],
        maximum_waiting_for_sink=max(r["pending"]-r["lag"] for r in lag))
    metrics = {k: v.isoformat() if isinstance(v, datetime) else round(v, 3) if isinstance(v, float)
               else v for k,v in metrics.items()}
    save("results/metrics.json", metrics)
    print(json.dumps(metrics, ensure_ascii=False))
    print("OK")


if __name__ == "__main__":
    check()