"""Запуск трёх процессов, наблюдение за Kafka и принудительный отказ на 75."""
import csv
import json
import subprocess
import sys
import time
from pathlib import Path
from confluent_kafka import TopicPartition
from common import GROUP, ROOT, TABLE, log, now, read, reader

sys.path.insert(0, str(ROOT.parent / "6"))
from lake import catalog

LOG = ROOT / "logs"
TP = TopicPartition("vacancies", 0)
total = read("logs/selection.json")["selected"]
cat = catalog()
monitor = reader(GROUP)
children = []


def events(name):
    file = LOG / (name + ".jsonl")
    if not file.exists():
        return []
    lines = file.read_text(encoding="utf-8").splitlines(keepends=True)
    return [json.loads(line) for line in lines if line.endswith("\n")]


def start(name, script, *args):
    with (LOG / (name+".jsonl")).open("wb") as out, (LOG / (name+".err")).open("wb") as err:
        proc = subprocess.Popen([sys.executable, "-X", "utf8", "-u", script + ".py", *args],
                                cwd=ROOT, stdout=out, stderr=err)
    children.append(proc)
    log(event="start", process=name, pid=proc.pid)
    return proc


def describe(phase):
    command = ["docker", "compose", "exec", "-T", "kafka",
               "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server",
               "localhost:29092", "--describe", "--group", GROUP]
    run = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, timeout=30, check=True)
    (LOG / f"group-{phase}.txt").write_bytes(run.stdout)


def measure(phase):
    _, end = monitor.get_watermark_offsets(TP, timeout=10)
    stored = monitor.committed([TP], timeout=10)[0].offset
    committed = max(0, stored)
    snap = cat.load_table(TABLE).current_snapshot()
    stored_rows = int(snap.summary["total-records"]) if snap else 0
    row = dict(time=now(), phase=phase, log_end=end, committed=committed,
               lag=end-committed, iceberg=stored_rows, pending=end-stored_rows)
    with (ROOT / "results/lag.csv").open("a", encoding="utf-8", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=row)
        if not out.tell():
            writer.writeheader()
        writer.writerow(row)
    log(**row)
    return row


def main():
    if cat.table_exists(TABLE):
        raise RuntimeError("Таблица уже существует, используйте чистую копию каталога ДЗ 6.")
    assert all(monitor.get_watermark_offsets(TopicPartition(name, 0), timeout=15) == (0, 0)
               for name in ("vacancies", "answers"))
    (ROOT / "results/lag.csv").write_bytes(b"")
    sink = start("sink", "sink")
    deadline = time.monotonic() + 90
    while not cat.table_exists(TABLE):
        assert sink.poll() is None and time.monotonic() < deadline
        time.sleep(0.5)
    producer = start("producer", "producer")
    code = producer.wait(timeout=90)
    assert code == 0
    loaded = measure("loaded")
    assert loaded["log_end"] == total
    worker = start("decision-1", "decision", "--barrier", "75")
    while True:
        assert worker.poll() is None and sink.poll() is None
        records = events("decision-1")
        if records and records[-1].get("event") == "barrier":
            worker.kill()
            code = worker.wait(timeout=10)
            stopped = time.monotonic()
            log(event="killed", pid=worker.pid, exit_code=code)
            break
        measure("first")
        time.sleep(1)
    killed = measure("killed")
    assert killed["committed"] == 75
    describe("stopped")
    inactive = False
    while time.monotonic() - stopped < 120:
        if not inactive and time.monotonic() - stopped > 20:
            describe("inactive")
            inactive = True
        paused = measure("pause")
        assert paused["committed"] == 75
        time.sleep(max(0, min(10, 120 - (time.monotonic()-stopped))))
    log(event="resume", seconds=round(time.monotonic()-stopped, 3))
    worker = start("decision-2", "decision")
    checked = False
    while worker.poll() is None:
        row = measure("second")
        if row["committed"] > 75 and not checked:
            describe("resumed")
            checked = True
        time.sleep(1)
    assert worker.returncode == 0
    code = sink.wait(timeout=100)
    assert code == 0
    final = measure("done")
    assert final["lag"] == final["pending"] == 0
    describe("final")
    log(event="done")


if __name__ == "__main__":
    try:
        main()
    finally:
        monitor.close()
        for child in children:
            if child.poll() is None:
                child.terminate()