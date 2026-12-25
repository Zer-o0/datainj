"""Проверка приложенных файлов без Docker, модели и рабочего каталога."""
import csv
import json
from datetime import datetime
from pathlib import Path
from collections import Counter

root = Path(__file__).resolve().parent


def read(name):
    return json.loads((root / name).read_text(encoding="utf-8-sig"))


def logs(name):
    return [json.loads(r) for r in (root / f"logs/{name}.jsonl").read_text(
        encoding="utf-8-sig").splitlines() if r]


def csv_rows(name):
    with (root / f"results/{name}.csv").open(encoding="utf-8-sig", newline="") as src:
        return list(csv.DictReader(src))


schema = read("schemas/answers.json")
rows = csv_rows("answers")
producer = logs("producer")
first, second = [[r for r in logs(name) if r["event"] == "commit"]
                 for name in ("decision-1", "decision-2")]
ids = [r["vacancy_id"] for r in producer]
assert len(ids) == len(set(ids)) == len(rows) == 150
assert [r["offset"] for r in producer] == list(range(150))
assert [r["input_offset"] for r in first + second] == list(range(150))
assert first[-1]["next_offset"] == second[0]["input_offset"] == 75
assert ids == [r["vacancy_id"] for r in first + second] == [int(r["vacancy_id"]) for r in rows]
assert ids == [i for r in logs("sink") if r["event"] == "append" for i in r["ids"]]
for job, reply, commit in zip(producer, rows, first + second):
    assert list(reply) == schema["required"] and all(reply.values())
    for k in ("grade", "work_format"):
        assert reply[k] == commit[k] and reply[k] in schema["properties"][k]["enum"]
    assert datetime.fromisoformat(job["sent_at"]) <= datetime.fromisoformat(reply["answered_at"])
run = logs("run")
kill = next(r for r in run if r.get("event") == "killed")
restart = next(r for r in run if r.get("process") == "decision-2")
pause = next(r["seconds"] for r in run if r.get("event") == "resume")
assert pause >= 120
assert abs((datetime.fromisoformat(restart["time"])-datetime.fromisoformat(kill["time"])).total_seconds()-pause) < 1
lag = csv_rows("lag")
assert {r["lag"] for r in lag if r["phase"] == "pause"} == {"75"}
assert lag[-1]["lag"] == lag[-1]["pending"] == "0"
exp = read("results/experiment.json")
long = csv_rows("long")
assert len(long) == len(set(r["vacancy_id"] for r in long)) == 20
assert sum(r["whole"] != r["split"] for r in long) == exp["changed"]
for mode in ("whole", "split"):
    assert sum(r[mode] == r["expected"] for r in long) == exp[mode+"_correct"]
    assert abs(sum(float(r[mode+"_ms"]) for r in long)-exp[mode+"_ms"]) < .001
print("OK: 150 / 150, 74 -> 75, lag = 0")
print(Counter(r["grade"] for r in rows), Counter(r["work_format"] for r in rows))