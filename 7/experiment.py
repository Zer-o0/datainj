"""Сравнение режимов до загрузки Kafka. Эталон используется только при оценке."""
import csv
import json
from time import perf_counter

from model import ROOT, classify_format

batch = list(map(json.loads, (ROOT / "data/batch.jsonl").read_text(encoding="utf-8").splitlines()))
longest = sorted(batch, key=lambda x: -len(x["description"]))[:20]
with (ROOT / "reference.csv").open(encoding="utf-8-sig") as src:
    labels = {int(r["vacancy_id"]): r["expected"] for r in csv.DictReader(src)}
assert set(labels) == {j["vacancy_id"] for j in longest}
# Прогрев без учёта времени загрузки модели и компиляции шейдеров.
for split in [False, True]:
    classify_format(longest[0], split)
rows = []
for i, job in enumerate(longest):
    row = dict(vacancy_id=job["vacancy_id"], chars=len(job["description"]),
               expected=labels[job["vacancy_id"]])
    for split in ([False, True] if i % 2 == 0 else [True, False]):
        start = perf_counter()
        value, votes = classify_format(job, split)
        elapsed = perf_counter() - start
        method = "split" if split else "whole"
        row[method] = value
        row[method + "_ms"] = round(1000 * elapsed, 3)
        if split:
            row["chunks"] = " | ".join(votes)
    row["changed"] = int(row["whole"] != row["split"])
    print(json.dumps(row, ensure_ascii=False), flush=True)
    rows.append(row)
with (ROOT / "results/long.csv").open("w", encoding="utf-8-sig", newline="") as out:
    writer = csv.DictWriter(out, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
s = {"n": len(rows), "changed": sum(r["changed"] for r in rows)}
for key in ["whole", "split"]:
    s[key+"_correct"] = sum(r[key] == r["expected"] for r in rows)
    s[key+"_ms"] = round(sum(r[key+"_ms"] for r in rows), 3)
s["ratio"] = round(s["split_ms"] / s["whole_ms"], 3)
s["use_chunks"] = s["split_correct"] > s["whole_correct"]
(ROOT / "results/experiment.json").write_text(json.dumps(s, indent=2), encoding="utf-8")
print(s)