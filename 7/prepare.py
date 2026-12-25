"""Фиксируем выборку до запуска отправителя, без очистки description."""
import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT.parent / "6"))
from lake import catalog

if __name__ == "__main__":
    table = catalog().load_table("silver.java_jobs")
    fields = ("vacancy_id", "published_at", "name", "description")
    jobs = table.scan(selected_fields=fields).to_arrow().to_pylist()
    jobs.sort(key=lambda x: (x["published_at"], x["vacancy_id"]), reverse=True)
    by_text = {}
    for row in jobs:
        by_text.setdefault(row["description"], row)
    batch = list(by_text.values())[:150]
    assert len({r["vacancy_id"] for r in batch}) == len(batch) == 150
    assert all(r["description"] and r["name"] for r in batch)
    path = ROOT / "data/batch.jsonl"
    path.parent.mkdir(exist_ok=True)
    path.write_text("".join(json.dumps(r, ensure_ascii=False, default=str) + "\n"
                            for r in batch), encoding="utf-8", newline="\n")
    print(json.dumps(dict(source="silver.java_jobs", snapshot=table.current_snapshot().snapshot_id,
        rows=len(jobs), unique_texts=len(by_text), selected=len(batch),
        first=[batch[0]["published_at"], batch[0]["vacancy_id"]],
        last=[batch[-1]["published_at"], batch[-1]["vacancy_id"]],
        longest=max(len(r["description"]) for r in batch),
        sha256=hashlib.sha256(path.read_bytes()).hexdigest()), default=str))