"""Восстановление контрольных чисел ДЗ 3 из репозитория datainj (5454c04)."""
import csv
import gzip
import json
import sys
from pathlib import Path

import duckdb
from lake import ROOT, CSV_HASH, digest


def build(repo, source):
    assert digest(source) == CSV_HASH
    results = repo / "results"
    old = json.loads((results / "mapreduce.json").read_text(encoding="utf-8"))
    freq = {tuple(r["skills"]): r["frequency"]
            for group in old["counts"].values() for r in group}
    db = duckdb.connect()
    db.execute("SET threads=2")
    sql = (repo / "java.sql").read_text(encoding="utf-8")
    sql = sql.replace("s3://hh-lake/it_vacancies_2024.csv", source.as_posix().replace("'", "''"))
    db.execute("CREATE TABLE jobs AS " + sql)
    ids = [r[0] for r in db.execute("SELECT id FROM jobs ORDER BY id").fetchall()]
    assert ids == old["ids"]
    # Условие salary_jobs из lab.py::analyze. В ДЗ 3 в CSV сохранены
    # не все одиночные медианы, поэтому воспроизводим исходный запрос.
    db.execute("""CREATE TABLE paid AS
        SELECT id, skills, CASE WHEN salary_from IS NOT NULL AND salary_to IS NOT NULL
            THEN (salary_from+salary_to)/2 ELSE coalesce(salary_from,salary_to) END salary
        FROM jobs WHERE currency IN ('RUR','RUB') AND gross='false'
        AND coalesce(salary_from,salary_to)>0
        AND (salary_from IS NULL OR salary_to IS NULL OR salary_from<=salary_to)""")
    assert db.execute("SELECT count(*),median(salary) FROM paid").fetchone() == (859, 200000)
    db.execute("""CREATE TABLE e AS SELECT id, salary, unnest(skills) skill,
                  generate_subscripts(skills,1) pos FROM paid""")
    paid = {}
    for k in (1, 2, 3):
        names = "abc"[:k]
        expr = ",".join(n + ".skill" for n in names)
        joins = " ".join(f"JOIN e {n} ON {n}.id=a.id AND {n}.pos>{names[i-1]}.pos"
                         for i, n in enumerate(names) if i)
        for skills, n, med in db.execute(
            f"SELECT [{expr}], count(*), median(a.salary) FROM e a {joins} GROUP BY ALL"
        ).fetchall():
            paid[tuple(skills)] = n, med
    # Независимая сверка с сохранёнными медианами и частотами ДЗ 3.
    with (results / "salary_effects.csv").open(encoding="utf-8-sig") as f:
        checks = list(csv.DictReader(f))
    lookup = {" + ".join(s): s for s in paid}
    for r in checks:
        for key, prefix in [("skills", ""), ("base", "base_")]:
            task = lookup[r[key]]
            assert freq[task] == int(r[prefix + "frequency"])
            assert paid[task] == (int(r[prefix + "salary_n"]), float(r[prefix + "median"]))
    print("salary_effects:", len(checks), "rows matched")
    with gzip.open(ROOT / "reference/hw3.csv.gz", "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["skills", "vacancies", "salary_n", "median"])
        for task, count in sorted(freq.items()):
            w.writerow([json.dumps(task, ensure_ascii=False), count, *paid.get(task, (0, None))])
    print("stacks:", len(freq), "paid:", len(paid))


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]).resolve())