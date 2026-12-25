"""Чтение версий по метке через PyIceberg и напрямую из Spark SQL."""
import argparse
from lake import catalog, export, save, spark_session, OUT

HISTORY = """SELECT CAST(committed_at AS STRING) AS committed_at_utc, snapshot_id, parent_id, operation,
    summary['threshold'] AS threshold, summary['total-records'] AS total_rows
FROM lab.gold.stacks.snapshots ORDER BY committed_at"""
REFS = "SELECT name, type, snapshot_id FROM lab.gold.stacks.refs ORDER BY name"
COMPARE = """WITH before AS (
    SELECT * FROM lab.gold.stacks VERSION AS OF 'hw3'
), after AS (
    SELECT * FROM lab.gold.stacks
)
SELECT coalesce(b.k,a.k) AS k, coalesce(b.stack,a.stack) AS stack,
       b.vacancies AS old_v, a.vacancies AS new_v, b.salary_n AS old_n,
       a.salary_n AS new_n, b.median_net AS old_med, a.median_net AS new_med,
       b.min_salaries AS old_rule, a.min_salaries AS new_rule
FROM before b FULL OUTER JOIN after a ON b.stack=a.stack"""
SUMMARY = """SELECT k, count(*) AS stacks, sum(new_v) AS occurrences,
    count(old_med) AS published_30, count(new_med) AS published_10,
    count_if(old_med IS NULL AND new_med IS NOT NULL) AS added,
    count_if(old_med IS NOT NULL AND NOT(old_med <=> new_med)) AS changed,
    count_if(old_v IS NULL OR new_v IS NULL OR old_v <> new_v OR old_n <> new_n
        OR old_rule <> 30 OR new_rule <> 10
        OR (old_med IS NOT NULL) <> (old_n >= 30)
        OR (new_med IS NOT NULL) <> (new_n >= 10)) AS errors
FROM versions GROUP BY k ORDER BY k"""
EXAMPLES = """SELECT k, concat_ws(' + ',stack) AS skills, new_v AS vacancies,
    new_n AS salaries, old_med, new_med FROM (
    SELECT *, row_number() OVER(PARTITION BY k ORDER BY new_v DESC, stack) AS rn
    FROM versions WHERE old_med IS NULL AND new_med IS NOT NULL
) WHERE rn <= 5 ORDER BY k,rn"""
MONTHS = """SELECT date_format(published_at,'yyyy-MM') AS month, count(*) AS jobs,
    count(salary_net) AS paid FROM lab.silver.java_jobs GROUP BY 1 ORDER BY 1"""


DIAG = """SELECT count(salary_hw3) AS old_paid, count(salary_net) AS new_paid,
    count_if(salary_net < 65250) AS below, count_if(salary_net = 65250) AS at_median,
    count_if(salary_net > 65250) AS above,
    count(DISTINCT IF(salary_net=65250, employer_id, NULL)) AS employers,
    count(DISTINCT IF(salary_net=65250, area, NULL)) AS areas,
    count_if(salary_net=65250 AND gross AND salary_from=70000 AND salary_to=80000) AS same_range
    FROM lab.silver.java_jobs WHERE array_contains(skills,'hibernate orm')
    AND array_contains(skills,'java') AND array_contains(skills,'spring framework')"""


def verify(spark, record):
    cat = catalog()
    table = cat.load_table("gold.stacks")
    tag = table.snapshot_by_name("hw3")
    head = table.current_snapshot()
    assert tag and head.parent_snapshot_id == tag.snapshot_id
    assert len(table.snapshots()) == 2
    for snap, limit in [(tag, 30), (head, 10)]:
        data = table.scan(snapshot_id=snap.snapshot_id).to_arrow()
        assert len(data) == 119962 and set(data["min_salaries"].to_pylist()) == {limit}
    assert len(cat.load_table("silver.java_jobs").scan().to_arrow()) == 6100
    diff = spark.sql(COMPARE).cache()
    diff.createOrReplaceTempView("versions")
    results = {}
    for key, query in [("history", HISTORY), ("refs", REFS), ("versions", SUMMARY),
                       ("new_medians", EXAMPLES), ("months", MONTHS), ("diagnostic", DIAG)]:
        rows = [r.asDict() for r in spark.sql(query).collect()]
        results[key] = rows
        print(key, rows, flush=True)
        if record:
            export(key + ".csv", rows)
    diff.unpersist()
    assert [r["snapshot_id"] for r in results["history"]] == [tag.snapshot_id, head.snapshot_id]
    assert [r["stacks"] for r in results["versions"]] == [1069, 15755, 103138]
    assert [r["occurrences"] for r in results["versions"]] == [27086, 104741, 323377]
    assert all(r["errors"] == r["changed"] == 0 for r in results["versions"])
    assert sum(r["jobs"] for r in results["months"]) == 6100
    assert sum(r["paid"] for r in results["months"]) == 1320
    if record:
        save("spark_sql.json", results)
        (OUT / "queries.sql").write_text(";\n\n".join([HISTORY, REFS,
            "CREATE OR REPLACE TEMP VIEW versions AS\n" + COMPARE, SUMMARY, EXAMPLES, MONTHS, DIAG])
            + ";\n", encoding="utf-8")
    print("OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--record", action="store_true")
    args = parser.parse_args()
    spark = spark_session()
    try:
        verify(spark, args.record)
    finally:
        spark.stop()