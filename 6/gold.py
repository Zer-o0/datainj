"""Стеки из Silver, контроль ДЗ 3 и две версии витрины."""
import csv
import gzip
import json

import pyarrow as pa
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyspark.sql import functions as F

from lake import ROOT, catalog, export, save, spark_session


def aggregate(spark):
    df = spark.sql("SELECT skills, salary_net, salary_hw3 FROM lab.silver.java_jobs")
    # Массив отсортирован и очищен. Каждый следующий навык строго больше
    # предыдущего, поэтому для k=2,3 не возникает перестановок и повторов.
    expanded = df
    stacks = []
    for k, field in enumerate("abc", 1):
        choices = F.col("skills") if k == 1 else F.expr(
            f"filter(skills, x -> x > {'abc'[k-2]})")
        expanded = expanded.withColumn(field, F.explode(choices))
        stacks.append(expanded.select(F.array(*"abc"[:k]).alias("stack"),
                                      "salary_net", "salary_hw3"))
    all_stacks = stacks[0].unionByName(stacks[1]).unionByName(stacks[2])
    return (all_stacks.groupBy("stack").agg(
        F.count("*").alias("vacancies"), F.count("salary_net").alias("salary_n"),
        F.median("salary_net").alias("exact_median"),
        F.count("salary_hw3").alias("legacy_n"),
        F.median("salary_hw3").alias("legacy_median"))
        .withColumn("k", F.size("stack")))


def version(stats, threshold):
    # count(salary_net) не включает NULL. Редкие стеки сохраняют частоту.
    return stats.select("k", "stack", "vacancies", "salary_n",
        F.when(F.col("salary_n") >= threshold, F.col("exact_median"))
        .alias("median_net"), F.lit(threshold).alias("min_salaries"))


def compare_hw3(stats):
    with gzip.open(ROOT / "reference/hw3.csv.gz", "rt", encoding="utf-8") as f:
        ref = {tuple(json.loads(r["skills"])): (int(r["vacancies"]), int(r["salary_n"]),
               float(r["median"]) if r["median"] else None) for r in csv.DictReader(f)}
    # Сопоставляем все ключи с сохранёнными частотами MapReduce и медианами DuckDB.
    arr = pa.Table.from_batches(stats._collect_as_arrow())
    rows, seen = [], set()
    for batch in arr.to_batches(max_chunksize=4096):
        for r in batch.to_pylist():
            key = tuple(r["stack"])
            assert key not in seen
            seen.add(key)
            assert ref[key] == (r["vacancies"], r["legacy_n"], r["legacy_median"]), (key, r, ref[key])
    assert seen == ref.keys()
    for k in (1, 2, 3):
        expected = sorted((key for key in ref if len(key) == k),
                          key=lambda key: (-ref[key][0], key))[:10]
        actual = version(stats, 30).where(F.col("k") == k).orderBy(
            F.desc("vacancies"), "stack").limit(10).collect()
        assert [tuple(r.stack) for r in actual] == expected
        for rank, (key, r) in enumerate(zip(expected, actual), 1):
            freq, n, med = ref[key]
            old = med if n >= 30 else None
            rows.append(dict(k=k, rank=rank, skills=" + ".join(key),
                             hw3_vacancies=freq, spark_vacancies=r.vacancies,
                             hw3_salary_n=n, spark_salary_n=r.salary_n,
                             hw3_median_raw=med, hw3_median_30=old, spark_median_30=r.median_net,
                             difference=(r.median_net - old if None not in (r.median_net, old)
                                         else None)))
    export("top10.csv", rows)
    save("comparison.json", dict(stacks=len(seen), frequency_errors=0, legacy_salary_errors=0,
        top_count=len(rows), published_median_changes=sum(
            r["hw3_median_30"] != r["spark_median_30"] for r in rows)))
    print("Контроль ДЗ 3:", len(seen), "стеков совпали", flush=True)


def overwrite(table, data):
    # В PyIceberg 0.10 обычный overwrite может дать два снапшота (delete, append).
    # Меняем набор файлов одним коммитом OVERWRITE без пустой промежуточной версии.
    with table.transaction() as tx:
        with tx.update_snapshot(snapshot_properties={"threshold": "10"}).overwrite() as update:
            for task in table.scan().plan_files():
                update.delete_data_file(task.file)
            for file in _dataframe_to_data_files(table_metadata=tx.table_metadata, df=data,
                                                  io=table.io, write_uuid=update.commit_uuid):
                update.append_data_file(file)


def write_gold(spark):
    stats = aggregate(spark).cache()
    compare_hw3(stats)
    cat = catalog()
    cat.create_namespace_if_not_exists("gold")
    old = pa.Table.from_batches(version(stats, 30)._collect_as_arrow())
    table = cat.create_table("gold.stacks", old.schema)
    table.append(old, snapshot_properties={"threshold": "30"})
    table.manage_snapshots().create_tag(table.current_snapshot().snapshot_id, "hw3").commit()
    new = pa.Table.from_batches(version(stats, 10)._collect_as_arrow())
    overwrite(table, new)
    stats.unpersist()
    print("Gold:", table.refs(), flush=True)


if __name__ == "__main__":
    spark = spark_session()
    try:
        write_gold(spark)
    finally:
        spark.stop()