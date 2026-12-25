"""Фильтрация и приведение зарплат к рублям в PySpark."""
from datetime import date, datetime, timedelta
from decimal import Decimal
from xml.etree import ElementTree

import pyarrow as pa
from pyspark.sql import functions as F
from pyiceberg.transforms import MonthTransform

from lake import ROOT, catalog, export, save, spark_session

ROLE = "Программист, разработчик"
JAVA = r"(^|[^a-z0-9а-яё])java([^a-z0-9а-яё]|$)"


def rates(spark):
    # XML_dynamic ЦБ РФ. VunitRate уже учитывает номинал (например, 100 тенге).
    # Выходные и праздники: последнее известное значение на дату публикации.
    sql = []
    for currency in ("USD", "EUR", "KZT", "BYR"):
        doc = ElementTree.parse(ROOT / "reference" / (currency + ".xml"))
        values = {datetime.strptime(x.get("Date"), "%d.%m.%Y").date():
                  Decimal(x.findtext("VunitRate").replace(",", ".")) for x in doc.getroot()}
        day = min(values)
        while day <= date(2024, 9, 15):
            if day in values:
                effective = day
            sql.append(f"('{currency}', DATE '{day}', DATE '{effective}', {values[effective]})")
            day += timedelta(days=1)
    return spark.sql("SELECT * FROM VALUES " + ",".join(sql)
                     + " AS fx(currency,published_at,rate_date,rate)")


def prepare(spark):
    raw = spark.table("lab.bronze.vacancies")
    assert raw.count() == 229388
    jobs = raw.where((F.col("role") == ROLE) & F.lower("name").rlike(JAVA))
    c = F.col
    lo, hi = c("salary_from"), c("salary_to")
    typed = (jobs
        .withColumn("vacancy_id", c("vacancy_id").cast("long"))
        .withColumn("employer_id", c("employer_id").cast("long"))
        .withColumn("published_at", F.to_date("published_at"))
        .withColumn("snapshot_date", F.to_date("snapshot_date"))
        .withColumn("parse_error", (lo.isNotNull() & lo.cast("decimal(18,2)").isNull()) |
                    (hi.isNotNull() & hi.cast("decimal(18,2)").isNull()))
        .withColumn("salary_from", lo.cast("decimal(18,2)"))
        .withColumn("salary_to", hi.cast("decimal(18,2)"))
        .withColumn("gross", c("gross").cast("boolean"))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("skills", F.expr(r"""array_sort(array_distinct(filter(
            transform(split(coalesce(key_skills,''),';'),
            x -> lower(regexp_replace(x,r'(?U)^\s+|\s+$',''))), x -> x <> '')))""")))
    rub = c("currency").isin("RUR", "RUB")
    amount = F.coalesce((lo + hi) / 2, lo, hi)
    df = (typed.join(F.broadcast(rates(spark)), ["currency", "published_at"], "left")
          .withColumn("rate", F.when(rub, 1).otherwise(c("rate")).cast("decimal(15,8)"))
          .withColumn("salary_hw3", F.when(rub & ~c("gross") & (F.coalesce(lo, hi) > 0) &
                      (lo.isNull() | hi.isNull() | (lo <= hi)), amount).cast("double"))
          .withColumn("net", F.round(amount * c("rate") *
                      F.when(c("gross"), F.lit(Decimal("0.87"))).otherwise(1), 2)
                      .cast("decimal(18,2)")))
    has_salary = lo.isNotNull() | hi.isNotNull()
    # 1. Без ключа и заголовка нельзя однозначно определить вакансию и её сегмент.
    key_error = (c("source").isNull() | (F.trim("source") == "") |
                 c("vacancy_id").isNull() | (c("vacancy_id") <= 0) |
                 c("name").isNull() | (F.trim("name") == ""))
    # 2. Ошибочная или будущая дата исказит помесячные партиции.
    date_error = c("published_at").isNull() | (c("published_at") > F.current_date())
    # 3. Пустые элементы и повторы порождают ложные комбинации. Пустой массив допустим.
    skill_error = (c("skills").isNull() | F.array_contains("skills", "") |
                   (F.size("skills") != F.size(F.array_distinct("skills"))) |
                   F.expr("exists(skills, x -> x is null OR trim(x) <> x OR lower(x) <> x)"))
    # 4. Перепутанные границы или неположительная сумма дают бессмысленную середину.
    bounds_error = (lo > hi) | (lo <= 0) | (hi <= 0)
    # 5. Нельзя молча считать неизвестную валюту рублями или gross суммой на руки.
    conversion_error = has_salary & (c("gross").isNull() | c("rate").isNull() | (c("rate") <= 0))
    # 6. Встречаются суммы в сотнях рублей. Возможно, забыты тысячи или дана ставка за час.
    # Не угадываем единицы и исключаем из медианы только сумму, сохраняя частоту вакансии.
    range_error = has_salary & ~c("net").between(10000, 2000000)
    # 7. Ошибка разбора одной границы не должна превратить вилку в одностороннюю.
    checks = dict(missing_key=key_error, bad_date=date_error, bad_skills=skill_error,
                  bad_bounds=bounds_error, no_conversion=conversion_error,
                  out_of_range=range_error, bad_number=c("parse_error"))
    flags = F.filter(F.array(*[F.when(expr, F.lit(label)) for label, expr in checks.items()]),
                     lambda x: x.isNotNull())
    df = (df.withColumn("issues", flags)
          .withColumn("salary_net", F.when(F.size("issues") == 0, c("net")))
          .drop("parse_error", "net", "key_skills").cache())
    # 8. Повтор ключа в одном источнике завысит частоту всех стеков вакансии.
    stats = df.agg(F.count("*").alias("jobs"),
        (F.count("*") - F.countDistinct("source", "vacancy_id")).alias("duplicate_keys"),
        F.count("salary_hw3").alias("hw3_paid"), F.count("salary_net").alias("paid"),
        F.sum(has_salary.cast("int")).alias("with_amount"),
        F.sum((F.size("skills") == 0).cast("int")).alias("empty_skills"),
        F.sum((has_salary & ~rub).cast("int")).alias("foreign"),
        F.sum(c("gross").cast("int")).alias("gross_true"),
        F.median("salary_net").alias("median"),
        *[F.sum(F.array_contains("issues", k).cast("int")).alias(k) for k in checks]
    ).first().asDict()
    print(stats, flush=True)
    save("quality.json", stats)
    assert not any(stats[x] for x in ("missing_key", "duplicate_keys", "bad_date",
                   "bad_skills", "bad_bounds", "no_conversion", "bad_number"))
    assert stats["jobs"] == 6100 and stats["hw3_paid"] == 859
    audit = df.where((F.size("issues") > 0) | (~rub & has_salary)).select(
        "vacancy_id", "published_at", "salary_from", "salary_to", "currency", "gross",
        "rate_date", "rate", "issues", "salary_net").orderBy("published_at", "vacancy_id")
    export("audit.csv", [r.asDict() for r in audit.collect()])
    return df


def write_silver(spark):
    df = prepare(spark)
    # На драйвер передаём только готовый сегмент, без выгрузки всего Bronze.
    data = pa.Table.from_batches(df._collect_as_arrow())
    cat = catalog()
    cat.create_namespace_if_not_exists("silver")
    t = cat.create_table("silver.java_jobs", data.schema)
    with t.update_spec() as spec:
        spec.add_field("published_at", MonthTransform(), "published_month")
    t.append(data)
    df.unpersist()
    # Читаем метаданные после коммита PyIceberg. Помесячный SQL выполняется
    # в verify.py на новом JDBC-соединении после фиксации всех слоёв.
    partitions = t.inspect.partitions().to_pylist()
    save("silver.json", dict(schema=str(t.schema()), partition_spec=str(t.spec()),
         partitions=t.inspect.partitions().to_pylist()))
    assert len(partitions) == 10 and sum(p["record_count"] for p in partitions) == 6100
    print("Silver:", len(partitions), "партиций")


if __name__ == "__main__":
    spark = spark_session()
    try:
        write_silver(spark)
    finally:
        spark.stop()