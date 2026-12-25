"""Локальный каталог ДЗ 6. У PyIceberg и Spark SQL одно имя каталога и одна база."""
import csv
import hashlib
import json
import os
import sys
import sqlite3
import urllib.request
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pcsv
from pyiceberg.catalog.sql import SqlCatalog

# В Windows PyArrow ожидает C:/..., а локальный URI Iceberg содержит /C:/...
# Нормализуем только путь для вызова локальной ФС. В метаданных остаётся file:///.
from pyiceberg.io.pyarrow import PyArrowFileIO
from urllib.parse import unquote

_parse = PyArrowFileIO.parse_location


def local_path(location, properties=None):
    scheme, host, path = _parse(location, properties or {})
    if scheme == "file":
        path = unquote(path)
        if os.name == "nt" and path.startswith("/") and path[2:3] == ":":
            path = path[1:]
    return scheme, host, path


PyArrowFileIO.parse_location = staticmethod(local_path)

ROOT = Path(__file__).resolve().parent
DATA = Path(os.environ.get("HW6_LAKE", ROOT / "lake")).resolve()
DB = DATA / "catalog.db"
OUT = Path(os.environ.get("HW6_RESULTS", ROOT / "results")).resolve()
CSV_HASH = "303db922b541e4440906f5a7e8be32fb55e8808f950ffddb8c272f1548212a65"
JARS = {
    "iceberg": ("org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/"
                "iceberg-spark-runtime-3.5_2.12-1.10.0.jar",
                "70f9471870b2d456167d703c829f098a446b86bb1379eee338c0efa03a341026"),
    "sqlite": ("org/xerial/sqlite-jdbc/3.46.1.0/sqlite-jdbc-3.46.1.0.jar",
               "6dc7464e3803648d3ff18a7359bab6adf079fcd8495b18991f6f5edcb8ac6e3b"),
}


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def save(name, value):
    OUT.mkdir(exist_ok=True)
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str)
                            + "\n", encoding="utf-8")


def export(name, rows):
    OUT.mkdir(exist_ok=True)
    with (OUT / name).open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def catalog():
    DATA.mkdir(parents=True, exist_ok=True)
    # JDBC оставляет соединение читателя открытым до завершения JVM.
    # WAL даёт PyIceberg возможность фиксировать изменения одновременно с чтением.
    with sqlite3.connect(DB) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
    conn.close()
    return SqlCatalog("lab", uri="sqlite:///" + DB.as_posix(),
                      warehouse=(DATA / "warehouse").as_uri())


def bronze(path):
    if digest(path) != CSV_HASH:
        raise ValueError("CSV не совпадает с исходным файлом ДЗ 3")
    cat = catalog()
    cat.create_namespace_if_not_exists("bronze")
    with path.open(encoding="utf-8-sig", newline="") as f:
        names = next(csv.reader(f))
    # В описаниях вакансий есть переводы строк и экранированные кавычки.
    source = pcsv.open_csv(
        path, read_options=pcsv.ReadOptions(block_size=32 * 1024**2),
        parse_options=pcsv.ParseOptions(newlines_in_values=True),
        convert_options=pcsv.ConvertOptions(
            column_types={n: pa.string() for n in names}, strings_can_be_null=True,
            null_values=[""], quoted_strings_can_be_null=False))
    table = cat.create_table("bronze.vacancies", source.schema,
                             properties={"write.format.default": "parquet"})
    total = 0
    for batch in source:
        table.append(pa.Table.from_batches([batch]))
        total += batch.num_rows
        print("Bronze", total, flush=True)
    files = list(table.scan().plan_files())
    assert total == sum(f.file.record_count for f in files) == 229388
    assert all(f.file.file_format.value == "PARQUET" for f in files)
    save("bronze.json", dict(rows=total, files=len(files), sha256=CSV_HASH,
                             columns=names, schema=str(table.schema()), format="PARQUET"))


def spark_session():
    from pyspark.sql import SparkSession
    catalog().engine.dispose()
    paths = []
    for name, (maven, sha) in JARS.items():
        path = ROOT / "jars" / (name + ".jar")
        path.parent.mkdir(exist_ok=True)
        if not path.exists():
            urllib.request.urlretrieve("https://repo.maven.apache.org/maven2/" + maven, path)
        if digest(path) != sha:
            raise ValueError(f"Контрольная сумма JAR не совпадает: {path}")
        paths.append(str(path))
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = SparkSession.builder.master("local[2]").appName("hw6-java")
    conf = {
        "spark.driver.memory": "1536m", "spark.ui.enabled": "false",
        "spark.driver.extraClassPath": os.pathsep.join(paths),
        "spark.sql.shuffle.partitions": "12", "spark.sql.session.timeZone": "UTC",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lab": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lab.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        "spark.sql.catalog.lab.uri": "jdbc:sqlite:" + DB.as_posix(),
        "spark.sql.catalog.lab.warehouse": (DATA / "warehouse").as_uri(),
        "spark.sql.catalog.lab.jdbc.schema-version": "V1",
        "spark.sql.catalog.lab.cache-enabled": "false",
        "spark.sql.catalog.lab.use-nullable-query-schema": "true",
        "spark.ui.showConsoleProgress": "false",
    }
    for k, v in conf.items():
        builder = builder.config(k, v)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


if __name__ == "__main__":
    bronze(Path(sys.argv[1]))