"""Перенос Silver и Gold вместе с каталогом, историей и меткой hw3."""
import argparse
import json
import sqlite3
import tempfile
import zipfile
from pathlib import Path

import fastavro
from lake import DATA, DB, ROOT

ARCHIVE = ROOT / "silver-gold.zip"


def pack():
    # SQLite backup также копирует зафиксированные изменения из WAL.
    with tempfile.TemporaryDirectory() as temp:
        dest = Path(temp) / "catalog.db"
        src, dst = sqlite3.connect(DB), sqlite3.connect(dest)
        src.backup(dst)
        src.close()
        with dst:
            dst.execute("DELETE FROM iceberg_tables WHERE table_namespace='bronze'")
            dst.execute("DELETE FROM iceberg_namespace_properties WHERE namespace='bronze'")
        dst.execute("VACUUM")
        dst.close()
        with zipfile.ZipFile(ARCHIVE, "w", zipfile.ZIP_DEFLATED) as z:
            z.write(dest, "catalog.db")
            z.writestr("root.txt", DATA.as_uri())
            for ns in ("silver", "gold"):
                for f in sorted((DATA / "warehouse" / ns).rglob("*")):
                    if f.is_file() and f.suffix in (".avro", ".json", ".parquet"):
                        z.write(f, f.relative_to(DATA).as_posix())
    print(ARCHIVE, ARCHIVE.stat().st_size)


def relocate(directory, old):
    new = directory.as_uri()
    if old == new:
        return
    with sqlite3.connect(directory / "catalog.db") as db:
        db.execute("""UPDATE iceberg_tables SET
            metadata_location=replace(metadata_location,?,?),
            previous_metadata_location=replace(previous_metadata_location,?,?)""",
            (old, new, old, new))
    db.close()
    for path in directory.rglob("*.metadata.json"):
        path.write_text(path.read_text(encoding="utf-8").replace(old, new), encoding="utf-8")
    # Сначала манифесты с путями Parquet, потом их списки с актуальной длиной файлов.
    for path in sorted(directory.rglob("*.avro"), key=lambda p: p.name.startswith("snap-")):
        with path.open("rb") as f:
            reader = fastavro.reader(f)
            schema = json.loads(reader.metadata["avro.schema"])
            extra = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
            rows = list(reader)
        for row in rows:
            if "manifest_path" in row:
                uri = row["manifest_path"].replace(old, new)
                row["manifest_path"] = uri
                row["manifest_length"] = (path.parent / uri.split("/")[-1]).stat().st_size
            else:
                file = row["data_file"]
                file["file_path"] = file["file_path"].replace(old, new)
        with path.open("wb") as f:
            fastavro.writer(f, schema, rows, codec=reader.codec, metadata=extra)
    (directory / "root.txt").write_text(new, encoding="utf-8")


def restore(directory):
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    with zipfile.ZipFile(ARCHIVE) as z:
        z.extractall(directory)
    relocate(directory, (directory / "root.txt").read_text(encoding="utf-8"))
    print(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["pack", "restore"])
    parser.add_argument("target", nargs="?", type=Path, default=ROOT / "restored")
    args = parser.parse_args()
    if args.action == "pack":
        pack()
    else:
        restore(args.target)