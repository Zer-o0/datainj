"""Записываем только подтверждённые Kafka-транзакции в каталог ДЗ 6."""
import sys
import pyarrow as pa
from common import ROOT, SINK, TABLE, log, messages, read, reader, schemas

sys.path.insert(0, str(ROOT.parent / "6"))
from lake import catalog

schema = pa.schema([(name, pa.int64() if name == "vacancy_id" else pa.string())
                    for name in schemas["answers"].schema["required"]])
limit = read("logs/selection.json")["selected"]
cat = catalog()
cat.load_table("silver.java_jobs")
cat.create_namespace_if_not_exists("stream")
table = cat.create_table_if_not_exists(TABLE, schema)
# Один писатель. Если процесс остановили между append и commit, пропускаем
# уже записанные ID при повторной доставке. Kafka и SQLite не имеют общей транзакции.
seen = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
log(event="ready", table=TABLE, existing=len(seen))
consumer = reader(SINK)
pending = {}
try:
    for msg, row in messages(consumer, "answers"):
        key = row["vacancy_id"]
        if key not in seen:
            pending[key] = row
        if len(pending) >= 5 or len(seen) + len(pending) >= limit:
            if pending:
                table.append(pa.Table.from_pylist(list(pending.values()), schema=schema))
                seen.update(pending)
            consumer.commit(message=msg, asynchronous=False)
            log(event="append", ids=list(pending), rows=len(seen),
                next_offset=msg.offset()+1, snapshot=table.current_snapshot().snapshot_id)
            pending.clear()
        if len(seen) >= limit:
            break
finally:
    consumer.close()