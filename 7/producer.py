from common import batch, log, now, send, writer

producer = writer()
for position, job in enumerate(batch()):
    row = {k: job[k] for k in ("vacancy_id", "name", "description")}
    row["sent_at"] = now()
    offset = send(producer, "vacancies", row)
    log(offset=offset, vacancy_id=row["vacancy_id"], sent_at=row["sent_at"])
    assert offset == position, "Нужны пустые топики"