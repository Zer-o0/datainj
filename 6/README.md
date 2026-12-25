# ДЗ 6. Пакетная обработка больших данных

Даниил Тиуков · Программист-разработчик на Java

[Отчёт](report.pdf) · [Архив с каталогом SQLite, Silver и обеими версиями Gold](silver-gold.zip) · [Три топ-10](results/top10.csv) · [Сравнение версий](results/versions.csv)

Из 229 388 вакансий в Silver попали 6 100. В Gold получено 119 962 разных стека. Частоты совпали с [ДЗ 3](https://github.com/Zer-o0/datainj/tree/5454c046aabac5e906cffc79e38d1c691d4d7cba). После пересчёта сумм до вычета налога и валютных предложений, а также проверки диапазона, в расчёт вошли 1 320 зарплат вместо 859. В трёх топ-10 изменились 24 медианы.

| Стек | Разных стеков | Медиан при пороге 30 | При пороге 10 | Добавилось |
|---|---:|---:|---:|---:|
| Один навык | 1 069 | 42 | 87 | 45 |
| Пара | 15 755 | 199 | 538 | 339 |
| Тройка | 103 138 | 506 | 1 329 | 823 |
| Всего | 119 962 | 747 | 1 954 | 1 207 |

**Усложнение.** Spark SQL работает напрямую с таблицами Iceberg через JDBC и тот же SQLite-каталог, что и PyIceberg. [Запросы](results/queries.sql) читают метку `hw3`, текущую версию и метаданные. [Вывод](results/spark_sql.json) включает историю, число новых медиан и разбор расхождения по Hibernate ORM.

## Запуск

Проверено в Windows 11 с Python 3.12 и JDK 17. Выполнять команды в PowerShell из папки `6`. В Windows лучше использовать путь без кириллицы, например `C:\labs\datainj\6`. При проверке в папке с кириллицей Spark не нашёл JAR Iceberg. Переменная `JAVA_HOME` должна указывать на JDK. При первом запуске Spark программа загружает две библиотеки из Maven Central и сверяет SHA-256. Курсы валют и результаты ДЗ 3 уже есть в `reference/`.

```powershell
python -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
```

### Проверить готовые таблицы без исходного CSV

```powershell
& $py archive.py restore
$env:HW6_LAKE = "restored"
& $py -X utf8 verify.py
Remove-Item Env:HW6_LAKE
```

Скрипт распакует архив в новую папку `restored`, заменит абсолютные пути в каталоге, JSON и манифестах Avro. Идентификаторы снапшотов сохранятся. Для повторной проверки достаточно снова указать `HW6_LAKE` и вызвать `verify.py`. При успехе последняя строка программы — `OK`.

### Выполнить заново

Скачать [it_vacancies_2024.csv](https://drive.google.com/file/d/1rLEu3N2isIBhAkK1EcSJ2482ouOPAots/view) в папку `data`. В архив по заданию включены Silver и Gold. Bronze строится из CSV. Контрольная сумма есть в [результате загрузки](results/bronze.json).

```powershell
$env:HW6_LAKE = "repro"
$env:HW6_RESULTS = "repro-results"
& $py -X utf8 run.py .\data\it_vacancies_2024.csv
```

Для каждого нового запуска нужна свободная папка каталога. У новых снапшотов будут другие номера и время. Для упаковки своего результата вызвать `& $py archive.py pack` с той же переменной `HW6_LAKE`. Команда обновит `silver-gold.zip`.

## Этапы работы

1. [lake.py](lake.py) загружает строки в Bronze и настраивает общий каталог.
2. [silver.py](silver.py) отбирает сегмент, приводит типы, нормализует навыки и зарплаты. [Проверки](results/quality.json), [валюты и аномалии](results/audit.csv), [партиции](results/silver.json), [итоги по месяцам](results/months.csv).
3. [gold.py](gold.py) считает медианы в PySpark, [сверяет с ДЗ 3](results/comparison.json), ставит метку и перезаписывает витрину.
4. [verify.py](verify.py) читает [историю](results/history.csv) и [метки](results/refs.csv), сопоставляет все ключи и показывает [примеры новых медиан](results/new_medians.csv).

## Контрольные данные

[baseline.py](baseline.py) берёт частоты из `results/mapreduce.json` ДЗ 3, воспроизводит расчёт зарплат из `lab.py` через DuckDB и проверяет медианы по 3 151 строке `salary_effects.csv`. Для пересборки контрольного файла из папки ДЗ 6 можно выполнить `& $py -X utf8 baseline.py .. .\data\it_vacancies_2024.csv`. Обычный запуск использует готовый `reference/hw3.csv.gz`.

Котировки взяты из [XML Банка России](https://www.cbr.ru/development/SXML/) с 01.12.2023 по 15.09.2024 для [USD](https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=15/09/2024&VAL_NM_RQ=R01235), [EUR](https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=15/09/2024&VAL_NM_RQ=R01239), [KZT](https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=15/09/2024&VAL_NM_RQ=R01335) и [BYN](https://www.cbr.ru/scripts/XML_dynamic.asp?date_req1=01/12/2023&date_req2=15/09/2024&VAL_NM_RQ=R01090B). Для вакансии из Минска с кодом BYR принят курс BYN. Для всех сумм gross использовано учебное допущение о вычете 13 %.
