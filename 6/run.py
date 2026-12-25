"""Полный цикл с нуля. Отдельные процессы закрывают JDBC между этапами."""
import subprocess
import sys
from pathlib import Path
from lake import DB, ROOT

if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("python run.py путь/к/it_vacancies_2024.csv")
    if DB.exists():
        raise SystemExit("Каталог уже существует. Укажите новую папку через HW6_LAKE.")
    source = Path(sys.argv[1]).resolve(strict=True)
    for args in [["lake.py", str(source)], ["silver.py"], ["gold.py"], ["verify.py", "--record"]]:
        subprocess.run([sys.executable, "-X", "utf8", "-u", *args], cwd=ROOT, check=True)