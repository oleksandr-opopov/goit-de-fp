"""Крок 1: landing -> bronze.

Завантажує CSV з FTP у data/landing і додає їх у bronze-таблиці DuckDB.
Bronze зберігає сирі значення (усі колонки як VARCHAR), таблиці ніколи не перезаписуються:
кожне завантаження додає нові рядки з міткою _loaded_at і _source_file.
Silver бере лише останнє завантаження.

Запуск: python ingest/ingest.py [--skip-download]
"""
import argparse
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import requests

BASE_DIR = Path(__file__).resolve().parent.parent
FTP_URL = "https://ftp.goit.study/neoversity/"
TABLES = ["athlete_bio", "athlete_event_results"]
LANDING_DIR = BASE_DIR / "data" / "landing"
EXPORT_DIR = Path(os.getenv("EXPORT_DIR", BASE_DIR / "data" / "export"))
WAREHOUSE_PATH = Path(os.getenv("WAREHOUSE_PATH", BASE_DIR / "data" / "warehouse.duckdb"))


def download(name: str, target: Path) -> None:
    """Завантажує {name}.csv з FTP. Кидає RuntimeError, якщо відповідь не 200."""
    response = requests.get(f"{FTP_URL}{name}.csv", timeout=300)
    if response.status_code != 200:
        raise RuntimeError(f"Не вдалося завантажити {name}.csv: HTTP {response.status_code}")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(response.content)


def load_bronze(con: duckdb.DuckDBPyConnection, name: str, csv_path: Path, loaded_at: datetime) -> int:
    """Додає сирі рядки CSV у bronze.{name} з метаданими завантаження. Повертає кількість доданих рядків."""
    con.execute("create schema if not exists bronze")
    con.execute(
        f"""
        create table if not exists bronze.{name} as
        select *, cast(null as timestamp) as _loaded_at, cast(null as varchar) as _source_file
        from read_csv(?, all_varchar = true, header = true)
        where false
        """,
        [str(csv_path)],
    )
    inserted = con.execute(
        f"""
        insert into bronze.{name} by name
        select *, ? as _loaded_at, ? as _source_file
        from read_csv(?, all_varchar = true, header = true)
        returning 1
        """,
        [loaded_at, csv_path.name, str(csv_path)],
    ).fetchall()
    return len(inserted)


def main() -> None:
    parser = argparse.ArgumentParser(description="Завантажити CSV у bronze-шар DuckDB.")
    parser.add_argument("--skip-download", action="store_true", help="використати вже завантажені CSV з data/landing")
    args = parser.parse_args()

    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    WAREHOUSE_PATH.parent.mkdir(parents=True, exist_ok=True)

    loaded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    con = duckdb.connect(str(WAREHOUSE_PATH))
    try:
        for name in TABLES:
            csv_path = LANDING_DIR / f"{name}.csv"
            if not args.skip_download:
                download(name, csv_path)
            rows = load_bronze(con, name, csv_path, loaded_at)
            print(f"bronze.{name}: додано {rows} рядків, завантаження {loaded_at.isoformat()}")
    finally:
        con.close()


if __name__ == "__main__":
    main()
