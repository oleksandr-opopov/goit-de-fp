"""Крок 1: завантажити CSV з FTP у landing-зону і перетворити його на Parquet у bronze.

Запуск: spark-submit landing_to_bronze.py
"""
from pathlib import Path

import requests
from pyspark.sql import SparkSession

FTP_URL = "https://ftp.goit.study/neoversity/"
TABLES = ["athlete_bio", "athlete_event_results"]

BASE_DIR = Path(__file__).resolve().parent
LANDING_DIR = BASE_DIR / "data" / "landing"
BRONZE_DIR = BASE_DIR / "data" / "bronze"


def download_data(name: str, target_path: Path) -> None:
    """Завантажити <name>.csv з FTP і зберегти у target_path."""
    url = FTP_URL + name + ".csv"
    print(f"Downloading from {url}")
    response = requests.get(url, timeout=300)
    if response.status_code != 200:
        raise RuntimeError(f"Failed to download {url}. Status code: {response.status_code}")
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_bytes(response.content)
    print(f"File downloaded successfully and saved as {target_path}")


def main() -> None:
    spark = SparkSession.builder.appName("landing-to-bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for name in TABLES:
        # Етап 1: завантаження CSV з FTP у оригінальному форматі.
        csv_path = LANDING_DIR / f"{name}.csv"
        download_data(name, csv_path)

        # Етап 1: читаємо CSV Spark і записуємо Parquet у bronze/{table}.
        df = spark.read.csv(str(csv_path), header=True, inferSchema=True)
        df.show()  # фінальний DataFrame на екран (для логів Airflow)
        print(f"{name}: {df.count()} rows, {len(df.columns)} columns")
        df.write.mode("overwrite").parquet(str(BRONZE_DIR / name))

    spark.stop()


if __name__ == "__main__":
    main()
