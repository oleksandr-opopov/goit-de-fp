"""Крок 2: очистити текстові колонки bronze, видалити дублікати і записати silver.

Запуск: spark-submit bronze_to_silver.py
"""
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]

BASE_DIR = Path(__file__).resolve().parent
BRONZE_DIR = BASE_DIR / "data" / "bronze"
SILVER_DIR = BASE_DIR / "data" / "silver"


def clean_text(text):
    """Прибрати все, крім латиниці, цифр і ,.\"'. Null лишається null, а не стає рядком 'None'."""
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())


def clean_text_columns(df: DataFrame) -> DataFrame:
    """Застосувати clean_text до всіх колонок типу string."""
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            df = df.withColumn(field.name, clean_text_udf(df[field.name]))
    return df


def main() -> None:
    spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for name in TABLES:
        # Етап 2 (крок bronze → silver): читаємо bronze.
        bronze = spark.read.parquet(str(BRONZE_DIR / name))
        # Етап 2: чистка всіх текстових колонок і дедублікація рядків.
        silver = clean_text_columns(bronze).dropDuplicates()
        silver.show()  # фінальний DataFrame на екран (для логів Airflow)
        print(f"{name}: bronze {bronze.count()} rows -> silver {silver.count()} rows")
        # Етап 2: запис у silver/{table}.
        silver.write.mode("overwrite").parquet(str(SILVER_DIR / name))

    spark.stop()


if __name__ == "__main__":
    main()
