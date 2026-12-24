"""Крок 3: об'єднати silver-таблиці та порахувати середні показники для gold.

Логіка агрегації така сама, як у Частині 1. Запуск: spark-submit silver_to_gold.py
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType

BASE_DIR = Path(__file__).resolve().parent
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"

# Межі ваги в кілограмах. Значення поза ними є помилками введення даних, наприклад 25 кг або 158160 кг.
# У джерелі таких рядків 941.
MIN_WEIGHT_KG = 30
MAX_WEIGHT_KG = 200


def to_double(col):
    """Кома як десятковий роздільник (22 значення у weight, наприклад '124,131') -> крапка; некоректне -> null."""
    return F.regexp_replace(col, ",", ".").try_cast(DoubleType())


def build_gold(bio_df: DataFrame, results_df: DataFrame) -> DataFrame:
    """Етапи 4 і 5: join bio з результатами за athlete_id і середні зріст та вага за sport, medal, sex, country_noc."""
    # Етап 2 (очищення вимірів): зріст і вага як числа, некоректні значення відсіюються.
    bio = (
        bio_df.select(
            F.col("athlete_id").cast(LongType()),
            F.col("sex"),
            to_double(F.col("height")).alias("height"),
            to_double(F.col("weight")).alias("weight"),
        )
        .filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
        .filter((F.col("height") > 0) & (F.col("weight") > 0))
        .filter(F.col("weight").between(MIN_WEIGHT_KG, MAX_WEIGHT_KG))
    )
    results = results_df.select(
        F.col("athlete_id").cast(LongType()),
        F.col("sport"),
        F.col("medal"),
        F.col("country_noc"),
    )
    # Етап 4: join за athlete_id.
    # Етап 5: середні зріст і вага за sport, medal, sex, country_noc і timestamp часу виконання.
    return (
        results.join(bio, "athlete_id", "inner")
        .withColumn("medal", F.coalesce(F.col("medal"), F.lit("No medal")))
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("height").alias("avg_height"),
            F.avg("weight").alias("avg_weight"),
            F.count("*").alias("athletes"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )


def main() -> None:
    spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Етап 3: читаємо дві silver-таблиці.
    bio = spark.read.parquet(str(SILVER_DIR / "athlete_bio"))
    results = spark.read.parquet(str(SILVER_DIR / "athlete_event_results"))

    gold = build_gold(bio, results)
    gold.show(truncate=False)  # фінальний DataFrame на екран (для логів Airflow); без скорочення, щоб було видно timestamp
    print(f"gold: {gold.count()} groups")

    # Етап 6: запис у gold/avg_stats.
    gold.write.mode("overwrite").parquet(str(GOLD_DIR / "avg_stats"))

    spark.stop()


if __name__ == "__main__":
    main()
