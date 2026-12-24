"""Чиста логіка DataFrame: фільтрація біо-даних, з'єднання з результатами та агрегація.

Винесено окремо від завдання, щоб тести могли запускати її на невеликих DataFrame у пам'яті.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def filter_bio(bio_df: DataFrame) -> DataFrame:
    """Залишити спортсменів з додатними зростом і вагою та лише потрібні колонки."""
    return (
        bio_df.filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
        .filter((F.col("height") > 0) & (F.col("weight") > 0))
        .select("athlete_id", "sex", "height", "weight")
    )


def enrich(results_df: DataFrame, bio_df: DataFrame) -> DataFrame:
    """Внутрішнє з'єднання результатів з біо-даними за athlete_id."""
    return results_df.join(bio_df, "athlete_id", "inner")


def aggregate(enriched_df: DataFrame) -> DataFrame:
    """Середні зріст і вага за видом спорту, медаллю, статтю та країною."""
    return (
        enriched_df.withColumn("medal", F.coalesce(F.col("medal"), F.lit("No medal")))
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("height").alias("avg_height"),
            F.avg("weight").alias("avg_weight"),
            F.count("*").alias("athletes"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )
