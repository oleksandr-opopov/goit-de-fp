"""Перевіряє фільтрацію, з'єднання та агрегацію на невеликій локальній SparkSession. Зовнішні сервіси не потрібні."""
import pytest
from pyspark.sql import SparkSession

from final_project.transform import aggregate, enrich, filter_bio


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-transform")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_filter_bio_drops_null_and_non_positive(spark):
    bio = spark.createDataFrame(
        [
            (1, "M", 180.0, 75.0, "x"),
            (2, "F", None, 60.0, "x"),   # порожній зріст
            (3, "F", 170.0, 0.0, "x"),   # нульова вага
            (4, "M", -1.0, 80.0, "x"),   # від'ємний зріст
        ],
        "athlete_id long, sex string, height double, weight double, extra string",
    )
    kept = filter_bio(bio).collect()
    assert [r.athlete_id for r in kept] == [1]
    assert set(kept[0].asDict()) == {"athlete_id", "sex", "height", "weight"}


def test_enrich_and_aggregate(spark):
    bio = spark.createDataFrame(
        [(1, "M", 180.0, 80.0), (2, "M", 200.0, 100.0), (3, "F", 160.0, 50.0)],
        "athlete_id long, sex string, height double, weight double",
    )
    results = spark.createDataFrame(
        [
            (1, "Swimming", "Gold", "USA"),
            (2, "Swimming", None, "USA"),
            (3, "Swimming", "Bronze", "UKR"),
            (99, "Swimming", "Gold", "USA"),  # немає рядка в біо-даних: відсіюється при inner join
        ],
        "athlete_id long, sport string, medal string, country_noc string",
    )
    rows = aggregate(enrich(results, bio)).drop("timestamp").collect()
    got = {(r.sport, r.medal, r.sex, r.country_noc): (r.avg_height, r.avg_weight, r.athletes) for r in rows}

    assert got[("Swimming", "Gold", "M", "USA")] == (180.0, 80.0, 1)
    assert got[("Swimming", "No medal", "M", "USA")] == (200.0, 100.0, 1)
    assert got[("Swimming", "Bronze", "F", "UKR")] == (160.0, 50.0, 1)
    assert len(got) == 3
