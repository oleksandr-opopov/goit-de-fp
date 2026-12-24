"""Перевіряє clean_text і gold-агрегацію на невеликих даних. Мережа і FTP не потрібні."""
import pytest
from pyspark.sql import SparkSession

from bronze_to_silver import clean_text
from silver_to_gold import build_gold


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test-part2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_clean_text_keeps_allowed_characters():
    assert clean_text("Hello, world. It's 100%!") == "Hello,world.It's100"


def test_clean_text_keeps_none_as_none():
    assert clean_text(None) is None


def test_build_gold_reads_decimal_comma_and_drops_malformed(spark):
    bio = spark.createDataFrame(
        [(1, "M", "180", "80,5"), (2, "M", "180", "abc"), (3, "M", "180", "70")],
        "athlete_id int, sex string, height string, weight string",
    )
    results = spark.createDataFrame(
        [("1", "Swimming", "Gold", "USA"), ("2", "Swimming", "Gold", "USA"), ("3", "Swimming", "Gold", "UKR")],
        "athlete_id string, sport string, medal string, country_noc string",
    )
    rows = build_gold(bio, results).collect()
    weights = sorted(r.avg_weight for r in rows)
    assert weights == [70.0, 80.5]  # athlete 2 has a malformed weight and is dropped


def test_build_gold_drops_weight_outliers(spark):
    bio = spark.createDataFrame(
        [(1, "M", 180.0, 80.0), (2, "M", 180.0, 158160.0), (3, "M", 180.0, 25.0), (4, "M", 180.0, 200.0)],
        "athlete_id int, sex string, height double, weight double",
    )
    results = spark.createDataFrame(
        [("1", "Swimming", "Gold", "USA"), ("2", "Swimming", "Gold", "USA"),
         ("3", "Swimming", "Gold", "USA"), ("4", "Swimming", "Gold", "UKR")],  # different country: own group
        "athlete_id string, sport string, medal string, country_noc string",
    )
    rows = build_gold(bio, results).collect()
    weights = sorted(r.avg_weight for r in rows)
    assert weights == [80.0, 200.0]  # 158160 and 25 are outside 30..200 and are dropped


def test_build_gold_joins_and_aggregates(spark):
    bio = spark.createDataFrame(
        [(1, "M", 180.0, 80.0), (2, "M", 200.0, 100.0), (3, "F", None, 50.0)],
        "athlete_id string, sex string, height double, weight double",
    )
    results = spark.createDataFrame(
        [
            ("1", "Swimming", "Gold", "USA"),
            ("2", "Swimming", None, "USA"),
            ("3", "Swimming", "Bronze", "UKR"),
        ],
        "athlete_id string, sport string, medal string, country_noc string",
    )
    rows = build_gold(bio, results).collect()
    got = {(r.sport, r.medal, r.sex, r.country_noc): (r.avg_height, r.avg_weight, r.athletes) for r in rows}

    assert got[("Swimming", "Gold", "M", "USA")] == (180.0, 80.0, 1)
    assert got[("Swimming", "No medal", "M", "USA")] == (200.0, 100.0, 1)
    assert len(got) == 2  # athlete 3 has null height and is filtered out


def test_build_gold_adds_timestamp(spark):
    bio = spark.createDataFrame([(1, "M", 180.0, 80.0)], "athlete_id int, sex string, height double, weight double")
    results = spark.createDataFrame([("1", "Swimming", "Gold", "USA")],
                                    "athlete_id string, sport string, medal string, country_noc string")
    gold = build_gold(bio, results)
    assert "timestamp" in gold.columns
    assert gold.collect()[0].timestamp is not None
