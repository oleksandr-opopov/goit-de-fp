"""Потоковий завдання Частини 1: біо-дані з MySQL + результати з Kafka -> агреговані ознаки -> Kafka і MySQL.

Запуск через spark-submit (Java 17 або 21). Перевірена команда є в README.md.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from final_project import config
from final_project.transform import aggregate, enrich, filter_bio

RESULTS_SCHEMA = StructType(
    [
        StructField("athlete_id", LongType()),
        StructField("sport", StringType()),
        StructField("event", StringType()),
        StructField("medal", StringType()),
        StructField("country_noc", StringType()),
    ]
)


def read_bio(spark: SparkSession) -> DataFrame:
    """Статичні фізичні дані спортсменів з MySQL, відфільтровані одразу при зчитуванні."""
    # Етап 1: зчитуємо таблицю athlete_bio з MySQL через Spark JDBC.
    raw = (
        spark.read.format("jdbc")
        .option("url", config.mysql_jdbc_url())
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", config.MYSQL_BIO_TABLE)
        .option("user", config.MYSQL_USER)
        .option("password", config.MYSQL_PASSWORD)
        .load()
    )
    # MySQL повертає числа як рядки або decimal; приводимо числові колонки до double.
    typed = raw.withColumn("height", F.col("height").cast(DoubleType())).withColumn(
        "weight", F.col("weight").cast(DoubleType())
    )
    # Етап 2: відфільтровуємо порожні або нечислові зріст і вагу.
    return filter_bio(typed)


def _kafka_options() -> dict:
    """Опції джерела і стоку Spark Kafka; SASL-налаштування додаються, якщо брокер їх вимагає."""
    security = config.kafka_security()
    options = {"kafka.bootstrap.servers": config.kafka_servers()}
    if security["security_protocol"].startswith("SASL"):
        options.update(
            {
                "kafka.security.protocol": security["security_protocol"],
                "kafka.sasl.mechanism": security["sasl_mechanism"],
                "kafka.sasl.jaas.config": (
                    "org.apache.kafka.common.security.plain.PlainLoginModule required "
                    f'username="{security["sasl_plain_username"]}" '
                    f'password="{security["sasl_plain_password"]}";'
                ),
            }
        )
    return options


def read_results(spark: SparkSession) -> DataFrame:
    """Потокові результати змагань з Kafka, розібрані з JSON."""
    # Етап 3: читаємо athlete_event_results з Kafka і розбираємо JSON у колонки.
    return (
        spark.readStream.format("kafka")
        .options(**_kafka_options(), subscribe=config.TOPIC_RESULTS, startingOffsets="earliest")
        .load()
        .select(F.from_json(F.col("value").cast("string"), RESULTS_SCHEMA).alias("r"))
        .select("r.*")
        .filter(F.col("athlete_id").isNotNull())
    )


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Стік foreachBatch: розсилає кожен мікробатч у Kafka і MySQL."""
    if batch_df.isEmpty():
        return

    # Етап 6а): запис у вихідний Kafka-топік.
    kafka_df = batch_df.select(F.to_json(F.struct(*batch_df.columns)).alias("value"))
    kafka_df.write.format("kafka").options(**_kafka_options(), topic=config.TOPIC_OUTPUT).save()

    # Етап 6б): запис у базу даних MySQL.
    batch_df.write.format("jdbc").mode("append").options(
        url=config.mysql_jdbc_url(),
        driver="com.mysql.cj.jdbc.Driver",
        dbtable=config.MYSQL_OUTPUT_TABLE,
        user=config.MYSQL_USER,
        password=config.MYSQL_PASSWORD,
    ).save()
    print(f"батч {batch_id}: записано рядків: {batch_df.count()} (Kafka і MySQL)")


def main() -> None:
    spark = SparkSession.builder.appName("final-project-streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    bio_df = read_bio(spark)  # етапи 1–2
    results_df = read_results(spark)  # етап 3
    # Етап 4: join за athlete_id. Етап 5: середні зріст і вага з timestamp.
    aggregated = aggregate(enrich(results_df, bio_df))

    # Етап 6: потік у foreachBatch (6а — Kafka, 6б — база даних).

    query = (
        aggregated.writeStream.foreachBatch(write_batch)
        .outputMode("update")
        .option("checkpointLocation", "checkpoints/athlete_enriched_agg")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
