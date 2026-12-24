"""Налаштування з'єднань і назви топіків.

Секрети читаються лише зі змінних оточення; у коді їх немає.
"""
import os

# Префікс для назв вихідного топіку й таблиці, унікальний для студента
PREFIX = os.getenv("TOPIC_PREFIX", "oleksandr_popov")

# MySQL курсу (хост із завдання). Пароль береться з оточення.
MYSQL_HOST = os.getenv("MYSQL_HOST", "217.61.57.46")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_DB = os.getenv("MYSQL_DB", "olympic_dataset")
MYSQL_USER = os.getenv("MYSQL_USER", "username")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "password")

MYSQL_BIO_TABLE = "athlete_bio"
MYSQL_RESULTS_TABLE = "athlete_event_results"
MYSQL_OUTPUT_TABLE = f"{PREFIX}_athlete_enriched_agg"

# Kafka-топіки. Вхідний — топік із результатами змагань від курсу.
TOPIC_RESULTS = os.getenv("KAFKA_RESULTS_TOPIC", "athlete_event_results")
TOPIC_OUTPUT = f"{PREFIX}_athlete_enriched_agg"


def kafka_servers() -> str:
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def kafka_security() -> dict:
    """Налаштування безпеки, спільні для kafka-python та Spark Kafka source/sink.

    Локально: нічого не задано, PLAINTEXT на localhost:9092.
    Брокер курсу: KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT, KAFKA_USERNAME, KAFKA_PASSWORD.
    """
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    config = {"security_protocol": protocol}
    if protocol.startswith("SASL"):
        config.update(
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        )
    return config


def mysql_jdbc_url() -> str:
    return f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
