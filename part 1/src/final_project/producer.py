"""Лише для локального запуску: публікує рядки athlete_event_results з MySQL у топік результатів.

Брокер курсу вже надає справжній потік, тому запускайте це лише з локальним Kafka.
Використання: python -m final_project.producer [--delay 0.5] [--limit 500]
"""
import argparse
import json
import time
from datetime import date, datetime
from decimal import Decimal

import mysql.connector
from kafka import KafkaProducer

from final_project import config


def _json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    raise TypeError(f"not serializable: {type(value)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--delay", type=float, default=0.5, help="секунди між повідомленнями")
    parser.add_argument("--limit", type=int, default=500, help="максимум рядків для публікації")
    args = parser.parse_args()

    conn = mysql.connector.connect(
        host=config.MYSQL_HOST,
        port=config.MYSQL_PORT,
        database=config.MYSQL_DB,
        user=config.MYSQL_USER,
        password=config.MYSQL_PASSWORD,
    )
    cursor = conn.cursor(dictionary=True)
    cursor.execute(f"SELECT * FROM {config.MYSQL_RESULTS_TABLE} LIMIT %s", (args.limit,))

    producer = KafkaProducer(
        bootstrap_servers=config.kafka_servers().split(","),
        value_serializer=lambda v: json.dumps(v, default=_json_default).encode("utf-8"),
        **config.kafka_security(),
    )

    # Етап 3 (підготовка даних для локального запуску): публікація рядків з MySQL у Kafka-топік.
    sent = 0
    for row in cursor:
        producer.send(config.TOPIC_RESULTS, value=row)
        sent += 1
        time.sleep(args.delay)
    producer.flush()
    producer.close()
    cursor.close()
    conn.close()
    print(f"Опубліковано {sent} рядків у {config.TOPIC_RESULTS}")


if __name__ == "__main__":
    main()
