# FinalProject: Частина 1, потоковий конвеєр (Kafka + PySpark)

Усі команди з цього README виконуються з папки `part 1/` (її можна відкрити через `cd "part 1"`).

Зчитує фізичні дані спортсменів з MySQL і результати змагань з Kafka-топіку. Об'єднує їх, агрегує ознаки за видом спорту, медаллю, статтю та країною і записує кожен мікробатч у Kafka-топік та таблицю MySQL через `foreachBatch`.

## Структура

| Шлях | Що робить |
|---|---|
| `src/final_project/config.py` | Налаштування зі змінних оточення. Назви топіків і таблиць використовують `TOPIC_PREFIX`. |
| `src/final_project/transform.py` | Чиста логіка DataFrame: фільтрація біо-даних, з'єднання, агрегація. |
| `src/final_project/streaming_job.py` | Spark-завдання: читає MySQL і Kafka, далі записує кожен батч у Kafka і MySQL. |
| `src/final_project/producer.py` | Лише локально: публікує рядки `athlete_event_results` з MySQL у Kafka. |
| `tests/test_transform.py` | Тести фільтрації, з'єднання та агрегації на локальній SparkSession. Зовнішні сервіси не потрібні. |
| `docker-compose.yml` | Локальні Kafka 4.3.1 і MySQL 8.0 (заповнюється з `local/seed.sql`). |
| `local/seed.sql` | Синтетичні дані для локального запуску. Це не датасет курсу. |

## Вимоги

- Python 3.13 з віртуальним середовищем:

  ```bash
  python3 -m venv .venv
  .venv/bin/pip install -r requirements.txt
  ```

- **Java 21.** Spark 4.0.1 офіційно підтримує Java 17 і 21. За замовчуванням на цьому комп'ютері стоїть Java 25: тест із нею падав із помилкою py4j. Тому перед будь-якою командою Spark або pytest задайте `JAVA_HOME`:

  ```bash
  export JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home
  ```

- Docker — для локальних Kafka і MySQL.

## Конфігурація

Усі налаштування беруться зі змінних оточення. Секрети в коді не зберігаються.

| Змінна | За замовчуванням | Примітки |
|---|---|---|
| `TOPIC_PREFIX` | `oleksandr_popov` | Префікс для назв вихідного топіку й таблиці. |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Список брокерів через кому. |
| `KAFKA_RESULTS_TOPIC` | `athlete_event_results` | Вхідний топік із результатами змагань. |
| `KAFKA_SECURITY_PROTOCOL` | `PLAINTEXT` | Для брокера курсу задайте `SASL_PLAINTEXT`. |
| `KAFKA_USERNAME`, `KAFKA_PASSWORD` | немає | Обов'язкові, якщо протокол починається з `SASL`. |
| `MYSQL_HOST` | `217.61.57.46` | Хост курсу. Для локального стенду використовуйте `localhost`. |
| `MYSQL_PORT` | `3306` | |
| `MYSQL_DB` | `olympic_dataset` | |
| `MYSQL_USER`, `MYSQL_PASSWORD` | `username`, `password` | Заглушки. Справжні значення задайте в оточенні. |

## Локальний запуск

Використовуйте для розробки. Docker запускає Kafka і заміну MySQL із синтетичними даними.

1. Запустіть Kafka і MySQL та дочекайтеся, поки MySQL відповідатиме:

   ```bash
   docker compose up -d
   docker compose exec -T mysql mysqladmin ping -ulocaluser -plocalpass --silent
   ```

2. Задайте локальне оточення:

   ```bash
   export MYSQL_HOST=localhost MYSQL_PORT=3306 MYSQL_DB=olympic_dataset \
     MYSQL_USER=localuser MYSQL_PASSWORD=localpass \
     KAFKA_BOOTSTRAP_SERVERS=localhost:9092 PYTHONPATH=src
   ```

3. Опублікуйте тестові результати в Kafka:

   ```bash
   .venv/bin/python -m final_project.producer --delay 0.2
   ```

4. Запустіть потокове завдання. `spark-submit` при першому запуску завантажує з Maven конектор Kafka і драйвер MySQL, тому потрібен інтернет. Опції bind тримають драйвер Spark на localhost. Без них перший запуск падав із помилкою "Too large frame", коли драйвер прив'язувався до адреси в локальній мережі.

   ```bash
   export JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home
   export SPARK_HOME="$PWD/.venv/lib/python3.13/site-packages/pyspark"
   export PATH="$PWD/.venv/bin:$PATH" SPARK_LOCAL_IP=127.0.0.1

   "$SPARK_HOME/bin/spark-submit" \
     --conf spark.driver.bindAddress=127.0.0.1 \
     --conf spark.driver.host=127.0.0.1 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,com.mysql:mysql-connector-j:8.0.32 \
     src/final_project/streaming_job.py
   ```

   Завдання є потоковим запитом і працює, доки ви його не зупините (Ctrl+C). Кожен батч виводить рядок на кшталт `батч 0: записано рядків: 4 (Kafka і MySQL)`.

5. Перевірте результат:

   ```bash
   docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:9092 \
     --topic oleksandr_popov_athlete_enriched_agg --from-beginning --timeout-ms 15000

   docker compose exec -T mysql mysql -ulocaluser -plocalpass olympic_dataset \
     -e "SELECT * FROM oleksandr_popov_athlete_enriched_agg;"
   ```

   Для синтетичних даних очікується 4 групи. Спортсмени 4 і 5 відфільтровані, а результат 7 не має рядка в біо-даних, тож його відсіває з'єднання.

6. Зупиніть стек, коли закінчите:

   ```bash
   docker compose down
   ```

### Повторний запуск

Завдання зберігає checkpoint у `checkpoints/athlete_enriched_agg`. Перезапуск продовжує з checkpoint і не обробляє старі повідомлення знову. Щоб обробити весь вхід заново, зупиніть завдання і видаліть checkpoint:

```bash
rm -rf checkpoints
```

### Docker credential helper

Якщо `docker compose` видає помилку `docker-credential-desktop: executable file not found`, конфігурація Docker вказує на помічник облікових даних, який не встановлено. Образи, які тут використовуються, публічні. Можна запустити Compose з копією конфігурації без `credsStore`:

```bash
mkdir -p /tmp/docker-nocreds
python3 -c "import json,os; c=json.load(open(os.path.expanduser('~/.docker/config.json'))); c.pop('credsStore',None); json.dump(c,open('/tmp/docker-nocreds/config.json','w'))"
ln -sfn ~/.docker/cli-plugins /tmp/docker-nocreds/cli-plugins
DOCKER_CONFIG=/tmp/docker-nocreds docker compose up -d
```

Якщо з'являється `context "..." not found`, також задайте `"currentContext": "default"` у скопійованій конфігурації. Змінюється лише копія. Ваш `~/.docker/config.json` не змінюється.

## Тести

Зовнішні сервіси не потрібні:

```bash
JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home .venv/bin/python -m pytest -q
```

## Запуск на брокері курсу

Перед запуском задайте значення курсу. Producer призначений лише для локального запуску, бо справжній потік надає брокер курсу. Не запускайте його проти брокера курсу.

```bash
export KAFKA_BOOTSTRAP_SERVERS=<брокер курсу> KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT \
  KAFKA_USERNAME=<користувач> KAFKA_PASSWORD=<пароль> \
  MYSQL_HOST=<хост курсу> MYSQL_USER=<користувач> MYSQL_PASSWORD=<пароль>
```

Далі запустіть ту саму команду `spark-submit`, що і в кроці 4. Перед першим запуском перевірте справжні назви колонок через `printSchema()`. Завдання очікує таблицю `athlete_bio` з колонками `athlete_id`, `sex`, `height`, `weight` і таблицю `athlete_event_results` з колонками `athlete_id`, `sport`, `event`, `medal`, `country_noc`.

## Скріншоти

Знімки виводу з локального прогону (папка `screenshots/`):

| Файл | Що показує |
|---|---|
| `screenshots/01_pytest.png` | Результат тестів: 2 passed |
| `screenshots/02_producer_input_topic.png` | Producer опублікував 7 рядків у вхідний топік `athlete_event_results` |
| `screenshots/03_spark_batch.png` | Spark-завдання: батч 0 записав 4 рядки в Kafka і MySQL |
| `screenshots/04_kafka_output.png` | Вихідний топік `oleksandr_popov_athlete_enriched_agg` |
| `screenshots/05_mysql_output.png` | Вихідна таблиця `oleksandr_popov_athlete_enriched_agg` |

![Тести](screenshots/01_pytest.png)
![Вхідний топік](screenshots/02_producer_input_topic.png)
![Батч Spark](screenshots/03_spark_batch.png)
![Вихід Kafka](screenshots/04_kafka_output.png)
![Вихід MySQL](screenshots/05_mysql_output.png)
