# FinalProject: Частина 2, batch data lake (landing -> bronze -> silver -> gold)

Загальний опис проєкту: [корінь FinalProject](../README.md). Альтернативна реалізація з порівнянням: [bonus/COMPARE.md](../bonus/COMPARE.md).

Усі команди виконуються з папки `part 2/` (`cd "part 2"`).

Дані: `athlete_bio` і `athlete_event_results` із FTP (`https://ftp.goit.study/neoversity/`). Скрипти обробляють їх у три шари:

| Шар | Файл | Що робить | Результат |
|---|---|---|---|
| landing | `landing_to_bronze.py` | Завантажує CSV з FTP у оригінальному форматі, потім читає його Spark і пише Parquet | `data/landing/*.csv`, `data/bronze/<name>` |
| bronze → silver | `bronze_to_silver.py` | Чистить усі текстові колонки через `clean_text` (UDF), видаляє дублікати | `data/silver/<name>` |
| silver → gold | `silver_to_gold.py` | Об'єднує обидві таблиці за `athlete_id`, рахує середні зріст і вагу, додає `timestamp` | `data/gold/avg_stats` |
| оркестрація | `project_solution.py` | Airflow DAG `oleksandr_popov_final_project_part2`: три `SparkSubmitOperator` у послідовності | — |

Логіка gold така сама, як у Частині 1. Код скопійовано, а не імпортовано, щоб частини були незалежними.

## Структура

| Файл | Призначення |
|---|---|
| `landing_to_bronze.py`, `bronze_to_silver.py`, `silver_to_gold.py` | Spark-джоби |
| `project_solution.py` | Airflow DAG |
| `Dockerfile` | Образ Airflow 2.10.5 з Java 17 і PySpark 4.0.1 |
| `docker-compose.yml` | Локальний Airflow у standalone-режимі |
| `tests/test_jobs.py` | Тести `clean_text` і gold-агрегації. Мережа не потрібна |
| `requirements.txt`, `pytest.ini` | Залежності й налаштування pytest для локального venv |

## Вимоги

- Python 3.13 з віртуальним середовищем:

  ```bash
  python3 -m venv .venv
  .venv/bin/pip install -r requirements.txt
  ```

- **Java 21** для локальних запусків Spark і pytest:

  ```bash
  export JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home
  ```

- Docker, для локального Airflow.

## Тести

```bash
JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home .venv/bin/python -m pytest -q
```

Очікуваний результат: `6 passed`.

## Локальний запуск джобів

Джоби запускаються по одному, у порядку landing → bronze → silver → gold. Кожен наступний читає результат попереднього.

```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/amazon-corretto-21.jdk/Contents/Home
export SPARK_HOME="$PWD/.venv/lib/python3.13/site-packages/pyspark"
export SPARK_LOCAL_IP=127.0.0.1
SUBMIT="$SPARK_HOME/bin/spark-submit --conf spark.driver.bindAddress=127.0.0.1 --conf spark.driver.host=127.0.0.1"

$SUBMIT landing_to_bronze.py
$SUBMIT bronze_to_silver.py
$SUBMIT silver_to_gold.py
```

Значення з останнього локального прогону:

| Крок | Результат |
|---|---|
| landing | `athlete_bio`: 155 861 рядків, 10 колонок. `athlete_event_results`: 316 834 рядків, 11 колонок |
| silver | `athlete_bio`: 155 861 рядків. `athlete_event_results`: 315 626 рядків (1 208 дублікатів видалено) |
| gold | 10 887 груп |

Файли CSV мають близько 55 МБ і 32 МБ, тому перший запуск займає хвилину через завантаження.

## Airflow

### Запуск

```bash
docker compose build
docker compose up -d
```

Веб-інтерфейс: `http://localhost:8080`. Логін і пароль генерує standalone-режим, їх видно в логах (`docker compose logs airflow`).

Перевірка імпорту DAG:

```bash
docker compose exec -T airflow airflow dags list-import-errors
```

Порожній результат означає, що помилок немає.

Запуск DAG з командного рядка. Дату треба змінювати для кожного прогону, інакше Airflow відмовиться створити той самий запуск повторно:

```bash
docker compose exec -T airflow airflow dags test oleksandr_popov_final_project_part2 2026-01-03
```

Очікуваний результат: усі три задачі `SUCCESS`, у кінці `state=success`.

### Спосіб підключення Spark

Курсовий Airflow має з'єднання `spark-default`. Локально його створює змінна оточення в `docker-compose.yml`:

```yaml
AIRFLOW_CONN_SPARK-DEFAULT: "spark://local?deploy-mode=client"
```

Дефіс у назві змінної обов'язковий. Airflow шукає з'єднання як `AIRFLOW_CONN_<conn_id у верхньому регістрі>`. Якщо написати `AIRFLOW_CONN_SPARK_DEFAULT`, з'єднання не знайдеться, і `SparkSubmitOperator` запускає `spark-submit --master yarn`, який падає з помилкою `HADOOP_CONF_DIR`.

### Чому `Dockerfile` використовує constraints

Пакет `apache-airflow-providers-apache-spark` без обмежень тягне `apache-airflow` 3.x, і команда `airflow` перестає працювати. Тому в `Dockerfile` підключено constraints-файл для 2.10.5. З нього прибрано рядки `pyspark` і `py4j`, бо constraints фіксують старіший PySpark, а тут потрібен 4.0.1.

## Дані та очищення

- **Кома як десятковий роздільник.** У 22 рядках `weight` записано як `124,131`. `silver_to_gold.py` замінює кому на крапку, а значення, які не парсяться як число, стають null і відсіюються. Для цього в Spark 4 використовується `try_cast`.
- **Пропуски.** Близько третини рядків мають порожні `height` і `weight`. Вони відсіюються в gold.
- **Пробіли видаляються.** `clean_text` прибирає все, крім латиниці, цифр і `,.'"`. Тому `Ice Hockey` стає `IceHockey`, `100m Freestyle` стає `100mFreestyle`. Це наслідок функції з завдання. Join і групування від цього не ламаються, бо очищення застосовується однаково до обох таблиць.
- **Null-значення.** `clean_text(None)` повертає `None`, а не рядок `'None'`, як було б з `str(None)`.
- **Викиди ваги.** У `weight` є помилки введення, наприклад `158160` або `25`. `silver_to_gold.py` відкидає вагу поза діапазоном `MIN_WEIGHT_KG`..`MAX_WEIGHT_KG` (30–200 кг). Таких рядків 941. Межі задані константами на початку файлу. Зріст викидів не має (усі значення в межах 127–226 см), тому фільтра для зросту немає.

## Скріншоти

Знімки з локального прогону (папка `screenshots/`):

| Файл | Що показує |
|---|---|
| `screenshots/01_pytest.png` | Результат тестів: 6 passed (текстовий знімок виводу pytest) |
| `screenshots/02_landing_to_bronze.png` | Лог задачі `landing_to_bronze` в Airflow: `df.show()` таблиці `athlete_bio` з часом запуску |
| `screenshots/03_bronze_to_silver.png` | Лог задачі `bronze_to_silver` в Airflow: `df.show()` таблиці після очищення, з часом запуску |
| `screenshots/04_silver_to_gold.png` | Лог задачі `silver_to_gold` в Airflow: `df.show()` gold-таблиці з колонкою `timestamp`, `gold: 10887 groups` |
| `screenshots/05_dag_graph.png` | Граф DAG `oleksandr_popov_final_project_part2`: три задачі `SparkSubmitOperator`, усі `success` |

![Тести](screenshots/01_pytest.png)
![Landing → bronze](screenshots/02_landing_to_bronze.png)
![Bronze → silver](screenshots/03_bronze_to_silver.png)
![Silver → gold](screenshots/04_silver_to_gold.png)
![Граф DAG](screenshots/05_dag_graph.png)
