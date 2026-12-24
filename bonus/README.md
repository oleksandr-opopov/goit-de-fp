# Бонус: batch-пайплайн на DuckDB, dbt і Airflow 3

Альтернативна реалізація Частини 2 з сучаснішим стеком. Дані ті самі (`athlete_bio`, `athlete_event_results`), результат gold збігається з Частиною 2.

| Шар | Де | Що відбувається |
|---|---|---|
| landing | `data/landing/` | CSV з FTP (`ingest/ingest.py`) |
| bronze | DuckDB, схема `bronze` | Сирі значення (усі колонки VARCHAR). Кожне завантаження додається з `_loaded_at` і `_source_file` |
| silver | DuckDB, схема `silver` (dbt) | Типізація, очищення, дедублікація. Рядки не видаляються, а позначаються |
| gold | DuckDB, схема `gold` (dbt) | Середні зріст і вага за sport, medal, sex, country_noc. Експорт у `data/export/athlete_avg_stats.parquet` |

Оркестрація: Airflow 3, DAG `athlete_lake` з двох задач: `ingest_to_bronze` → `dbt_build_silver_gold`.

## Чим відрізняється від Частини 2

| Питання | Частина 2 (Spark) | Бонус (DuckDB + dbt) |
|---|---|---|
| Engine | Spark у JVM, `spark-submit` з Airflow | DuckDB, один процес, без JVM |
| Логіка | PySpark-код | SQL-моделі dbt, читаються без запуску коду |
| Якість даних | Unit-тести на синтетичних даних | Тести dbt на реальних таблицях (`not_null`, `unique`, `relationships`, `accepted_values`, singular test) |
| Очищення тексту | `clean_text` видаляє пробіли й символи (`Ice Hockey` → `IceHockey`) | Текст лишається як є, тільки `trim`. Bronze зберігає сирі значення |
| Історія | Перезапис папок (`overwrite`) | Bronze додається append-only, silver бере останнє завантаження |
| Невалідні рядки | Відкидаються у фільтрі gold | Позначаються у silver (`is_valid_measurements`), gold бере валідні |
| Залежності Airflow | Java 17, Spark, обхідні рішення для `spark-default` | Один образ Airflow 3 і окремий venv для dbt |

## Структура

```
bonus/
  ingest/ingest.py                   # landing -> bronze
  dbt/
    dbt_project.yml, profiles.yml
    macros/generate_schema_name.sql  # схеми silver і gold без префікса
    models/sources.yml
    models/silver/athlete_bio.sql, athlete_event_results.sql, schema.yml
    models/gold/athlete_avg_stats.sql, schema.yml
    tests/assert_gold_avg_weight_in_range.sql
  dags/athlete_lake_dag.py           # Airflow 3 DAG
  tests/test_ingest.py               # unit-тести ingest
  Dockerfile, docker-compose.yml
  compare.py                         # перевірка результатів проти Частини 2
  benchmark.py                       # вимірювання швидкодії обох пайплайнів
  results/                           # benchmark.json, comparison.json
  COMPARE.md                            # порівняння Частини 2 і бонусу
  requirements.txt, pytest.ini
```

## Вимоги

- Python 3.12 або 3.13 для локального запуску
- Docker Desktop для Airflow

Залежності: `dbt-duckdb==1.12.0`, `duckdb==2.0.1`, `requests==2.32.3`, `pytest==9.2.0`.

## Локальний запуск

Усі команди з папки `bonus/`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt

.venv/bin/python -m pytest -q
.venv/bin/python ingest/ingest.py
cd dbt && ../.venv/bin/dbt build --profiles-dir . --target dev
```

Результат лежить у `data/warehouse.duckdb`. Переглянути його можна так:

```bash
.venv/bin/python -c "import duckdb; c=duckdb.connect('data/warehouse.duckdb', read_only=True); print(c.sql('select * from gold.athlete_avg_stats limit 5'))"
```

Щоб пропустити завантаження з FTP (CSV уже є в `data/landing/`): `python ingest/ingest.py --skip-download`.

## Запуск через Airflow

```bash
export DOCKER_CONFIG=/шлях/до/docker-config   # лише якщо ~/.docker/config.json посилається на відсутній credsStore
docker compose build
docker compose up -d
```

Веб-інтерфейс: <http://localhost:8080>. Пароль адміністратора створюється в контейнері: `docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated`.

Перевірка без веб-інтерфейсу:

```bash
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags test athlete_lake 2026-01-06
```

Після перевірки: `docker compose down`.

## Тести і перевірка

- `pytest`: 2 тести. Сирі значення зберігаються, завантаження дописуються з різними `_loaded_at`, помилка FTP (HTTP 404) піднімається.
- `dbt build`: 13 перевірок. 12 проходять. 1 попередження: 7 результатів мають `athlete_id`, якого немає в біографіях. Join у gold їх відсіює, як і в Частині 2.

Порівняння з Частиною 2 на реальних даних:

| Показник | Частина 2 | Бонус |
|---|---|---|
| silver `athlete_bio` | 155 861 | 155 861 |
| silver `athlete_event_results` | 315 626 | 315 626 |
| gold, груп | 10 887 | 10 887 |
| gold, спортсменів | 226 908 | 226 908 |

Групи збігаються з точністю до пунктуації в назвах видів спорту: `clean_text` у Частині 2 видаляв дефіси й апострофи, тут вони лишаються.

## Порівняння з Частиною 2

Повне порівняння (результати, швидкодія, недоліки Частини 2 і їхні виправлення) — у [COMPARE.md](COMPARE.md).

```bash
.venv/bin/python benchmark.py --runs 3   # швидкодія обох пайплайнів, ~2–3 хв
.venv/bin/python compare.py              # 11 перевірок результатів, код виходу 1 при помилці
```

Загальний опис проєкту — у [корені FinalProject](../README.md).

## Рішення щодо даних

- **Вага з пробілом всередині** (`124, 131`). Пробіли прибираються, кома стає крапкою, отже `124, 131` → 124.131. Так само, як у Частині 2. Без цього кроку 22 значення з комою та пробілом відкидалися б.
- **Межі ваги 30–200 кг** лишаються як у Частині 2. `has_valid_weight` і `is_valid_measurements` у silver показують, які рядки відкинуто і чому.
- **Дедублікація** за повним збігом рядків, як у Частині 2: 316 834 → 315 626.
- **Gold** читає лише валідні рядки bio. Нічого не відкидається мовчки: кількість відсіяного видно в silver.

## Обмеження

- Bronze росте з кожним завантаженням. Для продакшену це нормально, але варто додати очищення старих batch або перейти на формат таблиць з версіями (Iceberg, Delta, DuckLake).
- Silver і gold перебудовуються повністю (`materialized: table`). Для двох таблиць з сотнями тисяч рядків це швидко, але інкрементальні моделі dbt були б доцільні для більших обсягів.
- Частина 1 (streaming з Kafka) лишається на Spark: DuckDB не підтримує streaming.
- Образ Airflow зібрано з `apache/airflow:3.4.1-python3.12`. У dbt 1.12 є попередження про dbt v2; проєкт працює на dbt Core 1.12.
