FROM apache/airflow:3.4.1-python3.12

# dbt і DuckDB ставляться у окремий venv, щоб їхні залежності не конфліктували з Airflow.
USER root
RUN mkdir -p /opt/dbt-venv && chown airflow: /opt/dbt-venv

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt
