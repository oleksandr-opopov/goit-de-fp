FROM apache/airflow:2.10.5-python3.11

USER root
# pyspark 4.0.1 needs Java 17 or 21. Debian bookworm ships OpenJDK 17.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* \
    && ln -sfn "$(ls -d /usr/lib/jvm/java-17-openjdk-*)" /usr/lib/jvm/java-17
ENV JAVA_HOME=/usr/lib/jvm/java-17

USER airflow
# Airflow constraints keep apache-airflow at 2.10.5. Without them pip upgrades it to 3.x and the airflow CLI breaks.
# The constraints pin pyspark and py4j to older versions, so those two lines are removed and pyspark 4.0.1 is set explicitly.
RUN curl -fsSL https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt \
        | grep -vE '^(pyspark|py4j)==' > /tmp/constraints.txt \
    && pip install --no-cache-dir -c /tmp/constraints.txt \
        pyspark==4.0.1 apache-airflow-providers-apache-spark \
    && ln -sfn "$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')/bin/spark-submit" /home/airflow/.local/bin/spark-submit
