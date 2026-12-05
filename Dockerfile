# syntax=docker/dockerfile:1.7
# Një imazh i vetëm për të gjitha komponentët (API, dashboard, Spark ETL, Kafka consumer/producer, ML).
FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    SPARK_JARS=/opt/jars/postgresql-42.7.4.jar

# Java 17 për Apache Spark; procps sepse skriptet e Spark-ut përdorin `ps`
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Driver-i JDBC që Spark-u të shkruajë/lexojë drejtpërdrejt nga PostgreSQL
# (folderi krijohet veç me leje 755; --chmod vlen vetëm për skedarin)
RUN mkdir -p /opt/jars
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/jars/postgresql-42.7.4.jar

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY rentks ./rentks
COPY pyproject.toml ./

# Përdorues pa privilegje root
RUN useradd --create-home --uid 1000 app && mkdir -p data/raw models && chown -R app:app /app
USER app

EXPOSE 8000 8501
CMD ["python", "-m", "uvicorn", "rentks.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
