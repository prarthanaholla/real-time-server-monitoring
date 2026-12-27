FROM python:3.11-slim-bookworm

# Spark needs Java.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
# Install the dependencies first, so that code changes do not reinstall them.
COPY pyproject.toml ./
RUN mkdir -p src/monitoring_pipeline && touch src/monitoring_pipeline/__init__.py \
    && pip install --no-cache-dir .

# Spark's Kafka connector. Its version must match pyspark in pyproject.toml.
RUN set -e; \
    jars=$(python -c "import pyspark, os; print(os.path.join(os.path.dirname(pyspark.__file__), 'jars'))"); \
    cd "$jars"; \
    for path in \
        org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar \
        org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar \
        org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
        org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; \
    do curl -fsSLO --retry 3 "https://repo1.maven.org/maven2/$path"; done

COPY src ./src
RUN pip install --no-cache-dir --no-deps --force-reinstall .

ENV PYTHONUNBUFFERED=1 PIPELINE_HOME=/app
