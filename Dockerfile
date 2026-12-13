# One image for all four pipeline programs (producer, streaming, batch, dashboard);
# docker-compose.yml picks which one each container runs.
FROM python:3.11-slim

# Spark runs on the JVM; procps provides `ps`, which Spark's launcher scripts use.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download the Spark connector jars (Kafka source, S3/MinIO filesystem) at build time, so containers
# start fast and don't need internet access. Keep these versions in step with spark.jars.packages in
# src/streaming/spark_streaming_job.py and src/batch/spark_batch_enrichment.py.
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', \
'org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1').getOrCreate().stop()"

COPY src/ src/
COPY data/ data/

# Print logs immediately instead of buffering them, so `docker compose logs -f` is live.
ENV PYTHONUNBUFFERED=1
