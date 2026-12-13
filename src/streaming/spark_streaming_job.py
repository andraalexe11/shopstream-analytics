import os

import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Spark on Windows needs winutils.exe; other platforms don't.
if os.name == "nt":
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] += r";C:\hadoop\bin"

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NAME = "clickstream-events"
REDIS_HOST = "localhost"
REDIS_PORT = 6379

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("session_id", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("product_id", StringType(), True),
    StructField("event_type", StringType(), False),
    StructField("price", DoubleType(), True),
    StructField("ip_address", StringType(), False),
])


def write_speed_metrics_to_redis(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # The batch is aggregated several times below; cache it so it is computed once.
    batch_df.persist()
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()

    event_counts = {row["event_type"]: row["count"] for row in batch_df.groupBy("event_type").count().collect()}
    views = event_counts.get("view", 0)
    carts = event_counts.get("add_to_cart", 0)
    checkouts = event_counts.get("checkout_success", 0)

    pipe.incrby("metrics:live:views", views)
    pipe.incrby("metrics:live:add_to_cart", carts)
    pipe.incrby("metrics:live:checkout_success", checkouts)
    pipe.expire("metrics:live:views", 3600)
    pipe.expire("metrics:live:add_to_cart", 3600)
    pipe.expire("metrics:live:checkout_success", 3600)

    prod_views = (
        batch_df.filter(col("event_type") == "view")
        .groupBy("product_id")
        .count()
        .collect()
    )
    for row in prod_views:
        pid = row["product_id"]
        cnt = row["count"]
        if pid:
            pipe.zincrby("leaderboard:views:5m", cnt, pid)
            pipe.hincrby(f"prod:views:{pid}", "views", cnt)
            pipe.expire(f"prod:views:{pid}", 600)
    pipe.expire("leaderboard:views:5m", 300)

    ip_counts = batch_df.groupBy("ip_address").count().filter(col("count") > 100).collect()
    for row in ip_counts:
        bot_ip = row["ip_address"]
        req_cnt = row["count"]
        pipe.hset("alerts:bots", bot_ip, f"SUSPECTED_BOT_SCRAPER ({req_cnt} reqs)")
        pipe.expire("alerts:bots", 300)

    pipe.execute()
    batch_df.unpersist()
    print(f"[Batch {batch_id}] Updated Redis: views={views}, carts={carts}, checkouts={checkouts}")


def main():
    packages = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1"

    spark = (
        SparkSession.builder
        .appName("ShopStream-Streaming")
        .master("local[*]")
        .config("spark.jars.packages", packages)
        # One per Kafka partition; the default of 200 is far too many for a single machine.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_NAME)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_stream = (
        raw_stream.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("event_ts", to_timestamp(col("timestamp")))
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["event_id"])
    )

    (
        parsed_stream.writeStream
        .foreachBatch(write_speed_metrics_to_redis)
        .trigger(processingTime="2 seconds")
        .option("checkpointLocation", "/tmp/spark-checkpoints/speed_v2")
        .start()
    )

    lake_df = (
        parsed_stream
        .withColumn("year", date_format(col("event_ts"), "yyyy"))
        .withColumn("month", date_format(col("event_ts"), "MM"))
        .withColumn("day", date_format(col("event_ts"), "dd"))
    )

    (
        lake_df.writeStream
        .format("parquet")
        .option("path", "s3a://shopstream-raw/events_v2")
        .option("checkpointLocation", "/tmp/spark-checkpoints/lake_v2")
        .partitionBy("year", "month", "day")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
