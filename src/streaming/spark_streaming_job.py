import os
import sys
from collections import Counter
from pathlib import Path

import redis
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, from_json, to_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Lets `python src/streaming/spark_streaming_job.py` import shared modules from the project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.live_metrics import record_counts, record_product_views  # noqa: E402

# Spark on Windows needs winutils.exe; other platforms don't.
if os.name == "nt":
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] += r";C:\hadoop\bin"

# Defaults are for running on the host; docker-compose overrides them with service names.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_NAME = "clickstream-events"
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints")

# An IP making more than this many requests within one clock minute is flagged as a bot.
BOT_REQUESTS_PER_MINUTE = 100
# Per-IP minute counters only need to live until that minute is over.
IP_COUNTER_TTL_SECONDS = 120
# How long a bot alert stays on the dashboard after the IP's last offending minute.
BOT_ALERT_TTL_SECONDS = 300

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


def detect_bots(r, ip_minute_counts):
    """Add this batch's requests to per-IP, per-minute counters in Redis and flag IPs over the limit.

    Counting per minute in Redis (rather than per micro-batch) means a burst split across two
    micro-batches, or a bot spreading its requests over the minute, is still caught.

    ip_minute_counts: iterable of (ip, minute, count), where minute is a string like "202612131432".
    Returns the set of IPs flagged in this batch.
    """
    pipe = r.pipeline()
    ips = []
    for ip, minute, cnt in ip_minute_counts:
        key = f"ip:reqs:{minute}:{ip}"
        pipe.incrby(key, cnt)
        pipe.expire(key, IP_COUNTER_TTL_SECONDS)
        ips.append(ip)
    totals = pipe.execute()[0::2]  # every other result is an INCRBY total

    flagged = {}
    for ip, total in zip(ips, totals, strict=True):
        if total > BOT_REQUESTS_PER_MINUTE:
            flagged[ip] = max(total, flagged.get(ip, 0))

    if flagged:
        pipe = r.pipeline()
        for ip, total in flagged.items():
            pipe.hset("alerts:bots", ip, f"SUSPECTED_BOT_SCRAPER ({total} reqs/min)")
        pipe.expire("alerts:bots", BOT_ALERT_TTL_SECONDS)
        pipe.execute()

    return set(flagged)


def write_speed_metrics_to_redis(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # The batch is aggregated several times below; cache it so it is computed once.
    batch_df.persist()
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    # Every speed-layer count is bucketed by the event's UTC minute (see src/live_metrics.py).
    minute = date_format(col("event_ts"), "yyyyMMddHHmm").alias("minute")

    # 1. Bot detection runs first, so a bot's traffic can be kept out of the KPIs in the same batch.
    ip_minute_counts = batch_df.groupBy("ip_address", minute).count().collect()
    flagged_now = detect_bots(r, ((row["ip_address"], row["minute"], row["count"]) for row in ip_minute_counts))
    # Block IPs flagged in this batch and IPs still on the alert list from earlier batches.
    blocked_ips = sorted(flagged_now | set(r.hkeys("alerts:bots")))

    # 2. Split off blocked traffic: it is counted separately and excluded from every KPI below.
    is_blocked = col("ip_address").isin(blocked_ips)
    blocked_rows = batch_df.filter(is_blocked).groupBy(minute).count().collect() if blocked_ips else []
    clean_df = batch_df.filter(~is_blocked) if blocked_ips else batch_df

    # 3. Per-minute KPI counts for real shopper traffic, plus blocked bot requests.
    kpi_rows = clean_df.groupBy("event_type", minute).count().collect()
    metric_for_event = {"view": "views", "add_to_cart": "add_to_cart", "checkout_success": "checkout_success"}
    counts = [
        (metric_for_event[row["event_type"]], row["minute"], row["count"])
        for row in kpi_rows
        if row["event_type"] in metric_for_event
    ]
    counts += [("bot_requests_blocked", row["minute"], row["count"]) for row in blocked_rows]
    record_counts(r, counts)

    # 4. Per-minute product views for the sliding-window leaderboard.
    view_rows = clean_df.filter(col("event_type") == "view").groupBy("product_id", minute).count().collect()
    record_product_views(r, ((row["product_id"], row["minute"], row["count"]) for row in view_rows))

    batch_df.unpersist()
    totals = Counter()
    for metric, _, cnt in counts:
        totals[metric] += cnt
    print(
        f"[Batch {batch_id}] Updated Redis: views={totals['views']}, carts={totals['add_to_cart']}, "
        f"checkouts={totals['checkout_success']}, blocked_bot_requests={totals['bot_requests_blocked']}, "
        f"flagged_now={sorted(flagged_now) or '-'}"
    )


def main():
    packages = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,org.apache.hadoop:hadoop-aws:3.4.1"

    spark = (
        SparkSession.builder
        .appName("ShopStream-Streaming")
        .master("local[*]")
        .config("spark.jars.packages", packages)
        # One per Kafka partition; the default of 200 is far too many for a single machine.
        .config("spark.sql.shuffle.partitions", "4")
        # Minute buckets in Redis and the date partitions in the lake are UTC, whatever the machine's zone.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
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
        .queryName("speed_layer_to_redis")  # the name shown in the Spark UI
        .foreachBatch(write_speed_metrics_to_redis)
        .trigger(processingTime="2 seconds")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/speed_v2")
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
        .queryName("raw_events_to_minio")  # the name shown in the Spark UI
        .format("parquet")
        .option("path", "s3a://shopstream-raw/events_v2")
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/lake_v2")
        .partitionBy("year", "month", "day")
        .trigger(processingTime="15 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
