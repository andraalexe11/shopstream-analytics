import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import broadcast, col, countDistinct
from pyspark.sql.functions import round as spark_round
from pyspark.sql.functions import sum as spark_sum

# Spark on Windows needs winutils.exe; other platforms don't.
if os.name == "nt":
    os.environ["HADOOP_HOME"] = r"C:\hadoop"
    os.environ["PATH"] += r";C:\hadoop\bin"

CATALOG_PATH = "data/reference/product_catalog.csv"
RAW_LAKE_PATH = "s3a://shopstream-raw/events_v2"
ANALYTICS_OUT_PATH = "s3a://shopstream-analytics"
# Default is for running on the host; docker-compose overrides it with the service name.
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")


def compute_category_kpis(events_df: DataFrame, catalog_df: DataFrame) -> DataFrame:
    """Revenue, gross margin and completed orders per product category, from checkout_success events."""
    # Broadcast hash join: the catalog is a small dimension table, so every worker gets a full copy
    # and the large event table never has to be shuffled.
    enriched_df = events_df.dropDuplicates(["event_id"]).join(broadcast(catalog_df), on="product_id", how="inner")

    return (
        enriched_df.filter(col("event_type") == "checkout_success")
        .withColumn("gross_margin", col("retail_price") - col("base_cost"))
        .groupBy("category")
        .agg(
            spark_round(spark_sum("retail_price"), 2).alias("total_revenue"),
            spark_round(spark_sum("gross_margin"), 2).alias("total_margin"),
            countDistinct("event_id").alias("completed_orders"),
        )
        .orderBy(col("total_revenue").desc())
    )


def compute_funnel(events_df: DataFrame) -> tuple[int, int, float]:
    """Cart abandonment: the share of sessions with an add_to_cart that never reached checkout_success.

    Returns (cart_sessions, checkout_sessions, abandonment_rate_pct), where checkout_sessions counts
    only sessions that also added to cart.
    """

    def sessions_with(event_type):
        return events_df.filter(col("event_type") == event_type).select("session_id").distinct()

    cart = sessions_with("add_to_cart")
    cart_sessions = cart.count()
    checkout_sessions = cart.intersect(sessions_with("checkout_success")).count()
    abandonment_rate = (
        round(((cart_sessions - checkout_sessions) / cart_sessions) * 100, 2) if cart_sessions > 0 else 0.0
    )
    return cart_sessions, checkout_sessions, abandonment_rate


def main():
    spark = (
        SparkSession.builder
        .appName("ShopStream-Batch-Enrichment")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.1")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    events_df = spark.read.parquet(RAW_LAKE_PATH)
    catalog_df = spark.read.option("header", "true").option("inferSchema", "true").csv(CATALOG_PATH)

    # Compute both results in full before writing either. An overwrite deletes the previous results first, so
    # the dashboard has nothing to read until the write finishes: keep that gap down to the (tiny) writes alone.
    kpis_plan = compute_category_kpis(events_df, catalog_df)
    category_kpis = spark.createDataFrame(kpis_plan.collect(), kpis_plan.schema)  # schema: works with 0 rows too
    summary_df = spark.createDataFrame(
        [compute_funnel(events_df)],
        ["cart_sessions", "checkout_sessions", "abandonment_rate_pct"],
    )
    category_kpis.show()
    summary_df.show()

    # One file per result: they hold a handful of rows.
    category_kpis.coalesce(1).write.mode("overwrite").parquet(f"{ANALYTICS_OUT_PATH}/category_kpis")
    summary_df.coalesce(1).write.mode("overwrite").parquet(f"{ANALYTICS_OUT_PATH}/funnel_summary")

    spark.stop()


if __name__ == "__main__":
    main()
