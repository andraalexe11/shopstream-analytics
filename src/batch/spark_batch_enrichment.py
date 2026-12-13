import os

from pyspark.sql import SparkSession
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


def main():
    spark = (
        SparkSession.builder
        .appName("ShopStream-Batch-Enrichment")
        .master("local[*]")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.4.1")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    events_df = spark.read.parquet(RAW_LAKE_PATH)
    catalog_df = spark.read.option("header", "true").option("inferSchema", "true").csv(CATALOG_PATH)

    # Broadcast Hash Join (Fact Stream + Small Dimension Catalog)
    enriched_df = events_df.join(broadcast(catalog_df), on="product_id", how="inner")

    # 1. Venituri si marja bruta pe categorie (doar checkout_success)
    category_kpis = (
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

    category_kpis.show()
    category_kpis.write.mode("overwrite").parquet(f"{ANALYTICS_OUT_PATH}/category_kpis")

    # 2. Rata de abandon a cosului (sesiuni cu add_to_cart fara checkout_success)
    def sessions_with(event_type):
        return events_df.filter(col("event_type") == event_type).select("session_id").distinct().count()

    cart_sessions = sessions_with("add_to_cart")
    checkout_sessions = sessions_with("checkout_success")
    abandonment_rate = (
        round(((cart_sessions - checkout_sessions) / cart_sessions) * 100, 2) if cart_sessions > 0 else 0.0
    )

    summary_df = spark.createDataFrame(
        [(cart_sessions, checkout_sessions, abandonment_rate)],
        ["cart_sessions", "checkout_sessions", "abandonment_rate_pct"],
    )
    summary_df.show()
    summary_df.write.mode("overwrite").parquet(f"{ANALYTICS_OUT_PATH}/funnel_summary")

    spark.stop()


if __name__ == "__main__":
    main()
