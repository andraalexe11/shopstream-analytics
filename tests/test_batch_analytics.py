"""Batch-layer analytics, checked with real Spark on small hand-made datasets with known answers."""

import pytest

from src.batch.spark_batch_enrichment import CATALOG_PATH, compute_category_kpis, compute_funnel

EVENT_COLUMNS = ["event_id", "session_id", "product_id", "event_type"]
CATALOG_COLUMNS = "product_id string, category string, base_cost double, retail_price double"

LAPTOP = ("prod_101", "Laptops", 720.00, 999.99)
MOUSE = ("prod_102", "Accessories", 28.00, 59.99)
DOCK = ("prod_104", "Accessories", 45.00, 89.99)


@pytest.fixture
def catalog(spark):
    return spark.createDataFrame([LAPTOP, MOUSE, DOCK], CATALOG_COLUMNS)


def events(spark, rows):
    return spark.createDataFrame(rows, EVENT_COLUMNS)


def kpis_by_category(df):
    return {row["category"]: row.asDict() for row in df.collect()}


def test_revenue_and_margin_per_category(spark, catalog):
    df = events(spark, [
        ("e1", "s1", "prod_101", "checkout_success"),
        ("e2", "s2", "prod_101", "checkout_success"),
        ("e3", "s3", "prod_102", "checkout_success"),
        ("e4", "s4", "prod_104", "checkout_success"),
    ])
    kpis = kpis_by_category(compute_category_kpis(df, catalog))

    assert kpis["Laptops"]["total_revenue"] == pytest.approx(1999.98)
    assert kpis["Laptops"]["total_margin"] == pytest.approx(559.98)
    assert kpis["Laptops"]["completed_orders"] == 2
    assert kpis["Accessories"]["total_revenue"] == pytest.approx(149.98)
    assert kpis["Accessories"]["total_margin"] == pytest.approx(76.98)
    assert kpis["Accessories"]["completed_orders"] == 2


def test_only_checkouts_count_as_revenue(spark, catalog):
    df = events(spark, [
        ("e1", "s1", "prod_101", "view"),
        ("e2", "s1", "prod_101", "add_to_cart"),
        ("e3", "s1", "prod_101", "remove_from_cart"),
        ("e4", "s2", "prod_102", "checkout_success"),
    ])
    kpis = kpis_by_category(compute_category_kpis(df, catalog))
    assert set(kpis) == {"Accessories"}
    assert kpis["Accessories"]["total_revenue"] == pytest.approx(59.99)


def test_duplicate_events_are_not_double_counted(spark, catalog):
    df = events(spark, [("e1", "s1", "prod_101", "checkout_success")] * 3)
    kpis = kpis_by_category(compute_category_kpis(df, catalog))
    assert kpis["Laptops"]["total_revenue"] == pytest.approx(999.99)
    assert kpis["Laptops"]["completed_orders"] == 1


def test_unknown_products_are_dropped(spark, catalog):
    df = events(spark, [("e1", "s1", "prod_999", "checkout_success")])
    assert compute_category_kpis(df, catalog).count() == 0


def test_categories_ordered_by_revenue(spark, catalog):
    df = events(spark, [
        ("e1", "s1", "prod_102", "checkout_success"),
        ("e2", "s2", "prod_101", "checkout_success"),
    ])
    assert [r["category"] for r in compute_category_kpis(df, catalog).collect()] == ["Laptops", "Accessories"]


def test_works_with_the_real_catalog_file(spark):
    real_catalog = spark.read.option("header", "true").option("inferSchema", "true").csv(CATALOG_PATH)
    df = events(spark, [("e1", "s1", "prod_101", "checkout_success")])
    kpis = kpis_by_category(compute_category_kpis(df, real_catalog))
    assert kpis["Laptops"]["total_revenue"] == pytest.approx(999.99)
    assert kpis["Laptops"]["total_margin"] == pytest.approx(279.99)


def test_abandonment_rate(spark):
    # 4 sessions add to cart; 1 buys, 1 removes the item, 1 just leaves, 1 buys. View-only sessions don't count.
    df = events(spark, [
        ("e1", "s1", "prod_101", "add_to_cart"), ("e2", "s1", "prod_101", "checkout_success"),
        ("e3", "s2", "prod_101", "add_to_cart"), ("e4", "s2", "prod_101", "remove_from_cart"),
        ("e5", "s3", "prod_101", "add_to_cart"),
        ("e6", "s4", "prod_101", "add_to_cart"), ("e7", "s4", "prod_101", "checkout_success"),
        ("e8", "s5", "prod_101", "view"),
    ])
    assert compute_funnel(df) == (4, 2, 50.0)


def test_checkout_without_cart_does_not_lower_abandonment(spark):
    """Only sessions that added to cart can abandon or convert."""
    df = events(spark, [
        ("e1", "s1", "prod_101", "add_to_cart"),
        ("e2", "s2", "prod_101", "checkout_success"),
    ])
    assert compute_funnel(df) == (1, 0, 100.0)


def test_abandonment_with_no_carts(spark):
    df = events(spark, [("e1", "s1", "prod_101", "view")])
    assert compute_funnel(df) == (0, 0, 0.0)
