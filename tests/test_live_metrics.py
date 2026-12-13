from datetime import UTC, datetime, timedelta

import fakeredis
import pytest

from src.live_metrics import (
    last_minutes,
    minute_of,
    read_counts,
    read_top_products,
    record_counts,
    record_product_views,
)

NOW = datetime(2026, 12, 13, 14, 32, 30, tzinfo=UTC)


def ago(minutes):
    return minute_of(NOW - timedelta(minutes=minutes))


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


def test_minute_format_is_utc():
    bucharest = datetime(2026, 12, 13, 16, 32, tzinfo=UTC).astimezone()  # any local zone
    assert minute_of(bucharest) == "202612131632"


def test_last_minutes_crosses_hour_boundary():
    assert last_minutes(datetime(2026, 12, 13, 15, 1, tzinfo=UTC), 3) == [
        "202612131501",
        "202612131500",
        "202612131459",
    ]


def test_leaderboard_is_a_sliding_window(r):
    record_product_views(r, [("prod_101", ago(0), 3), ("prod_102", ago(4), 2)])
    record_product_views(r, [("prod_103", ago(5), 50)])  # just outside the 5-minute window
    assert read_top_products(r, NOW) == [("prod_101", 3), ("prod_102", 2)]


def test_leaderboard_sums_minutes_and_ranks(r):
    record_product_views(r, [("prod_101", ago(0), 3), ("prod_102", ago(1), 2), ("prod_102", ago(2), 2)])
    assert read_top_products(r, NOW) == [("prod_102", 4), ("prod_101", 3)]


def test_leaderboard_top_n(r):
    record_product_views(r, [(f"prod_{i}", ago(0), i) for i in range(1, 9)])
    assert [p for p, _ in read_top_products(r, NOW, n=5)] == ["prod_8", "prod_7", "prod_6", "prod_5", "prod_4"]


def test_kpis_are_a_sliding_window(r):
    record_counts(r, [("views", ago(0), 10), ("views", ago(59), 5), ("views", ago(60), 1000)])
    record_counts(r, [("checkout_success", ago(3), 2)])
    totals = read_counts(r, NOW)
    assert totals["views"] == 15
    assert totals["checkout_success"] == 2
    assert totals["add_to_cart"] == 0
    assert totals["bot_requests_blocked"] == 0


def test_repeated_writes_to_same_minute_add_up(r):
    record_counts(r, [("views", ago(0), 4)])
    record_counts(r, [("views", ago(0), 6)])
    assert read_counts(r, NOW)["views"] == 10


def test_buckets_expire_after_their_window(r):
    record_counts(r, [("views", ago(0), 1)])
    record_product_views(r, [("prod_101", ago(0), 1)])
    assert 3600 < r.ttl(f"metrics:views:{ago(0)}") <= 61 * 60
    assert 300 < r.ttl(f"leaderboard:views:{ago(0)}") <= 6 * 60


def test_empty_redis(r):
    assert read_top_products(r, NOW) == []
    assert set(read_counts(r, NOW).values()) == {0}
