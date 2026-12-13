from datetime import datetime

import pytest

from src.generator.clickstream_producer import (
    BOT_BURST_SIZE,
    BOT_IP,
    CATALOG_PATH,
    build_bot_burst,
    build_event,
    build_session_events,
    load_catalog,
)
from src.streaming.spark_streaming_job import EVENT_SCHEMA

FUNNEL_ORDER = ["view", "add_to_cart", "checkout_success", "remove_from_cart"]


@pytest.fixture(scope="module")
def catalog():
    return load_catalog(CATALOG_PATH)


def test_catalog_is_valid(catalog):
    assert catalog, "catalog must not be empty"
    ids = [p["product_id"] for p in catalog]
    assert len(ids) == len(set(ids)), "product_id values must be unique"
    for p in catalog:
        assert float(p["retail_price"]) > float(p["base_cost"]) > 0, f"{p['product_id']} has invalid pricing"


def test_event_matches_streaming_schema(catalog):
    """The producer and the Spark job must agree on the event format."""
    event = build_event("sess_1", "usr_1", catalog[0], "view", "1.2.3.4")
    assert set(event) == set(EVENT_SCHEMA.fieldNames())


def test_event_values(catalog):
    product = catalog[0]
    event = build_event("sess_1", "usr_1", product, "view", "1.2.3.4")
    assert event["product_id"] == product["product_id"]
    assert event["price"] == float(product["retail_price"])
    # Must parse as an ISO-8601 UTC timestamp, which is what Spark's to_timestamp expects.
    datetime.strptime(event["timestamp"], "%Y-%m-%dT%H:%M:%SZ")


def test_event_ids_are_unique(catalog):
    ids = {build_event("s", "u", catalog[0], "view", "ip")["event_id"] for _ in range(1000)}
    assert len(ids) == 1000


@pytest.mark.parametrize("_run", range(200))
def test_session_follows_funnel(catalog, _run):
    events = build_session_events(catalog)
    types = [e["event_type"] for e in events]

    assert types[0] == "view"
    assert types in (
        ["view"],
        ["view", "add_to_cart"],
        ["view", "add_to_cart", "checkout_success"],
        ["view", "add_to_cart", "remove_from_cart"],
    )
    # One session = one shopper, one product, one IP.
    for field in ("session_id", "user_id", "product_id", "ip_address"):
        assert len({e[field] for e in events}) == 1


def test_session_ids_do_not_collide(catalog):
    # With the old random 1000-9999 ids, 10,000 sessions would collide thousands of times.
    shopper_ids = {build_session_events(catalog)[0]["session_id"] for _ in range(10_000)}
    bot_ids = {e["session_id"] for e in build_bot_burst(catalog)}
    assert len(shopper_ids) == 10_000
    assert len(bot_ids) == BOT_BURST_SIZE
    assert shopper_ids.isdisjoint(bot_ids)


def test_bot_burst_comes_from_one_ip(catalog):
    burst = build_bot_burst(catalog)
    assert len(burst) == BOT_BURST_SIZE
    assert {e["ip_address"] for e in burst} == {BOT_IP}
    assert {e["event_type"] for e in burst} == {"view"}
