import fakeredis
import pytest

from src.streaming.spark_streaming_job import BOT_REQUESTS_PER_MINUTE, detect_bots

BOT = "185.220.101.42"
SHOPPER = "8.8.8.8"


@pytest.fixture
def r():
    return fakeredis.FakeRedis(decode_responses=True)


def test_burst_in_one_batch_is_flagged(r):
    assert detect_bots(r, [(BOT, "202612131432", 120), (SHOPPER, "202612131432", 3)]) == {BOT}
    assert "120 reqs/min" in r.hget("alerts:bots", BOT)
    assert r.hget("alerts:bots", SHOPPER) is None


def test_burst_split_across_batches_is_still_flagged(r):
    """The old per-batch rule missed this: neither half exceeds 100 on its own."""
    assert detect_bots(r, [(BOT, "202612131432", 70)]) == set()
    assert detect_bots(r, [(BOT, "202612131432", 50)]) == {BOT}


def test_slow_steady_bot_is_flagged(r):
    """2 requests per second for a minute, spread over 30 two-second micro-batches."""
    flagged = set()
    for _ in range(30):
        flagged |= detect_bots(r, [(BOT, "202612131432", 4)])
    assert flagged == {BOT}


def test_traffic_in_different_minutes_is_not_summed(r):
    half = BOT_REQUESTS_PER_MINUTE // 2 + 1
    assert detect_bots(r, [(BOT, "202612131432", half)]) == set()
    assert detect_bots(r, [(BOT, "202612131433", half)]) == set()


def test_exactly_at_limit_is_not_flagged(r):
    assert detect_bots(r, [(BOT, "202612131432", BOT_REQUESTS_PER_MINUTE)]) == set()


def test_counters_and_alerts_expire(r):
    detect_bots(r, [(BOT, "202612131432", 120)])
    assert 0 < r.ttl(f"ip:reqs:202612131432:{BOT}") <= 120
    assert 0 < r.ttl("alerts:bots") <= 300


def test_empty_batch(r):
    assert detect_bots(r, []) == set()
