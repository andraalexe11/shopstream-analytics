"""Speed-layer metrics in Redis, shared by the streaming job (writer) and the dashboard (reader).

Every count is stored in a per-minute bucket, e.g. metrics:views:202612131432, that expires on its own.
A sliding window is the sum of the last N buckets: old minutes fall out of the window automatically,
so the "last 5 minutes" leaderboard and the "last 60 minutes" KPIs are real sliding windows.

Minutes are UTC, formatted yyyyMMddHHmm. The streaming job must run Spark with a UTC session time zone.
"""

from collections import Counter
from datetime import UTC, datetime, timedelta

KPI_WINDOW_MINUTES = 60
LEADERBOARD_WINDOW_MINUTES = 5

KPI_METRICS = ("views", "add_to_cart", "checkout_success", "bot_requests_blocked")

# Keep each bucket one minute longer than its window, so the oldest minute is still there when summed.
_KPI_BUCKET_TTL = (KPI_WINDOW_MINUTES + 1) * 60
_LEADERBOARD_BUCKET_TTL = (LEADERBOARD_WINDOW_MINUTES + 1) * 60


def minute_of(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y%m%d%H%M")


def last_minutes(now: datetime, n: int) -> list[str]:
    """The n minute buckets ending with the current minute, newest first."""
    return [minute_of(now - timedelta(minutes=i)) for i in range(n)]


def record_counts(r, rows) -> None:
    """rows: iterable of (metric, minute, count)."""
    pipe = r.pipeline()
    for metric, minute, count in rows:
        key = f"metrics:{metric}:{minute}"
        pipe.incrby(key, count)
        pipe.expire(key, _KPI_BUCKET_TTL)
    pipe.execute()


def record_product_views(r, rows) -> None:
    """rows: iterable of (product_id, minute, count)."""
    pipe = r.pipeline()
    for product_id, minute, count in rows:
        if not product_id:
            continue
        key = f"leaderboard:views:{minute}"
        pipe.zincrby(key, count, product_id)
        pipe.expire(key, _LEADERBOARD_BUCKET_TTL)
    pipe.execute()


def read_counts(r, now: datetime, minutes: int = KPI_WINDOW_MINUTES) -> dict[str, int]:
    """Total of each KPI metric over the last `minutes` minutes."""
    window = last_minutes(now, minutes)
    totals = {}
    for metric in KPI_METRICS:
        values = r.mget([f"metrics:{metric}:{m}" for m in window])
        totals[metric] = sum(int(v) for v in values if v is not None)
    return totals


def read_top_products(r, now: datetime, n: int = 5, minutes: int = LEADERBOARD_WINDOW_MINUTES):
    """The n most-viewed products over the last `minutes` minutes, as (product_id, views), most viewed first."""
    pipe = r.pipeline()
    for m in last_minutes(now, minutes):
        pipe.zrange(f"leaderboard:views:{m}", 0, -1, withscores=True)
    totals = Counter()
    for bucket in pipe.execute():
        for product_id, views in bucket:
            totals[product_id] += int(views)
    return totals.most_common(n)
