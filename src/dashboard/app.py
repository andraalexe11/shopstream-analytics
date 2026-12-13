import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import plotly.express as px
import redis
import streamlit as st

# Lets `streamlit run src/dashboard/app.py` import shared modules from the project root.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.live_metrics import (  # noqa: E402
    KPI_WINDOW_MINUTES,
    LEADERBOARD_WINDOW_MINUTES,
    read_counts,
    read_top_products,
)

st.set_page_config(page_title="ShopStream Live & Batch Analytics", layout="wide")
st.title("ShopStream — E-Commerce Clickstream Analytics")

# Defaults are for running on the host; docker-compose overrides them with service names.
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")

r = redis.Redis(host=REDIS_HOST, port=6379, decode_responses=True)
now = datetime.now(UTC)

st.header("1. Real-Time Speed Layer (Redis)")

kpis = read_counts(r, now)
views = kpis["views"]
carts = kpis["add_to_cart"]
checkouts = kpis["checkout_success"]
bots_blocked = kpis["bot_requests_blocked"]
conv_rate = round((checkouts / views) * 100, 2) if views > 0 else 0.0

st.caption(
    f"Sliding window: last {KPI_WINDOW_MINUTES} minutes. "
    "KPIs count real shopper traffic only; requests from flagged bot IPs are excluded."
)
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Views", views)
c2.metric("Add to Cart", carts)
c3.metric("Completed Checkouts", checkouts)
c4.metric("Conversion Rate (%)", f"{conv_rate}%")
c5.metric("Blocked Bot Requests", bots_blocked)

col_left, col_right = st.columns(2)

with col_left:
    st.subheader(f"Top 5 Viewed Products (last {LEADERBOARD_WINDOW_MINUTES} min, sliding)")
    top_prods = read_top_products(r, now)
    if top_prods:
        df_top = pd.DataFrame(top_prods, columns=["Product ID", "Views"])
        fig_top = px.bar(df_top, x="Product ID", y="Views", color="Product ID")
        st.plotly_chart(fig_top, width="stretch")
    else:
        st.info("Waiting for live stream events...")

with col_right:
    st.subheader("Real-Time Bot & Anomaly Alerts (>100 req/min)")
    bot_alerts = r.hgetall("alerts:bots")
    if bot_alerts:
        for ip, status in bot_alerts.items():
            st.error(f"IP: {ip} — {status}")
    else:
        st.success("No abnormal scraping traffic detected.")

st.divider()

st.header("2. Historical Batch Layer (MinIO Data Lake + PySpark)")

STORAGE_OPTS = {
    "key": "admin",
    "secret": "password123",
    "client_kwargs": {"endpoint_url": S3_ENDPOINT},
    # s3fs caches folder listings for the life of the process and never refreshes them. Each batch run writes
    # files with new names, so a cached listing points at deleted files and every later read fails.
    "use_listings_cache": False,
}


# The batch results change only every couple of minutes, so don't download them on every 2-second refresh.
# A failed read raises and is not cached, so it is retried on the next refresh.
@st.cache_data(ttl=30, show_spinner=False)
def load_batch_results():
    df_cat = pd.read_parquet("s3://shopstream-analytics/category_kpis", storage_options=STORAGE_OPTS)
    df_funnel = pd.read_parquet("s3://shopstream-analytics/funnel_summary", storage_options=STORAGE_OPTS)
    if df_cat.empty or len(df_funnel) != 1:
        raise ValueError("batch results are incomplete")
    return df_cat, df_funnel


# Last batch results read successfully, shared by every dashboard session.
@st.cache_resource
def last_good_batch():
    return {}


# Each batch run overwrites its results, and Spark deletes the old files before writing the new ones.
# For the ~1 minute that takes, the files are missing or incomplete: keep showing the previous run.
batch, refreshing, load_error = None, False, None
try:
    batch = load_batch_results()
    last_good_batch()["results"] = batch
except Exception as e:  # any failed read falls back to the previous results below
    batch = last_good_batch().get("results")
    refreshing = batch is not None
    load_error = None if refreshing else e

if batch is None:
    if isinstance(load_error, FileNotFoundError):
        st.info("Waiting for the first batch run (about a minute after startup)...")
    else:
        st.error(f"Could not read the batch results from MinIO: {load_error}")
else:
    df_cat, df_funnel = batch
    if refreshing:
        st.caption("Batch results are refreshing; showing the previous run.")
    b1, b2 = st.columns([2, 1])
    with b1:
        fig_rev = px.bar(
            df_cat,
            x="category",
            y=["total_revenue", "total_margin"],
            barmode="group",
            title="Revenue vs. Gross Margin by Category",
        )
        st.plotly_chart(fig_rev, width="stretch")
    with b2:
        abandon_pct = df_funnel["abandonment_rate_pct"].iloc[0]
        st.metric("Historical Cart Abandonment Rate", f"{abandon_pct}%")
        st.dataframe(df_cat, width="stretch")

time.sleep(2)
st.rerun()
