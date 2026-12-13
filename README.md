# ShopStream Analytics (Lambda Architecture)

## Quick start: everything in Docker (recommended)

Requires Docker Desktop running, with at least 4–5 GB of memory (Settings → Resources).

```bash
docker compose up -d --build
```

The first build takes several minutes (it downloads Java, PySpark and the Spark connector jars); later starts are fast.
This one command starts the infrastructure **and** all four pipeline programs, in the right order:

| Container | What it does |
|---|---|
| `kafka`, `redis`, `minio` | Message broker, speed-layer store, data lake |
| `kafka-init`, `minio-init` | One-shot setup: create the Kafka topic and the MinIO buckets, then exit |
| `producer` | Simulated shopper clickstream (plus periodic bot bursts) → Kafka |
| `streaming` | Spark Structured Streaming: Kafka → Redis (live metrics) + MinIO (raw Parquet) |
| `batch` | Spark batch job over the data lake, re-run every 2 minutes (first run after ~1 minute) |
| `dashboard` | Streamlit dashboard |
| `kafka-ui`, `redisinsight` | Monitoring web UIs for Kafka and Redis |

`kafka-init` and `minio-init` showing `Exited (0)` in `docker compose ps -a` is expected.

Then open:

| URL | What |
|---|---|
| http://localhost:8501 | Dashboard |
| http://localhost:4040 | Spark UI of the streaming job (micro-batches, timings, rows processed) |
| http://localhost:8085 | Kafka UI |
| http://localhost:5540 | RedisInsight |
| http://localhost:9001 | MinIO Console (admin / password123) |

### Monitoring

Each layer of the pipeline has its own monitoring view:

| Layer | Tool | What to look at |
|---|---|---|
| Ingestion | **Kafka UI** (8085) | Topics → `clickstream-events`: 4 partitions, message count growing, **Messages** tab shows live events (including bot bursts from `185.220.101.42`) |
| Stream processing | **Spark UI** (4040) | **Structured Streaming** tab: two queries, `speed_layer_to_redis` (live metrics, every 2 s) and `raw_events_to_minio` (raw Parquet, every 15 s); click a Run ID for input rate vs. processing rate and batch duration — if processing falls below input, the job is falling behind. Spark tracks its Kafka position in its own checkpoint, so Kafka UI shows no consumer group for it. |
| Speed storage | **RedisInsight** (5540) | Pre-connected database `shopstream`: per-minute buckets `metrics:*` and `leaderboard:views:*` appearing and expiring, bot alerts in `alerts:bots`, per-IP counters `ip:reqs:*` |
| Batch storage | **MinIO Console** (9001) | `shopstream-raw/events_v2/` Parquet files partitioned by `year/month/day`; batch results in `shopstream-analytics` |
| Serving | **Dashboard** (8501) | Live KPIs, bot alerts and batch figures |

### Watching the programs (4 terminals)

The programs run in the background; to follow each one's output like before, open 4 terminals in the project folder:

| Terminal | Command |
|---|---|
| 1 – Streaming | `docker compose logs -f streaming` |
| 2 – Producer | `docker compose logs -f producer` |
| 3 – Batch | `docker compose logs -f batch` |
| 4 – Dashboard | `docker compose logs -f dashboard` |

`Ctrl+C` in these terminals only stops *watching*; the programs keep running.
To follow everything in one terminal: `docker compose logs -f streaming producer batch dashboard`.
Docker Desktop also shows each container's logs (click the container → **Logs**).

### Stopping

```bash
docker compose stop   # pause everything, keep the data
docker compose down   # stop and delete everything, including Kafka, Redis and MinIO data
```

After changing Python code, rebuild with `docker compose up -d --build`.

## Alternative: run the programs by hand (development)

Useful when editing a program. The scripts connect to `localhost` by default.

1. Create a virtual environment and install dependencies:

   ```bash
   python -m venv venv
   source venv/bin/activate       # Mac/Linux
   # venv\Scripts\activate        # Windows
   pip install -r requirements.txt
   ```

2. Start only the infrastructure:

   ```bash
   docker compose up -d kafka redis minio kafka-init minio-init
   ```

3. (Windows only) Ensure winutils.exe and hadoop.dll exist in C:\hadoop\bin.

4. Run each program in its own terminal (with the venv active):

   | Terminal | Command |
   |---|---|
   | 1 – Streaming | `python src/streaming/spark_streaming_job.py` |
   | 2 – Producer | `python src/generator/clickstream_producer.py` |
   | 3 – Batch (after ~30 s) | `python src/batch/spark_batch_enrichment.py` |
   | 4 – Dashboard | `streamlit run src/dashboard/app.py` |

   You can also mix both modes, e.g. `docker compose stop producer`, then run the producer by hand.

5. If the streaming job fails with Kafka offset errors after a `docker compose down`, delete its old checkpoints:
   `rm -rf /tmp/spark-checkpoints`.

## Development checks

```bash
pip install -r requirements-dev.txt
ruff check . && pytest -q
```

The same checks run in GitHub Actions on every push and pull request.
