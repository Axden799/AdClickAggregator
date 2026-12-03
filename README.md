# Ad Click Aggregator

**Live demo:** [ad-click-aggregator.vercel.app](https://ad-click-aggregator.vercel.app) &nbsp;·&nbsp; **API docs:** [/docs](https://agile-harmony-production-8121.up.railway.app/docs) &nbsp;·&nbsp; **Health:** [/health](https://agile-harmony-production-8121.up.railway.app/health)

> Frontend on Vercel, backend (API + aggregation worker + PostgreSQL + Redis) on Railway.

A real-time ad-click analytics pipeline built as a backend portfolio project. It ingests ad clicks at the write-spike-friendly rate of a real ad network, deduplicates them, aggregates them into per-minute windows in real time, and exposes the rolled-up metrics through an analytics API and dashboard.

The design is adapted from the [HelloInterview Ad Click Aggregator](https://www.hellointerview.com/learn/system-design/problem-breakdowns/ad-click-aggregator) system-design problem, deliberately scaled down to a **single-node, portfolio-grade deployment** (no Kafka, no Flink, no OLAP store, no load balancer, no sharding). Where the production design would reach for heavy distributed infrastructure, this project implements the same *patterns* with lighter tools and documents the scale-up path instead of building it. Knowing when **not** to reach for the heavy tool is part of the point.

---

## What it demonstrates

- **Redis Streams** as a append-only event queue with a consumer group (a single-node stand-in for Kafka)
- **Async Python consumer** doing windowed aggregation (a hand-rolled stand-in for Flink)
- **Redis Sorted Sets** as pre-aggregated, per-minute hot-read counters
- **Redis string keys** (`SET NX EX`) for impression-ID deduplication
- **HMAC-signed impressions** to reject spoofed/forged clicks
- **FastAPI + async SQLAlchemy + asyncpg** for ingestion, querying, and durable rollups
- **A load simulator** that keeps the live demo populated with realistic traffic

---

## Status

**Complete and deployed.** The full pipeline is built, tested (23-test async suite), and running live: frontend on Vercel; API, aggregation worker, PostgreSQL, and Redis on Railway. It was built incrementally, one thin vertical slice per commit.

- **Ingestion:** serve endpoint with HMAC-signed impressions → click ingestion (HMAC verify → impression dedup → `XADD`), with bounded (trimmed) streams.
- **Aggregation:** async consumer group (`XREADGROUP` → `ZINCRBY` into per-minute sorted sets → `XACK`), flushing roll-ups to PostgreSQL on a watermark, with TTL retention on the Redis buckets.
- **Query:** `GET /ads/{ad_id}/metrics` serves clicks, impressions, and CTR with a tiered read: recent minutes from Redis overlaid on older minutes from Postgres.
- **Frontend:** React dashboard with a live ad board, per-ad clicks / impressions / CTR, and a per-minute clicks chart.
- **Load simulator:** standalone traffic bot (`app/simulate.py`) that keeps the live demo populated.

`/click` deliberately returns `202 Accepted` instead of redirecting to the ad's destination. See [Known limitations](#known-limitations) and [Build status](#build-status).

---

## System overview

```
            SERVE                         CLICK (hot path)                AGGREGATION                 QUERY
┌──────────────┐   GET /ads/serve   ┌───────────────────┐  XADD   ┌─────────────────────┐      ┌──────────────────┐
│   Frontend   │ ─────────────────▶ │  FastAPI ingest   │ ──────▶ │  Redis Stream       │      │  Analytics page  │
│  (ad + chart)│ ◀───────────────── │  /click           │         │  (clicks)           │      │  GET /metrics    │
└──────────────┘   ad + signed      │  1. verify HMAC   │         └─────────┬───────────┘      └────────┬─────────┘
                   impression URL   │  2. dedup (SET)   │                   │ XREADGROUP                │
                                    │  3. XADD          │         ┌─────────▼───────────┐    recent    │
                                    │  4. return 202    │         │  Async consumer     │ ◀── windows ─┤ Redis sorted sets
                                    └───────────────────┘         │  ZINCRBY per minute │              │
                                                                  │  flush every N sec  │    older     │
                                                                  └─────────┬───────────┘ ◀── windows ─┘ PostgreSQL
                                                                            │ flush
                                                                  ┌─────────▼───────────┐
                                                                  │   PostgreSQL        │
                                                                  │   click_metrics     │
                                                                  └─────────────────────┘
```

**Redis plays three distinct roles** in this system, which is worth making explicit:
1. **Streams** (`clicks`, `impressions`) — write buffers that absorb spikes and decouple ingestion from aggregation
2. **Sorted Sets** (`ad_clicks:{minute}`, `ad_impressions:{minute}`) — pre-aggregated hot-read cache for recent windows
3. **Expiring string keys** (`imp:{id}`) — deduplication store for impression IDs

---

## Entities

### `Ad` (PostgreSQL)
The seeded ads that metric rows reference. The serve endpoints currently use a matching hardcoded list, so `destination_url` and `is_active` are not read yet.

| Field | Type | Notes |
|---|---|---|
| `id` | int PK | |
| `name` | str | Display/label for the ad |
| `image_url` | str | Placeholder creative shown in the frontend |
| `destination_url` | str | Intended redirect target (not used yet) |
| `is_active` | bool | Not used yet |
| `created_at` | datetime | |

### `ClickMetric` (PostgreSQL — the rollup table)
Durable per-minute aggregates flushed from Redis by the consumer.

| Field | Type | Notes |
|---|---|---|
| `id` | int PK | |
| `ad_id` | int FK → `Ad.id` | Indexed |
| `minute_bucket` | datetime | `floor(ts / 60)`; unique with `ad_id` |
| `click_count` | int | Aggregated clicks in that minute |
| `impression_count` | int | Aggregated impressions in that minute |

Unique index on `(ad_id, minute_bucket)` — this is the primary query and upsert key, and it makes Postgres act as the project's "OLAP" without a columnar store.

### Impression (no table of its own)
An impression is created at **serve** time. Serving adds `{ad_id}` to the `impressions` stream. Its ID lives in the signed click URL, and in a Redis dedup key once clicked. Only per-minute impression totals reach Postgres.

| Field | Origin | Purpose |
|---|---|---|
| `impression_id` | `uuid4()` at serve time | Unique per ad view; dedup key |
| `ad_id` | from served ad | Which ad was shown |
| `sig` | `HMAC-SHA256(SECRET_KEY, "impression_id:ad_id")` | Proves the click maps to an ad *we* served |

### Stream event (Redis Stream `clicks`)
A single click, post-validation: `{ ad_id, impression_id }`. The time comes from the Redis stream ID.

---

## Data structures (sample values)

How the same click looks at each stage. One click on ad 1 at 10:00:

**Redis**

```python
# clicks — Stream (append-only log; id = <ms>-<seq>)
XRANGE clicks - +
→ [("1784500000000-0", {"ad_id": "1", "impression_id": "abc123"}), ...]

# ad_clicks:{minute} — Sorted Set (member = ad_id, score = count)
await r.zrange("ad_clicks:29742600", 0, -1, withscores=True)
→ [("1", 2.0), ("2", 1.0)]           # ad 1: 2 clicks, ad 2: 1 click, this minute
await r.zscore("ad_clicks:29742600", "1")  → 2.0   # or None if absent

# pending_minutes — Set (flush to-do list, minute-ints as strings)
await r.smembers("pending_minutes")  → {"29742600", "29742601"}

# imp:{id} — String (dedup marker; existence = "seen", empty value, TTL)
await r.get("imp:abc123")  → ""      # TTL ~86400s
```

**Postgres → the endpoint's merge dict**

```python
# raw query rows: list of (datetime, clicks, impressions) tuples
result.all()
→ [(datetime(2026, 3, 15, 10, 0, tzinfo=utc), 12, 140), ...]

# pg_counts — dict keyed by minute-INTEGER (so it lines up with Redis)
→ {29742600: (12, 140), 29742601: (30, 310)}   # (clicks, impressions)
```

**API response** — `points` is a positional **list**, not keyed by minute:

```python
resp.json()
→ {"ad_id": "1", "points": [
     {"timestamp": "2026-03-15T10:00:00Z", "clicks": 12, "impressions": 140, "ctr": 0.0857},
     {"timestamp": "2026-03-15T10:01:00Z", "clicks": 30, "impressions": 310, "ctr": 0.0968},
   ]}
# access by position, then key:  resp.json()["points"][0]["clicks"] → 12
```

> `pg_counts` is a **dict** keyed by minute-integer (a lookup: is minute X present?);
> the response `points` is an ordered **list** for the client to plot. Same numbers,
> different container — don't index `points` by minute.

---

## Inputs and outputs

### `GET /ads/serve` — serve an ad (creates an impression)
**Output:**
```json
{
  "ad_id": 42,
  "image_url": "https://.../creative.png",
  "click_url": "/click?ad_id=42&impression_id=a1b2c3...&sig=9f8e7d..."
}
```

### `GET /ads` — serve the whole ad board
Returns all four ads, each in the shape above, and records one impression per ad.

### `GET /click` — ingest a click (hot path)
**Input:** query params `ad_id`, `impression_id`, `sig`
**Behavior:** verify HMAC → dedup check → `XADD` → `202 Accepted`
**Output:** `202` with `{"status": "accepted"}`. Invalid signature → `403`; repeated impression ID → also `202`, but not counted again.

### `GET /ads/{ad_id}/metrics` — query analytics
**Input:** path `ad_id`; query `from`, `to` (ISO timestamps)
**Output:** one point per minute, oldest first. Ranges over 24 hours, or with `from` after `to`, return `400`.
```json
{
  "ad_id": "2",
  "points": [
    { "timestamp": "2026-06-18T14:00:00Z", "clicks": 31, "impressions": 400, "ctr": 0.0775 }
  ]
}
```
Recent minutes served from Redis sorted sets; older minutes from Postgres.

### Load simulator — `app/simulate.py` (standalone script, not an endpoint)
A traffic bot that keeps the live demo populated. Each burst serves 5–20 impressions through `GET /ads/serve` and clicks about 8% of them through their signed `click_url`, which is the same path a real browser takes, so it exercises the whole pipeline at a realistic CTR.

```bash
python -m app.simulate                                  # continuous loop, a burst every 30–90 s
python -m app.simulate --once                           # one burst, then exit (run on a cron schedule)
AD_API_URL=https://your-api python -m app.simulate      # target a deployed API
```

---

## Functional requirements

1. Serve an ad with a signed click link and record an impression.
2. Ingest a click: verify its signature, reject repeated impression IDs, and queue it.
3. Aggregate clicks and impressions into per-minute windows in near-real-time.
4. Persist per-minute totals to Postgres.
5. Serve per-ad, per-minute clicks, impressions, and CTR over a range of up to 24 hours.
6. Provide a load simulator to keep the demo populated.

## Non-functional requirements (and how each is met at portfolio scale)

| Requirement | How it's met here | Production equivalent (documented, not built) |
|---|---|---|
| **Absorb write spikes** | Append-only `XADD` to a Redis Stream; ingestion returns immediately | Kafka, partitioned by `ad_id` |
| **Decouple ingest from processing** | Background async consumer drains the stream at its own pace | Kafka + Flink |
| **Limit lost clicks** | `XACK` only after counting; unflushed minutes are retried. Crash recovery of pending entries is not built (see [Known limitations](#known-limitations)) | Kafka offsets + Flink checkpoints |
| **Limit double counting** | Impression-ID dedup for 24 hours; HMAC rejects forged clicks; flush upserts overwrite totals | Same pattern, bloom filter at scale |
| **Low-latency reads** | Recent windows from Redis sorted sets; older from indexed Postgres | OLAP store (ClickHouse / Druid / Pinot) |
| **Real-time-ish metrics** | Counts appear once the worker reads the event; Postgres is updated later, after the minute closes | Flink windowing + watermarks |
| **Scalability** | Single node sized for demo traffic | Horizontal: sharding, partitioning, load balancer |

---

## Program flow

### 1. Serve (impression creation)
1. The landing page calls `GET /ads` for all four ads. The simulator calls `GET /ads/serve` for one random ad.
2. For each ad, generate `impression_id = uuid4()` and `sig = HMAC-SHA256(SECRET_KEY, "impression_id:ad_id")`.
3. `XADD impressions` with `{ad_id}`.
4. Return the image and a `click_url` holding `ad_id`, `impression_id`, and `sig`.

### 2. Click ingestion (hot path)
1. **Verify HMAC** — mismatch → `403`.
2. **Dedup** — `SET imp:{impression_id} "" NX EX 86400`. If the key exists, return `202` without counting.
3. **`XADD clicks`** with `{ad_id, impression_id}`.
4. Return `202 Accepted`.

### 3. Aggregation (separate worker process, two concurrent loops)
**Drain loop**
1. `XREADGROUP` reads up to 10 new entries per stream from `clicks` and `impressions`.
2. The minute comes from the stream ID's timestamp (when Redis received the event).
3. `ZINCRBY` adds 1 to `ad_clicks:{minute}` or `ad_impressions:{minute}`; the minute is added to `pending_minutes`; the bucket's 1-hour TTL is refreshed.
4. `XACK` the entry. This happens before the Postgres flush.

**Flush loop** (every 10 seconds)
1. Find pending minutes that ended at least 90 seconds ago.
2. Upsert each ad's totals into `click_metric` on `(ad_id, minute_bucket)`. Totals overwrite, so a repeat flush is safe.
3. Remove the minute from `pending_minutes` after the commit. On failure it stays and is retried.

### 4. Query (analytics)
1. `GET /ads/{ad_id}/metrics?from=&to=`.
2. Load every saved minute in range from Postgres.
3. For each minute, use the Redis count if present, otherwise Postgres, otherwise 0.
4. Return one point per minute with clicks, impressions, and CTR.

### Known limitations
- **Crash recovery:** the worker reads only new entries (`>`), so entries left unacknowledged by a crash are never retried.
- **Counting and acknowledging are separate steps:** retrying without a fix for this could double-count.
- **Dedup and `XADD` are separate steps:** a crash between them loses that click.
- **Signed links do not expire:** a link replayed after the 24-hour dedup window counts again.
- **Long Postgres outage:** Redis buckets expire after 1 hour, so unflushed minutes can be lost.
- **Trimming:** streams keep about 10,000 entries, so a large enough worker backlog can drop unread events.

---

## Technologies and packages

| Package | Role in this project |
|---|---|
| **fastapi** / **starlette** | Async REST API: `/ads/serve`, `/click`, `/metrics` |
| **uvicorn** (+ **uvloop**, **httptools**) | ASGI server running the app; uvloop/httptools for throughput |
| **fastapi-cli** | Provides the `fastapi dev` / `fastapi run` commands (installed via `fastapi[standard]`) |
| **pydantic** / **pydantic-settings** | Request/response validation; typed config from `.env` |
| **python-dotenv** | Loads `.env`, including (`SECRET_KEY`, `DATABASE_URL`, `REDIS_URL`) |
| **redis** (`redis.asyncio`) | All three Redis roles: Streams, Sorted Sets, dedup keys |
| **SQLAlchemy** (async) | ORM for `Ad` and `ClickMetric` |
| **asyncpg** | Async PostgreSQL driver under SQLAlchemy |
| **greenlet** | Required bridge for async SQLAlchemy |
| **alembic** (+ **mako**) | Schema migrations |
| **anyio** | Async foundation under FastAPI/httpx |
| **pytest** / **pytest-asyncio** / **httpx** | Async test suite; in-process API testing |
| **hmac** / **hashlib** (stdlib) or **itsdangerous** | Impression signing/verification |
| **Docker Compose** | Runs FastAPI app + Redis + PostgreSQL as one stack |

The API stack was installed with `fastapi[standard]`, which also bundles **python-multipart**, **jinja2**, and **email-validator**. These backend-only endpoints don't currently use them — they're present as part of the standard bundle and available if needed later.

Frontend is intentionally minimal (a clickable ad + an analytics chart page) — this is a backend showcase, not a UI project.

---

## Tradeoffs at portfolio scale

Every "heavy" component from the production design is deliberately replaced with a single-node equivalent. The point is to demonstrate the *patterns* and the *judgment*, not to operate distributed infrastructure for demo traffic.

### Redis Streams instead of Kafka
Redis Streams gives the same model that matters here — append-only log, consumer groups, per-consumer offsets, and acknowledgements, with support for replaying unacknowledged messages (not used here) — on a single node with no cluster to operate. Kafka's wins (multi-broker durability, partitioned horizontal scale, huge retention) are irrelevant at demo volume.
**At scale:** Redis Streams → Kafka, partitioned by `ad_id`.

### Hand-rolled async consumer instead of Flink
A ~100-line asyncio consumer (`XREADGROUP` → `ZINCRBY` → `XACK`, with a separate flush loop) covers the windowing this project needs, and makes the windowing logic explicit and explainable rather than hidden behind a framework. Flink is a JVM cluster (JobManager + TaskManagers) built for millions of events/sec with distributed checkpointing — overkill that would also drag the design back toward Kafka and blow the single-node deploy budget.
**At scale:** async consumer → Flink with windowing + watermarks for out-of-order events.

### PostgreSQL instead of an OLAP store
With a unique index on `(ad_id, minute_bucket)`, Postgres answers per-ad/per-minute range queries instantly at this volume — it *is* the OLAP layer here. Columnar analytics stores earn their keep over billions of rows, not thousands.
**At scale:** rollup table → ClickHouse / Druid / Pinot.

### No load balancer
A single Uvicorn process handles demo traffic. A load balancer only matters once you run multiple app replicas for availability/throughput.
**At scale:** add a load balancer in front of N stateless FastAPI replicas (the app holds no local state — all state is in Redis/Postgres — so it scales horizontally cleanly).

### No sharding / Redis Cluster
One Redis node holds the stream, sorted sets, and dedup keys. Sharding splits keys across nodes for capacity this project will never reach.
**At scale:** shard/partition by `ad_id` (same key as Kafka partitioning) so each ad's clicks, counters, and dedup state colocate and stay ordered.

### Dedup keys instead of a bloom filter
One exact Redis key per impression, with a TTL, is simple and correct at this scale. A bloom filter trades a tiny false-positive rate for large memory savings once impression volume is huge.
**At scale:** `SET imp:{id} NX EX` → Redis bloom filter (`BF.ADD`).

---

## Commands

```bash
# Activate venv
source venv/bin/activate

# Run the API
uvicorn app.main:app --reload

# Run the aggregation consumer (separate process)
python -m app.consumer

# Seed the ad table (idempotent; run once so click_metric's FK has ads)
python -m app.seed

# Tests
pytest
pytest tests/test_clicks.py -v

# Database migrations
alembic revision --autogenerate -m "describe change"
alembic upgrade head

# Bring up the full stack
docker compose up

# Freeze dependencies after any pip install
venv/bin/pip freeze > requirements.txt
```

### Inspecting state

```bash
# --- Redis (all via: docker compose exec redis redis-cli <cmd>) ---
SMEMBERS pending_minutes                 # minutes with unflushed data (flush to-do list)
KEYS 'ad_clicks:*'                       # which per-minute count buckets exist
ZRANGE ad_clicks:<minute> 0 -1 WITHSCORES  # a minute's counts (member=ad_id, score=clicks)
XLEN clicks                              # raw click-stream length
XRANGE clicks - +                        # dump the raw click stream
KEYS 'imp:*'                             # dedup markers (impression ids seen)
XINFO GROUPS clicks                      # consumer-group state
XPENDING clicks aggregators              # unacked (pending) stream entries

# --- Postgres (all via: docker compose exec postgres psql -U adclick -d adclick -c "<sql>") ---
\dt                                      # list tables
SELECT id, name FROM ad;                 # seeded ads
SELECT ad_id, minute_bucket, click_count FROM click_metric ORDER BY minute_bucket;  # roll-ups
```

## Environment variables (`.env`, not committed)

| Variable | Purpose |
|---|---|
| `SECRET_KEY` | HMAC signing of impressions |
| `DATABASE_URL` | PostgreSQL connection (`postgresql+asyncpg://...`) |
| `REDIS_URL` | Redis connection |
| `DEDUP_TTL` | Seconds an impression ID is remembered (default 86400) |
| `FLUSH_INTERVAL_SECONDS` | Seconds between flush checks (default 10) |
| `FLUSH_GRACE_SECONDS` | Wait after a minute ends before flushing it (default 90) |
| `REDIS_RETENTION_SECONDS` | Lifetime of a Redis minute bucket (default 3600) |
| `STREAM_MAXLEN` | Approximate cap on each stream (default 10000) |
| `CORS_ORIGINS` | Comma-separated frontend origins allowed to call the API |

---

## Build status

| Stage | Status |
|---|---|
| FastAPI app (`app/main.py`, lifespan-managed Redis, routers) | Done |
| Serve endpoint + HMAC impression signing | Done |
| Click ingestion (verify → dedup → XADD) | Done |
| Aggregation consumer (XREADGROUP → ZINCRBY sorted sets → XACK) | Done |
| Data model (`Ad`, `ClickMetric`) + Alembic migrations | Done |
| Consumer flush to Postgres (watermark) + sorted-set retention TTL | Done |
| Impression counting + CTR | Done |
| Metrics query — tiered read (Redis hot overlays Postgres cold) | Done |
| Stream trimming (bounded raw-event streams) | Done |
| Load simulator (`app/simulate.py`) | Done |
| React frontend — landing board + dashboard table + per-minute chart | Done |
| Full Docker Compose stack (app + consumer + Redis + Postgres) | Done |
| Async test suite (23 tests) | Done |
| **Deployed** — Vercel (frontend) + Railway (API, worker, Postgres, Redis) | Done |
| Click → destination `302` redirect | Not started (returns 202; deliberate) |
