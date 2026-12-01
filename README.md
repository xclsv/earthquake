# USGS Earthquake Data Pipeline

A learning data engineering project built on the public
[USGS Earthquake GeoJSON feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php).

The goal is to build a pipeline that ingests earthquake events in near real time,
handles late updates to already published events, and serves analytical marts
and a dashboard.

## Why this dataset

- Free, no API key, updated every minute
- Events are revised after publication (magnitude, location, review status),
  so the pipeline has to deal with upserts, deduplication and late-arriving data
- Historical data available via the FDSN Event API for backfill

## Status

Stage 2 in progress: dbt models and a Metabase dashboard are ready, next: running dbt from Airflow.

## Dashboard

![Metabase dashboard](docs/images/dashboard.png)

Daily earthquakes, M4.5+ events and a map of strong earthquakes
over the last 30 days. Built in Metabase on top of the dbt marts.

## Roadmap

- [x] Stage 0: Explore the data with DuckDB
- [x] Stage 1: Batch ingestion with Airflow + Postgres
  - [x] Prototype idempotent upsert in DuckDB
  - [x] Postgres in Docker
  - [x] Loader for Postgres
  - [x] Airflow in Docker
  - [x] Airflow DAG for incremental loading
  - [x] Backfill via FDSN API
  - [x] Raw storage in S3-compatible object storage (RustFS)
- [ ] Stage 2: dbt models, data tests, Metabase dashboard 🚧 *in progress*
  - [x] dbt project and staging model
  - [x] Data tests and source freshness
  - [x] Daily events and data quality marts
  - [x] Metabase dashboard
  - [ ] Data quality mart by network
  - [ ] Run dbt from Airflow
- [ ] Stage 3: Streaming ingestion with Kafka (producer + consumer)
- [ ] Stage 4: Daily reconciliation of late updates, pipeline monitoring

## Current architecture

```mermaid
flowchart TB
    feed["USGS feed<br/>all_day, every 15 min"]
    fdsn["FDSN Event API<br/>monthly + backfill"]

    subgraph docker["Docker Compose"]
        subgraph airflow["Airflow (standalone, LocalExecutor) · :8080"]
            inc["earthquake_incremental<br/>every 15 min"]
            mon["earthquake_monthly<br/>1st of month + catchup"]
        end
        rustfs[("RustFS (S3 API) · :9000 / :9001<br/>bucket earthquake-raw<br/>raw GeoJSON")]
        subgraph pg["Postgres · :5432"]
            raw[("public.earthquake_events<br/>loaded events")]
            analytics[("analytics<br/>staging + marts")]
            meta[("airflow, metabase<br/>metadata DBs")]
        end
        metabase["Metabase · :3000<br/>reads analytics only"]
    end

    dbt["dbt<br/>runs locally for now"]

    feed --> inc
    fdsn --> mon
    inc -- fetch --> rustfs
    mon -- fetch --> rustfs
    rustfs -- load --> raw
    raw --> dbt --> analytics
    analytics --> metabase
```

- Every 15 minutes, the `earthquake_incremental` DAG fetches the `all_day`
  feed, stores the raw response in object storage and loads it into Postgres.
- Raw responses are stored unchanged in RustFS, an S3-compatible object
  storage, under keys like `usgs/feed/all_day/2026-11-27T10-15-03Z.geojson`
  and `usgs/fdsn/2024-01-01_2024-02-01.geojson`. Tasks pass object keys
  to each other, not local file paths.
- Airflow runs all its components in a single container (`airflow standalone`)
  with LocalExecutor — no Celery or Redis needed at this scale.
- One Postgres instance hosts two databases: pipeline data and Airflow
  metadata are kept separate.
- `dags/`, `pipeline/` and `data/` are mounted into the Airflow container,
  so code changes are picked up without rebuilding. Python dependencies
  are installed into a custom image (`Dockerfile`, `requirements-airflow.txt`),
  so changing them requires `docker compose up -d --build`.
- The loader (`pipeline/load_snapshot.py`) writes to a temporary staging
  table and upserts into `earthquake_events` by `event_id`, only if the
  incoming version has a newer `updated_at`.
- dbt transforms the loaded events inside Postgres: a staging view with
  readable names and derived flags, and marts materialized as tables.
- Metabase reads only the `analytics` schema, so dashboards are built
  on tested dbt models, not on raw tables. Dashboards are stored in the
  Metabase application database, not in git; calculation logic lives in dbt.

## Pipelines

Both DAGs share the same loader, so all events end up in one table
regardless of where they came from.

### `earthquake_incremental`

- Runs every 15 minutes.
- Fetches the `all_day` feed, stores the raw response in object storage
  and upserts it into Postgres.
- Keeps the table close to real time: new events appear within minutes.

### `earthquake_monthly`

- Runs on the 1st of every month and loads the previous full month
  from the FDSN Event API. Stores the raw response in object storage.
- With `catchup=True` and `start_date` set to February 2024, it also
  backfills the history: Airflow creates one run per missed month,
  starting from January 2024.
- Reloading a whole month picks up late revisions that the incremental
  DAG may have missed after events left its 24-hour window.
- Before downloading, it checks the number of events via the API `count`
  method and fails with a clear error if a month exceeds the API limit
  of 20,000 events.

## Data models (dbt)

    public.earthquake_events      source, loaded by Airflow
            ▼
    stg_earthquake_events         view: renamed columns, flags
                                  (is_earthquake, is_m45_plus, magnitude_class)
            ▼
    mart_daily_events             table: event counts per day (UTC)
    mart_data_quality             table: reviewed share and update delay per day

![dbt lineage graph](docs/images/dbt_lineage.png)

*Lineage graph from `dbt docs`: source → staging → marts.*

- Staging keeps one row per event and does not filter: marts decide
  which event types they need.
- Tests: unique and not-null keys, accepted values for statuses, event
  types and magnitude classes, coordinate ranges, source freshness, and
  a reconciliation test between the daily mart and staging.

## How to run

Requirements: Docker (with at least 4 GB of memory available), Python 3.

1. Create `.env` from the template and fill in the passwords
   for Postgres and object storage:

       cp .env.example .env

2. Start Postgres, RustFS and Airflow:

       docker compose up -d

   The first start takes a couple of minutes while Airflow initializes
   its database.

3. Open the UIs:
   - Airflow: http://localhost:8080 (login is disabled for local development)
   - RustFS console: http://localhost:9001 (log in with `S3_ACCESS_KEY`
     and `S3_SECRET_KEY` from `.env`)

4. (Optional) Load a feed snapshot manually from your machine:

       python -m venv .venv
       source .venv/bin/activate
       pip install -r requirements.txt
       mkdir -p data
       curl -o data/snapshot.geojson \
         https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_month.geojson
       python pipeline/load_snapshot.py data/snapshot.geojson

5. Build dbt models and run tests:

       cd earthquake_dbt
       set -a; source ../.env; set +a
       dbt build

   dbt does not read `.env` itself, so the variables are exported first.

6. Open Metabase at http://localhost:3000, create an admin account and
   connect the database: host `postgres`, port `5432`, database
   `earthquake`, credentials from `.env`, schemas: only `analytics`.

Recommended after the first start: load the all_month feed once to fill the current month (see Design decisions).

To recreate everything from scratch (deletes all data):

    docker compose down -v
    docker compose up -d

## Project structure

    dags/                     When and in what order: Airflow DAGs
    pipeline/                 What is done: fetching, storage, loading
    exploration/              Data exploration and DuckDB prototype (not used by the pipeline)
    sql/                      Database schema and init scripts
    docker-compose.yml        Postgres, RustFS and Airflow
    Dockerfile                Airflow image with pipeline dependencies
    requirements-airflow.txt  Python dependencies for the Airflow image
    requirements.txt          Python dependencies for local scripts
    .env.example              Template for passwords and connection settings
    earthquake_dbt/           dbt project: staging models, marts, tests
    docs/images/              Screenshots for README

## Design decisions

- **Idempotent loading.** `event_id` is the primary key. An existing row
  is overwritten only when the incoming version has a newer `updated_at`,
  so repeated loads are a no-op and an older version never overwrites
  a newer one.
- **Each load is a single transaction** via a temporary staging table.
  The loader reports inserted, updated and unchanged rows.
- **No deletions.** The feed is a sliding window, not a source of truth
  for deletions: events leaving the window are kept.
- **Object storage instead of local disk** decouples storage from compute,
  as in production pipelines. On a single machine, local disk would be enough.
- **RustFS instead of MinIO.** MinIO stopped publishing community Docker
  images in 2025, and its repository was archived. RustFS is an actively
  maintained S3-compatible alternative under Apache 2.0.
- **Gap on a fresh start.** ... (перенеси свой абзац как есть)
- **Each monthly run is tied to its logical date** ... (как есть)
- **The busiest month so far** ... (как есть)

**Assumption:** USGS bumps `updated` whenever an event changes. Rows with
the same `updated_at` but different field values would not be updated.

**Verification**

| Check | Expected | Result |
|---|---|---|
| New rows after loading snapshot 2 | = new events from comparison | ✅ 60 |
| Rows with `last_loaded_at > first_seen_at` | = updated events from comparison | ✅ 10 |
| Dropped events | still present in the table | ✅ |
| Loading snapshot 2 again | 0 new rows, 0 updated rows | ✅ |

Reproduce:

    python exploration/create_db.py
    python exploration/load_snapshot.py data/snapshot_1.geojson
    python exploration/load_snapshot.py data/snapshot_2.geojson

## Findings

- DuckDB's `read_json_auto` detects the GeoJSON structure differently than expected
  (it unnests `features` automatically), so parsing is done explicitly to keep
  the schema stable.
- Events are revised after publication. In a snapshot of the `all_month`
  feed taken on 2026-11-24, 21.3% of events were still `automatic`, and the
  median time between an event and its last update was 44+ hours for
  `reviewed` events. Run `python exploration/explore.py` to see current values.
- Over almost three years of history, USGS reports 15 event types, not 6 as seen in a single month. The event_type test warns about unknown types instead of failing, since new types are expected rather than errors.
- **Review progress depends on the network, not only on the event age.**
  In late November 2026, events from the `nc` network (Northern California)
  were still 0% reviewed after a week, while `ci`, `tx`, `us` reached 100%
  within days. Alaska (`ak`) reviewed Nov 24–25 (96–97%) before Nov 21–23
  (6–34%), so reviews are not processed in date order. A single daily
  "reviewed %" is misleading; it should be broken down by network.

### Comparing two snapshots of the feed

Two snapshots of the `all_month` feed were compared by event `id`
(feed generation time from `metadata.generated`):

| Snapshot | Generated (UTC)  |
|----------|------------------|
| 1        | 2026-11-24 10:14 |
| 2        | 2026-11-24 14:02 |

| Category        | Events |
|-----------------|--------|
| New             | 60     |
| Dropped         | 36     |
| Updated         | 10     |
| Magnitude changed | 3    |

Takeaways:
- New and updated events require an upsert keyed by `id`, applied only
  when `updated` is newer than the stored version.
- The feed is a sliding window, not a source of truth for deletions:
  events leaving the window must be kept in storage.

### Prototype: loading snapshots with an idempotent upsert

Before building the Airflow pipeline, the loading logic was prototyped
in DuckDB on the two feed snapshots.

**How it works**

1. Python flattens each GeoJSON feature into a plain record
   (properties, coordinates, `ids`/`sources` split into lists).
2. Records go to a staging table.
3. A single SQL statement casts types (epoch ms → `timestamptz`,
   0/1 → `boolean`) and upserts into `earthquake_events`.