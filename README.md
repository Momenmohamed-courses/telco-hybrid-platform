# Telecom Churn Hybrid Data & ML Platform

An end-to-end platform that predicts which telecom customers are about to leave (churn).
It combines a **daily batch pipeline** (historical files → cleaned data → customer features)
with a **live streaming pipeline** (events → Kafka → Spark Streaming), scores customers with a
trained model, and serves the results through a **FastAPI** service and a **Streamlit** screen.

> Route / Production AI Engineering — Assignment 05.
> Everything runs locally with Docker Compose.

---

## Contents

1. [The problem](#1-the-problem)
2. [The data](#2-the-data)
3. [Architecture](#3-architecture)
4. [Components, one by one](#4-components-one-by-one)
5. [Key design decisions](#5-key-design-decisions)
6. [How to run everything](#6-how-to-run-everything)
7. [Where to look](#7-where-to-look)
8. [Model results](#8-model-results)
9. [Tests, code quality, CI](#9-tests-code-quality-ci)
10. [Known limitations and future work](#10-known-limitations-and-future-work)
11. [Troubleshooting (lessons learned)](#11-troubleshooting-lessons-learned)
12. [Project structure](#12-project-structure)
13. [Evidence](#13-evidence)

---

## 1. The problem

A telecom provider wants to find customers at risk of leaving, so the retention team can act
before they go. Customer behaviour is known from **daily activity files**, but warning signs also
happen **during the day** (an angry support call, a late payment). A batch-only system would only
see those tomorrow. This platform keeps the daily batch for history and adds a live lane so a
customer's risk can be refreshed within seconds.

---

## 2. The data

Synthetic data from the course starter (`data/source/`, committed to the repo).

| Source | One row = | Size | Arrives |
|---|---|---|---|
| `customer_profiles.csv` | one customer (who they are, plan, `churned` label) | 120,000 rows | full snapshot |
| `activity_YYYY-MM-DD.csv` | one thing a customer did that day | 12 files (Nov 9–20, 2026), 85,000 rows each | daily |
| Live events (Kafka) | one event happening now | stream | continuously |

**Profiles:** `customer_id, age, region, plan_type, contract_type, tenure_months, monthly_fee, autopay, churned`
**Activity:** `event_id, customer_id, activity_date, usage_minutes, data_gb, support_call, late_payment`
**Live event (JSON):**

```json
{"event_id": "evt-…", "customer_id": 1024, "event_type": "support",
 "usage_minutes": 0.0, "data_gb": 0.0, "created_at": "2026-12-07T09:30:00+00:00"}
```

`event_type` is `usage`, `support` or `late_payment`. `churned` exists only in the profiles
(the past outcome) and is **never** accepted in events or prediction requests.

**Core problem:** the model needs **one row per customer**, but activity has **many rows per
customer**. Gold summarizes them.

---

## 3. Architecture

```
                         BATCH LANE (daily, Airflow)
 data/source/*.csv
       │  validate_source   (scripts/validate_dataset.py)
       ▼
 data/bronze/  ── copy_to_bronze (pipeline/bronze.py) ── original files, unchanged, per date
       │
       ▼  batch_etl (spark/batch_etl.py, PySpark)
 data/silver/  ── clean Parquet per date + *_rejected tables with reject_reason
       │
       ▼  (spark/load_raw.py, Spark JDBC)
 PostgreSQL raw.customers, raw.daily_activity
       │
       ▼  dbt_build (dbt/telco)
 PostgreSQL analytics.customer_churn_features   ← GOLD: 1 row per customer
       │
       │                 STREAMING LANE (continuous, own service)
       │   kafka_demo/producer.py → Kafka topic telco.activity.raw
       │        → Spark Structured Streaming (spark/streaming_processor.py)
       │        → PostgreSQL raw.live_events
       │                     │
       ▼                     ▼
 ┌────────────────────────────────────────────┐
 │ Scoring (workers/scoring_worker.py)        │ ← champion model (artifacts/churn_model.joblib)
 │ fresh features = Gold + live events        │
 └────────────────────────────────────────────┘
       │  daily: all customers (Airflow task score_customers)
       │  live: customers with new events, every 30 s (scoring-worker service)
       ▼
 PostgreSQL serving.predictions  (1 latest row per customer + model_version + updated_at)
       │
       ▼
 FastAPI (app/main.py)  ──→  Streamlit (ui/streamlit_app.py)
   stored scores + fresh on-demand scores


                         ML LANE (manual, Airflow DAG 02)
 Gold → check_gold → feature selection (filter / wrapper / embedded) → train → artifacts/
```

**Four paths:**

| Path | Flow |
|---|---|
| A. Batch | CSV → Airflow → Bronze → PySpark Silver (Parquet) → PostgreSQL raw → dbt Gold |
| B. Streaming | producer → Kafka → Spark Structured Streaming → `raw.live_events` |
| C. ML + scoring | Gold → feature selection → training → saved model; Gold + live events + model → `serving.predictions` |
| D. Delivery | FastAPI (stored + fresh scores) → Streamlit |

### Docker services

| Service | Image | Port on your Mac | Runs |
|---|---|---|---|
| `postgres` | `postgres:16` | 5433 → 5432 | warehouse + Airflow metadata |
| `kafka` | `apache/kafka:4.0.0` | 9092 (inside Docker: `kafka:19092`) | event broker |
| `airflow` | `telco-platform` (our `Dockerfile`) | 8081 → 8080 | batch + training DAGs (`standalone`) |
| `streaming` | `telco-platform` | – | Kafka → `raw.live_events` |
| `scoring-worker` | `telco-platform` | – | re-scores customers with new events |
| `api` | `telco-serving` (`Dockerfile.serving`) | 8000 | FastAPI |
| `ui` | `telco-serving` | 8501 | Streamlit |

**Two images:**
- `Dockerfile` → **telco-platform** (~5 GB): Airflow 3.4.0 + Java 21 (copied from Eclipse Temurin) +
  PySpark 4.3.0 + scikit-learn 1.9.1 + dbt-postgres 1.11.0 in its own virtualenv.
- `Dockerfile.serving` → **telco-serving** (~500 MB): Python 3.12 slim + only what the API/UI need,
  pinned to the same versions as training (pandas 2.3.3, scikit-learn 1.9.1, joblib 1.6.0).

**Rule of thumb:** the Dockerfile says what is **installed**; docker-compose.yml says **how it runs**
(command, settings, ports, volumes, restart policy). One image can serve several services, each
with a different `command`.

### PostgreSQL schemas

| Schema | Tables | Filled by |
|---|---|---|
| `raw` | `customers`, `daily_activity`, `live_events` | Spark batch load, Spark Streaming |
| `analytics` | `stg_customers` (view), `stg_daily_activity` (view), `customer_churn_features` (table) | dbt |
| `serving` | `predictions` | scoring worker |

A separate database `airflow` (same server) holds Airflow's own records.
`infra/init.sql` creates only the schemas and the `airflow` database (it runs once, on an empty
database). Each table is created by the code that fills it (`CREATE TABLE IF NOT EXISTS`).

---

## 4. Components, one by one

### 4.1 Shared config — `app/config.py`
One place for every setting: folder paths (`SOURCE_DIR`, `BRONZE_DIR`, `SILVER_DIR`,
`CHECKPOINT_DIR`), model paths, the **12 model features** (`CATEGORICAL`, `NUMERIC`, `FEATURES`),
PostgreSQL settings (+ `JDBC_URL` for Spark), Kafka settings, and `connect_db()`.
Values come from environment variables with local defaults. `PROJECT_DIR` lets the same code
run inside Docker (`/opt/project`).

### 4.2 Source validation — `scripts/validate_dataset.py`
Runs before anything touches the data. Checks: exact columns, no empty files, unique
`customer_id`, `event_id` unique across **all** activity files, each file's dates match its name,
every activity customer exists in profiles. Prints row counts, lists **all** problems, exits with
code 1 on failure (so Airflow marks the task failed). Does not assume a fixed number of files.

### 4.3 Bronze — `pipeline/bronze.py`
`copy_to_bronze(run_date)` copies that day's activity file and the profiles snapshot, **byte for
byte**, into `data/bronze/<source>/date=<run_date>/`. Fails clearly if the day's file is missing
(before creating any folder). Re-running a date replaces the copy (idempotent).

### 4.4 Silver — `spark/batch_etl.py` (PySpark)
Reads Bronze as text, converts types with `try_cast` (bad values become null), adds a
`reject_reason` with an if/elif chain of rules, then splits:
- **clean rows** → `data/silver/activity|customers/date=…/` (Parquet), duplicates dropped
  (`event_id` for activity, `customer_id` for customers)
- **rejected rows + reason** → `data/silver/activity_rejected|customers_rejected/date=…/`

Rules: required fields present; minutes and data not negative; flags 0/1; region, plan and contract
from known lists (text is trimmed first); age 18–100; tenure and fee not negative.
Written with `mode("overwrite")` per date (idempotent). Spark runs with `local[*]`.

### 4.5 Load raw — `spark/load_raw.py`
Creates `raw.customers` and `raw.daily_activity` if needed, then writes Silver into PostgreSQL with
**Spark JDBC** (PostgreSQL driver 42.7.4):
- `raw.customers` → replaced each run (it is a full snapshot), with a `snapshot_date`
- `raw.daily_activity` → that date's rows are **deleted first**, then appended (other dates untouched)

### 4.6 Gold — dbt project `dbt/telco/`
- `models/sources.yml` declares `raw.customers` and `raw.daily_activity`
- `models/staging/stg_*.sql` → **views**, the "front door" to raw (one place to adapt if raw changes)
- `models/marts/customer_churn_features.sql` → **table**, one row per customer
- `models/schema.yml` → tests (unique/not null `customer_id`, not null features, accepted values
  for `region` and `churned`)
- `profiles.yml` reads the connection from environment variables (no secrets in Git)

**Feature definitions** (window = the 30 days up to `snapshot_date`):

| Feature | Definition |
|---|---|
| `snapshot_date` | latest `activity_date` in the data (2026-11-20) |
| `avg_daily_minutes`, `avg_daily_data_gb` | total in window ÷ number of days with data in the window (average per **calendar** day, so inactivity lowers it) |
| `support_calls_30d`, `late_payments_30d` | counts in the window |
| `days_since_last_activity` | `snapshot_date − last activity date`; **30** if no activity in the window |
| profile columns | copied from `raw.customers` |
| `churned` | kept as the label, never a model input |

Customers with no activity (15 of them) get 0 for averages and counts and 30 for recency.

### 4.7 Streaming — `kafka_demo/` + `spark/streaming_processor.py`
- `kafka_demo/setup_topics.py` creates `telco.activity.raw` (3 partitions; safe to re-run)
- `kafka_demo/producer.py` sends JSON events keyed by `customer_id` (so one customer's events stay in
  order in one partition), only for customers that exist in `raw.customers`.
  `--count`, `--customer-id`, `--pause` options.
- `spark/streaming_processor.py` reads the topic every **10 seconds** (micro-batches), unpacks the
  JSON, drops malformed events, derives `support_call` / `late_payment` from `event_type`, adds
  `processed_at`, and inserts into `raw.live_events` with **`ON CONFLICT (event_id) DO NOTHING`**.
  A **checkpoint** in `data/checkpoints/live_events` remembers the last processed offset, so a
  restart never loses or duplicates events. Uses only 2 cores (`local[2]`).
- Measured delay `processed_at − created_at`: about 2–3 seconds.

### 4.8 Model — `ml/`
| File | Job |
|---|---|
| `data.py` | load Gold, split features/label, **one shared** stratified 80/20 split (`random_state=42`) |
| `check_gold.py` | pre-training gate: not empty, columns present, unique customers, no empty features, both classes present |
| `feature_selection.py` | compares 3 methods on the 9 numeric features (training data only) and keeps features chosen by ≥ 2 of 3 → `artifacts/feature_selection.json` |
| `train.py` | pipeline (one-hot categories + scaled selected numbers + Logistic Regression `class_weight="balanced"`), evaluate on the test split, save `artifacts/churn_model.joblib` + `artifacts/metrics.json` with a `model_version` (training timestamp) |
| `model_service.py` | loads the model once (`lru_cache`), returns `prediction`, `churn_probability`, `risk_level`, `model_version` |
| `fresh_features.py` | the SQL that combines Gold + live events (shared by worker and API) |

**Feature selection methods:**
- **Filter:** mutual information (how much one feature alone tells about churn), top 5
- **Wrapper:** RFE with Logistic Regression (drop the weakest feature each round), top 5
- **Embedded:** L1 Logistic Regression (`l1_ratio=1.0`, `liblinear`, `C=0.001`) keeps features with non-zero weight

The model receives all 12 features and drops the unused ones (`remainder="drop"`), so callers always
send the same 12 fields even if selection changes.

**Risk levels:** Low < 0.30 ≤ Medium < 0.70 ≤ High.

### 4.9 Scoring — `workers/scoring_worker.py`
- **Fresh features** = Gold + live events stored after Gold's `snapshot_date`:
  live support calls and late payments are **added** to the 30-day counts; any live event sets
  `days_since_last_activity` to **0**; averages and profile fields stay as in Gold.
- Scores with `ml/model_service.predict` and **upserts** into `serving.predictions`
  (`ON CONFLICT (customer_id) DO UPDATE`).
- `--all` → score all 120,000 customers once (used by the batch DAG after dbt).
- default → loop every 30 s, re-scoring only customers with new live events (Docker service).

Example (real run): customer 1024 scored with Gold only → 0.64 Medium; after 2 live late payments
→ 0.73 **High**.

### 4.10 API — `app/main.py`, `app/schemas.py`
| Endpoint | Returns |
|---|---|
| `GET /health` | status + the model version being served |
| `POST /predict` | 12 features → `{"prediction", "churn_probability", "risk_level"}` |
| `GET /predictions/recent?limit=20` | latest stored scores (limit 1–500) |
| `GET /customers/{customer_id}/risk` | **fresh** score (Gold + live events), not saved; 404 if unknown |
| `GET /analytics/summary` | total customers, last update, count per risk level |

Requests are validated by Pydantic: `extra="forbid"` (so `churned` is rejected with 422), allowed
values for categories, ranges for numbers (e.g. age 18–100, recency 0–30).
Interactive docs: http://localhost:8000/docs

### 4.11 UI — `ui/streamlit_app.py`
Overview metrics, customer lookup (fresh risk, coloured by level), recently updated scores table,
and a "what if" form calling `/predict`. It only talks to the API (`API_URL`), never to the
database or the model file.

### 4.12 Airflow DAGs — `dags/`
**`01_batch_pipeline`** (daily, `retries=2`, `catchup=False`, `max_active_runs=1`):

```
validate_source → copy_to_bronze → batch_etl → dbt_build → score_customers
```

Each task runs the same CLI command used during development (BashOperator), e.g.
`python -m pipeline.bronze {{ ds }}`.

**`02_ml_training_pipeline`** (manual, `schedule=None`):

```
check_gold → select_features → train_model
```

Streaming is **not** in Airflow: an Airflow task must finish, a stream never does.

---

## 5. Key design decisions

| # | Decision | Alternative | Why |
|---|---|---|---|
| D-C | Keep Gold daily; store live events in a separate table and combine them at scoring time | Rebuild Gold on every event | Gold reads ~1M rows; events arrive many times per second. Combining is cheap and keeps scores fresh |
| D-D | Live events go through Kafka before the database | Producers write straight to the table | Nothing is lost if the database is down; events can be replayed; many consumers can read |
| D-F | Airflow runs only jobs that finish; streaming and the worker are long-running services with `restart: unless-stopped` | Run the stream inside an Airflow task | A never-ending task never reports success/failure and blocks the next run |
| D-I | Stored daily scores for everyone + fresh on-demand scores via FastAPI | Only stored, or compute everything per request | Lists stay instant; the customer on the phone gets today's warning signs |
| D-G | Train on demand (weekly in a real setup) from Gold only | Retrain daily automatically | Churn patterns change slowly and labels arrive late (see limitations: approval gate not automated yet) |

**Implementation choices worth remembering:**
- **Quarantine instead of flags:** Silver holds accepted rows only; bad rows go to `*_rejected`
  with a reason, so downstream readers are safe by default.
- **One date per run + backfill**, idempotent everywhere: Bronze overwrite, Silver overwrite,
  delete-then-append for activity, `ON CONFLICT` for events and predictions.
- **Learned steps only in training** (imputing, scaling, feature selection) to avoid leakage.
- **One feature logic** (`ml/fresh_features.py`) and **one prediction function**
  (`ml/model_service.py`) for worker and API → no training–serving skew.
- **Local simplifications** (documented on purpose): local folders instead of S3, one PostgreSQL
  server for warehouse + Airflow metadata (separate database), Airflow `standalone` (one container)
  instead of separate scheduler/API/processor containers, one Kafka broker with replication 1.
- Java in the Airflow image is copied from **Eclipse Temurin** (multi-stage build) because
  Debian's Java package shipped without a usable certificate store.

---

## 6. How to run everything

### Requirements
- Docker Desktop (8 GB memory recommended)
- [uv](https://docs.astral.sh/uv/) and Python 3.12 (uv installs it)
- Java 17+ only if you run Spark jobs **on your Mac** (not needed for Docker)

### 6.1 First-time setup

```bash
git clone https://github.com/Momenmohamed-courses/telco-hybrid-platform.git
cd telco-hybrid-platform
uv sync
cp .env.example .env
```

Edit `.env` and set `POSTGRES_USER=demo` and `POSTGRES_PASSWORD=demo`
(scripts run on your Mac use these defaults; Docker reads `.env`).

### 6.2 Start the infrastructure and create the topic

```bash
docker compose up -d postgres kafka
uv run python -m kafka_demo.setup_topics
docker compose up -d --build
docker compose ps        # 7 services should be Up
```

Airflow UI: http://localhost:8081 (no login locally).

### 6.3 Load the 12 days of history (backfill)

```bash
docker compose exec airflow airflow dags unpause 01_batch_pipeline
docker compose exec airflow airflow backfill create --dag-id 01_batch_pipeline \
  --from-date 2026-11-09 --to-date 2026-11-20 --max-active-runs 1
```

- `--max-active-runs 1` is important: a backfill's default is 10 runs at once, which overloads Spark.
- After unpausing, Airflow also creates today's scheduled run. It fails at `copy_to_bronze`
  because there is no file for today — expected behaviour (missing file → clear failure).

Check: `raw.daily_activity` should have 12 × 85,000 rows and `serving.predictions` 120,000.

### 6.4 Train the model (optional — a trained model is committed)

```bash
docker compose exec airflow airflow dags unpause 02_ml_training_pipeline
docker compose exec airflow airflow dags trigger 02_ml_training_pipeline
docker compose restart api scoring-worker   # pick up the new model
```

### 6.5 Send live events and watch the risk change

```bash
uv run python -m kafka_demo.producer --count 3 --customer-id 1024 --pause 0.5
curl -s localhost:8000/customers/1024/risk
```

Within ~10 s the events are in `raw.live_events`; within ~30 s the worker updates
`serving.predictions`.

### 6.6 Running pieces by hand (development)

```bash
uv run python -m scripts.validate_dataset
uv run python -m pipeline.bronze 2026-11-09
uv run python -m spark.batch_etl 2026-11-09
uv run dbt build --project-dir dbt/telco --profiles-dir dbt/telco
uv run python -m ml.check_gold
uv run python -m ml.feature_selection
uv run python -m ml.train
uv run python -m workers.scoring_worker --all
uv run uvicorn app.main:app --reload --port 8000
uv run streamlit run ui/streamlit_app.py
```

### 6.7 Stop / reset

```bash
docker compose down        # stop, keep data
docker compose down -v     # stop and DELETE all data (database + Kafka)
```

---

## 7. Where to look

| What | Where |
|---|---|
| Airflow | http://localhost:8081 |
| API docs | http://localhost:8000/docs |
| Streamlit | http://localhost:8501 |
| Database | `docker compose exec postgres psql -U demo -d telco` |

Useful queries:

```sql
-- all our tables and views
SELECT table_schema, table_name, table_type FROM information_schema.tables
WHERE table_schema IN ('raw', 'analytics', 'serving') ORDER BY 1, 2;

-- rows per loaded day
SELECT activity_date, COUNT(*) FROM raw.daily_activity GROUP BY 1 ORDER BY 1;

-- live events and their delay
SELECT customer_id, event_type, support_call, late_payment,
       processed_at - created_at AS delay
FROM raw.live_events ORDER BY created_at DESC LIMIT 10;

-- risk distribution
SELECT risk_level, COUNT(*) FROM serving.predictions GROUP BY 1;
```

---

## 8. Model results

Split: 96,000 train / 24,000 test (stratified, churn rate 17.0%).

| Metric | Value |
|---|---|
| Accuracy | 0.588 |
| Precision | 0.230 |
| **Recall** | **0.606** |
| F1 | 0.333 |
| ROC AUC | 0.631 |

Features used: `region`, `plan_type`, `contract_type` + selected numbers `tenure_months`,
`monthly_fee`, `autopay`, `late_payments_30d`.

| Numeric feature | Filter | Wrapper | Embedded | Votes | Kept |
|---|---|---|---|---|---|
| tenure_months | ✓ | ✓ | ✓ | 3 | ✓ |
| autopay | ✓ | ✓ | ✓ | 3 | ✓ |
| late_payments_30d | ✓ | ✓ | ✓ | 3 | ✓ |
| monthly_fee |  | ✓ | ✓ | 2 | ✓ |
| age | ✓ |  |  | 1 |  |
| avg_daily_minutes |  | ✓ |  | 1 |  |
| days_since_last_activity | ✓ |  |  | 1 |  |
| avg_daily_data_gb, support_calls_30d |  |  |  | 0 |  |

Recall is prioritized: missing a churner costs a customer, a false alarm costs one call.
The numbers are modest because the data is synthetic with weak signals; the assignment grades the
platform, not the accuracy. Retraining on the same data reproduces the same model (fixed seed).

---

## 9. Tests, code quality, CI

```bash
uv run pytest -v                 # 19 tests, no database or Kafka needed
uv run ruff check .              # lint
uv run black --check .           # formatting
uv run pre-commit install        # run Ruff + Black before every commit
```

| Test file | Covers |
|---|---|
| `tests/test_risk_level.py` | threshold edges (0.29 / 0.30 / 0.69 / 0.70) |
| `tests/test_validate_dataset.py` | validator: good data, missing column, duplicate customer, wrong date, unknown customer |
| `tests/test_check_gold.py` | Gold gate: good, empty, one class + empty value |
| `tests/test_feature_selection.py` | vote counting |
| `tests/test_api.py` | `/health`, `/predict` OK, `churned` → 422, unknown region → 422 |

**CI** (`.github/workflows/ci.yml`) runs on every push, pull request, or manually:
`uv sync --locked` → Ruff → Black check → pytest.

Manually verified (not in CI because they need running services): idempotent re-runs, backfill,
dbt tests failing on bad data, stream restart without duplicates, malformed event skipped, crash →
automatic restart, API 404/422 cases.

---

## 10. Known limitations and future work

**Limitations**
- **91% of customers are "Medium".** `class_weight="balanced"` pushes probabilities toward 0.5 and
  the signals are weak. Probability **calibration** would give more honest percentages.
- **Live support calls don't change the score today.** Feature selection dropped
  `support_calls_30d` and `days_since_last_activity`; only live **late payments** affect the model.
  The fresh values are still computed, so a future model using them works without code changes.
- **Malformed stream messages are dropped silently.** A dead-letter topic would keep them for
  investigation (the streaming version of the Silver quarantine).
- **No automatic approval gate.** Training always saves the new model; the champion/challenger rule
  (recall ≥ champion, precision ≥ minimum) is designed but not automated.
- Averages (`avg_daily_*`) are not refreshed by live events.
- Every day the scheduled batch run fails because no new source file exists (demo data ends Nov 20).

**Future extensions**
Model registry (e.g. MLflow) · data versioning · feature store · monitoring/drift alerts ·
S3 instead of local folders · separate Airflow components and metadata database ·
secrets manager · multi-broker Kafka · Spark cluster.


## 11. Project structure

```
telco-hybrid-platform/
├── app/                    config.py · schemas.py · main.py (FastAPI)
├── scripts/                validate_dataset.py
├── pipeline/               bronze.py
├── spark/                  batch_etl.py · load_raw.py · streaming_processor.py
├── dbt/telco/              dbt_project.yml · profiles.yml · models/{sources,schema}.yml
│                           models/staging/stg_*.sql · models/marts/customer_churn_features.sql
├── dags/                   01_batch_pipeline.py · 02_ml_training_pipeline.py
├── ml/                     data.py · check_gold.py · feature_selection.py · train.py
│                           model_service.py · fresh_features.py
├── kafka_demo/             setup_topics.py · producer.py
├── workers/                scoring_worker.py
├── ui/                     streamlit_app.py
├── tests/                  19 tests
├── infra/                  init.sql
├── artifacts/              churn_model.joblib · metrics.json · feature_selection.json
├── data/source/            provided CSVs (bronze/, silver/, checkpoints/ are generated, git-ignored)
├── evidence/               screenshots and outputs for the submission
├── Dockerfile              telco-platform image
├── Dockerfile.serving      telco-serving image
├── docker-compose.yml      7 services
├── .github/workflows/ci.yml
├── .pre-commit-config.yaml
├── pyproject.toml · uv.lock · .python-version
└── .env.example
```



