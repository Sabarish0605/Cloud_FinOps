# Software Requirements Specification (SRS)
## Cloud FinOps Cost Anomaly Pipeline & Data-Split Observability Platform

**Version:** 1.0  
**Date:** 2026-12-14  
**Repository:** `Cloud_FinOps`

---

## 1. Introduction

### 1.1 Purpose
This Software Requirements Specification (SRS) defines the architecture, functional and non-functional requirements, data model, folder structure, API surface, and module-level code behavior for the **Cloud FinOps Cost Anomaly Pipeline**.

The system simulates cloud API usage telemetry, streams events through Apache Kafka, validates and splits incoming records by their data nature in an ETL pipeline (callable both via Apache Airflow and an interactive web dashboard), stores categorized records in MySQL 8.4, detects 5-minute spend/error anomalies against team budgets, and provides a browser-based observability and control dashboard without requiring manual SQL queries.

### 1.2 Scope
- **Synthetic Event Generation:** Emits normal and anomalous API usage events (`normal` vs `anomaly` scenarios) controlled dynamically via MySQL (`pipeline_control`).
- **Stream Buffering:** Buffers events in Apache Kafka topic `api-usage-logs`.
- **ETL Classification & Storage Splitting:** Validates, deduplicates, quarantines malformed payloads, detects cost/error anomalies, and records batch reconciliation audits.
- **Orchestration:** Scheduled every 5 minutes via Apache Airflow (`cloud_finops_pipeline`) and optionally auto-triggered every 15 seconds or on demand from the Flask dashboard.
- **Web Observability & Control UI:** Visualizes pipeline data routing, per-service budget consumption, error rates, trends, and live MySQL tables at `http://localhost:5000`.
- **One-Click Windows Startup:** Launches Docker Desktop (if needed), starts all containers, waits for readiness, and opens the dashboard via `start.bat`.

> **Note:** All telemetry events and USD costs are synthetic and used strictly for local learning and demonstration; no real cloud billing accounts are connected.

---

## 2. System Architecture & Data Flow

```mermaid
flowchart LR
    U["User / Browser UI (http://localhost:5000)"] -->|Toggle Normal / Anomaly| PC["MySQL: pipeline_control"]
    U -->|Inject Test Events| K["Kafka: api-usage-logs"]
    U -->|Run ETL / Auto-ETL 15s| C["ETL Consumer (app/consumer.py)"]
    AF["Airflow DAG (*/5 * * * *)"] -->|BashOperator| C
    P["Producer (app/producer.py)"] -->|Reads mode every 5s| PC
    P -->|Emits event every 0.5s| K
    K -->|Polls batch| C
    C -->|Valid & unique| AU["MySQL: api_usage"]
    C -->|Invalid / malformed| RE["MySQL: rejected_events"]
    C -->|Existing event_id| DUP["Dropped (Duplicate Count)"]
    AU -->|5-min spend > 20% budget OR 5xx > 10%| CA["MySQL: cost_anomaly_alerts"]
    C -->|Batch totals & quality_pass| ERA["MySQL: etl_run_audit"]
    D["Dashboard Backend (app/dashboard.py)"] -->|Queries metrics & tables| AU
    D --> RE
    D --> CA
    D --> ERA
    D --> PC
```

### 2.1 Runtime Services (`docker-compose.yml`)

| Service | Image / Runtime | Port(s) | Purpose |
|---|---|---|---|
| `mysql` | `mysql:8.4` | `3306:3306` | Persistent relational store (`finops` database) with auto-init scripts |
| `kafka` | `apache/kafka:3.9.0` (KRaft mode) | `9092:9092` | Message broker hosting topic `api-usage-logs` |
| `producer` | `python:3.11-slim` | — | Continuous event generator (`app/producer.py`), reads mode from `pipeline_control` |
| `consumer` | `python:3.11-slim` | — | One-shot startup ETL batch runner (`app/consumer.py`) |
| `airflow` | `apache/airflow:2.10.5-python3.11` | `8080:8080` | Scheduled DAG runner (`dags/finops_pipeline.py`) |
| `dashboard` | `python:3.11-slim` (Flask 3.1.0) | `5000:5000` | Web UI, REST API, Auto-ETL worker, and test event injector (`app/dashboard.py`) |

---

## 3. Repository Folder Structure

```text
Cloud_FinOps/
├── .gitignore                  # Ignores .env, .venv/, __pycache__/, *.pyc
├── docker-compose.yml          # Multi-container orchestration for MySQL, Kafka, Producer, Consumer, Airflow, Dashboard
├── README.md                   # Quickstart and demo instructions
├── schema.sql                  # Full MySQL DDL dump for all 7 tables
├── seed.sql                    # Initial seed data for teams, services, and pipeline_control
├── start.bat                   # Windows one-click startup script (Docker + Compose + Dashboard)
├── SRS.md                      # End-to-end Software Requirements Specification (this file)
├── app/
│   ├── db.py                   # Shared MySQL connection, wait loop, and idempotent schema/seed initializer
│   ├── producer.py             # Synthetic Kafka event producer with dynamic scenario switching & heartbeat
│   ├── consumer.py             # Kafka-to-MySQL ETL classifier, deduplicator, anomaly detector, and audit logger
│   ├── dashboard.py            # Flask backend API, background Auto-ETL worker, and test-event injector
│   └── templates/
│       └── dashboard.html      # Single-page visual dashboard (SVG flow diagram, meters, charts, table explorer)
└── dags/
    └── finops_pipeline.py      # Airflow DAG (`cloud_finops_pipeline`) invoking `python /opt/airflow/app/consumer.py`
```

---

## 4. Functional Requirements

### FR-1: Synthetic Telemetry Production
- **FR-1.1:** `app/producer.py` shall emit one JSON event every `0.5` seconds to Kafka topic `api-usage-logs` across four `(team_id, service_id)` pairs:
  - `("TEAM_PAYMENTS", "fraud-scorer-api")`
  - `("TEAM_PAYMENTS", "checkout-api")`
  - `("TEAM_IDENTITY", "login-api")`
  - `("TEAM_GROWTH", "recommendation-api")`
- **FR-1.2:** Every 5 seconds, the producer shall query `pipeline_control` (`control_id = 1`) for the active `scenario` (`normal` or `anomaly`) and update `producer_last_seen` and `producer_sent_count`.
- **FR-1.3:** In `normal` mode, all services generate `latency_ms` in `[20, 350]`, `cost_usd` in `[0.001, 0.006]`, and HTTP status `200`/`500` with weights `[99, 1]`.
- **FR-1.4:** In `anomaly` mode, `fraud-scorer-api` generates `latency_ms` in `[1500, 4000]`, `cost_usd` in `[0.35, 0.50]`, and HTTP status `200`/`500` with weights `[60, 40]`, while other services remain normal.

### FR-2: Event Validation & Data-Nature Splitting
`app/consumer.py` (`run_etl_batch`) shall consume pending Kafka records in batches (`max_records=10000`, consumer group `finops-etl-v1`, manual offset commit) and classify each raw message into exactly one of three mutually exclusive outcomes:
1. **Clean (`api_usage`):**
   - Valid UTF-8 JSON object containing all required fields: `event_id`, `event_ts`, `team_id`, `service_id`, `latency_ms`, `status_code`, `cost_usd`.
   - `event_ts` must be ISO-8601 with timezone (normalized to UTC naive `datetime`).
   - `latency_ms >= 0`, `100 <= status_code <= 599`, `cost_usd` finite and `>= 0`.
   - `team_id` exists in `teams`, `service_id` exists in `services`, and `services.team_id == team_id`.
   - `event_id` does not already exist in `api_usage`.
2. **Duplicate (Dropped / Counted in `etl_run_audit.duplicate_count`):**
   - Passes schema/domain validation, but `event_id` already exists in `api_usage`. Not re-inserted, preventing double-counting.
3. **Rejected (`rejected_events`):**
   - Fails JSON decoding, type parsing, field presence, range checks, timezone presence, or team/service ownership checks. Stored with `event_id` (if present, truncated to 36 chars), `raw_payload` (JSON), and `rejection_reason` (truncated to 255 chars).

### FR-3: Cost & Error Anomaly Detection
- **FR-3.1:** Within the same MySQL transaction as event loading, `consumer.py` evaluates `api_usage` joined with `teams` over the trailing 5-minute UTC window (`event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE`), grouped by `(team_id, service_id, hourly_budget_usd)`.
- **FR-3.2:** An alert is inserted into `cost_anomaly_alerts` when **either**:
  - `SUM(cost_usd) > hourly_budget_usd * 0.20` (5-minute spend exceeds 20% of hourly budget), **or**
  - `AVG(status_code >= 500) > 0.10` (5xx error rate exceeds 10%).
- **FR-3.3:** Alert deduplication suppresses duplicate alerts for the same `(team_id, service_id)` within a 5-minute cooldown window (`NOT EXISTS` alert in last 5 minutes).

### FR-4: Batch Reconciliation & Transactional Integrity
- **FR-4.1:** Every ETL batch writes one row to `etl_run_audit` with `raw_count`, `clean_count`, `rejected_count`, `duplicate_count`, `alert_count`, and `quality_pass` (`raw_count == clean_count + rejected_count + duplicate_count`).
- **FR-4.2:** MySQL `db.commit()` executes **before** Kafka `consumer.commit()` to ensure at-least-once persistence with idempotent `event_id` deduplication.
- **FR-4.3:** Concurrent ETL executions (between Airflow and the Dashboard) are serialized using MySQL advisory lock `GET_LOCK('finops_etl_batch', 0)`.

### FR-5: Web Control & Visual Dashboard
- **FR-5.1:** Users shall toggle `normal` / `anomaly` modes directly from the UI (`POST /api/control`).
- **FR-5.2:** Users shall view an interactive data-split flow diagram, cumulative split ratio bar, per-service 5-minute budget/error threshold meters, spend/error & batch history SVG charts, and live table views for all MySQL tables without executing SQL manually.
- **FR-5.3:** Users shall trigger immediate ETL runs (`POST /api/etl/run`), toggle 15-second Auto-ETL (`POST /api/etl/auto`), inject synthetic invalid/duplicate test events (`POST /api/events/inject`), and clear demo transactional logs (`POST /api/demo/reset`).

### FR-6: One-Click Windows Startup
- **FR-6.1:** `start.bat` shall verify Docker CLI availability, start Docker Desktop if the engine is down, wait up to 120 seconds for `docker info`, run `docker compose up -d`, poll `http://localhost:5000/api/overview` until healthy, and launch the browser at `http://localhost:5000`.

---

## 5. Non-Functional Requirements

| Category | Requirement |
|---|---|
| **Idempotency & Resilience** | `app/db.py` creates missing tables/columns (`CREATE TABLE IF NOT EXISTS`, `INFORMATION_SCHEMA` column checks) and seeds defaults (`INSERT IGNORE`) automatically. |
| **MySQL 8.4 Auth Compatibility** | All Python containers install `cryptography` alongside `pymysql==1.1.1` to support `caching_sha2_password`. |
| **Concurrency Safety** | Advisory lock `finops_etl_batch` prevents overlapping ETL runs; Flask runs threaded with `_auto_etl_lock` and `_kafka_producer_lock`. |
| **Offline-Safe Rendering** | `dashboard.html` uses pure HTML/CSS and inline SVG charts with zero external CDN dependencies. |
| **Security & Credentials** | Local training credentials (`finops_user` / `finops_pass`) are scoped strictly to local Docker Compose development. |

---

## 6. Database Schema & Seed Data

### 6.1 Tables (`schema.sql` & `app/db.py`)

| Table | Primary Key | Key Columns & Constraints | Nature of Stored Data |
|---|---|---|---|
| `teams` | `team_id` | `team_name`, `hourly_budget_usd` (`decimal(10,2)`) | Reference ownership & hourly cost budgets |
| `services` | `service_id` | `service_name`, `team_id` (FK -> `teams`) | Registered microservices per team |
| `api_usage` | `event_id` | `event_ts`, `team_id` (FK), `service_id` (FK), `latency_ms >= 0`, `status_code`, `cost_usd >= 0`, index `(service_id, event_ts)` | Validated, deduplicated API usage events |
| `rejected_events` | `rejection_id` (AUTO) | `event_id`, `raw_payload` (`json`), `rejection_reason`, `rejected_at` | Invalid or malformed Kafka payloads |
| `cost_anomaly_alerts` | `alert_id` (AUTO) | `detected_at`, `team_id` (FK), `service_id` (FK), `spend_last_5_min`, `budget_percent`, `error_percent`, `reason` | Breached 5-min spend/error alerts |
| `etl_run_audit` | `run_id` (AUTO) | `run_at`, `raw_count`, `clean_count`, `rejected_count`, `duplicate_count`, `alert_count`, `quality_pass` | Batch reconciliation & quality audit log |
| `pipeline_control` | `control_id` | `scenario` (`'normal'` or `'anomaly'`), `updated_at`, `producer_last_seen`, `producer_sent_count` | Runtime scenario toggle & producer heartbeat |

### 6.2 Default Seed Values (`seed.sql`)

- **Teams:** `TEAM_GROWTH` (`Growth`, `$12.00/hr`), `TEAM_IDENTITY` (`Identity`, `$8.00/hr`), `TEAM_PAYMENTS` (`Payments`, `$10.00/hr`).
- **Services:** `checkout-api` (`TEAM_PAYMENTS`), `fraud-scorer-api` (`TEAM_PAYMENTS`), `login-api` (`TEAM_IDENTITY`), `recommendation-api` (`TEAM_GROWTH`).
- **Control:** `control_id = 1`, `scenario = 'normal'`.

---

## 7. Detailed Code Explanations

### 7.1 `app/db.py` — Shared Database & Schema Bootstrapper
- `get_mysql_config()` / `get_connection(dict_cursor=False)`: Builds PyMySQL connection kwargs from `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE`, optionally enabling `DictCursor`.
- `wait_for_mysql(max_attempts=30, delay_seconds=2)`: Retries connecting to MySQL on container startup until the server accepts connections, then invokes `ensure_schema_and_seed(conn)`.
- `ensure_schema_and_seed(connection)`: Executes `CREATE TABLE IF NOT EXISTS` for all 7 tables, inspects `INFORMATION_SCHEMA.COLUMNS` on `pipeline_control` to safely `ALTER TABLE` if heartbeat columns (`updated_at`, `producer_last_seen`, `producer_sent_count`) are missing from an older volume, and runs `INSERT IGNORE` for `teams`, `services`, and `pipeline_control`.

### 7.2 `app/producer.py` — Dynamic Kafka Event Producer
- `connect_kafka(max_attempts=30, delay_seconds=2)`: Retries instantiating `KafkaProducer` with `acks="all"` and JSON UTF-8 serialization until Kafka is reachable.
- `sync_control_state(current_scenario, sent_count)`: Queries `pipeline_control.scenario` (`control_id = 1`) and updates `producer_last_seen = UTC_TIMESTAMP()` and `producer_sent_count`.
- `main()`: Calls `wait_for_mysql()` and `connect_kafka()`, then enters an infinite loop emitting one event every `0.5s`, refreshing control state every `5s` (catching transient DB exceptions without crashing), and flushing Kafka every `10` events.

### 7.3 `app/consumer.py` — ETL Classifier, Deduplicator & Anomaly Detector
- `_decode_message(raw_bytes)`: Safely decodes UTF-8 JSON payloads; on failure, returns a structured dict `{"raw_text": ...}` and error string so malformed Kafka bytes are routed to `rejected_events` instead of crashing the consumer.
- `run_etl_batch(poll_timeout_ms=3000, max_records=10000)`:
  1. Acquires MySQL advisory lock `GET_LOCK('finops_etl_batch', 0)`; returns `{"status": "busy", ...}` if another worker holds the lock.
  2. Creates `KafkaConsumer` with `group_id="finops-etl-v1"`, `enable_auto_commit=False`, `auto_offset_reset="earliest"`.
  3. Polls in a loop until Kafka group rebalance assigns partitions (`consumer.assignment()`) and drains buffered records up to `max_records`.
  4. Validates each event against required fields, numeric/date constraints, and `known_teams` / `service_teams` lookups; checks `api_usage` for duplicate `event_id`; inserts valid rows into `api_usage` and invalid rows into `rejected_events`.
  5. Runs the 5-minute window `INSERT INTO cost_anomaly_alerts ... HAVING SUM(u.cost_usd) > t.hourly_budget_usd * 0.20 OR AVG(u.status_code >= 500) > 0.10`.
  6. Inserts batch totals and `quality_pass` into `etl_run_audit`.
  7. Commits MySQL first, then commits Kafka offsets; releases the advisory lock in `finally`.

### 7.4 `dags/finops_pipeline.py` — Airflow Scheduled DAG
- Defines DAG `cloud_finops_pipeline` scheduled `*/5 * * * *` (`catchup=False`, `retries=2`, `retry_delay=1 min`) with a `BashOperator` (`validate_and_load_batch`) executing `python /opt/airflow/app/consumer.py`.

### 7.5 `app/dashboard.py` — Flask API & Auto-ETL Worker
- `_auto_etl_worker()`: Daemon thread polling `run_etl_batch(poll_timeout_ms=1500)` every `AUTO_ETL_INTERVAL_SECONDS` (default `15s`) whenever `_auto_etl_state["enabled"]` is true.
- `_serialize_value()` / `_serialize_rows()`: Converts `Decimal` to `float`, `datetime` to `%Y-%m-%d %H:%M:%S`, and `bytes` to UTF-8 strings for JSON responses.
- Exposes REST endpoints documented in Section 8.

### 7.6 `app/templates/dashboard.html` — Visual Dashboard Frontend
- **Top Control Bar:** Mode switcher (`Normal Mode` / `Anomaly Mode`), `Run ETL Batch Now`, `Auto-ETL (15s)` toggle, and `Live UI (4s)` auto-refresh toggle.
- **Sub-bar:** Live producer status pill (green when heartbeat <= 15s), sent counter, Auto-ETL status, and one-click `Test Data Split` injectors (`+ Invalid Cost`, `+ Unknown Team`, `+ Missing Field`, `+ Duplicate Event`, `Clear Demo Logs`).
- **Interactive Data-Split Architecture Flow:** CSS grid + SVG connectors linking `Kafka Topic` → `consumer.py` → `api_usage` / `rejected_events` / `Duplicates Skipped` / `cost_anomaly_alerts`, plus a stacked `Cumulative Event Nature Split` percentage bar. Clicking any storage node focuses that table below.
- **Service Threshold Cards & SVG Charts:** Displays per-service 5-minute spend % (20% threshold marker) and 5xx error % (10% threshold marker), a 20-minute spend/error bar chart, and a 10-run stacked ETL audit bar chart.
- **Live MySQL Table Explorer:** Tabbed viewer for `cost_anomaly_alerts`, `api_usage`, `rejected_events`, `etl_run_audit`, and `services` with service filter and row-limit controls.

### 7.7 `start.bat` — Windows One-Click Launcher
- Resolves script directory (`cd /d "%~dp0"`), ensures `docker` is on `PATH`, detects/starts `Docker Desktop.exe` (supporting both `%LOCALAPPDATA%\Programs\DockerDesktop\` and `%ProgramFiles%\Docker\Docker\`), waits for `docker info`, runs `docker compose up -d`, polls `http://localhost:5000/api/overview` via `curl.exe`, opens `http://localhost:5000` in the default browser, and prints container status (`docker compose ps`).

---

## 8. Dashboard REST API Reference

| Method & Path | Request Body / Query Params | Description |
|---|---|---|
| `GET /` | — | Renders `templates/dashboard.html` |
| `GET /api/overview` | — | Returns `control`, `auto_etl`, `pipeline_split` totals & rejection reasons, `services_breakdown`, 20-minute `timeline`, `recent_runs`, and `recent_alerts` |
| `POST /api/control` | `{"scenario": "normal" \| "anomaly"}` | Updates `pipeline_control.scenario` for `control_id = 1` |
| `POST /api/etl/run` | — | Triggers `run_etl_batch(poll_timeout_ms=2000)` immediately |
| `POST /api/etl/auto` | `{"enabled": true \| false}` | Enables or pauses the background Auto-ETL thread |
| `POST /api/events/inject` | `{"kind": "invalid_negative_cost" \| "invalid_unknown_team" \| "invalid_missing_field" \| "duplicate_last"}` | Publishes a synthetic invalid or duplicate event into Kafka topic `api-usage-logs` |
| `GET /api/tables/<table_name>` | `?limit=50&service_id=...&team_id=...` | Returns rows from `api_usage`, `rejected_events`, `cost_anomaly_alerts`, `etl_run_audit`, `teams`, or `services` |
| `POST /api/demo/reset` | — | Deletes transactional rows from `cost_anomaly_alerts`, `rejected_events`, `api_usage`, and `etl_run_audit` while preserving `teams`, `services`, and `pipeline_control` |

---

## 9. Operational Runbook

1. **Start Everything (Windows):** Double-click [start.bat](file:///c:/Users/sabar/Desktop/Python%20practice/Cloud_FinOps/start.bat) (or run `docker compose up -d`).
2. **Verify Normal Operation:** Open `http://localhost:5000`. Confirm `Producer Active` is green and events accumulate in `api_usage`.
3. **Simulate an Anomaly:** Click **Anomaly Mode**. Within ~15 seconds (or immediately via **Run ETL Batch Now**), `fraud-scorer-api` breaches the 20% budget / 10% error thresholds and records alerts in `cost_anomaly_alerts`.
4. **Test Quarantine & Deduplication:** Click **+ Invalid Cost** / **+ Duplicate Event** in the sub-bar, then **Run ETL Batch Now** to observe `rejected_events` and `duplicate_count` increment while `quality_pass` stays `PASS`.
5. **Stop All Services:** Run `docker compose down` (add `-v` only if you want to wipe the `mysql_data` volume).
