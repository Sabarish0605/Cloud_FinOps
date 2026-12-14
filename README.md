# Cloud FinOps Cost Anomaly Pipeline

A local training project that simulates API usage events, sends them through Kafka, processes them with an ETL task (scheduled by Airflow and/or triggered from the dashboard), stores results in MySQL, and visualizes how events are routed and split by nature.

## Pipeline

Python producer → Kafka (`api-usage-logs`) → ETL Consumer (`consumer.py` / Airflow DAG) → MySQL → FinOps Dashboard (`http://localhost:5000`)

The consumer validates events, loads valid records into `api_usage`, saves invalid events and reasons in `rejected_events`, skips duplicate `event_id`s, checks recent 5-minute spend and 5xx error rates for anomalies (`cost_anomaly_alerts`), and records batch reconciliation counts in `etl_run_audit`.

## Tables

- `teams`, `services`: ownership and hourly budgets
- `api_usage`: validated API usage events
- `rejected_events`: invalid events and rejection reasons
- `cost_anomaly_alerts`: detected cost/error alerts
- `etl_run_audit`: raw, clean, rejected, duplicate, and alert counts
- `pipeline_control`: live scenario switch (`normal` / `anomaly`) and producer heartbeat

## Run and Demo

1. Double-click `start.bat` (or run `start.bat` from a terminal) to launch Docker Desktop if needed, start all containers (`docker compose up -d`), wait until the dashboard is ready, and automatically open **[http://localhost:5000](http://localhost:5000)**.
2. Alternatively, start manually with:
   ```bash
   docker compose up -d
   ```
   and open the **FinOps Dashboard** at [http://localhost:5000](http://localhost:5000) (Airflow is also available at [http://localhost:8080](http://localhost:8080)).
3. Use the dashboard to:
   - Toggle **Normal Mode** vs **Anomaly Mode** (updates `pipeline_control` in MySQL, picked up by `producer.py` within 5 seconds).
   - Click **Run ETL Batch Now** or keep **Auto-ETL (15s)** enabled so batches are processed automatically without running SQL queries.
   - Inspect the **Data Split & Storage** diagram, per-service 5-minute budget/error meters, trend charts, and live MySQL tables (`cost_anomaly_alerts`, `api_usage`, `rejected_events`, `etl_run_audit`).
   - Inject sample invalid or duplicate events using the **Test Data Split** buttons to watch how `consumer.py` quarantines bad events and deduplicates retries.

This project uses synthetic events and estimated costs for learning. It is not connected to a real cloud billing account. Demo credentials are local-only.
