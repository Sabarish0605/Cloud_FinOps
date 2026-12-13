\# Cloud FinOps Cost Anomaly Pipeline



A local training project that simulates API usage events, sends them through Kafka, processes them with an Airflow scheduled ETL task, and stores results in MySQL.



\## Pipeline



Python producer → Kafka (`api-usage-logs`) → Airflow DAG → Python consumer → MySQL



The consumer validates events, loads valid records into `api\_usage`, saves invalid events and reasons in `rejected\_events`, checks recent spend and error rates for anomalies, and records batch counts in `etl\_run\_audit`.



\## Tables



\- `teams`, `services`: ownership and hourly budgets

\- `api\_usage`: validated API usage events

\- `rejected\_events`: invalid events and reasons

\- `cost\_anomaly\_alerts`: detected cost/error alerts

\- `etl\_run\_audit`: raw, clean, rejected, duplicate, and alert counts



\## Run and demo



Start services with `docker compose up -d`. Open Airflow at http://localhost:8080 and enable `cloud\_finops\_pipeline`.



The producer defaults to `normal`. Set `SCENARIO: anomaly` in `docker-compose.yml` to simulate high cost and errors, recreate the producer, and trigger the DAG. Check Airflow task logs and the `cost\_anomaly\_alerts` table.



This project uses synthetic events and estimated costs for learning. It is not connected to a real cloud billing account. Demo credentials are local-only.

