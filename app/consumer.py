import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

from kafka import KafkaConsumer

from db import ensure_schema_and_seed, get_connection, wait_for_mysql

TOPIC = os.getenv("KAFKA_TOPIC", "api-usage-logs")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def _decode_message(raw_bytes):
    """Decode Kafka message bytes into a Python value, returning (event, decode_error)."""
    if raw_bytes is None:
        return None, "Empty Kafka payload"
    try:
        text = raw_bytes.decode("utf-8")
        return json.loads(text), None
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        return {"raw_text": raw_bytes.decode("utf-8", errors="replace")}, f"Invalid JSON payload: {err}"


def run_etl_batch(poll_timeout_ms=3000, max_records=10000):
    """Consume available Kafka events, split into clean/rejected/duplicate, and detect anomalies."""
    wait_for_mysql()

    db = get_connection()
    cursor = db.cursor()

    # Prevent concurrent ETL runs between Airflow and the Dashboard.
    cursor.execute("SELECT GET_LOCK('finops_etl_batch', 0)")
    lock_row = cursor.fetchone()
    if not lock_row or lock_row[0] != 1:
        cursor.close()
        db.close()
        return {
            "status": "busy",
            "message": "Another ETL batch is currently running.",
        }

    consumer = None
    try:
        ensure_schema_and_seed(db)

        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=BOOTSTRAP_SERVERS,
            group_id="finops-etl-v1",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=max_records,
        )

        cursor.execute("SELECT team_id FROM teams")
        known_teams = {row[0] for row in cursor.fetchall()}

        cursor.execute("SELECT service_id, team_id FROM services")
        service_teams = dict(cursor.fetchall())

        # Wait for Kafka group rebalance/partition assignment before collecting records.
        deadline = time.monotonic() + max(poll_timeout_ms, 5000) / 1000.0
        batch = []
        while time.monotonic() < deadline and len(batch) < max_records:
            messages = consumer.poll(timeout_ms=500, max_records=max_records - len(batch))
            if messages:
                for partition_messages in messages.values():
                    batch.extend(partition_messages)
                # Drain any immediately buffered follow-up records without waiting long.
                while len(batch) < max_records:
                    more = consumer.poll(timeout_ms=250, max_records=max_records - len(batch))
                    if not more:
                        break
                    for partition_messages in more.values():
                        batch.extend(partition_messages)
                break
            if consumer.assignment():
                # Partition is assigned; give one short poll for buffered messages, then finish if empty.
                messages = consumer.poll(timeout_ms=500, max_records=max_records - len(batch))
                for partition_messages in messages.values():
                    batch.extend(partition_messages)
                break

        clean_count = 0
        rejected_count = 0
        duplicate_count = 0

        for message in batch:
            event, decode_error = _decode_message(message.value)
            reason = decode_error

            if reason is None:
                try:
                    required = (
                        "event_id",
                        "event_ts",
                        "team_id",
                        "service_id",
                        "latency_ms",
                        "status_code",
                        "cost_usd",
                    )

                    if not isinstance(event, dict):
                        raise ValueError("Event must be a JSON object")

                    if any(event.get(field) is None for field in required):
                        raise ValueError("A required field is missing")

                    event_id = str(event["event_id"])
                    team_id = event["team_id"]
                    service_id = event["service_id"]
                    latency_ms = int(event["latency_ms"])
                    status_code = int(event["status_code"])
                    cost_usd = Decimal(str(event["cost_usd"]))

                    event_time = datetime.fromisoformat(
                        str(event["event_ts"]).replace("Z", "+00:00")
                    )
                    if event_time.tzinfo is None:
                        raise ValueError("event_ts must include a timezone")

                    event_time = (
                        event_time
                        .astimezone(timezone.utc)
                        .replace(tzinfo=None)
                    )

                    if latency_ms < 0:
                        raise ValueError("latency_ms cannot be negative")
                    if not 100 <= status_code <= 599:
                        raise ValueError("status_code must be from 100 to 599")
                    if not cost_usd.is_finite() or cost_usd < 0:
                        raise ValueError("cost_usd must be a nonnegative number")
                    if team_id not in known_teams:
                        raise ValueError("Unknown team_id")
                    if service_id not in service_teams:
                        raise ValueError("Unknown service_id")
                    if service_teams[service_id] != team_id:
                        raise ValueError("Service does not belong to this team")

                    cursor.execute(
                        "SELECT 1 FROM api_usage WHERE event_id = %s",
                        (event_id,),
                    )
                    if cursor.fetchone():
                        duplicate_count += 1
                        continue

                    cursor.execute(
                        """
                        INSERT INTO api_usage
                            (event_id, event_ts, team_id, service_id,
                             latency_ms, status_code, cost_usd)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            event_id,
                            event_time,
                            team_id,
                            service_id,
                            latency_ms,
                            status_code,
                            cost_usd,
                        ),
                    )
                    clean_count += 1

                except (ValueError, TypeError, KeyError, InvalidOperation) as error:
                    reason = str(error)

            if reason:
                cursor.execute(
                    """
                    INSERT INTO rejected_events
                        (event_id, raw_payload, rejection_reason)
                    VALUES (%s, %s, %s)
                    """,
                    (
                        str(event.get("event_id"))[:36]
                        if isinstance(event, dict) and event.get("event_id") is not None
                        else None,
                        json.dumps(event),
                        reason[:255],
                    ),
                )
                rejected_count += 1

        # Detect anomalies before committing, so the alerts are saved
        # in the same transaction as the usage and rejected-event records.
        cursor.execute(
            """
            INSERT INTO cost_anomaly_alerts
                (team_id, service_id, spend_last_5_min,
                 budget_percent, error_percent, reason)
            SELECT
                u.team_id,
                u.service_id,
                SUM(u.cost_usd),
                SUM(u.cost_usd) / t.hourly_budget_usd * 100,
                AVG(u.status_code >= 500) * 100,
                'Spend or error threshold exceeded'
            FROM api_usage AS u
            JOIN teams AS t ON u.team_id = t.team_id
            WHERE u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE
              AND NOT EXISTS (
                  SELECT 1
                  FROM cost_anomaly_alerts AS a
                  WHERE a.team_id = u.team_id
                    AND a.service_id = u.service_id
                    AND a.detected_at >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE
              )
            GROUP BY u.team_id, u.service_id, t.hourly_budget_usd
            HAVING SUM(u.cost_usd) > t.hourly_budget_usd * 0.20
                OR AVG(u.status_code >= 500) > 0.10
            """
        )
        alert_count = cursor.rowcount
        quality_pass = len(batch) == (
            clean_count + rejected_count + duplicate_count
        )

        cursor.execute(
            """
            INSERT INTO etl_run_audit
                (raw_count, clean_count, rejected_count,
                 duplicate_count, alert_count, quality_pass)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                len(batch),
                clean_count,
                rejected_count,
                duplicate_count,
                alert_count,
                quality_pass,
            ),
        )

        # Commit MySQL first; only then acknowledge messages in Kafka.
        db.commit()
        consumer.commit()

        summary = {
            "status": "ok",
            "raw_count": len(batch),
            "clean_count": clean_count,
            "rejected_count": rejected_count,
            "duplicate_count": duplicate_count,
            "alert_count": alert_count,
            "quality_pass": bool(quality_pass),
        }
        print(
            f"Batch complete: raw={summary['raw_count']}, clean={clean_count}, "
            f"rejected={rejected_count}, duplicates={duplicate_count}, "
            f"alerts={alert_count}",
            flush=True,
        )
        return summary

    except Exception:
        db.rollback()
        raise

    finally:
        try:
            cursor.execute("SELECT RELEASE_LOCK('finops_etl_batch')")
        except Exception:
            pass
        cursor.close()
        db.close()
        if consumer is not None:
            consumer.close()


if __name__ == "__main__":
    run_etl_batch()
