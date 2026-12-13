import json
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import mysql.connector
from kafka import KafkaConsumer

TOPIC = os.getenv("KAFKA_TOPIC", "api-usage-logs")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    group_id="finops-etl-v1",
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    max_poll_records=100,
)

db = mysql.connector.connect(
    host=os.getenv("MYSQL_HOST", "mysql"),
    user=os.getenv("MYSQL_USER", "finops_user"),
    password=os.getenv("MYSQL_PASSWORD", "finops_pass"),
    database=os.getenv("MYSQL_DATABASE", "finops"),
)
cursor = db.cursor()

cursor.execute("SELECT team_id FROM teams")
known_teams = {row[0] for row in cursor.fetchall()}

cursor.execute("SELECT service_id, team_id FROM services")
service_teams = dict(cursor.fetchall())

messages = consumer.poll(timeout_ms=5000, max_records=100)
batch = [message for partition_messages in messages.values()
         for message in partition_messages]

clean_count = 0
rejected_count = 0
duplicate_count = 0

try:
    for message in batch:
        event = message.value
        reason = None

        try:
            required = (
                "event_id", "event_ts", "team_id", "service_id",
                "latency_ms", "status_code", "cost_usd",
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
            event_time = event_time.astimezone(timezone.utc).replace(tzinfo=None)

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
                    event_id, event_time, team_id, service_id,
                    latency_ms, status_code, cost_usd,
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
                    event.get("event_id") if isinstance(event, dict) else None,
                    json.dumps(event),
                    reason,
                ),
            )
            rejected_count += 1

    db.commit()
    consumer.commit()

    print(
        f"Batch complete: raw={len(batch)}, clean={clean_count}, "
        f"rejected={rejected_count}, duplicates={duplicate_count}",
        flush=True,
    )

except Exception:
    db.rollback()
    raise

finally:
    cursor.close()
    db.close()
    consumer.close()