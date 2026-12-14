import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from db import get_connection, wait_for_mysql

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "api-usage-logs")

SERVICES = [
    ("TEAM_PAYMENTS", "fraud-scorer-api"),
    ("TEAM_PAYMENTS", "checkout-api"),
    ("TEAM_IDENTITY", "login-api"),
    ("TEAM_GROWTH", "recommendation-api"),
]


def connect_kafka(max_attempts=30, delay_seconds=2):
    """Wait until Kafka broker is reachable and return a KafkaProducer."""
    last_error = None
    for _ in range(max_attempts):
        try:
            return KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda event: json.dumps(event).encode("utf-8"),
                acks="all",
            )
        except NoBrokersAvailable as err:
            last_error = err
            time.sleep(delay_seconds)
    raise RuntimeError(f"Could not connect to Kafka after {max_attempts} attempts: {last_error}")


def sync_control_state(current_scenario, sent_count):
    """Read desired scenario from MySQL and update producer heartbeat."""
    connection = get_connection()
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT scenario FROM pipeline_control WHERE control_id = 1"
            )
            row = cursor.fetchone()
            if row and row[0] in ("normal", "anomaly"):
                if row[0] != current_scenario:
                    current_scenario = row[0]
                    print(f"Producer mode changed to: {current_scenario}", flush=True)

            cursor.execute(
                """
                UPDATE pipeline_control
                SET producer_last_seen = UTC_TIMESTAMP(),
                    producer_sent_count = %s
                WHERE control_id = 1
                """,
                (sent_count,),
            )
        connection.commit()
    finally:
        connection.close()
    return current_scenario


def main():
    wait_for_mysql()
    producer = connect_kafka()

    scenario = "normal"
    next_mode_check = 0
    sent_count = 0

    print("Producer started. Reading mode from MySQL.", flush=True)

    while True:
        now = time.time()

        # Refresh the selected mode from MySQL every five seconds.
        if now >= next_mode_check:
            try:
                scenario = sync_control_state(scenario, sent_count)
            except Exception as err:
                print(f"Warning: failed to sync control state: {err}", flush=True)
            next_mode_check = now + 5

        team_id, service_id = random.choice(SERVICES)
        is_anomaly = scenario == "anomaly" and service_id == "fraud-scorer-api"

        event = {
            "event_id": str(uuid.uuid4()),
            "event_ts": datetime.now(timezone.utc).isoformat(),
            "team_id": team_id,
            "service_id": service_id,
            "latency_ms": (
                random.randint(1500, 4000) if is_anomaly else random.randint(20, 350)
            ),
            "status_code": random.choices(
                [200, 500], weights=[60, 40] if is_anomaly else [99, 1]
            )[0],
            "cost_usd": round(
                random.uniform(0.35, 0.50) if is_anomaly else random.uniform(0.001, 0.006),
                4,
            ),
        }

        producer.send(KAFKA_TOPIC, event)
        sent_count += 1

        if sent_count % 10 == 0:
            producer.flush()
            print(f"Sent {sent_count} events; current mode={scenario}", flush=True)

        time.sleep(0.5)


if __name__ == "__main__":
    main()
