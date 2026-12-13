import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "api-usage-logs")
scenario = os.getenv("SCENARIO", "normal")

producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    value_serializer=lambda event: json.dumps(event).encode("utf-8"),
    acks="all",
)

services = [
    ("TEAM_PAYMENTS", "fraud-scorer-api"),
    ("TEAM_PAYMENTS", "checkout-api"),
    ("TEAM_IDENTITY", "login-api"),
    ("TEAM_GROWTH", "recommendation-api"),
]

print(f"Sending {scenario} events to {topic}")

while True:
    team_id, service_id = random.choice(services)
    is_anomaly = scenario == "anomaly" and service_id == "fraud-scorer-api"

    event = {
        "event_id": str(uuid.uuid4()),
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "team_id": team_id,
        "service_id": service_id,
        "latency_ms": random.randint(1500, 4000) if is_anomaly else random.randint(20, 350),
        "status_code": random.choices(
            [200, 500], weights=[60, 40] if is_anomaly else [99, 1]
        )[0],
        "cost_usd": round(
            random.uniform(0.35, 0.50) if is_anomaly else random.uniform(0.001, 0.006),
            4,
        ),
    }

    producer.send(topic, event)
    print(event, flush=True)
    time.sleep(0.5)