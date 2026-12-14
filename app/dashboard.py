import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from decimal import Decimal

from flask import Flask, jsonify, render_template, request
from kafka import KafkaProducer

from consumer import run_etl_batch
from db import get_connection, wait_for_mysql

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "api-usage-logs")
AUTO_ETL_INTERVAL = int(os.getenv("AUTO_ETL_INTERVAL_SECONDS", "15"))

app = Flask(__name__, template_folder="templates")

_auto_etl_lock = threading.Lock()
_auto_etl_state = {
    "enabled": os.getenv("AUTO_ETL_ENABLED", "true").lower() in ("1", "true", "yes"),
    "interval_seconds": AUTO_ETL_INTERVAL,
    "last_run_at": None,
    "last_result": None,
    "last_error": None,
}
_kafka_producer = None
_kafka_producer_lock = threading.Lock()


def _serialize_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    return value


def _serialize_rows(rows):
    return [
        {key: _serialize_value(val) for key, val in row.items()}
        for row in rows
    ]


def _get_kafka_producer():
    global _kafka_producer
    with _kafka_producer_lock:
        if _kafka_producer is None:
            _kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda event: json.dumps(event).encode("utf-8"),
                acks="all",
            )
        return _kafka_producer


def _auto_etl_worker():
    """Background worker that periodically runs the ETL consumer batch when enabled."""
    while True:
        time.sleep(max(5, _auto_etl_state["interval_seconds"]))
        with _auto_etl_lock:
            enabled = _auto_etl_state["enabled"]
        if not enabled:
            continue
        try:
            result = run_etl_batch(poll_timeout_ms=1500)
            with _auto_etl_lock:
                _auto_etl_state["last_run_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                _auto_etl_state["last_result"] = result
                _auto_etl_state["last_error"] = None
        except Exception as err:
            with _auto_etl_lock:
                _auto_etl_state["last_error"] = str(err)


@app.route("/")
def index():
    return render_template("dashboard.html")


@app.route("/api/overview", methods=["GET"])
def api_overview():
    conn = get_connection(dict_cursor=True)
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    control_id,
                    scenario,
                    updated_at,
                    producer_last_seen,
                    producer_sent_count,
                    TIMESTAMPDIFF(SECOND, producer_last_seen, UTC_TIMESTAMP()) AS seconds_since_heartbeat
                FROM pipeline_control
                WHERE control_id = 1
                """
            )
            control_row = cursor.fetchone() or {
                "control_id": 1,
                "scenario": "normal",
                "updated_at": None,
                "producer_last_seen": None,
                "producer_sent_count": 0,
                "seconds_since_heartbeat": None,
            }

            seconds_since = control_row.get("seconds_since_heartbeat")
            producer_active = seconds_since is not None and seconds_since <= 15

            cursor.execute(
                """
                SELECT
                    COALESCE(SUM(raw_count), 0) AS total_raw,
                    COALESCE(SUM(clean_count), 0) AS audit_clean,
                    COALESCE(SUM(rejected_count), 0) AS audit_rejected,
                    COALESCE(SUM(duplicate_count), 0) AS total_duplicates,
                    COALESCE(SUM(alert_count), 0) AS audit_alerts,
                    COUNT(*) AS total_runs,
                    COALESCE(SUM(quality_pass), 0) AS quality_pass_runs
                FROM etl_run_audit
                """
            )
            audit_totals = cursor.fetchone()

            cursor.execute("SELECT COUNT(*) AS cnt, COALESCE(SUM(cost_usd), 0) AS total_cost FROM api_usage")
            usage_totals = cursor.fetchone()

            cursor.execute("SELECT COUNT(*) AS cnt FROM rejected_events")
            rejected_total = cursor.fetchone()["cnt"]

            cursor.execute("SELECT COUNT(*) AS cnt FROM cost_anomaly_alerts")
            alerts_total = cursor.fetchone()["cnt"]

            cursor.execute(
                """
                SELECT run_id, run_at, raw_count, clean_count, rejected_count,
                       duplicate_count, alert_count, quality_pass
                FROM etl_run_audit
                ORDER BY run_id DESC
                LIMIT 1
                """
            )
            latest_run = cursor.fetchone()

            cursor.execute(
                """
                SELECT rejection_reason, COUNT(*) AS count
                FROM rejected_events
                GROUP BY rejection_reason
                ORDER BY count DESC
                LIMIT 6
                """
            )
            rejection_reasons = cursor.fetchall()

            cursor.execute(
                """
                SELECT
                    s.service_id,
                    s.service_name,
                    t.team_id,
                    t.team_name,
                    t.hourly_budget_usd,
                    COUNT(u.event_id) AS total_events,
                    COALESCE(SUM(u.cost_usd), 0) AS total_cost_usd,
                    COALESCE(AVG(u.latency_ms), 0) AS avg_latency_ms,
                    COALESCE(SUM(CASE WHEN u.status_code >= 500 THEN 1 ELSE 0 END), 0) AS total_errors,
                    COALESCE(SUM(CASE WHEN u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE THEN 1 ELSE 0 END), 0) AS events_5m,
                    COALESCE(SUM(CASE WHEN u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE THEN u.cost_usd ELSE 0 END), 0) AS spend_5m,
                    COALESCE(
                        SUM(CASE WHEN u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE AND u.status_code >= 500 THEN 1 ELSE 0 END)
                        / NULLIF(SUM(CASE WHEN u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE THEN 1 ELSE 0 END), 0) * 100,
                        0
                    ) AS error_percent_5m,
                    COALESCE(
                        AVG(CASE WHEN u.event_ts >= UTC_TIMESTAMP() - INTERVAL 5 MINUTE THEN u.latency_ms END),
                        0
                    ) AS avg_latency_5m
                FROM services s
                JOIN teams t ON s.team_id = t.team_id
                LEFT JOIN api_usage u ON s.service_id = u.service_id
                GROUP BY s.service_id, s.service_name, t.team_id, t.team_name, t.hourly_budget_usd
                ORDER BY spend_5m DESC, total_cost_usd DESC
                """
            )
            services_rows = _serialize_rows(cursor.fetchall())
            for svc in services_rows:
                budget = svc["hourly_budget_usd"] or 1.0
                svc["budget_percent_5m"] = round((svc["spend_5m"] / budget) * 100, 2)
                svc["is_anomaly"] = (
                    svc["budget_percent_5m"] > 20.0 or svc["error_percent_5m"] > 10.0
                )

            cursor.execute(
                """
                SELECT
                    DATE_FORMAT(event_ts, '%%H:%%i') AS minute_bucket,
                    COUNT(*) AS event_count,
                    COALESCE(SUM(cost_usd), 0) AS total_cost,
                    COALESCE(SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END), 0) AS error_count,
                    COALESCE(AVG(latency_ms), 0) AS avg_latency
                FROM api_usage
                WHERE event_ts >= UTC_TIMESTAMP() - INTERVAL 20 MINUTE
                GROUP BY DATE_FORMAT(event_ts, '%%H:%%i')
                ORDER BY MIN(event_ts) ASC
                """
            )
            timeline = _serialize_rows(cursor.fetchall())

            cursor.execute(
                """
                SELECT run_id, run_at, raw_count, clean_count, rejected_count,
                       duplicate_count, alert_count, quality_pass
                FROM etl_run_audit
                ORDER BY run_id DESC
                LIMIT 10
                """
            )
            recent_runs = _serialize_rows(cursor.fetchall())

            cursor.execute(
                """
                SELECT a.alert_id, a.detected_at, a.team_id, t.team_name,
                       a.service_id, s.service_name, a.spend_last_5_min,
                       a.budget_percent, a.error_percent, a.reason
                FROM cost_anomaly_alerts a
                JOIN teams t ON a.team_id = t.team_id
                JOIN services s ON a.service_id = s.service_id
                ORDER BY a.alert_id DESC
                LIMIT 10
                """
            )
            recent_alerts = _serialize_rows(cursor.fetchall())

        with _auto_etl_lock:
            auto_etl_copy = dict(_auto_etl_state)

        return jsonify(
            {
                "server_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                "control": {
                    "scenario": control_row["scenario"],
                    "updated_at": _serialize_value(control_row["updated_at"]),
                    "producer_last_seen": _serialize_value(control_row["producer_last_seen"]),
                    "producer_sent_count": int(control_row["producer_sent_count"] or 0),
                    "producer_active": producer_active,
                    "seconds_since_heartbeat": seconds_since,
                },
                "auto_etl": auto_etl_copy,
                "pipeline_split": {
                    "total_raw": int(audit_totals["total_raw"]),
                    "total_clean": int(usage_totals["cnt"]),
                    "audit_clean": int(audit_totals["audit_clean"]),
                    "total_rejected": int(rejected_total),
                    "audit_rejected": int(audit_totals["audit_rejected"]),
                    "total_duplicates": int(audit_totals["total_duplicates"]),
                    "total_alerts": int(alerts_total),
                    "total_runs": int(audit_totals["total_runs"]),
                    "quality_pass_runs": int(audit_totals["quality_pass_runs"]),
                    "total_cost_usd": float(usage_totals["total_cost"]),
                    "latest_run": _serialize_rows([latest_run])[0] if latest_run else None,
                    "rejection_reasons": _serialize_rows(rejection_reasons),
                },
                "services_breakdown": services_rows,
                "timeline": timeline,
                "recent_runs": list(reversed(recent_runs)),
                "recent_alerts": recent_alerts,
            }
        )
    finally:
        conn.close()


@app.route("/api/control", methods=["POST"])
def api_set_control():
    payload = request.get_json(silent=True) or {}
    scenario = payload.get("scenario")
    if scenario not in ("normal", "anomaly"):
        return jsonify({"error": "scenario must be 'normal' or 'anomaly'"}), 400

    conn = get_connection(dict_cursor=True)
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "UPDATE pipeline_control SET scenario = %s WHERE control_id = 1",
                (scenario,),
            )
            if cursor.rowcount == 0:
                cursor.execute(
                    "INSERT IGNORE INTO pipeline_control (control_id, scenario) VALUES (1, %s)",
                    (scenario,),
                )
        conn.commit()
        return jsonify({"status": "ok", "scenario": scenario})
    finally:
        conn.close()


@app.route("/api/etl/run", methods=["POST"])
def api_run_etl():
    try:
        result = run_etl_batch(poll_timeout_ms=2000)
        with _auto_etl_lock:
            _auto_etl_state["last_run_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            _auto_etl_state["last_result"] = result
            _auto_etl_state["last_error"] = None
        return jsonify(result)
    except Exception as err:
        return jsonify({"status": "error", "message": str(err)}), 500


@app.route("/api/etl/auto", methods=["POST"])
def api_toggle_auto_etl():
    payload = request.get_json(silent=True) or {}
    enabled = bool(payload.get("enabled"))
    with _auto_etl_lock:
        _auto_etl_state["enabled"] = enabled
        copy = dict(_auto_etl_state)
    return jsonify(copy)


@app.route("/api/events/inject", methods=["POST"])
def api_inject_event():
    """Inject a synthetic invalid or duplicate event into Kafka to demonstrate data splitting."""
    payload = request.get_json(silent=True) or {}
    kind = payload.get("kind", "invalid_negative_cost")

    now_iso = datetime.now(timezone.utc).isoformat()
    if kind == "invalid_negative_cost":
        event = {
            "event_id": str(uuid.uuid4()),
            "event_ts": now_iso,
            "team_id": "TEAM_PAYMENTS",
            "service_id": "checkout-api",
            "latency_ms": 120,
            "status_code": 200,
            "cost_usd": -4.25,
        }
    elif kind == "invalid_unknown_team":
        event = {
            "event_id": str(uuid.uuid4()),
            "event_ts": now_iso,
            "team_id": "TEAM_UNKNOWN",
            "service_id": "checkout-api",
            "latency_ms": 95,
            "status_code": 200,
            "cost_usd": 0.004,
        }
    elif kind == "invalid_missing_field":
        event = {
            "event_id": str(uuid.uuid4()),
            "event_ts": now_iso,
            "team_id": "TEAM_IDENTITY",
            "service_id": "login-api",
            "latency_ms": 80,
            "status_code": 200,
        }
    elif kind == "duplicate_last":
        conn = get_connection(dict_cursor=True)
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT event_id, event_ts, team_id, service_id, latency_ms, status_code, cost_usd
                    FROM api_usage
                    ORDER BY event_ts DESC
                    LIMIT 1
                    """
                )
                row = cursor.fetchone()
            if not row:
                return jsonify({"status": "error", "message": "No clean event in api_usage yet to duplicate."}), 400
            event = {
                "event_id": row["event_id"],
                "event_ts": row["event_ts"].replace(tzinfo=timezone.utc).isoformat(),
                "team_id": row["team_id"],
                "service_id": row["service_id"],
                "latency_ms": int(row["latency_ms"]),
                "status_code": int(row["status_code"]),
                "cost_usd": float(row["cost_usd"]),
            }
        finally:
            conn.close()
    else:
        return jsonify({"error": f"Unknown event kind: {kind}"}), 400

    try:
        producer = _get_kafka_producer()
        producer.send(KAFKA_TOPIC, event)
        producer.flush(timeout=5)
        return jsonify({"status": "ok", "kind": kind, "event": event})
    except Exception as err:
        return jsonify({"status": "error", "message": f"Failed to send to Kafka: {err}"}), 500


@app.route("/api/tables/<table_name>", methods=["GET"])
def api_get_table(table_name):
    limit = min(max(int(request.args.get("limit", 50)), 1), 200)
    service_filter = request.args.get("service_id", "").strip()
    team_filter = request.args.get("team_id", "").strip()

    queries = {
        "api_usage": (
            """
            SELECT event_id, event_ts, team_id, service_id, latency_ms, status_code, cost_usd
            FROM api_usage
            {where}
            ORDER BY event_ts DESC
            LIMIT %s
            """,
            True,
        ),
        "rejected_events": (
            """
            SELECT rejection_id, rejected_at, event_id, rejection_reason, raw_payload
            FROM rejected_events
            ORDER BY rejection_id DESC
            LIMIT %s
            """,
            False,
        ),
        "cost_anomaly_alerts": (
            """
            SELECT alert_id, detected_at, team_id, service_id,
                   spend_last_5_min, budget_percent, error_percent, reason
            FROM cost_anomaly_alerts
            {where}
            ORDER BY alert_id DESC
            LIMIT %s
            """,
            True,
        ),
        "etl_run_audit": (
            """
            SELECT run_id, run_at, raw_count, clean_count, rejected_count,
                   duplicate_count, alert_count, quality_pass
            FROM etl_run_audit
            ORDER BY run_id DESC
            LIMIT %s
            """,
            False,
        ),
        "teams": (
            """
            SELECT team_id, team_name, hourly_budget_usd
            FROM teams
            ORDER BY team_id ASC
            LIMIT %s
            """,
            False,
        ),
        "services": (
            """
            SELECT s.service_id, s.service_name, s.team_id, t.team_name, t.hourly_budget_usd
            FROM services s
            JOIN teams t ON s.team_id = t.team_id
            ORDER BY s.team_id, s.service_id
            LIMIT %s
            """,
            False,
        ),
    }

    if table_name not in queries:
        return jsonify({"error": f"Unsupported table: {table_name}"}), 404

    sql_template, supports_filters = queries[table_name]
    params = []
    if supports_filters:
        clauses = []
        if service_filter:
            clauses.append("service_id = %s")
            params.append(service_filter)
        if team_filter:
            clauses.append("team_id = %s")
            params.append(team_filter)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = sql_template.format(where=where_sql)
    else:
        sql = sql_template

    params.append(limit)

    conn = get_connection(dict_cursor=True)
    try:
        with conn.cursor() as cursor:
            cursor.execute(sql, tuple(params))
            rows = _serialize_rows(cursor.fetchall())
        return jsonify({"table": table_name, "count": len(rows), "rows": rows})
    finally:
        conn.close()


@app.route("/api/demo/reset", methods=["POST"])
def api_demo_reset():
    """Clear transactional demo tables while keeping teams, services, and control state."""
    conn = get_connection()
    try:
        with conn.cursor() as cursor:
            cursor.execute("DELETE FROM cost_anomaly_alerts")
            cursor.execute("DELETE FROM rejected_events")
            cursor.execute("DELETE FROM api_usage")
            cursor.execute("DELETE FROM etl_run_audit")
        conn.commit()
        return jsonify({"status": "ok"})
    except Exception as err:
        conn.rollback()
        return jsonify({"status": "error", "message": str(err)}), 500
    finally:
        conn.close()


def main():
    wait_for_mysql()
    worker = threading.Thread(target=_auto_etl_worker, daemon=True)
    worker.start()
    port = int(os.getenv("DASHBOARD_PORT", "5000"))
    app.run(host="0.0.0.0", port=port, threaded=True)


if __name__ == "__main__":
    main()
