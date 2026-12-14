import os
import time
import pymysql
from pymysql.cursors import DictCursor


def get_mysql_config():
    """Return MySQL connection settings from environment variables."""
    return {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "finops_user"),
        "password": os.getenv("MYSQL_PASSWORD", "finops_pass"),
        "database": os.getenv("MYSQL_DATABASE", "finops"),
    }


def get_connection(dict_cursor=False):
    """Open a new MySQL connection."""
    config = get_mysql_config()
    if dict_cursor:
        config["cursorclass"] = DictCursor
    return pymysql.connect(**config)


def wait_for_mysql(max_attempts=30, delay_seconds=2):
    """Wait until MySQL accepts connections, then ensure schema and seed data exist."""
    last_error = None
    for _ in range(max_attempts):
        try:
            conn = get_connection()
            try:
                ensure_schema_and_seed(conn)
            finally:
                conn.close()
            return
        except pymysql.Error as err:
            last_error = err
            time.sleep(delay_seconds)
    raise RuntimeError(f"Could not connect to MySQL after {max_attempts} attempts: {last_error}")


def ensure_schema_and_seed(connection):
    """Idempotently create missing tables/columns and default seed rows."""
    statements = [
        """
        CREATE TABLE IF NOT EXISTS `teams` (
          `team_id` varchar(50) NOT NULL,
          `team_name` varchar(100) NOT NULL,
          `hourly_budget_usd` decimal(10,2) NOT NULL,
          PRIMARY KEY (`team_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `services` (
          `service_id` varchar(100) NOT NULL,
          `service_name` varchar(150) NOT NULL,
          `team_id` varchar(50) NOT NULL,
          PRIMARY KEY (`service_id`),
          KEY `team_id` (`team_id`),
          CONSTRAINT `services_ibfk_1` FOREIGN KEY (`team_id`) REFERENCES `teams` (`team_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `api_usage` (
          `event_id` varchar(36) NOT NULL,
          `event_ts` datetime NOT NULL,
          `team_id` varchar(50) NOT NULL,
          `service_id` varchar(100) NOT NULL,
          `latency_ms` int NOT NULL,
          `status_code` smallint NOT NULL,
          `cost_usd` decimal(10,4) NOT NULL,
          PRIMARY KEY (`event_id`),
          KEY `team_id` (`team_id`),
          KEY `idx_usage_service_time` (`service_id`,`event_ts`),
          CONSTRAINT `api_usage_ibfk_1` FOREIGN KEY (`team_id`) REFERENCES `teams` (`team_id`),
          CONSTRAINT `api_usage_ibfk_2` FOREIGN KEY (`service_id`) REFERENCES `services` (`service_id`),
          CONSTRAINT `api_usage_chk_1` CHECK ((`latency_ms` >= 0)),
          CONSTRAINT `api_usage_chk_2` CHECK ((`cost_usd` >= 0))
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `rejected_events` (
          `rejection_id` bigint NOT NULL AUTO_INCREMENT,
          `event_id` varchar(36) DEFAULT NULL,
          `raw_payload` json NOT NULL,
          `rejection_reason` varchar(255) NOT NULL,
          `rejected_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
          PRIMARY KEY (`rejection_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `cost_anomaly_alerts` (
          `alert_id` bigint NOT NULL AUTO_INCREMENT,
          `detected_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
          `team_id` varchar(50) NOT NULL,
          `service_id` varchar(100) NOT NULL,
          `spend_last_5_min` decimal(10,4) NOT NULL,
          `budget_percent` decimal(6,2) NOT NULL,
          `error_percent` decimal(6,2) NOT NULL,
          `reason` varchar(255) NOT NULL,
          PRIMARY KEY (`alert_id`),
          KEY `team_id` (`team_id`),
          KEY `service_id` (`service_id`),
          CONSTRAINT `cost_anomaly_alerts_ibfk_1` FOREIGN KEY (`team_id`) REFERENCES `teams` (`team_id`),
          CONSTRAINT `cost_anomaly_alerts_ibfk_2` FOREIGN KEY (`service_id`) REFERENCES `services` (`service_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `etl_run_audit` (
          `run_id` bigint NOT NULL AUTO_INCREMENT,
          `run_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
          `raw_count` int NOT NULL,
          `clean_count` int NOT NULL,
          `rejected_count` int NOT NULL,
          `duplicate_count` int NOT NULL,
          `alert_count` int NOT NULL,
          `quality_pass` tinyint(1) NOT NULL,
          PRIMARY KEY (`run_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
        """
        CREATE TABLE IF NOT EXISTS `pipeline_control` (
          `control_id` int NOT NULL,
          `scenario` varchar(20) NOT NULL DEFAULT 'normal',
          `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
          `producer_last_seen` datetime DEFAULT NULL,
          `producer_sent_count` bigint NOT NULL DEFAULT 0,
          PRIMARY KEY (`control_id`),
          CONSTRAINT `pipeline_control_chk_1` CHECK ((`scenario` in ('normal','anomaly')))
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """,
    ]

    with connection.cursor() as cursor:
        for stmt in statements:
            cursor.execute(stmt)

        # Ensure optional heartbeat columns exist even if pipeline_control was created earlier manually.
        cursor.execute(
            """
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
              AND TABLE_NAME = 'pipeline_control'
            """
        )
        raw_cols = cursor.fetchall()
        existing_cols = {
            row["COLUMN_NAME"] if isinstance(row, dict) else row[0]
            for row in raw_cols
        }

        if "updated_at" not in existing_cols:
            cursor.execute(
                "ALTER TABLE `pipeline_control` "
                "ADD COLUMN `updated_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
            )
        if "producer_last_seen" not in existing_cols:
            cursor.execute(
                "ALTER TABLE `pipeline_control` ADD COLUMN `producer_last_seen` datetime DEFAULT NULL"
            )
        if "producer_sent_count" not in existing_cols:
            cursor.execute(
                "ALTER TABLE `pipeline_control` ADD COLUMN `producer_sent_count` bigint NOT NULL DEFAULT 0"
            )

        cursor.execute(
            """
            INSERT IGNORE INTO `teams` (`team_id`, `team_name`, `hourly_budget_usd`)
            VALUES
              ('TEAM_GROWTH', 'Growth', 12.00),
              ('TEAM_IDENTITY', 'Identity', 8.00),
              ('TEAM_PAYMENTS', 'Payments', 10.00)
            """
        )
        cursor.execute(
            """
            INSERT IGNORE INTO `services` (`service_id`, `service_name`, `team_id`)
            VALUES
              ('checkout-api', 'Checkout API', 'TEAM_PAYMENTS'),
              ('fraud-scorer-api', 'Fraud Scorer API', 'TEAM_PAYMENTS'),
              ('login-api', 'Login API', 'TEAM_IDENTITY'),
              ('recommendation-api', 'Recommendation API', 'TEAM_GROWTH')
            """
        )
        cursor.execute(
            """
            INSERT IGNORE INTO `pipeline_control` (`control_id`, `scenario`)
            VALUES (1, 'normal')
            """
        )

    connection.commit()
