import os

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 8123))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "admin")
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DATABASE", "predictive_maintenance")
CLICKHOUSE_TABLE = os.getenv("CLICKHOUSE_TABLE", "predictions")