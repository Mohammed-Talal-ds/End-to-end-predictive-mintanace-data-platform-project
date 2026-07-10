import os

# ---------------------------------------------------------
# ClickHouse Connection
# ---------------------------------------------------------

CLICKHOUSE_HOST = os.getenv(
    "CLICKHOUSE_HOST",
    "clickhouse",
)

CLICKHOUSE_PORT = int(
    os.getenv(
        "CLICKHOUSE_PORT",
        8123,
    )
)

CLICKHOUSE_USER = os.getenv(
    "CLICKHOUSE_USER",
    "admin",
)

CLICKHOUSE_PASSWORD = os.getenv(
    "CLICKHOUSE_PASSWORD",
    "admin",
)

# ---------------------------------------------------------
# Analytics Database
# ---------------------------------------------------------

CLICKHOUSE_DATABASE = os.getenv(
    "CLICKHOUSE_GOLD_DATABASE",
    "predictive_maintenance_analytics",
)