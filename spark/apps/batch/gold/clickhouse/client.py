import clickhouse_connect

from logger import logger

from .settings import (
    CLICKHOUSE_HOST,
    CLICKHOUSE_PORT,
    CLICKHOUSE_USER,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_DATABASE,
)


class ClickHouseClient:

    def __init__(self):

        logger.info(
            "Connecting to ClickHouse Analytics..."
        )

        self.client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
        )

        self._create_database()

        self.client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE,
        )

        logger.info(
            "Connected to ClickHouse Analytics."
        )

    # ---------------------------------------------------------

    def truncate_table(self, table_name: str):

        self.client.command(
            f"TRUNCATE TABLE {table_name}"
        )

    def _create_database(self):

        logger.info(
            f"Creating database '{CLICKHOUSE_DATABASE}' if needed."
        )

        self.client.command(
            f"""
            CREATE DATABASE IF NOT EXISTS
            {CLICKHOUSE_DATABASE}
            """
        )

    # ---------------------------------------------------------

    def execute(self, query: str):

        return self.client.command(query)

    # ---------------------------------------------------------

    def insert_df(
        self,
        table_name,
        dataframe,
    ):

        self.client.insert_df(
            table_name,
            dataframe,
        )