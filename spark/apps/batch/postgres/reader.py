from typing import Optional

from pyspark.sql import SparkSession, DataFrame

from config import (
    POSTGRES_URL,
    POSTGRES_USER,
    POSTGRES_PASSWORD,
)

from logger import logger


class PostgresReader:
    """
    Reusable PostgreSQL reader for Spark batch jobs.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    # ---------------------------------------------------------
    # Internal Reader
    # ---------------------------------------------------------

    def _read_query(self, query: str) -> DataFrame:

        return (
            self.spark.read
            .format("jdbc")
            .option("url", POSTGRES_URL)
            .option("dbtable", f"({query}) AS source")
            .option("user", POSTGRES_USER)
            .option("password", POSTGRES_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .load()
        )

    # ---------------------------------------------------------
    # Full Load
    # ---------------------------------------------------------

    def read_table(self, table_name: str) -> DataFrame:

        logger.info(f"Reading full table '{table_name}'")

        query = f"""
        SELECT *
        FROM {table_name}
        """

        return self._read_query(query)

    # ---------------------------------------------------------
    # Incremental Load
    # ---------------------------------------------------------

    def read_incremental(
        self,
        table_name: str,
        timestamp_column: str,
        last_loaded_timestamp: Optional[str],
    ) -> DataFrame:

        if last_loaded_timestamp is None:

            logger.info(
                f"No previous load found for '{table_name}'. "
                "Performing initial full load."
            )

            return self.read_table(table_name)

        logger.info(
            f"Performing incremental load for '{table_name}' "
            f"since {last_loaded_timestamp}"
        )

        query = f"""
        SELECT *
        FROM {table_name}
        WHERE {timestamp_column} > '{last_loaded_timestamp}'
        """

        return self._read_query(query)