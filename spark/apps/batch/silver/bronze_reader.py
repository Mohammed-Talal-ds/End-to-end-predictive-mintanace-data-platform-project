from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

from logger import logger


class BronzeReader:

    def __init__(self, spark: SparkSession):

        self.spark = spark

    # ---------------------------------------------------------
    # Read Entire Bronze Table
    # ---------------------------------------------------------

    def read_table(
        self,
        table_name: str,
    ) -> DataFrame:

        full_table = f"pm_catalog.bronze.{table_name}"

        logger.info(
            f"Reading Bronze table '{full_table}'"
        )

        df = self.spark.table(full_table)

        logger.info(
            f"Successfully loaded '{full_table}'"
        )

        return df

    # ---------------------------------------------------------
    # Incremental Read
    # ---------------------------------------------------------

    def read_incremental(
        self,
        table_name: str,
        timestamp_column: str,
        last_loaded_timestamp,
    ) -> DataFrame:

        full_table = f"pm_catalog.bronze.{table_name}"

        # First Silver run
        if last_loaded_timestamp is None:

            logger.warning(
                f"No previous Silver metadata found for '{table_name}'. "
                f"Reading full Bronze table."
            )

            return self.read_table(table_name)

        logger.info(
            f"Reading incremental data from '{full_table}' "
            f"since {last_loaded_timestamp}"
        )

        df = (

            self.spark.table(full_table)

            .filter(
                f"{timestamp_column} > TIMESTAMP '{last_loaded_timestamp}'"
            )

        )

        logger.info(
            f"Incremental read prepared for '{table_name}'."
        )

        return df