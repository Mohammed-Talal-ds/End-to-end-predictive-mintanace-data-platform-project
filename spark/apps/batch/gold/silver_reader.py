from pyspark.sql import DataFrame
from pyspark.sql import SparkSession

from logger import logger


class SilverReader:

    def __init__(self, spark: SparkSession):

        self.spark = spark

    # ---------------------------------------------------------
    # Read Full Silver Table
    # ---------------------------------------------------------

    def read_table(
        self,
        table_name: str,
    ) -> DataFrame:

        full_table = f"pm_catalog.silver.{table_name}"

        logger.info(
            f"Reading Silver table '{full_table}'"
        )

        df = self.spark.table(full_table)

        logger.info(
            f"Successfully loaded '{full_table}'"
        )

        return df