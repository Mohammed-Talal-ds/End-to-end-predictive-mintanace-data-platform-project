from pyspark.sql import DataFrame
from pyspark.sql.utils import AnalysisException

from logger import logger


class BronzeWriter:
    """
    Generic Iceberg writer for Medallion layers.
    """

    def __init__(self, spark):
        self.spark = spark

    def _table_exists(self, namespace: str, table_name: str) -> bool:
        """
        Check if an Iceberg table already exists.
        """

        full_table_name = f"pm_catalog.{namespace}.{table_name}"

        try:
            self.spark.table(full_table_name)
            return True

        except AnalysisException:
            return False

    def write(
        self,
        df: DataFrame,
        namespace: str,
        table_name: str,
        mode: str = "append"
    ) -> None:

        full_table_name = f"pm_catalog.{namespace}.{table_name}"

        logger.info(f"Writing table: {full_table_name}")

        if not self._table_exists(namespace, table_name):

            logger.info(
                f"Table '{full_table_name}' does not exist. Creating Iceberg table."
            )

            (
                df.writeTo(full_table_name)
                .using("iceberg")
                .create()
            )

            logger.info(f"Table '{full_table_name}' created successfully.")

            return

        logger.info(
            f"Table '{full_table_name}' already exists. Using mode '{mode}'."
        )

        (
            df.write
            .format("iceberg")
            .mode(mode)
            .save(full_table_name)
        )

        logger.info(f"Finished writing '{full_table_name}'.")