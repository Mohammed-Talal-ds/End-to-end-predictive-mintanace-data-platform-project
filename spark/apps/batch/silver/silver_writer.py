from pyspark.sql import DataFrame

from logger import logger


class SilverWriter:

    def __init__(self, spark):

        self.spark = spark

    # ---------------------------------------------------------
    # Generic Iceberg Writer
    # ---------------------------------------------------------

    def write(
        self,
        df: DataFrame,
        table_name: str,
        mode: str = "append",
    ) -> None:

        full_table = f"pm_catalog.silver.{table_name}"

        logger.info(
            f"Writing Silver table: {full_table} with mode '{mode}'"
        )

        # Use saveAsTable instead of save
        (
            df.write
            .format("iceberg")
            .mode(mode)
            .saveAsTable(full_table)
        )

        logger.info(
            f"Finished writing '{full_table}'."
        )

    # ---------------------------------------------------------
    # Quarantine Writer
    # ---------------------------------------------------------

    def write_quarantine(
        self,
        df: DataFrame,
        mode: str = "append",
    ) -> None:

        if df.rdd.isEmpty():

            logger.info(
                "No invalid records found."
            )

            return

        logger.warning(
            "Writing quarantined records."
        )

        self.write(
            df=df,
            table_name="quarantine",
            mode=mode,
        )