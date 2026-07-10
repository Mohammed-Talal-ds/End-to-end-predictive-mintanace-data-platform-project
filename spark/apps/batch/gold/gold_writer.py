from pyspark.sql import DataFrame

from logger import logger


class GoldWriter:

    def __init__(self, spark):

        self.spark = spark

    # ---------------------------------------------------------
    # Generic Iceberg Writer
    # ---------------------------------------------------------

    def write(
        self,
        df: DataFrame,
        table_name: str,
        mode: str = "overwrite",
    ) -> None:

        full_table = f"pm_catalog.gold.{table_name}"

        logger.info(
            f"Writing Gold table '{full_table}' "
            f"using mode '{mode}'"
        )

        (
            df.write
            .format("iceberg")
            .mode(mode)
            .saveAsTable(full_table)
        )

        logger.info(
            f"Finished writing '{full_table}'"
        )