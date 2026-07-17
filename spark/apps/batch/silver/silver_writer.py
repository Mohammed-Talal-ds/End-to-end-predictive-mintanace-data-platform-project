from pyspark.sql import DataFrame
from pyspark.sql.utils import AnalysisException

from logger import logger


class SilverWriter:

    def __init__(self, spark):

        self.spark = spark


    def _table_exists(
        self,
        table_name: str,
    ) -> bool:

        full_table = f"pm_catalog.silver.{table_name}"

        try:

            self.spark.table(full_table)

            return True

        except AnalysisException:

            return False


    def write(
        self,
        df: DataFrame,
        table_name: str,
        mode: str = "append",
    ) -> None:

        full_table = f"pm_catalog.silver.{table_name}"

        logger.info(
            f"Writing Silver table '{full_table}'"
        )


        if not self._table_exists(table_name):

            logger.info(
                f"Creating Iceberg table '{full_table}'"
            )

            writer = (

                df.writeTo(full_table)

                .using("iceberg")

            )

            if (
                table_name == "predictive_maintenance"
                and "datetime" in df.columns
            ):

                writer = writer.partitionedBy(
                    "days(datetime)"
                )

                logger.info(
                    "Partitioning by days(datetime)"
                )

            writer.create()

            logger.info(
                f"Table '{full_table}' created successfully."
            )

            return


        logger.info(
            f"Appending into '{full_table}'"
        )

        (

            df.write

            .format("iceberg")

            .mode(mode)

            .save(full_table)

        )

        logger.info(
            f"Finished writing '{full_table}'."
        )


    def write_quarantine(
        self,
        df: DataFrame,
        mode: str = "append",
    ):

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