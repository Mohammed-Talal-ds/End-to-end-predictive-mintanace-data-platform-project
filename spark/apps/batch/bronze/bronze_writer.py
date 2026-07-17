from pyspark.sql import DataFrame
from pyspark.sql.utils import AnalysisException

from logger import logger


class BronzeWriter:

    def __init__(self, spark):
        self.spark = spark

    def _table_exists(
        self,
        namespace: str,
        table_name: str,
    ) -> bool:

        full_table = f"pm_catalog.{namespace}.{table_name}"

        try:

            self.spark.table(full_table)

            return True

        except AnalysisException:

            return False


    def _create_table(
        self,
        df: DataFrame,
        namespace: str,
        table_name: str,
    ):

        full_table = f"pm_catalog.{namespace}.{table_name}"

        writer = (

            df.writeTo(full_table)

            .using("iceberg")

        )



        if table_name in [

            "telemetry",
            "maint",
            "failures",

        ]:

            logger.info(
                f"Creating '{full_table}' "
                "partitioned by days(datetime)"
            )

            (

                writer

                .partitionedBy("days(datetime)")

                .create()

            )

        else:

            logger.info(
                f"Creating '{full_table}' without partitions"
            )

            writer.create()



    def write(
        self,
        df: DataFrame,
        namespace: str,
        table_name: str,
        mode: str = "append",
    ):

        full_table = f"pm_catalog.{namespace}.{table_name}"

        logger.info(
            f"Writing table '{full_table}'"
        )


        if not self._table_exists(namespace, table_name):

            self._create_table(
                df=df,
                namespace=namespace,
                table_name=table_name,
            )

            logger.info(
                f"Created '{full_table}'"
            )

            return

        logger.info(
            f"Table exists. Writing using mode '{mode}'"
        )

        (

            df.write

            .format("iceberg")

            .mode(mode)

            .save(full_table)

        )

        logger.info(
            f"Finished writing '{full_table}'"
        )