from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

from logger import logger


def load_machine_metadata(
    spark: SparkSession,
) -> DataFrame:

    table_name = "pm_catalog.bronze.machines"

    logger.info(
        "Loading machine metadata from Iceberg..."
    )

    metadata_df = (
        spark.table(table_name)
        .select(
            "machineid",
            "model",
            "age"
        )
        .withColumnRenamed("machineid", "machine_id")
        .dropDuplicates(["machine_id"])
        .cache()
    )

    row_count = metadata_df.count()

    logger.info(
        f"Loaded {row_count} machines from Bronze layer."
    )

    return metadata_df