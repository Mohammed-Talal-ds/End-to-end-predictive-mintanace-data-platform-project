from pyspark.sql import SparkSession
from pyspark.sql import DataFrame


def load_machine_metadata(
    spark: SparkSession,
    path: str
) -> DataFrame:

    metadata_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )

    metadata_df = (
        metadata_df
        .withColumnRenamed("machineID", "machine_id")
    )

    return metadata_df