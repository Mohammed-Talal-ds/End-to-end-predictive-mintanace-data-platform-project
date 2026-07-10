from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json

from schemas import telemetry_schema


def parse_stream(df: DataFrame) -> DataFrame:
    """
    Parse Kafka JSON payload into structured columns.
    """

    parsed_df = (
        df.select(
            col("timestamp").alias("kafka_timestamp"),
            col("partition"),
            col("offset"),
            col("value").cast("string").alias("json")
        )
        .select(
            "kafka_timestamp",
            "partition",
            "offset",
            from_json(col("json"), telemetry_schema).alias("data")
        )
        .select(
            "kafka_timestamp",
            "partition",
            "offset",
            "data.*"
        )
    )

    return parsed_df