from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
)

from pyspark.sql.types import (
    StructField,
    StructType,
    IntegerType,
    DoubleType,
    StringType,
)

from logger import logger


class KafkaParser:

    def __init__(self):

        self.schema = StructType(

            [

                StructField(
                    "timestamp",
                    StringType(),
                ),

                StructField(
                    "machine_id",
                    IntegerType(),
                ),

                StructField(
                    "volt",
                    DoubleType(),
                ),

                StructField(
                    "rotate",
                    DoubleType(),
                ),

                StructField(
                    "pressure",
                    DoubleType(),
                ),

                StructField(
                    "vibration",
                    DoubleType(),
                ),

            ]

        )

    # ---------------------------------------------------------
    # Parse Kafka JSON
    # ---------------------------------------------------------

    def parse(
        self,
        kafka_df: DataFrame,
    ) -> DataFrame:

        logger.info(
            "Parsing Kafka telemetry."
        )

        df = (

            kafka_df

            .selectExpr(
                "CAST(value AS STRING) AS json"
            )

            .select(

                from_json(
                    col("json"),
                    self.schema,
                ).alias("data")

            )

            .select("data.*")

            .withColumn(
                "datetime",
                to_timestamp("timestamp"),
            )

            .drop("timestamp")

            .withColumnRenamed(
                "machine_id",
                "machineID",
            )

        )

        logger.info(
            "Kafka telemetry parsed successfully."
        )

        return df.select(

            "datetime",

            "machineID",

            "volt",

            "rotate",

            "pressure",

            "vibration",

        )