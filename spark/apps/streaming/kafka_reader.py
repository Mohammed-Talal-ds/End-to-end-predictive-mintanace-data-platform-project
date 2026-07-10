from pyspark.sql import DataFrame
from logger import logger


def read_kafka_stream(spark) -> DataFrame:

    logger.info("Connecting to Kafka...")

    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "sensor-data")
        .option("startingOffsets", "latest")
        .load()
    )

    logger.info("Kafka stream initialized.")

    return df