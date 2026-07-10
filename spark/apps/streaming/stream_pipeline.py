from logger import logger

from config import get_spark_session
from kafka_reader import read_kafka_stream

from parser import parse_stream
from validator import validate_stream

from metadata_loader import load_machine_metadata
from enricher import enrich_machine_metadata
from batch_processor import BatchProcessor


def main():

    logger.info("Starting Streaming Pipeline...")

    spark = get_spark_session()

    # Load metadata once
    metadata_df = load_machine_metadata(
        spark,
        "/opt/spark/apps/streaming/machines.csv"
    )

    logger.info(
        f"Loaded {metadata_df.count()} machine metadata records."
    )

    # Read Kafka stream
    kafka_df = read_kafka_stream(spark)

    # Parse JSON
    parsed_df = parse_stream(kafka_df)

    # Validate telemetry
    validated_df = validate_stream(parsed_df)

    # Enrich with machine metadata
    enriched_df = enrich_machine_metadata(
        validated_df,
        metadata_df
    )
    processor = BatchProcessor()




    # Write to console
    query = (
    enriched_df.writeStream
    .foreachBatch(processor.process_batch)
    .option(
        "checkpointLocation",
        "/opt/spark/checkpoints/streaming"
    )
    .start()
    )
    # query = (
    # enriched_df.writeStream
    # .format("console")
    # .outputMode("append")
    # .option("truncate", False)
    # .start()
    # )

    query.awaitTermination()


if __name__ == "__main__":
    main()