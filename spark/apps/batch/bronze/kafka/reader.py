import json
from pyspark.sql import SparkSession, DataFrame
from logger import logger
from bronze.kafka.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    KAFKA_INITIAL_OFFSET,
)
from bronze.kafka.offset_manager import OffsetManager

class KafkaReader:

    def __init__(
        self,
        spark: SparkSession,
        checkpoint_dir: str,
    ):
        self.spark = spark
        self.offset_manager = OffsetManager(checkpoint_dir)

    def read(self) -> DataFrame:
        offsets = self.offset_manager.load()

        if offsets is None:
            logger.info("Initial Kafka load.")
            starting_offsets = KAFKA_INITIAL_OFFSET
        else:
            logger.info(f"Reading Kafka from offsets {offsets}")
            starting_offsets = json.dumps(offsets)

        df = (
            self.spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", starting_offsets)
            .option("endingOffsets", "latest")
            .load()
        )

        logger.info("Kafka batch loaded.")
        return df

    # ---------------------------------------------------------
    # Save Offsets
    # ---------------------------------------------------------
    def save_offsets(self, df):
        if df.rdd.isEmpty():
            logger.info("No Kafka records read.")
            return

        # 1. Get the new max offsets from the CURRENT batch
        current_max_offsets = (
            df.groupBy("topic", "partition")
            .max("offset")
            .collect()
        )

        # 2. Load the PREVIOUS offsets so we don't lose silent partitions
        previous_offsets = self.offset_manager.load()
        
        # 3. Create a dictionary to hold our merged offsets
        if previous_offsets is None:
            offset_json = {}
        else:
            # Start with the old offsets
            offset_json = previous_offsets.copy() 

        # 4. Update the dictionary with the new values
        for row in current_max_offsets:
            topic = row["topic"]
            partition = str(row["partition"])
            offset = row["max(offset)"] + 1

            if topic not in offset_json:
                offset_json[topic] = {}

            offset_json[topic][partition] = offset

        # 5. Save the safely merged offsets back to disk
        self.offset_manager.save(offset_json)