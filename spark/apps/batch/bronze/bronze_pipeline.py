import uuid

from bronze.enricher import BronzeEnricher
from config import (
    LOAD_STRATEGY,
    TIMESTAMP_COLUMNS,
)

from logger import logger

from postgres.reader import PostgresReader

from bronze.kafka.reader import KafkaReader
from bronze.kafka.parser import KafkaParser
from bronze.kafka.settings import (
    KAFKA_CHECKPOINT_DIR,
)

from bronze.validator import DataValidator
from bronze.metadata_manager import MetadataManager
from bronze.bronze_writer import BronzeWriter

from pyspark.sql.functions import current_timestamp, lit

class BronzePipeline:

    def __init__(self, spark):

        self.spark = spark

        self.reader = PostgresReader(spark)
        self.validator = DataValidator()
        self.enricher = BronzeEnricher()
        self.writer = BronzeWriter(spark)
        self.metadata = MetadataManager()
        self.reader = PostgresReader(spark)

        self.kafka_reader = KafkaReader(
            spark,
            checkpoint_dir=KAFKA_CHECKPOINT_DIR,
        )

        self.kafka_parser = KafkaParser()

        self.validator = DataValidator()

        self.enricher = BronzeEnricher()

        self.writer = BronzeWriter(spark)

        self.metadata = MetadataManager()

        self.pipeline_run_id = str(uuid.uuid4())

        self.pipeline_run_id = str(uuid.uuid4())

    # ---------------------------------------------------------
    # Process One Table
    # ---------------------------------------------------------

    def run_table(self, table_name: str):

        logger.info("=" * 70)
        logger.info(f"Starting Bronze Pipeline : {table_name}")

        strategy = LOAD_STRATEGY[table_name]

        # ----------------------------------------
        # Read Source
        # ----------------------------------------

        # ----------------------------------------
# Read Source
# ----------------------------------------

        if table_name == "telemetry":

            logger.info("Reading telemetry from PostgreSQL")

            last_timestamp = self.metadata.get_last_loaded_timestamp(
                "bronze",
                table_name,
            )

            postgres_df = self.reader.read_incremental(
                table_name="telemetry",
                timestamp_column=TIMESTAMP_COLUMNS["telemetry"],
                last_loaded_timestamp=last_timestamp,
            )

            postgres_df = postgres_df.withColumn(
                "source_system",
                lit("postgres"),
            )

            logger.info("Reading telemetry from Kafka")

            kafka_raw = self.kafka_reader.read()

            kafka_df = self.kafka_parser.parse(
                kafka_raw
            )

            kafka_df = kafka_df.withColumn(
                "source_system",
                lit("kafka"),
            )

            df = postgres_df.unionByName(
                kafka_df,
                allowMissingColumns=True,
            )

            self.kafka_reader.save_offsets(
                kafka_raw
            )

        else:

            if strategy == "FULL":

                df = self.reader.read_table(
                    table_name
                )

            elif strategy == "INCREMENTAL":

                last_timestamp = self.metadata.get_last_loaded_timestamp(
                    "bronze",
                    table_name,
                )

                df = self.reader.read_incremental(
                    table_name=table_name,
                    timestamp_column=TIMESTAMP_COLUMNS[table_name],
                    last_loaded_timestamp=last_timestamp,
                )

            else:

                raise ValueError(
                    f"Unknown load strategy '{strategy}'"
                )
        source_rows = df.count()
        logger.info(
            f"Rows read from PostgreSQL : {source_rows}"
        )

        if source_rows == 0:

            logger.warning(
                f"No new rows found for '{table_name}'."
            )

            return

        # ----------------------------------------
        # Validate
        # ----------------------------------------

        df = self.validator.validate(
            df,
            table_name,
        )

        valid_rows = df.count()

        logger.info(
            f"Rows after validation : {valid_rows}"
        )

        # ----------------------------------------
        # Bronze Enrichment
        # ----------------------------------------

        df = self.enricher.enrich(
            df=df,
            source_system="postgres",
            source_table=table_name,
            pipeline_run_id=self.pipeline_run_id,
        )

        # ----------------------------------------
        # Write Bronze
        # ----------------------------------------

        write_mode = (
            "overwrite"
            if strategy == "FULL"
            else "append"
        )

        self.writer.write(
            df=df,
            namespace="bronze",
            table_name=table_name,
            mode=write_mode,
        )
        if table_name == "telemetry":

            self.kafka_reader.save_offsets(
                kafka_raw
            )
        
        # ----------------------------------------
        # Update Metadata
        # ----------------------------------------

        if strategy == "INCREMENTAL":

            max_timestamp = (

                df

                .agg(
                    {
                        TIMESTAMP_COLUMNS[table_name]: "max"
                    }
                )

                .collect()[0][0]

            )

        else:

            max_timestamp = None

        self.metadata.update_metadata(

            pipeline_name="bronze",

            table_name=table_name,

            last_loaded_timestamp=max_timestamp,

            rows_processed=valid_rows,

        )

        logger.info(
            f"Finished Bronze Pipeline : {table_name}"
        )

    # ---------------------------------------------------------
    # Process All Tables
    # ---------------------------------------------------------

    def run(self):

        for table in LOAD_STRATEGY:

            self.run_table(table)

        self.metadata.close()

        logger.info("=" * 70)
        logger.info("Bronze Pipeline Finished Successfully")