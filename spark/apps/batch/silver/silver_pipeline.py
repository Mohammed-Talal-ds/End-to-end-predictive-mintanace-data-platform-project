import uuid
from pyspark.sql.functions import current_timestamp, lit

from config import (
    LOAD_STRATEGY,
    TIMESTAMP_COLUMNS,
)

from logger import logger

from bronze.metadata_manager import MetadataManager

from silver.bronze_reader import BronzeReader
from silver.cleaner import SilverCleaner
from silver.joiner import SilverJoiner
from silver.validator import SilverValidator
from silver.silver_writer import SilverWriter


class SilverPipeline:

    def __init__(self, spark):

        self.spark = spark

        self.reader = BronzeReader(spark)
        self.cleaner = SilverCleaner()
        self.joiner = SilverJoiner()
        self.validator = SilverValidator()
        self.writer = SilverWriter(spark)

        self.metadata = MetadataManager()

        self.pipeline_run_id = str(uuid.uuid4())

    # ---------------------------------------------------------
    # Read Bronze Tables
    # ---------------------------------------------------------

    def _read_tables(self):

        tables = {}

        # -------------------------------------------------
        # Machines dimension
        # Always read full
        # -------------------------------------------------

        tables["machines"] = self.reader.read_table("machines")

        # -------------------------------------------------
        # Read Silver watermark
        # -------------------------------------------------

        last_timestamp = self.metadata.get_last_loaded_timestamp(
            pipeline_name="silver",
            table_name="predictive_maintenance",
        )

        # -------------------------------------------------
        # First run
        # -------------------------------------------------

        if last_timestamp is None:

            logger.warning(
                "First Silver execution. Reading full Bronze tables."
            )

            tables["telemetry"] = self.reader.read_table("telemetry")
            tables["maint"] = self.reader.read_table("maint")
            tables["failures"] = self.reader.read_table("failures")

        # -------------------------------------------------
        # Incremental runs
        # -------------------------------------------------

        else:

            tables["telemetry"] = self.reader.read_incremental(
                table_name="telemetry",
                timestamp_column=TIMESTAMP_COLUMNS["telemetry"],
                last_loaded_timestamp=last_timestamp,
            )

            tables["maint"] = self.reader.read_incremental(
                table_name="maint",
                timestamp_column=TIMESTAMP_COLUMNS["maint"],
                last_loaded_timestamp=last_timestamp,
            )

            tables["failures"] = self.reader.read_incremental(
                table_name="failures",
                timestamp_column=TIMESTAMP_COLUMNS["failures"],
                last_loaded_timestamp=last_timestamp,
            )

        return tables

    # ---------------------------------------------------------
    # Run
    # ---------------------------------------------------------


    def run(self):

        logger.info("=" * 70)
        logger.info("Starting Silver Pipeline")

        tables = self._read_tables()

        # -------------------------------------------------
        # Clean
        # -------------------------------------------------

        telemetry, telemetry_bad = self.cleaner.clean(
            tables["telemetry"],
            "telemetry",
        )

        machines, machines_bad = self.cleaner.clean(
            tables["machines"],
            "machines",
        )

        maint, maint_bad = self.cleaner.clean(
            tables["maint"],
            "maint",
        )

        failures, failures_bad = self.cleaner.clean(
            tables["failures"],
            "failures",
        )

        # -------------------------------------------------
        # Join
        # -------------------------------------------------

        silver_df = self.joiner.join(
            telemetry,
            machines,
            maint,
            failures,
        )

        # -------------------------------------------------
        # Validate
        # -------------------------------------------------

        valid_df, invalid_df = self.validator.validate(
            silver_df
        )

        invalid_df = (

            invalid_df

            .unionByName(
                telemetry_bad,
                allowMissingColumns=True,
            )

            .unionByName(
                machines_bad,
                allowMissingColumns=True,
            )

            .unionByName(
                maint_bad,
                allowMissingColumns=True,
            )

            .unionByName(
                failures_bad,
                allowMissingColumns=True,
            )

        )

        # -------------------------------------------------
        # Add Silver Metadata
        # -------------------------------------------------

        logger.info("Adding Silver metadata")

        valid_df = (

            valid_df

            .withColumn(
                "ingestion_time",
                current_timestamp(),
            )

            .withColumn(
                "source_system",
                lit("bronze"),
            )

            .withColumn(
                "pipeline_run_id",
                lit(self.pipeline_run_id),
            )

        )

        valid_rows = valid_df.count()

        logger.info(
            f"Rows ready for Silver: {valid_rows}"
        )

        # -------------------------------------------------
        # Write Silver
        # -------------------------------------------------

        self.writer.write(

            df=valid_df,

            table_name="predictive_maintenance",

            mode="append",

        )

        self.writer.write_quarantine(
            invalid_df
        )

        # -------------------------------------------------
        # Update Metadata
        # -------------------------------------------------

        if valid_rows == 0:

            logger.warning(
                "No valid Silver records."
            )

            self.metadata.close()

            return

        max_timestamp = (

            valid_df

            .agg(
                {
                    "datetime": "max"
                }
            )

            .collect()[0][0]

        )

        self.metadata.update_metadata(

            pipeline_name="silver",

            table_name="predictive_maintenance",

            last_loaded_timestamp=max_timestamp,

            rows_processed=valid_rows,

        )

        self.metadata.close()

        logger.info("=" * 70)
        logger.info("Silver Pipeline Finished Successfully")