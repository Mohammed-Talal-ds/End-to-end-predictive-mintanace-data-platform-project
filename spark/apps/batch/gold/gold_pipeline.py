import uuid

from pyspark.sql.functions import (
    current_timestamp,
    lit,
)

from logger import logger

from bronze.metadata_manager import MetadataManager

from gold.silver_reader import SilverReader
from gold.gold_writer import GoldWriter

from gold.analytics.maintenance_summary import (
    MaintenanceSummaryBuilder,
)

from gold.analytics.failure_summary import (
    FailureSummaryBuilder,
)

from gold.analytics.model_statistics import (
    ModelStatisticsBuilder,
)

from gold.analytics.component_statistics import (
    ComponentStatisticsBuilder,
)

from gold.analytics.machine_health import (
    MachineHealthBuilder,
)

from gold.analytics.sensor_statistics import (
    SensorStatisticsBuilder,
)

from gold.analytics.daily_statistics import (
    DailyStatisticsBuilder,
)

class GoldPipeline:

    def __init__(self, spark):

        self.spark = spark

        self.reader = SilverReader(spark)
        self.writer = GoldWriter(spark)

        self.metadata = MetadataManager()

        self.pipeline_run_id = str(uuid.uuid4())

        self.maintenance = MaintenanceSummaryBuilder()
        self.failure = FailureSummaryBuilder()
        self.model_stats = ModelStatisticsBuilder()

        self.component_stats = ComponentStatisticsBuilder()

        self.machine_health = MachineHealthBuilder()

        self.sensor_stats = SensorStatisticsBuilder()

        self.daily_stats = DailyStatisticsBuilder()

    # ---------------------------------------------------------
    # Add Gold Metadata
    # ---------------------------------------------------------

    def add_metadata(self, df):

        logger.info("Adding Gold metadata")

        return (

            df

            .withColumn(
                "ingestion_time",
                current_timestamp(),
            )

            .withColumn(
                "source_system",
                lit("silver"),
            )

            .withColumn(
                "pipeline_run_id",
                lit(self.pipeline_run_id),
            )

        )

    # ---------------------------------------------------------
    # Write Gold Table
    # ---------------------------------------------------------

    def write_gold_table(
        self,
        df,
        table_name,
    ):

        logger.info(f"Preparing '{table_name}'")

        df = self.add_metadata(df)

        df.cache()

        rows = df.count()

        self.writer.write(
            df=df,
            table_name=table_name,
        )

        self.metadata.update_metadata(

            pipeline_name="gold",

            table_name=table_name,

            last_loaded_timestamp=None,

            rows_processed=rows,

        )

        logger.info(
            f"{table_name}: {rows} rows written"
        )

        df.unpersist()

    # ---------------------------------------------------------
    # Run
    # ---------------------------------------------------------

    def run(self):

        logger.info("=" * 70)
        logger.info("Starting Gold Pipeline")

        # -----------------------------------------------------
        # Read Silver
        # -----------------------------------------------------

        silver_df = self.reader.read_table(
            "predictive_maintenance"
        )

        logger.info(
            f"Rows read from Silver: {silver_df.count()}"
        )

        # -----------------------------------------------------
        # Maintenance Summary
        # -----------------------------------------------------

        maintenance_df = self.maintenance.build(
            silver_df
        )

        self.write_gold_table(
            maintenance_df,
            "maintenance_summary",
        )

        # -----------------------------------------------------
        # Failure Summary
        # -----------------------------------------------------

        failure_df = self.failure.build(
            silver_df
        )

        self.write_gold_table(
            failure_df,
            "failure_summary",
        )

        # -----------------------------------------------------
        # Model Statistics
        # -----------------------------------------------------

        model_df = self.model_stats.build(
            silver_df
        )

        self.write_gold_table(
            model_df,
            "model_statistics",
        )

        # -----------------------------------------------------
        # Component Statistics
        # -----------------------------------------------------

        component_df = self.component_stats.build(
            silver_df
        )

        self.write_gold_table(
            component_df,
            "component_statistics",
        )

        # -----------------------------------------------------
        # Machine Health
        # -----------------------------------------------------

        machine_health_df = self.machine_health.build(
            silver_df
        )

        self.write_gold_table(
            machine_health_df,
            "machine_health",
        )

        # -----------------------------------------------------
        # Sensor Statistics
        # -----------------------------------------------------

        sensor_df = self.sensor_stats.build(
            silver_df
        )

        self.write_gold_table(
            sensor_df,
            "sensor_statistics",
        )

        # -----------------------------------------------------
        # Daily Statistics
        # -----------------------------------------------------

        daily_df = self.daily_stats.build(
            silver_df
        )

        self.write_gold_table(
            daily_df,
            "daily_statistics",
        )

        # -----------------------------------------------------
        # Finish
        # -----------------------------------------------------

        self.metadata.close()

        logger.info("=" * 70)
        logger.info(
            "Gold Pipeline Finished Successfully"
        )