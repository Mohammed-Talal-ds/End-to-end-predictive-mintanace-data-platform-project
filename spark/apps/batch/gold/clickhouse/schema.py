from logger import logger

from .client import ClickHouseClient


class ClickHouseSchema:

    def __init__(self):

        self.client = ClickHouseClient()

    # ---------------------------------------------------------
    # Maintenance Summary
    # ---------------------------------------------------------

    def create_maintenance_summary(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS maintenance_summary
            (

                maintenance_component String,

                maintenance_count UInt64,

                affected_machines UInt64,

                last_maintenance DateTime,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY maintenance_component
            """
        )

    # ---------------------------------------------------------
    # Failure Summary
    # ---------------------------------------------------------

    def create_failure_summary(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS failure_summary
            (

                failure_type String,

                failure_count UInt64,

                affected_machines UInt64,

                last_failure DateTime,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY failure_type
            """
        )

    # ---------------------------------------------------------
    # Model Statistics
    # ---------------------------------------------------------

    def create_model_statistics(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS model_statistics
            (

                model String,

                total_machines UInt64,

                average_age Float64,

                maintenance_events UInt64,

                failure_events UInt64,

                failure_rate Float64,

                maintenance_rate Float64,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY model
            """
        )

    # ---------------------------------------------------------
    # Component Statistics
    # ---------------------------------------------------------

    def create_component_statistics(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS component_statistics
            (

                component String,

                maintenance_events UInt64,

                failure_events UInt64,

                maintenance_failure_ratio Float64,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY component
            """
        )

    # ---------------------------------------------------------
    # Machine Health
    # ---------------------------------------------------------

    def create_machine_health(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS machine_health
            (

                machineID UInt32,

                model String,

                age UInt32,

                avg_volt Float64,

                avg_rotate Float64,

                avg_pressure Float64,

                avg_vibration Float64,

                maintenance_events UInt64,

                failure_events UInt64,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY machineID
            """
        )

    # ---------------------------------------------------------
    # Sensor Statistics
    # ---------------------------------------------------------

    def create_sensor_statistics(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_statistics
            (

                avg_volt Float64,
                std_volt Float64,
                min_volt Float64,
                max_volt Float64,

                avg_rotate Float64,
                std_rotate Float64,
                min_rotate Float64,
                max_rotate Float64,

                avg_pressure Float64,
                std_pressure Float64,
                min_pressure Float64,
                max_pressure Float64,

                avg_vibration Float64,
                std_vibration Float64,
                min_vibration Float64,
                max_vibration Float64,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY tuple()
            """
        )

    # ---------------------------------------------------------
    # Daily Statistics
    # ---------------------------------------------------------

    def create_daily_statistics(self):

        self.client.execute(
            """
            CREATE TABLE IF NOT EXISTS daily_statistics
            (

                date Date,

                avg_volt Float64,

                avg_rotate Float64,

                avg_pressure Float64,

                avg_vibration Float64,

                maintenance_events UInt64,

                failure_events UInt64,

                ingestion_time DateTime,

                source_system String,

                pipeline_run_id String

            )

            ENGINE = MergeTree()

            ORDER BY date
            """
    )

    # ---------------------------------------------------------
    # Create Everything
    # ---------------------------------------------------------

    def create_all(self):

        logger.info(
            "Creating Analytics ClickHouse schema..."
        )

        self.create_maintenance_summary()
        self.create_failure_summary()
        self.create_model_statistics()
        self.create_component_statistics()
        self.create_machine_health()
        self.create_sensor_statistics()
        self.create_daily_statistics()

        logger.info(
            "Analytics schema ready."
        )