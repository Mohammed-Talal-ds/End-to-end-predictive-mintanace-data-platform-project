from logger import logger

from gold.silver_reader import SilverReader

from .schema import ClickHouseSchema
from .writer import ClickHouseWriter


class GoldLoader:

    TABLES = [

        "maintenance_summary",

        "failure_summary",

        "model_statistics",

        "component_statistics",

        "machine_health",

        "sensor_statistics",

        "daily_statistics",

    ]

    def __init__(self, spark):

        self.spark = spark

        self.reader = SilverReader(spark)

        self.schema = ClickHouseSchema()

        self.writer = ClickHouseWriter()

    # ---------------------------------------------------------

    def load_table(
        self,
        table_name,
    ):

        logger.info(
            f"Loading '{table_name}' from Iceberg."
        )

        df = self.spark.table(
            f"pm_catalog.gold.{table_name}"
        )

        logger.info(
            f"Rows : {df.count()}"
        )

        pdf = df.toPandas()

        self.writer.write(
            table_name,
            pdf,
        )

    # ---------------------------------------------------------

    def run(self):

        logger.info("=" * 70)

        logger.info(
            "Loading Gold tables into ClickHouse"
        )

        self.schema.create_all()

        for table in self.TABLES:

            self.load_table(table)

        logger.info("=" * 70)

        logger.info(
            "ClickHouse loading finished."
        )