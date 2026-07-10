from pyspark.sql import Row
import sys
from pathlib import Path


sys.path.append(str(Path(__file__).parent.parent))


from config import get_spark_session
from logger import logger


TEST_NAMESPACE = "bronze"
TEST_TABLE = "iceberg_validation"


def main():

    spark = get_spark_session()

    logger.info("=" * 70)
    logger.info("Starting Iceberg Validation")

    # -----------------------------------------------------
    # Create Namespace
    # -----------------------------------------------------

    logger.info(f"Creating namespace '{TEST_NAMESPACE}' if it does not exist")

    spark.sql(
        f"""
        CREATE NAMESPACE IF NOT EXISTS
        pm_catalog.{TEST_NAMESPACE}
        """
    )

    # -----------------------------------------------------
    # Create Test Data
    # -----------------------------------------------------

    rows = [
        Row(id=1, name="Machine A"),
        Row(id=2, name="Machine B"),
        Row(id=3, name="Machine C"),
    ]

    df = spark.createDataFrame(rows)

    full_table_name = f"pm_catalog.{TEST_NAMESPACE}.{TEST_TABLE}"

    logger.info(f"Writing test table '{full_table_name}'")

    (
        df.writeTo(full_table_name)
        .using("iceberg")
        .createOrReplace()
    )

    logger.info("Write completed successfully")

    # -----------------------------------------------------
    # Read Table Back
    # -----------------------------------------------------

    logger.info("Reading Iceberg table")

    result = spark.table(full_table_name)

    logger.info(f"Rows read: {result.count()}")

    result.printSchema()

    result.show(truncate=False)

    logger.info("Iceberg validation completed successfully")

    logger.info("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()