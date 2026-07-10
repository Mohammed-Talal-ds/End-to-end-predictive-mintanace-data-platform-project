from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from logger import logger


class DataValidator:
    """
    Generic validator for Bronze layer.

    Responsibilities
    ----------------
    - Validate required columns
    - Remove NULL records
    - Remove duplicate records
    - Validate numeric ranges
    """

    def __init__(self):
        pass

    # ---------------------------------------------------------
    # Public API
    # ---------------------------------------------------------

    def validate(self, df: DataFrame, table_name: str) -> DataFrame:

        logger.info(f"Starting validation for table '{table_name}'")

        if table_name == "machines":
            df = self._validate_machines(df)

        elif table_name == "telemetry":
            df = self._validate_telemetry(df)

        elif table_name == "maint":
            df = self._validate_maintenance(df)

        elif table_name == "failures":
            df = self._validate_failures(df)

        else:
            raise ValueError(f"Unsupported table: {table_name}")

        logger.info(f"Validation completed for '{table_name}'")

        return df

    # ---------------------------------------------------------
    # Machines
    # ---------------------------------------------------------

    def _validate_machines(self, df: DataFrame) -> DataFrame:

        before = df.count()

        df = df.dropna(
            subset=[
                "machineID",
                "model",
                "age"
            ]
        )

        df = df.dropDuplicates(["machineID"])

        df = df.filter(col("age") >= 0)

        after = df.count()

        logger.info(
            f"machines: removed {before-after} invalid rows"
        )

        return df

    # ---------------------------------------------------------
    # Telemetry
    # ---------------------------------------------------------

    def _validate_telemetry(self, df: DataFrame) -> DataFrame:

        before = df.count()

        df = df.dropna(
            subset=[
                "datetime",
                "machineID",
                "volt",
                "rotate",
                "pressure",
                "vibration"
            ]
        )

        df = df.dropDuplicates(
            [
                "datetime",
                "machineID"
            ]
        )

        after = df.count()

        logger.info(
            f"telemetry: removed {before-after} invalid rows"
        )

        return df

    # ---------------------------------------------------------
    # Maintenance
    # ---------------------------------------------------------

    def _validate_maintenance(self, df: DataFrame) -> DataFrame:

        before = df.count()

        df = df.dropna(
            subset=[
                "datetime",
                "machineID",
                "comp"
            ]
        )

        df = df.dropDuplicates(
            [
                "datetime",
                "machineID",
                "comp"
            ]
        )

        after = df.count()

        logger.info(
            f"maint: removed {before-after} invalid rows"
        )

        return df

    # ---------------------------------------------------------
    # Failures
    # ---------------------------------------------------------

    def _validate_failures(self, df: DataFrame) -> DataFrame:

        before = df.count()

        df = df.dropna(
            subset=[
                "datetime",
                "machineID",
                "failure"
            ]
        )

        df = df.dropDuplicates(
            [
                "datetime",
                "machineID",
                "failure"
            ]
        )

        after = df.count()

        logger.info(
            f"failures: removed {before-after} invalid rows"
        )

        return df