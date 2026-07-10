from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col
from pyspark.sql.functions import trim
from pyspark.sql.functions import when

from logger import logger


class SilverCleaner:
    """
    Performs generic Silver cleaning.

    Responsibilities
    ----------------
    * Remove Bronze metadata
    * Trim strings
    * Normalize empty strings
    * Separate valid / invalid rows

    No joins.
    No feature engineering.
    """

    BRONZE_METADATA = [
        "ingestion_time",
        "source_system",
        "source_table",
        "pipeline_run_id",
    ]

    REQUIRED_COLUMNS = {

        "machines": [
            "machineID",
            "model",
            "age",
        ],

        "telemetry": [
            "datetime",
            "machineID",
            "volt",
            "rotate",
            "pressure",
            "vibration",
        ],

        "maint": [
            "datetime",
            "machineID",
            "comp",
        ],

        "failures": [
            "datetime",
            "machineID",
            "failure",
        ],
    }

    def clean(
        self,
        df: DataFrame,
        table_name: str,
    ) -> Tuple[DataFrame, DataFrame]:

        logger.info(
            f"Cleaning Silver table '{table_name}'"
        )

        # -------------------------------------------------
        # Drop Bronze metadata
        # -------------------------------------------------

        existing = [
            c
            for c in self.BRONZE_METADATA
            if c in df.columns
        ]

        if existing:

            df = df.drop(*existing)

        # -------------------------------------------------
        # Trim string columns
        # -------------------------------------------------

        for field in df.schema.fields:

            if field.dataType.simpleString() == "string":

                df = df.withColumn(
                    field.name,
                    trim(col(field.name)),
                )

                df = df.withColumn(
                    field.name,
                    when(
                        col(field.name) == "",
                        None,
                    ).otherwise(col(field.name))
                )

        # -------------------------------------------------
        # Build validation condition
        # -------------------------------------------------

        required = self.REQUIRED_COLUMNS[table_name]

        valid_condition = None

        for column in required:

            condition = col(column).isNotNull()

            if valid_condition is None:

                valid_condition = condition

            else:

                valid_condition = (
                    valid_condition &
                    condition
                )

        valid_df = df.filter(valid_condition)

        invalid_df = df.filter(~valid_condition)

        logger.info(
            f"{table_name}: "
            f"{valid_df.count()} valid rows | "
            f"{invalid_df.count()} invalid rows"
        )

        return valid_df, invalid_df