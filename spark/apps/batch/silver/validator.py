from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col

from logger import logger


class SilverValidator:
    """
    Validate the integrated Silver dataset.

    Invalid rows are quarantined instead of removed.
    """

    REQUIRED_COLUMNS = [
        "machineID",
        "datetime",
        "volt",
        "rotate",
        "pressure",
        "vibration",
        "model",
        "age",
    ]

    def validate(
        self,
        df: DataFrame,
    ) -> Tuple[DataFrame, DataFrame]:

        logger.info(
            "Starting Silver validation"
        )

        # ---------------------------------------------------------
        # Required Columns
        # ---------------------------------------------------------

        condition = None

        for column in self.REQUIRED_COLUMNS:

            current = col(column).isNotNull()

            if condition is None:
                condition = current
            else:
                condition &= current

        valid_df = df.filter(condition)

        invalid_df = df.filter(~condition)

        # ---------------------------------------------------------
        # Duplicate Business Keys
        # ---------------------------------------------------------

        duplicate_keys = (

            valid_df

            .groupBy(
                "machineID",
                "datetime",
            )

            .count()

            .filter(
                col("count") > 1
            )

            .select(
                "machineID",
                "datetime"
            )

        )

        duplicate_count = duplicate_keys.count()

        if duplicate_count > 0:

            logger.warning(
                f"Found {duplicate_count} duplicated business keys."
            )

            duplicate_rows = (

                valid_df.alias("v")

                .join(
                    duplicate_keys.alias("d"),
                    on=["machineID", "datetime"],
                    how="inner",
                )

            )

            invalid_df = (

                invalid_df

                .unionByName(
                    duplicate_rows,
                    allowMissingColumns=True,
                )

            )

            valid_df = (

                valid_df.alias("v")

                .join(
                    duplicate_keys.alias("d"),
                    on=["machineID", "datetime"],
                    how="left_anti",
                )

            )

        logger.info(
            f"Silver validation completed. "
            f"Valid: {valid_df.count()} | "
            f"Invalid: {invalid_df.count()}"
        )

        return valid_df, invalid_df