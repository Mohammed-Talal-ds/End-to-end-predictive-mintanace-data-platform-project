from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    count,
    countDistinct,
    max,
)

from logger import logger


class FailureSummaryBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        logger.info(
            "Building failure_summary"
        )

        result = (

            df

            .filter(
                df.failure_type.isNotNull()
            )

            .groupBy(
                "failure_type"
            )

            .agg(

                count("*").alias(
                    "failure_count"
                ),

                countDistinct(
                    "machineID"
                ).alias(
                    "affected_machines"
                ),

                max(
                    "datetime"
                ).alias(
                    "last_failure"
                ),

            )

            .orderBy(
                "failure_count",
                ascending=False,
            )

        )

        logger.info(
            "failure_summary completed"
        )

        return result