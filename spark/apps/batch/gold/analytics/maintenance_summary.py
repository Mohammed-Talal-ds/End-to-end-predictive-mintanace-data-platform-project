from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    count,
    countDistinct,
    max,
)

from logger import logger


class MaintenanceSummaryBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        logger.info(
            "Building maintenance_summary"
        )

        result = (

            df

            .filter(
                df.maintenance_component.isNotNull()
            )

            .groupBy(
                "maintenance_component"
            )

            .agg(

                count("*").alias(
                    "maintenance_count"
                ),

                countDistinct(
                    "machineID"
                ).alias(
                    "affected_machines"
                ),

                max(
                    "datetime"
                ).alias(
                    "last_maintenance"
                ),

            )

            .orderBy(
                "maintenance_count",
                ascending=False,
            )

        )

        logger.info(
            "maintenance_summary completed"
        )

        return result