from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    avg,
    countDistinct,
    sum,
    when,
    round,
    col,
)
from logger import logger


class ModelStatisticsBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        logger.info(
            "Building model_statistics"
        )

        result = (

            df

            .groupBy(
                "model"
            )

            .agg(

                countDistinct(
                    "machineID"
                ).alias(
                    "total_machines"
                ),

                avg(
                    "age"
                ).alias(
                    "average_age"
                ),

                sum(

                    when(
                        df.maintenance_component.isNotNull(),
                        1,
                    ).otherwise(0)

                ).alias(
                    "maintenance_events"
                ),

                sum(

                    when(
                        df.failure_type.isNotNull(),
                        1,
                    ).otherwise(0)

                ).alias(
                    "failure_events"
                ),

            )

            .withColumn(
                "failure_rate",
                round(
                    col("failure_events") / col("total_machines"),
                    2,
                ),
            )

            .withColumn(
                "maintenance_rate",
                round(
                    col("maintenance_events") / col("total_machines"),
                    2,
                ),
            )

            .orderBy(
                "failure_events",
                ascending=False,
            )

        )

        logger.info(
            "model_statistics completed"
        )

        return result