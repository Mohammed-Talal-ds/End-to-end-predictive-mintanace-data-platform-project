from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    col,
    count,
    round,
)


class ComponentStatisticsBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        maintenance = (

            df

            .filter(
                col("maintenance_component").isNotNull()
            )

            .groupBy(
                "maintenance_component"
            )

            .agg(
                count("*").alias("maintenance_events")
            )

        )

        failures = (

            df

            .filter(
                col("failure_type").isNotNull()
            )

            .groupBy(
                "failure_type"
            )

            .agg(
                count("*").alias("failure_events")
            )

            .withColumnRenamed(
                "failure_type",
                "component",
            )

        )

        maintenance = maintenance.withColumnRenamed(
            "maintenance_component",
            "component",
        )

        result = (

            maintenance

            .join(
                failures,
                on="component",
                how="full",
            )

            .fillna(0)

            .withColumn(

                "maintenance_failure_ratio",

                round(
                    col("maintenance_events") /
                    (col("failure_events") + 1),
                    2,
                )

            )

        )

        return result