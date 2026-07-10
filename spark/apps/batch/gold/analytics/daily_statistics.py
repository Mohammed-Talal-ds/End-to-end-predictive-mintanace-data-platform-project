from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    to_date,
    avg,
    count,
    when,
    col,
)


class DailyStatisticsBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        daily = (

            df

            .withColumn(
                "date",
                to_date(col("datetime")),
            )

            .groupBy(
                "date",
            )

            .agg(

                avg("volt").alias("avg_volt"),

                avg("rotate").alias("avg_rotate"),

                avg("pressure").alias("avg_pressure"),

                avg("vibration").alias("avg_vibration"),

                count(
                    when(
                        col("maintenance_component").isNotNull(),
                        1,
                    )
                ).alias("maintenance_events"),

                count(
                    when(
                        col("failure_type").isNotNull(),
                        1,
                    )
                ).alias("failure_events"),

            )

            .orderBy("date")

        )

        return daily