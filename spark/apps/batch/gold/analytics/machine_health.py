from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    col,
    count,
    avg,
    when,
)


class MachineHealthBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        result = (

            df

            .groupBy(
                "machineID",
                "model",
                "age",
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

        )

        return result