from pyspark.sql import DataFrame

from pyspark.sql.functions import (
    avg,
    stddev,
    min,
    max,
)


class SensorStatisticsBuilder:

    def build(
        self,
        df: DataFrame,
    ) -> DataFrame:

        return (

            df

            .agg(

                avg("volt").alias("avg_volt"),
                stddev("volt").alias("std_volt"),
                min("volt").alias("min_volt"),
                max("volt").alias("max_volt"),

                avg("rotate").alias("avg_rotate"),
                stddev("rotate").alias("std_rotate"),
                min("rotate").alias("min_rotate"),
                max("rotate").alias("max_rotate"),

                avg("pressure").alias("avg_pressure"),
                stddev("pressure").alias("std_pressure"),
                min("pressure").alias("min_pressure"),
                max("pressure").alias("max_pressure"),

                avg("vibration").alias("avg_vibration"),
                stddev("vibration").alias("std_vibration"),
                min("vibration").alias("min_vibration"),
                max("vibration").alias("max_vibration"),

            )

        )