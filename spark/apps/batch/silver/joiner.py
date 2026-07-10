from pyspark.sql import DataFrame
from pyspark.sql.functions import broadcast, col

from logger import logger


class SilverJoiner:

    def join(
        self,
        telemetry_df: DataFrame,
        machines_df: DataFrame,
        maint_df: DataFrame,
        failures_df: DataFrame,
    ) -> DataFrame:

        logger.info("Joining telemetry with machines")

        t = telemetry_df.alias("t")
        m = broadcast(machines_df.alias("m"))
        mt = maint_df.alias("mt")
        f = failures_df.alias("f")

        df = (

            t

            .join(
                m,
                on="machineID",
                how="left",
            )

            .join(
                mt,
                on=[
                    col("t.machineID") == col("mt.machineID"),
                    col("t.datetime") == col("mt.datetime"),
                ],
                how="left",
            )

            .join(
                f,
                on=[
                    col("t.machineID") == col("f.machineID"),
                    col("t.datetime") == col("f.datetime"),
                ],
                how="left",
            )

        )

        logger.info("Selecting Silver schema")

        result = (

            df.select(

                col("t.machineID").alias("machineID"),
                col("t.datetime").alias("datetime"),

                col("t.volt"),
                col("t.rotate"),
                col("t.pressure"),
                col("t.vibration"),

                col("m.model"),
                col("m.age"),

                col("mt.comp").alias("maintenance_component"),

                col("f.failure").alias("failure_type"),


            )


        )

        logger.info("Silver join completed")

        return result