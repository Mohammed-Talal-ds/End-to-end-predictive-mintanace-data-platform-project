from pyspark.sql import DataFrame
from pyspark.sql.functions import broadcast


def enrich_machine_metadata(
    telemetry_df: DataFrame,
    metadata_df: DataFrame
) -> DataFrame:


    enriched_df = (
        telemetry_df.join(
            broadcast(metadata_df),
            on="machine_id",
            how="left"
        )
    )

    return enriched_df