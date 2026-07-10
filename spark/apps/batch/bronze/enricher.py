from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    current_timestamp,
    lit,
)

from logger import logger


class BronzeEnricher:
    """
    Adds metadata columns to Bronze records.

    Metadata:
        - ingestion_time
        - source_system
        - source_table
        - pipeline_run_id
    """

    def enrich(
        self,
        df: DataFrame,
        source_system: str,
        source_table: str,
        pipeline_run_id: str,
    ) -> DataFrame:

        logger.info(
            f"Adding Bronze metadata for '{source_table}'"
        )

        # -------------------------------------------------
        # Pipeline Metadata
        # -------------------------------------------------

        df = (

            df

            .withColumn(
                "ingestion_time",
                current_timestamp(),
            )

            .withColumn(
                "source_table",
                lit(source_table),
            )

            .withColumn(
                "pipeline_run_id",
                lit(pipeline_run_id),
            )

        )

        # -------------------------------------------------
        # Only add source_system if it doesn't already exist
        # -------------------------------------------------

        if "source_system" not in df.columns:

            df = df.withColumn(
                "source_system",
                lit(source_system),
            )

        return df