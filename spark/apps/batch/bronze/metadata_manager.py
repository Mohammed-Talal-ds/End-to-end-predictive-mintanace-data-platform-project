from datetime import datetime
from typing import Optional

from logger import logger
from postgres.client import PostgresClient


class MetadataManager:

    METADATA_TABLE = "etl_metadata"

    def __init__(self):

        self.client = PostgresClient()

    def get_last_loaded_timestamp(
        self,
        pipeline_name: str,
        table_name: str,
    ) -> Optional[str]:

        logger.info(
            f"Reading metadata for {pipeline_name}.{table_name}"
        )

        query = f"""
        SELECT last_loaded_timestamp

        FROM {self.METADATA_TABLE}

        WHERE pipeline_name = '{pipeline_name}'
          AND table_name = '{table_name}';
        """

        result = self.client.fetch_one(query)

        if result is None:

            logger.warning(
                f"No metadata found for {pipeline_name}.{table_name}"
            )

            return None

        timestamp = result["last_loaded_timestamp"]

        logger.info(
            f"Last loaded timestamp: {timestamp}"
        )

        return timestamp


    def update_metadata(
        self,
        pipeline_name: str,
        table_name: str,
        last_loaded_timestamp,
        rows_processed: int,
        status: str = "SUCCESS",
    ) -> None:

        logger.info(
            f"Updating metadata for {pipeline_name}.{table_name}"
        )

        timestamp_sql = (
            "NULL"
            if last_loaded_timestamp is None
            else f"'{last_loaded_timestamp}'"
        )

        current_time = datetime.utcnow()

        query = f"""
        INSERT INTO {self.METADATA_TABLE}
        (
            pipeline_name,
            table_name,
            last_loaded_timestamp,
            last_run_time,
            last_run_status,
            rows_processed,
            updated_at
        )

        VALUES
        (
            '{pipeline_name}',
            '{table_name}',
            {timestamp_sql},
            '{current_time}',
            '{status}',
            {rows_processed},
            '{current_time}'
        )

        ON CONFLICT (pipeline_name, table_name)

        DO UPDATE SET

            last_loaded_timestamp = EXCLUDED.last_loaded_timestamp,
            last_run_time = EXCLUDED.last_run_time,
            last_run_status = EXCLUDED.last_run_status,
            rows_processed = EXCLUDED.rows_processed,
            updated_at = EXCLUDED.updated_at;
        """

        self.client.execute(query)

        logger.info(
            f"Metadata updated successfully for {pipeline_name}.{table_name}"
        )

    def close(self):

        self.client.close()