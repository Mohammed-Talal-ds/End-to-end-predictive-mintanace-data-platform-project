from datetime import datetime

import clickhouse_connect

from logger import logger

from .settings import (
    CLICKHOUSE_HOST,
    CLICKHOUSE_PORT,
    CLICKHOUSE_DATABASE,
    CLICKHOUSE_USER,
    CLICKHOUSE_PASSWORD,
    CLICKHOUSE_TABLE,
)


class ClickHouseWriter:

    def __init__(self):

        logger.info("Connecting to ClickHouse...")

        self.client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE,
        )

        self._create_table()

        logger.info("ClickHouse writer initialized.")

    def _create_table(self):

        self.client.command(
            f"""
            CREATE TABLE IF NOT EXISTS {CLICKHOUSE_TABLE}
            (

                timestamp DateTime,

                machine_id UInt32,

                model String,

                age UInt8,

                volt Float32,

                rotate Float32,

                pressure Float32,

                vibration Float32,

                prediction UInt8,

                failure_probability Float32,

                processed_at DateTime

            )

            ENGINE = MergeTree

            ORDER BY (timestamp, machine_id)
            """
        )

        logger.info("Prediction table is ready.")


    def write_predictions(self, df):

        if df.empty:

            logger.info("No predictions to write.")

            return

        output = df.copy()

        output["processed_at"] = datetime.utcnow()

        output = output[
            [
                "timestamp",
                "machine_id",
                "model",
                "age",
                "volt",
                "rotate",
                "pressure",
                "vibration",
                "prediction",
                "failure_probability",
                "processed_at",
            ]
        ]

        self.client.insert_df(
            CLICKHOUSE_TABLE,
            output,
        )

        logger.info(
            "Inserted %d predictions into ClickHouse.",
            len(output),
        )