from datetime import datetime

from clickhouse.client import client

from logger import logger


class AlertWriter:

    def __init__(self):

        self.client = client

        self.client.command(
            f"""
            CREATE TABLE IF NOT EXISTS alerts
            (

                timestamp DateTime,

                machine_id UInt32,

                model String,

                age UInt8,

                prediction UInt8,

                failure_probability Float32,

                severity String,

                recommended_action String,

                processed_at DateTime

            )

            ENGINE = MergeTree

            ORDER BY (timestamp, machine_id);

            """
        )

    def write(
        self,
        alerts,
    ):

        if alerts.empty:

            return

        output = alerts.copy()

        output["processed_at"] = datetime.utcnow()

        output = output[
            [
                "timestamp",
                "machine_id",
                "model",
                "age",
                "prediction",
                "failure_probability",
                "severity",
                "recommended_action",
                "processed_at",
            ]
        ]

        self.client.insert_df(
            "alerts",
            output,
        )

        logger.info(
            "%d alerts written.",
            len(output),
        )