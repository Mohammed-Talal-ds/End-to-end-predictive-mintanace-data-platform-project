import time
import pandas as pd

from feature_engineering import StreamingFeatureEngineer
from inference import InferenceEngine
from logger import logger

from clickhouse.clickhouse_writer import ClickHouseWriter
from alerts.alert_engine import AlertEngine
from alerts.alert_writer import AlertWriter


class BatchProcessor:

    def __init__(self):

        logger.info("Initializing Batch Processor...")

        self.engineer = StreamingFeatureEngineer()

        self.model = InferenceEngine()

        logger.info("Batch Processor ready.")

        self.writer = ClickHouseWriter()

        self.alert_engine = AlertEngine()

        self.alert_writer = AlertWriter()

    def process_batch(self, spark_df, batch_id):

        start = time.perf_counter()

        pdf = spark_df.toPandas()

        if pdf.empty:

            logger.info(
                "Batch %d contains no records.",
                batch_id,
            )

            return

        logger.info(
            "Processing batch %d (%d records)",
            batch_id,
            len(pdf),
        )

        features = self.engineer.transform(pdf)

        predictions = self.model.predict(features)

        self.writer.write_predictions(predictions)

        alerts = self.alert_engine.process(predictions)
        self.alert_writer.write(alerts)

        elapsed = (
            time.perf_counter() - start
        ) * 1000

        logger.info(
            "Batch %d processed in %.2f ms",
            batch_id,
            elapsed,
        )

        logger.info(
            "Average probability %.4f",
            predictions.failure_probability.mean(),
        )

        logger.info(
            "Failures predicted %d",
            predictions.prediction.sum(),
        )

        logger.info(
            "Predictions stored: %d",
            len(predictions),
        )

        logger.info(
        "Alerts generated: %d",
        len(alerts),
        )

        for row in predictions.itertuples(index=False):
            logger.info(
                "Machine=%s | Probability=%.4f | Prediction=%d",
                row.machine_id,
                row.failure_probability,
                row.prediction,
            )