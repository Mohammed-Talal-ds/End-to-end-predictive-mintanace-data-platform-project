import json
import time
from pathlib import Path

import joblib
import pandas as pd

from logger import logger


MODEL_DIR = Path("../../models")

MODEL_PATH = MODEL_DIR / "pipeline.pkl"
FEATURES_PATH = MODEL_DIR / "feature_columns.json"


class InferenceEngine:


    def __init__(self):

        logger.info("Loading ML pipeline...")

        self.pipeline = joblib.load(MODEL_PATH)

        logger.info("Loading feature schema...")

        with open(FEATURES_PATH, "r") as f:
            self.feature_columns = json.load(f)

        logger.info(
            "Inference engine initialized successfully."
        )

    def _validate_features(
        self,
        df: pd.DataFrame,
    ):

        missing = [
            col
            for col in self.feature_columns
            if col not in df.columns
        ]

        if missing:

            raise ValueError(
                f"Missing model features: {missing}"
            )

    def predict(
        self,
        df: pd.DataFrame,
    ) -> pd.DataFrame:

        start = time.perf_counter()

        self._validate_features(df)

        model_input = df[self.feature_columns]

        prediction = self.pipeline.predict(model_input)

        probability = self.pipeline.predict_proba(
            model_input
        )[:, 1]

        result = df.copy()

        result["prediction"] = prediction

        result["failure_probability"] = probability

        elapsed = (
            time.perf_counter() - start
        ) * 1000

        logger.info(
            "Inference completed for %d records in %.2f ms",
            len(df),
            elapsed,
        )

        return result
    