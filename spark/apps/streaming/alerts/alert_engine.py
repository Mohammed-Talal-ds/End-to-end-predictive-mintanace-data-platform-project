import pandas as pd

from logger import logger

from alerts.rules import (
    HIGH_THRESHOLD,
    MEDIUM_THRESHOLD,
    SEVERITY_ACTIONS,
)


class AlertEngine:

    def process(
        self,
        predictions: pd.DataFrame,
    ) -> pd.DataFrame:

        if predictions.empty:

            return pd.DataFrame()

        alerts = predictions.copy()

        alerts["severity"] = "LOW"

        alerts.loc[
            alerts["failure_probability"] >= MEDIUM_THRESHOLD,
            "severity"
        ] = "MEDIUM"

        alerts.loc[
            alerts["failure_probability"] >= HIGH_THRESHOLD,
            "severity"
        ] = "HIGH"

        alerts["recommended_action"] = (
            alerts["severity"]
            .map(SEVERITY_ACTIONS)
        )

        alerts = alerts[
            alerts["severity"] != "LOW"
        ]

        logger.info(
            "Generated %d alerts.",
            len(alerts),
        )

        return alerts