from collections import defaultdict, deque
import numpy as np
import pandas as pd

SENSOR_COLUMNS = [
    "volt",
    "rotate",
    "pressure",
    "vibration",
]

WINDOW_SIZE = 5


class StreamingFeatureEngineer:

    def __init__(self):

        self.history = defaultdict(
            lambda: {
                sensor: deque(maxlen=WINDOW_SIZE)
                for sensor in SENSOR_COLUMNS
            }
        )

    def transform(self, df: pd.DataFrame) -> pd.DataFrame:

        df = df.copy()
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        df.sort_values("timestamp", inplace=True)

        feature_rows = []

        for row in df.itertuples(index=False):

            machine_state = self.history[row.machine_id]

            engineered = row._asdict()

            #################################################
            # Time Features
            #################################################

            engineered["hour"] = row.timestamp.hour
            engineered["day_of_week"] = row.timestamp.dayofweek
            engineered["month"] = row.timestamp.month

            #################################################
            # Sensor Features
            #################################################

            for sensor in SENSOR_COLUMNS:

                value = getattr(row, sensor)

                history = machine_state[sensor]

                ##############################
                # Delta
                ##############################

                previous = history[-1] if history else value

                engineered[f"{sensor}_delta"] = value - previous

                ##############################
                # Rolling Statistics
                ##############################

                window = list(history)
                window.append(value)

                engineered[f"{sensor}_rolling_mean"] = float(np.mean(window))

                engineered[f"{sensor}_rolling_std"] = (
                    float(np.std(window, ddof=1))
                    if len(window) > 1
                    else 0.0
                )

                ##############################
                # Update History
                ##############################

                history.append(value)

            feature_rows.append(engineered)

        return pd.DataFrame(feature_rows)
    

