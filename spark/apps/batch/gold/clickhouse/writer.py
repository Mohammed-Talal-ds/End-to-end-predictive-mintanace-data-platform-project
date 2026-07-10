import pandas as pd

from logger import logger

from .client import ClickHouseClient


class ClickHouseWriter:

    def __init__(self):

        self.client = ClickHouseClient()

    # ---------------------------------------------------------

    def write(
        self,
        table_name: str,
        df: pd.DataFrame,
    ):

        if df.empty:

            logger.warning(
                f"{table_name}: nothing to insert."
            )

            return

        logger.info(
            f"Refreshing '{table_name}'..."
        )

        # ----------------------------------------
        # Remove old snapshot
        # ----------------------------------------

        self.client.truncate_table(
            table_name
        )

        logger.info(
            "Old snapshot removed."
        )

        # ----------------------------------------
        # Insert new snapshot
        # ----------------------------------------

        logger.info(
            f"Inserting {len(df)} rows."
        )

        self.client.insert_df(
            table_name,
            df,
        )

        logger.info(
            f"{table_name} refreshed successfully."
        )