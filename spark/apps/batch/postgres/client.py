import os
from typing import Optional

import psycopg2
from psycopg2.extras import RealDictCursor

from logger import logger


class PostgresClient:
    """
    Lightweight PostgreSQL client for executing SQL statements.

    This class is intended for:
        - UPDATE
        - INSERT
        - DELETE
        - SELECT (small result sets)

    Large datasets should always be read using PostgresReader.
    """

    def __init__(self):

        self.connection = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            dbname=os.getenv("POSTGRES_DB", "predictive_maintenance"),
            user=os.getenv("POSTGRES_USER", "admin"),
            password=os.getenv("POSTGRES_PASSWORD", "admin"),
        )

        self.connection.autocommit = True

    def fetch_one(self, query: str) -> Optional[dict]:

        logger.info("Executing SQL (fetch_one)")

        with self.connection.cursor(cursor_factory=RealDictCursor) as cursor:

            cursor.execute(query)

            return cursor.fetchone()

    def execute(self, query: str) -> None:

        logger.info("Executing SQL")

        with self.connection.cursor() as cursor:

            cursor.execute(query)

    def close(self):

        logger.info("Closing PostgreSQL connection")

        self.connection.close()