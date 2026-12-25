import logging

from pathlib import Path

from src.db import get_connection
from src.logger import setup_logging


logger = logging.getLogger(__name__)


def initialize_database():

    setup_logging()

    logger.info("Database initialization started")

    try:

        sql_path = (
            Path(__file__).resolve().parent
            / "sql"
            / "01_create_schema.sql"
        )

        sql_query = sql_path.read_text(
            encoding="utf-8"
        )

        with get_connection() as conn:

            with conn.cursor() as cursor:

                cursor.execute(sql_query)

        logger.info(
            "Database schema and table created successfully"
        )

    except Exception:

        logger.exception(
            "Database initialization failed"
        )

        raise


if __name__ == "__main__":

    initialize_database()