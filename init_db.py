import logging

from pathlib import Path

from src.db import get_connection
from src.logger import setup_logging


logger = logging.getLogger(__name__)


def initialize_database():

    setup_logging()

    logger.info("Database initialization started")

    sql_directory = (
        Path(__file__).resolve().parent / "sql"
    )

    sql_files = [
        "01_create_schema.sql",
        "03_pipeline_metadata.sql",
        "04_create_indexes.sql"
    ]

    try:

        with get_connection() as conn:

            with conn.cursor() as cursor:

                for file_name in sql_files:

                    sql_path = sql_directory / file_name

                    sql_query = sql_path.read_text(
                        encoding="utf-8"
                    )

                    cursor.execute(sql_query)

                    logger.info(
                        "Executed SQL file: %s",
                        file_name
                    )

        logger.info(
            "Database initialization completed"
        )

    except Exception:

        logger.exception(
            "Database initialization failed"
        )

        raise


if __name__ == "__main__":

    initialize_database()