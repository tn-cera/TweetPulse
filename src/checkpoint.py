import hashlib
import logging

from src.db import get_connection


logger = logging.getLogger(__name__)


def calculate_checksum(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        while True:

            chunk = file.read(8192)

            if not chunk:
                break

            sha256.update(chunk)

    return sha256.hexdigest()


def get_last_checksum(pipeline_name):

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute("""
                SELECT source_checksum
                FROM analytics.pipeline_metadata
                WHERE pipeline_name = %s
            """, (pipeline_name,))

            result = cursor.fetchone()

            if result is None:
                return None

            return result[0]


def save_checkpoint(
    pipeline_name,
    checksum,
    records_processed
):

    with get_connection() as conn:

        with conn.cursor() as cursor:

            cursor.execute("""
                INSERT INTO analytics.pipeline_metadata (
                    pipeline_name,
                    source_checksum,
                    records_processed,
                    last_success_at
                )

                VALUES (%s, %s, %s, CURRENT_TIMESTAMP)

                ON CONFLICT (pipeline_name)

                DO UPDATE SET

                    source_checksum =
                        EXCLUDED.source_checksum,

                    records_processed =
                        EXCLUDED.records_processed,

                    last_success_at =
                        CURRENT_TIMESTAMP

            """, (
                pipeline_name,
                checksum,
                records_processed
            ))

    logger.info("Pipeline checkpoint saved")