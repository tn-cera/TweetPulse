import logging

from pathlib import Path

import pandas as pd

from src.db import get_connection


logger = logging.getLogger(__name__)


COLUMNS = [
    "tweet_id",
    "username",
    "tweet_text",
    "created_at",
    "followers_count",
    "has_media",
    "likes",
    "retweets",
    "replies",
    "hashtags",
    "device",
    "total_engagement",
    "engagement_rate",
    "tweet_date",
    "tweet_hour",
    "tweet_day",
    "tweet_month",
    "tweet_length"
]


def load_to_postgres(df):

    logger.info("PostgreSQL loading started")

    if df.empty:
        raise ValueError("Cannot load an empty dataset")

    try:

        sql_path = (
            Path(__file__).resolve().parent.parent
            / "sql"
            / "02_upsert_tweets.sql"
        )

        upsert_query = sql_path.read_text(
            encoding="utf-8"
        )

        # Select columns in the correct order

        load_df = df[COLUMNS].copy()

        # Convert Pandas missing values to Python None

        load_df = load_df.astype(object)

        load_df = load_df.where(
            pd.notna(load_df),
            None
        )

        with get_connection() as conn:

            with conn.cursor() as cursor:

                # 1. Create temporary staging table

                cursor.execute("""
                    CREATE TEMP TABLE staging_tweets
                    (
                        LIKE analytics.tweets
                        INCLUDING DEFAULTS
                    )
                    ON COMMIT DROP
                """)

                logger.info(
                    "Temporary staging table created"
                )

                # 2. Bulk load data using COPY

                column_names = ", ".join(COLUMNS)

                copy_query = f"""
                    COPY staging_tweets
                    ({column_names})
                    FROM STDIN
                """

                with cursor.copy(copy_query) as copy:

                    for row in load_df.itertuples(
                        index=False,
                        name=None
                    ):

                        copy.write_row(row)

                logger.info(
                    "Records copied to staging: %s",
                    len(load_df)
                )

                # 3. Validate staging count

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM staging_tweets
                """)

                staging_count = cursor.fetchone()[0]

                if staging_count != len(load_df):

                    raise ValueError(
                        "Staging record count mismatch"
                    )

                logger.info(
                    "Staging validation passed"
                )

                # 4. Merge into destination table

                cursor.execute(upsert_query)

                affected_rows = cursor.rowcount

                # 5. Verify destination count

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM analytics.tweets
                """)

                total_records = cursor.fetchone()[0]

        # Transaction committed successfully

        logger.info(
            "Inserted or updated records: %s",
            affected_rows
        )

        logger.info(
            "Total database records: %s",
            total_records
        )

        logger.info(
            "PostgreSQL loading completed successfully"
        )

        return affected_rows

    except Exception:

        logger.exception(
            "PostgreSQL loading failed"
        )

        raise