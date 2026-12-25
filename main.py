import logging
import time
import argparse

from pathlib import Path

from src.logger import setup_logging
from src.extract import extract_data
from src.transform import transform_data
from src.load import load_data
from src.load_db import load_to_postgres

from src.validate import (
    validate_input,
    validate_output
)

from src.checkpoint import (
    calculate_checksum,
    get_last_checksum,
    save_checkpoint
)


logger = logging.getLogger(__name__)


def main(force=False):

    setup_logging()

    start_time = time.perf_counter()

    pipeline_name = "tweetpulse_batch_etl"

    raw_file_path = (
        "data/raw/tweetpulse_raw.csv"
    )

    processed_file_path = (
        "data/processed/tweetpulse_cleaned.csv"
    )

    logger.info("=" * 60)

    logger.info("TweetPulse pipeline started")

    try:

        # 1. Calculate source checksum

        current_checksum = calculate_checksum(
            raw_file_path
        )

        previous_checksum = get_last_checksum(
            pipeline_name
        )

        # 2. Skip unchanged source

        if (
            not force
            and current_checksum == previous_checksum
            and Path(processed_file_path).is_file()
        ):

            logger.info(
                "Source file unchanged. Skipping ETL."
            )

            return

        # 3. Extract

        raw_df = extract_data(raw_file_path)

        # 4. Validate source

        validate_input(raw_df)

        # 5. Transform

        clean_df = transform_data(raw_df)

        # 6. Validate output

        validate_output(clean_df)

        # 7. Verify source has not changed

        if calculate_checksum(raw_file_path) != current_checksum:

            raise RuntimeError(
                "Source file changed during processing"
            )

        # 8. Save processed CSV

        output_path = load_data(
            clean_df,
            processed_file_path
        )

        # 9. Load PostgreSQL

        affected_rows = load_to_postgres(
            clean_df
        )

        # 10. Save successful checkpoint

        save_checkpoint(
            pipeline_name,
            current_checksum,
            len(clean_df)
        )

        logger.info(
            "Raw data shape: %s",
            raw_df.shape
        )

        logger.info(
            "Cleaned data shape: %s",
            clean_df.shape
        )

        logger.info(
            "CSV saved location: %s",
            output_path
        )

        logger.info(
            "Database records affected: %s",
            affected_rows
        )

    except Exception:

        logger.exception("Pipeline failed")

        raise

    else:

        logger.info(
            "Pipeline completed successfully"
        )

    finally:

        duration = (
            time.perf_counter() - start_time
        )

        logger.info(
            "Total execution time: %.2f seconds",
            duration
        )

        logger.info("=" * 60)


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--force",
        action="store_true",
        help="Process data even if source is unchanged"
    )

    args = parser.parse_args()

    main(force=args.force)