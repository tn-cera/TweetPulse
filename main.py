import logging
import time

from src.logger import setup_logging
from src.extract import extract_data
from src.transform import transform_data
from src.load import load_data
from src.validate import validate_input, validate_output


logger = logging.getLogger(__name__)


def main():

    setup_logging()

    start_time = time.perf_counter()

    raw_file_path = "data/raw/tweetpulse_raw.csv"

    processed_file_path = "data/processed/tweetpulse_cleaned.csv"

    logger.info("=" * 60)

    logger.info("TweetPulse pipeline started")

    try:

        # Step 1: Extract
        raw_df = extract_data(raw_file_path)

        # Step 2: Validate input schema
        validate_input(raw_df)

        # Step 3: Transform
        clean_df = transform_data(raw_df)

        # Step 4: Validate output data
        validate_output(clean_df)

        # Step 5: Load
        output_path = load_data(
            clean_df,
            processed_file_path
        )

        # Pipeline summary
        logger.info(
            "Raw data shape: %s",
            raw_df.shape
        )

        logger.info(
            "Cleaned data shape: %s",
            clean_df.shape
        )

        logger.info(
            "Saved location: %s",
            output_path
        )

    except Exception:

        logger.exception("Pipeline failed")

        raise

    else:

        logger.info("Pipeline completed successfully")

    finally:

        duration = time.perf_counter() - start_time

        logger.info(
            "Total execution time: %.2f seconds",
            duration
        )

        logger.info("=" * 60)


if __name__ == "__main__":
    main()