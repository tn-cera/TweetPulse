import os
import logging
import tempfile
import pandas as pd


logger = logging.getLogger(__name__)


def load_data(df, file_path):

    logger.info("Atomic loading started")

    # Step 1: Validate incoming data
    if df.empty:
        raise ValueError("Cannot load an empty dataset")

    # Step 2: Get destination directory
    directory = os.path.dirname(file_path)

    if not directory:
        directory = "."

    os.makedirs(directory, exist_ok=True)

    # Step 3: Initialize temporary file path
    temp_path = None

    try:

        # Step 4: Create a unique temporary file
        with tempfile.NamedTemporaryFile(
            dir=directory,
            prefix="tweetpulse_",
            suffix=".tmp",
            delete=False
        ) as temp_file:

            temp_path = temp_file.name

        logger.info(
            "Temporary file created: %s",
            temp_path
        )

        # Step 5: Write data to temporary file
        df.to_csv(
            temp_path,
            index=False,
            mode="w"
        )

        logger.info("Temporary file written successfully")

        # Step 6: Validate written data
        saved_df = pd.read_csv(temp_path)

        if saved_df.shape != df.shape:
            raise ValueError(
                "Saved dataset shape does not match input"
            )

        if list(saved_df.columns) != list(df.columns):
            raise ValueError(
                "Saved dataset columns do not match input"
            )

        logger.info("Temporary file validation passed")

        # Step 7: Atomically replace destination file
        os.replace(
            temp_path,
            file_path
        )

        logger.info("Destination file replaced successfully")

        # Step 8: Loading summary
        logger.info("Records loaded: %s", len(df))

        logger.info("Columns loaded: %s", len(df.columns))

        logger.info("Output file: %s", file_path)

        logger.info("Atomic loading completed successfully")

        return file_path

    except Exception:

        logger.error("Atomic loading failed")

        raise

    finally:

        # Step 9: Remove temporary file if it still exists
        if temp_path and os.path.exists(temp_path):

            try:

                os.remove(temp_path)

                logger.info("Temporary file removed")

            except OSError:

                logger.warning(
                    "Unable to remove temporary file: %s",
                    temp_path,
                    exc_info=True
                )