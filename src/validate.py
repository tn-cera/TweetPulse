import logging

from pandas.api.types import (
    is_integer_dtype,
    is_numeric_dtype,
    is_string_dtype,
    is_bool_dtype,
    is_datetime64_any_dtype
)


logger = logging.getLogger(__name__)


# Expected raw dataset columns
REQUIRED_COLUMNS = [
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
    "device"
]


# Expected engineered features
FEATURE_COLUMNS = [
    "total_engagement",
    "engagement_rate",
    "tweet_date",
    "tweet_hour",
    "tweet_day",
    "tweet_month",
    "tweet_length"
]


# Validate required columns
def validate_columns(df, expected_columns):

    expected = set(expected_columns)

    actual = set(df.columns)

    missing = expected - actual

    extra = actual - expected

    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}"
        )

    if extra:
        logger.warning(
            "Unexpected columns detected: %s",
            sorted(extra)
        )


# Validate raw dataset
def validate_input(df):

    logger.info("Input schema validation started")

    if df.empty:
        raise ValueError("Input dataset is empty")

    validate_columns(df, REQUIRED_COLUMNS)

    logger.info("Input schema validation passed")


# Validate transformed dataset
def validate_output(df):

    logger.info("Output data validation started")

    if df.empty:
        raise ValueError("Output dataset is empty")

    # Check expected columns
    expected_columns = REQUIRED_COLUMNS + FEATURE_COLUMNS

    validate_columns(df, expected_columns)

    # Check mandatory fields
    required_fields = [
        "tweet_id",
        "created_at"
    ]

    for col in required_fields:

        if df[col].isna().any():
            raise ValueError(
                f"Missing mandatory values in {col}"
            )

    # Check duplicate tweet IDs
    if df["tweet_id"].duplicated().any():
        raise ValueError("Duplicate tweet IDs detected")

    # Check integer columns
    integer_columns = [
        "followers_count",
        "likes",
        "retweets",
        "replies",
        "total_engagement",
        "tweet_hour",
        "tweet_month",
        "tweet_length"
    ]

    for col in integer_columns:

        if not is_integer_dtype(df[col]):
            raise TypeError(
                f"{col} must have an integer data type"
            )

        if (df[col] < 0).any():
            raise ValueError(
                f"Negative values detected in {col}"
            )

    # Check string columns
    string_columns = [
        "tweet_id",
        "username",
        "tweet_text",
        "hashtags",
        "device",
        "tweet_day"
    ]

    for col in string_columns:

        if not is_string_dtype(df[col]):
            raise TypeError(
                f"{col} must have a string data type"
            )

    # Check datetime column
    if not is_datetime64_any_dtype(df["created_at"]):
        raise TypeError(
            "created_at must have a datetime data type"
        )

    # Check boolean column
    if not is_bool_dtype(df["has_media"]):
        raise TypeError(
            "has_media must have a boolean data type"
        )

    # Check engagement rate
    if not is_numeric_dtype(df["engagement_rate"]):
        raise TypeError(
            "engagement_rate must be numerical"
        )

    # Check device categories
    allowed_devices = [
        "android",
        "ios",
        "web",
        "unknown"
    ]

    if not df["device"].isin(allowed_devices).all():
        raise ValueError("Invalid device category detected")

    # Check valid hour range
    if not df["tweet_hour"].between(0, 23).all():
        raise ValueError("Invalid tweet hour detected")

    # Check valid month range
    if not df["tweet_month"].between(1, 12).all():
        raise ValueError("Invalid tweet month detected")

    logger.info("Output data validation passed")

    logger.info(
        "Validated dataset shape: %s",
        df.shape
    )