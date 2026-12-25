import pytest

from src.validate import validate_input
from src.validate import validate_output
from src.transform import transform_data


def test_valid_input(sample_df):

    validate_input(sample_df)


def test_missing_column(sample_df):

    invalid_df = sample_df.drop(columns=["likes"])

    with pytest.raises(
        ValueError,
        match="Missing required columns"
    ):

        validate_input(invalid_df)


def test_extra_column(sample_df):

    sample_df["extra_column"] = "test"

    validate_input(sample_df)


def test_valid_output(sample_df):

    result = transform_data(sample_df)

    validate_output(result)


def test_duplicate_ids(sample_df):

    result = transform_data(sample_df)

    result.loc[1, "tweet_id"] = result.loc[0, "tweet_id"]

    with pytest.raises(
        ValueError,
        match="Duplicate tweet IDs"
    ):

        validate_output(result)


def test_negative_likes(sample_df):

    result = transform_data(sample_df)

    result.loc[0, "likes"] = -100

    with pytest.raises(
        ValueError,
        match="Negative values"
    ):

        validate_output(result)


def test_invalid_dtype(sample_df):

    result = transform_data(sample_df)

    result["likes"] = result["likes"].astype("string")

    with pytest.raises(TypeError):

        validate_output(result)