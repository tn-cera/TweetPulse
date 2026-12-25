import pandas as pd

from src.transform import transform_data


def test_duplicate_removal(sample_df):

    duplicate_df = pd.concat(
        [sample_df, sample_df],
        ignore_index=True
    )

    result = transform_data(duplicate_df)

    assert len(result) == 3


def test_whitespace_removal(sample_df):

    result = transform_data(sample_df)

    assert result.iloc[0]["username"] == "user1"


def test_negative_value_handling(sample_df):

    sample_df.loc[0, "likes"] = "-100"

    result = transform_data(sample_df)

    assert pd.isna(result.iloc[0]["likes"])


def test_media_standardization(sample_df):

    result = transform_data(sample_df)

    assert result["has_media"].tolist() == [
        True,
        False,
        True
    ]


def test_device_standardization(sample_df):

    result = transform_data(sample_df)

    assert result["device"].tolist() == [
        "android",
        "ios",
        "web"
    ]


def test_invalid_timestamp(sample_df):

    sample_df.loc[0, "created_at"] = "invalid"

    result = transform_data(sample_df)

    assert len(result) == 2

    assert "TW001" not in result["tweet_id"].values


def test_total_engagement(sample_df):

    result = transform_data(sample_df)

    assert result.iloc[0]["total_engagement"] == 17


def test_engagement_rate(sample_df):

    result = transform_data(sample_df)

    assert result.iloc[0]["engagement_rate"] == 17.0


def test_zero_followers(sample_df):

    sample_df.loc[0, "followers_count"] = "0"

    result = transform_data(sample_df)

    assert pd.isna(result.iloc[0]["engagement_rate"])


def test_original_data_preserved(sample_df):

    original = sample_df.copy(deep=True)

    transform_data(sample_df)

    pd.testing.assert_frame_equal(
        sample_df,
        original
    )