import pandas as pd
import pytest

from src.extract import extract_data
from src.transform import transform_data
from src.validate import validate_input
from src.validate import validate_output
from src.load import load_data


def test_complete_pipeline(sample_df, tmp_path):

    raw_path = tmp_path / "raw.csv"

    output_path = tmp_path / "processed.csv"

    # Arrange
    sample_df.to_csv(raw_path, index=False)

    # Extract
    raw_df = extract_data(str(raw_path))

    # Input validation
    validate_input(raw_df)

    # Transform
    clean_df = transform_data(raw_df)

    # Output validation
    validate_output(clean_df)

    # Load
    load_data(clean_df, str(output_path))

    # Assert
    result = pd.read_csv(output_path)

    assert result.shape == (3, 18)

    assert result["tweet_id"].is_unique

    assert result["created_at"].notna().all()

    assert result.iloc[0]["total_engagement"] == 17


def test_pipeline_invalid_schema(sample_df, tmp_path):

    raw_path = tmp_path / "raw.csv"

    output_path = tmp_path / "processed.csv"

    invalid_df = sample_df.drop(columns=["likes"])

    invalid_df.to_csv(raw_path, index=False)

    raw_df = extract_data(str(raw_path))

    with pytest.raises(ValueError):

        validate_input(raw_df)

        clean_df = transform_data(raw_df)

        validate_output(clean_df)

        load_data(clean_df, str(output_path))

    assert not output_path.exists()