import pytest

from src.extract import extract_data


def test_valid_csv(sample_df, tmp_path):

    file_path = tmp_path / "sample.csv"

    sample_df.to_csv(file_path, index=False)

    result = extract_data(str(file_path))

    assert result.shape == (3, 11)


def test_missing_file(tmp_path):

    file_path = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):

        extract_data(str(file_path))


def test_empty_dataset(sample_df, tmp_path):

    file_path = tmp_path / "empty.csv"

    sample_df.head(0).to_csv(file_path, index=False)

    with pytest.raises(ValueError):

        extract_data(str(file_path))