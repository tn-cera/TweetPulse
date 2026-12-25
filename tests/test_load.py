import pandas as pd
import pytest

from unittest.mock import patch
from src.load import load_data


def test_successful_load(sample_df, tmp_path):

    output = tmp_path / "output.csv"

    load_data(sample_df, str(output))

    assert output.exists()

    saved_df = pd.read_csv(output)

    assert saved_df.shape == sample_df.shape


def test_empty_load(sample_df, tmp_path):

    output = tmp_path / "output.csv"

    empty_df = sample_df.head(0)

    with pytest.raises(ValueError):

        load_data(empty_df, str(output))

    assert not output.exists()


def test_idempotent_loading(sample_df, tmp_path):

    output = tmp_path / "output.csv"

    load_data(sample_df, str(output))

    first_content = output.read_bytes()

    load_data(sample_df, str(output))

    second_content = output.read_bytes()

    assert first_content == second_content


def test_atomic_failure(sample_df, tmp_path):

    output = tmp_path / "output.csv"

    # Create a valid destination file
    load_data(sample_df, str(output))

    original_content = output.read_bytes()

    # Simulate a partial write
    def failed_write(self, file_path, *args, **kwargs):

        with open(file_path, "w") as file:

            file.write("Incomplete data")

        raise OSError("Simulated write failure")

    with patch.object(
        pd.DataFrame,
        "to_csv",
        failed_write
    ):

        with pytest.raises(OSError):

            load_data(sample_df, str(output))

    # Verify original file was preserved
    assert output.read_bytes() == original_content

    # Verify temporary file cleanup
    assert list(tmp_path.glob("tweetpulse_*.tmp")) == []