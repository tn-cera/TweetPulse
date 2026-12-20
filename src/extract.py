import pandas as pd
import os

def extract_data(file_path):

    if not os.path.isfile(file_path):
        raise FileNotFoundError("Input CSV file not found")

    df = pd.read_csv(file_path)

    if df.empty:
        raise ValueError("Dataset is empty")

    print("Data extracted successfully")
    print("Dataset shape:", df.shape)

    return df