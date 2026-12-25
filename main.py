from src.extract import extract_data
from src.transform import transform_data

def main():

    raw_file_path = "data/raw/tweetpulse_raw.csv"

    print("Pipeline started")

    try:

        # Extract
        raw_df = extract_data(raw_file_path)

        # Transform
        clean_df = transform_data(raw_df)
        print("Raw data shape:", raw_df.shape)
        print("Cleaned data shape:", clean_df.shape)

        print(clean_df.head())

    except Exception as e:

        print("Pipeline failed:", e)
        raise

    else:

        print("Pipeline completed successfully")


if __name__ == "__main__":
    main()