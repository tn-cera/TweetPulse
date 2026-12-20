from src.extract import extract_data

def main():

    raw_file_path = "data/raw/tweetpulse_raw.csv"

    print("Pipeline started")

    try:
        raw_df = extract_data(raw_file_path)

        print(raw_df.head())

    except Exception as e:
        print("Pipeline failed:", e)
        raise

    else:
        print("Pipeline completed successfully")


if __name__ == "__main__":
    main()