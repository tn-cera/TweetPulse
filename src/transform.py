import pandas as pd
import numpy as np


def transform_data(df):

    print("Transformation started")

    # Step 1: Preserve original data
    clean_df = df.copy()

    print("Records before cleaning:", len(clean_df))

    # Step 2: Remove duplicates
    duplicate_count = clean_df.duplicated().sum()

    clean_df = clean_df.drop_duplicates()

    print("Duplicate records removed:", duplicate_count)

    # Step 3: Remove whitespace
    for col in clean_df.columns:
        if col != "tweet_id":
            clean_df[col] = clean_df[col].astype("string").str.strip()

    print("Whitespace removal completed")

    # Step 4: Standardize missing values
    missing_cols = [
        "username",
        "created_at",
        "has_media",
        "device"
    ]

    for col in missing_cols:
        clean_df[col] = clean_df[col].replace("unknown", np.nan)

    print("Missing-value standardization completed")

    # Step 5: Numerical conversion
    numeric_cols = [
        "followers_count",
        "likes",
        "retweets",
        "replies"
    ]

    for col in numeric_cols:
        clean_df[col] = pd.to_numeric(
            clean_df[col],
            errors="coerce"
        )

    print("Numerical conversion completed")

    # Step 6: Handle invalid numerical values
    for col in numeric_cols:
        clean_df.loc[clean_df[col] < 0, col] = np.nan
        clean_df.loc[clean_df[col] % 1 != 0, col] = np.nan
        clean_df[col] = clean_df[col].astype("Int64")

    print("Invalid numerical value handling completed")

    # Step 7: Categorical standardization
    media_mapping = {
        "true": True,
        "yes": True,
        "1": True,
        "false": False,
        "no": False,
        "0": False
    }

    clean_df["has_media"] = clean_df["has_media"].str.lower()

    clean_df["has_media"] = clean_df["has_media"].map(
        media_mapping
    )

    clean_df["has_media"] = clean_df["has_media"].astype("boolean")

    clean_df["device"] = clean_df["device"].str.lower()

    print("Categorical standardization completed")

    # Step 8: Datetime conversion
    clean_df["created_at"] = pd.to_datetime(
        clean_df["created_at"],
        errors="coerce",
        format="mixed",
        dayfirst=True
    )

    print("Datetime conversion completed")

    # Step 9: Missing-value treatment
    records_before = len(clean_df)

    clean_df = clean_df.dropna(
        subset=["tweet_id", "created_at"]
    ).copy()

    records_removed = records_before - len(clean_df)

    clean_df["username"] = clean_df["username"].fillna("unknown")

    clean_df["device"] = clean_df["device"].fillna("unknown")

    print("Records removed due to missing essential values:",
          records_removed)

    print("Missing-value treatment completed")

    # Step 10: Feature engineering

    clean_df["total_engagement"] = (
        clean_df["likes"]
        + clean_df["retweets"]
        + clean_df["replies"]
    )

    clean_df["engagement_rate"] = (
        clean_df["total_engagement"]
        / clean_df["followers_count"]
        * 100
    )

    # Handle zero followers
    clean_df.loc[
        clean_df["followers_count"] == 0,
        "engagement_rate"
    ] = np.nan

    clean_df["engagement_rate"] = (
        clean_df["engagement_rate"].round(2)
    )

    # Date and time features
    clean_df["tweet_date"] = clean_df["created_at"].dt.date

    clean_df["tweet_hour"] = clean_df["created_at"].dt.hour

    clean_df["tweet_day"] = clean_df["created_at"].dt.day_name()

    clean_df["tweet_month"] = clean_df["created_at"].dt.month

    # Text feature
    clean_df["tweet_length"] = clean_df["tweet_text"].str.len()

    print("Feature engineering completed")

    # Step 11: Final data validation

    if clean_df.empty:
        raise ValueError("Transformed dataset is empty")

    if clean_df["tweet_id"].duplicated().any():
        raise ValueError("Duplicate tweet IDs found")

    if clean_df["tweet_id"].isnull().any():
        raise ValueError("Missing tweet IDs found")

    if clean_df["created_at"].isnull().any():
        raise ValueError("Missing timestamps found")

    for col in numeric_cols:
        if (clean_df[col] < 0).any():
            raise ValueError(f"Negative values found in {col}")

    print("Data validation passed")

    # Transformation summary
    print("\nFinal data types:")
    print(clean_df.dtypes)

    print("\nRemaining missing values:")
    print(clean_df.isnull().sum())

    print("\nFinal dataset shape:", clean_df.shape)

    print("Transformation completed successfully")

    return clean_df