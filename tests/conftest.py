import pandas as pd
import pytest


@pytest.fixture
def sample_df():

    data = {

        "tweet_id": ["TW001", "TW002", "TW003"],

        "username": [" user1 ", "user2", "unknown"],

        "tweet_text": ["Hello", "Python", "Data Engineering"],

        "created_at": [
            "2026-12-01 10:00:00",
            "2026-12-02 12:00:00",
            "2026-12-03 15:00:00"
        ],

        "followers_count": ["100", "200", "300"],

        "has_media": ["yes", "False", "1"],

        "likes": ["10", "20", "30"],

        "retweets": ["5", "10", "15"],

        "replies": ["2", "4", "6"],

        "hashtags": ["#python", "#sql", "#data"],

        "device": ["Android", "iOS", "web"]

    }

    return pd.DataFrame(data)