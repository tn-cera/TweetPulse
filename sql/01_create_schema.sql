CREATE SCHEMA IF NOT EXISTS analytics;


CREATE TABLE IF NOT EXISTS analytics.tweets (

    tweet_id TEXT PRIMARY KEY
        CHECK (TRIM(tweet_id) <> ''),

    username TEXT NOT NULL,

    tweet_text TEXT,

    created_at TIMESTAMP NOT NULL,

    followers_count BIGINT
        CHECK (followers_count >= 0),

    has_media BOOLEAN,

    likes BIGINT
        CHECK (likes >= 0),

    retweets BIGINT
        CHECK (retweets >= 0),

    replies BIGINT
        CHECK (replies >= 0),

    hashtags TEXT,

    device TEXT NOT NULL
        CHECK (
            device IN (
                'android',
                'ios',
                'web',
                'unknown'
            )
        ),

    total_engagement BIGINT
        CHECK (total_engagement >= 0),

    engagement_rate NUMERIC
        CHECK (engagement_rate >= 0),

    tweet_date DATE NOT NULL,

    tweet_hour SMALLINT NOT NULL
        CHECK (tweet_hour BETWEEN 0 AND 23),

    tweet_day TEXT NOT NULL
        CHECK (
            tweet_day IN (
                'Monday',
                'Tuesday',
                'Wednesday',
                'Thursday',
                'Friday',
                'Saturday',
                'Sunday'
            )
        ),

    tweet_month SMALLINT NOT NULL
        CHECK (tweet_month BETWEEN 1 AND 12),

    tweet_length INTEGER
        CHECK (tweet_length >= 0)

);