CREATE INDEX IF NOT EXISTS idx_tweets_created_at
ON analytics.tweets (created_at);


CREATE INDEX IF NOT EXISTS idx_tweets_device_date
ON analytics.tweets (device, tweet_date);


CREATE INDEX IF NOT EXISTS idx_tweets_engagement
ON analytics.tweets (total_engagement DESC NULLS LAST);