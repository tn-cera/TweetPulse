INSERT INTO analytics.tweets AS target (

    tweet_id,
    username,
    tweet_text,
    created_at,
    followers_count,
    has_media,
    likes,
    retweets,
    replies,
    hashtags,
    device,
    total_engagement,
    engagement_rate,
    tweet_date,
    tweet_hour,
    tweet_day,
    tweet_month,
    tweet_length

)

SELECT

    tweet_id,
    username,
    tweet_text,
    created_at,
    followers_count,
    has_media,
    likes,
    retweets,
    replies,
    hashtags,
    device,
    total_engagement,
    engagement_rate,
    tweet_date,
    tweet_hour,
    tweet_day,
    tweet_month,
    tweet_length

FROM staging_tweets

ON CONFLICT (tweet_id)

DO UPDATE SET

    username = EXCLUDED.username,
    tweet_text = EXCLUDED.tweet_text,
    created_at = EXCLUDED.created_at,
    followers_count = EXCLUDED.followers_count,
    has_media = EXCLUDED.has_media,
    likes = EXCLUDED.likes,
    retweets = EXCLUDED.retweets,
    replies = EXCLUDED.replies,
    hashtags = EXCLUDED.hashtags,
    device = EXCLUDED.device,
    total_engagement = EXCLUDED.total_engagement,
    engagement_rate = EXCLUDED.engagement_rate,
    tweet_date = EXCLUDED.tweet_date,
    tweet_hour = EXCLUDED.tweet_hour,
    tweet_day = EXCLUDED.tweet_day,
    tweet_month = EXCLUDED.tweet_month,
    tweet_length = EXCLUDED.tweet_length

WHERE target.* IS DISTINCT FROM EXCLUDED.*;