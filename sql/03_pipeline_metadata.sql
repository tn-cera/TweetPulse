CREATE TABLE IF NOT EXISTS analytics.pipeline_metadata (

    pipeline_name TEXT PRIMARY KEY,

    source_checksum TEXT NOT NULL,

    records_processed BIGINT NOT NULL
        CHECK (records_processed >= 0),

    last_success_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP

);