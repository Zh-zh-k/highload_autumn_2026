CREATE TABLE IF NOT EXISTS processed_events (
    write_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    user_id BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    consumer_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_events_user_seq
    ON processed_events (user_id, seq);

CREATE TABLE IF NOT EXISTS sink_stats (
    name TEXT PRIMARY KEY,
    value BIGINT NOT NULL DEFAULT 0
);

INSERT INTO sink_stats (name, value)
VALUES ('duplicates', 0)
ON CONFLICT (name) DO NOTHING;