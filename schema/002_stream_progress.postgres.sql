ALTER TABLE runs ADD COLUMN IF NOT EXISTS recovery_mode TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS source_run_id BIGINT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS start_offset BIGINT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS stream_generation BIGINT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS interrupted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS resumed_at TIMESTAMPTZ;
 
CREATE TABLE stream_progress (
    key TEXT PRIMARY KEY,
    generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
    producer_offset BIGINT NOT NULL DEFAULT 0 CHECK (producer_offset >= 0),
    consumer_offset BIGINT NOT NULL DEFAULT 0 CHECK (consumer_offset BETWEEN 0 AND producer_offset),
    processed_count BIGINT NOT NULL DEFAULT 0 CHECK (processed_count >= 0),
    failed_count BIGINT NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
    updated_at TIMESTAMPTZ, source_signature TEXT, legacy_key TEXT,
    migration_blocked INTEGER NOT NULL DEFAULT 0 CHECK (migration_blocked IN (0,1))
);
CREATE TABLE stream_progress_history (
    key TEXT NOT NULL REFERENCES stream_progress(key),
    generation BIGINT NOT NULL,
    producer_offset BIGINT NOT NULL, consumer_offset BIGINT NOT NULL,
    processed_count BIGINT NOT NULL, failed_count BIGINT NOT NULL,
    updated_at TIMESTAMPTZ, source_signature TEXT, legacy_key TEXT,
    migration_blocked INTEGER NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (key, generation)
);
CREATE TABLE stream_silence_reports (
    run_id BIGINT PRIMARY KEY REFERENCES runs(id),
    heartbeat TEXT NOT NULL,
    reported_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX ix_stream_events_key_offset ON stream_events(stream_key,status,id);
