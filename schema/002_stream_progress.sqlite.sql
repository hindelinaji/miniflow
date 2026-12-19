ALTER TABLE runs ADD COLUMN recovery_mode TEXT;
ALTER TABLE runs ADD COLUMN source_run_id INTEGER;
ALTER TABLE runs ADD COLUMN start_offset INTEGER;
ALTER TABLE runs ADD COLUMN stream_generation INTEGER;
ALTER TABLE runs ADD COLUMN interrupted INTEGER NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN resumed_at TEXT;
 
CREATE TABLE stream_progress (
    key TEXT PRIMARY KEY,
    generation INTEGER NOT NULL DEFAULT 1 CHECK (generation > 0),
    producer_offset INTEGER NOT NULL DEFAULT 0 CHECK (producer_offset >= 0),
    consumer_offset INTEGER NOT NULL DEFAULT 0 CHECK (consumer_offset BETWEEN 0 AND producer_offset),
    processed_count INTEGER NOT NULL DEFAULT 0 CHECK (processed_count >= 0),
    failed_count INTEGER NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
    updated_at TEXT, source_signature TEXT, legacy_key TEXT,
    migration_blocked INTEGER NOT NULL DEFAULT 0 CHECK (migration_blocked IN (0,1))
);
CREATE TABLE stream_progress_history (
    key TEXT NOT NULL REFERENCES stream_progress(key),
    generation INTEGER NOT NULL,
    producer_offset INTEGER NOT NULL, consumer_offset INTEGER NOT NULL,
    processed_count INTEGER NOT NULL, failed_count INTEGER NOT NULL,
    updated_at TEXT, source_signature TEXT, legacy_key TEXT,
    migration_blocked INTEGER NOT NULL,
    archived_at TEXT NOT NULL,
    PRIMARY KEY (key, generation)
);
CREATE TABLE stream_silence_reports (
    run_id INTEGER PRIMARY KEY REFERENCES runs(id),
    heartbeat TEXT NOT NULL,
    reported_at TEXT NOT NULL
);
CREATE INDEX ix_stream_events_key_offset ON stream_events(stream_key,status,id);
