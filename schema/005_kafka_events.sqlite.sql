CREATE TABLE IF NOT EXISTS kafka_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    source_offset INTEGER NOT NULL,
    event_id TEXT,
    event_timestamp TEXT,
    original_event TEXT NOT NULL,
    event_payload TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    UNIQUE(topic, partition_id, source_offset)
);
CREATE INDEX IF NOT EXISTS ix_kafka_events_topic_time
    ON kafka_events(topic, processed_at, id);
