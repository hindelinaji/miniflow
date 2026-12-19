CREATE TABLE IF NOT EXISTS workflow_versions (
    id BIGSERIAL PRIMARY KEY,
    pipeline TEXT NOT NULL,
    version INTEGER NOT NULL,
    definition TEXT NOT NULL,
    change_description TEXT NOT NULL DEFAULT '',
    changed_by TEXT NOT NULL DEFAULT 'system',
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE(pipeline,version)
);
CREATE INDEX IF NOT EXISTS ix_workflow_versions_pipeline ON workflow_versions(pipeline,version);
ALTER TABLE runs ADD COLUMN IF NOT EXISTS workflow_version INTEGER;

CREATE TABLE IF NOT EXISTS resource_pools (
    name TEXT PRIMARY KEY,
    capacity INTEGER NOT NULL DEFAULT 1,
    description TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL,
    modified_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS pool_allocations (
    pool_name TEXT NOT NULL,
    run_id BIGINT NOT NULL,
    task TEXT NOT NULL,
    worker TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'occupied',
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    PRIMARY KEY(pool_name,run_id,task)
);
CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'idle',
    hostname TEXT,
    heartbeat TIMESTAMPTZ,
    started_at TIMESTAMPTZ,
    stopped_at TIMESTAMPTZ,
    metrics TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS contract_versions (
    id BIGSERIAL PRIMARY KEY,
    contract_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    dataset TEXT NOT NULL,
    definition TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    UNIQUE(contract_id,version)
);
CREATE TABLE IF NOT EXISTS contract_validations (
    id BIGSERIAL PRIMARY KEY,
    contract_id TEXT,
    contract_version INTEGER,
    run_id BIGINT,
    dataset_id TEXT,
    status TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'FAILED',
    details TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS quarantine (
    id BIGSERIAL PRIMARY KEY,
    dataset_id TEXT,
    run_id BIGINT,
    row_number INTEGER,
    original_record TEXT NOT NULL,
    validation_errors TEXT NOT NULL,
    resolution_status TEXT NOT NULL DEFAULT 'open',
    created_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS data_profiles (
    id BIGSERIAL PRIMARY KEY,
    dataset_id TEXT NOT NULL,
    run_id BIGINT,
    profile TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS data_drift (
    id BIGSERIAL PRIMARY KEY,
    dataset_id TEXT NOT NULL,
    run_id BIGINT,
    drift TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'warning',
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS incremental_watermarks (
    dataset_id TEXT PRIMARY KEY,
    watermark TEXT,
    last_key TEXT,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    username TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL,
    workspace_id BIGINT,
    active INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS workspaces (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS workspace_members (
    workspace_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY(workspace_id,user_id)
);
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS kafka_topics (
    topic TEXT PRIMARY KEY,
    consumer_group TEXT,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    configuration TEXT NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE IF NOT EXISTS kafka_dlq (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    partition_id INTEGER,
    source_offset TEXT,
    original_event TEXT NOT NULL,
    error TEXT NOT NULL,
    retry_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'open',
    created_at TIMESTAMPTZ NOT NULL
);
