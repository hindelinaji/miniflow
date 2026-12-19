CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY AUTOINCREMENT, pipeline TEXT,
    status TEXT, trigger TEXT, params TEXT, started TEXT, ended TEXT, category TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS task_runs(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INT,
    task TEXT, status TEXT, attempt INT, started TEXT, ended TEXT, error TEXT,
    result TEXT, metrics TEXT);
CREATE TABLE IF NOT EXISTS task_attempts(id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INT, task TEXT, attempt INT, status TEXT, started TEXT, ended TEXT,
    error TEXT);
CREATE TABLE IF NOT EXISTS logs(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INT,
    task TEXT, ts TEXT, level TEXT, msg TEXT);
CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT,
    kind TEXT, pipeline TEXT, run_id INT, msg TEXT);
CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT,
    actor TEXT, action TEXT, entity TEXT, entity_id TEXT, details TEXT);
CREATE TABLE IF NOT EXISTS schedules(pipeline TEXT PRIMARY KEY, enabled INT,
    every_s INT, last_run REAL);
CREATE TABLE IF NOT EXISTS schedule_config(pipeline TEXT PRIMARY KEY,
    cron TEXT, timezone TEXT DEFAULT 'local', paused INTEGER DEFAULT 0,
    catchup INTEGER DEFAULT 0, last_slot TEXT);
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id INTEGER UNIQUE, ts TEXT, src_ip TEXT, dst_ip TEXT,
    attack_type TEXT, severity TEXT, anomaly REAL, risk_score REAL,
    source_status TEXT, status TEXT DEFAULT 'new', playbook_run_id INTEGER, source TEXT);
CREATE TABLE IF NOT EXISTS alert_history(id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id INTEGER, ts TEXT, src_ip TEXT, dst_ip TEXT, attack_type TEXT,
    severity TEXT, anomaly REAL);
CREATE TABLE IF NOT EXISTS blocked_ips(ip TEXT PRIMARY KEY, reason TEXT,
    ts TEXT, playbook_run_id INTEGER);
CREATE TABLE IF NOT EXISTS isolated_hosts(id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id INTEGER, src_ip TEXT, status TEXT, ts TEXT, playbook_run_id INTEGER);
CREATE TABLE IF NOT EXISTS notifications(id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id INTEGER, channel TEXT, message TEXT, status TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS tickets(id INTEGER PRIMARY KEY AUTOINCREMENT,
    alert_id INTEGER UNIQUE, title TEXT, severity TEXT, status TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS feed_state(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS stream_events(id INTEGER PRIMARY KEY,
    ts TEXT, src_ip TEXT, dst_ip TEXT, attack_type TEXT, severity TEXT,
    anomaly REAL, risk_score REAL, source_status TEXT,
    status TEXT DEFAULT 'pending', stream_key TEXT NOT NULL DEFAULT 'main',
    source_offset INTEGER, run_id INTEGER);
CREATE TABLE IF NOT EXISTS stream_checkpoint(key TEXT PRIMARY KEY,
    producer_offset INTEGER NOT NULL DEFAULT 0,
    consumer_offset INTEGER NOT NULL DEFAULT 0, updated_at TEXT, source_signature TEXT,
    processed_count INTEGER NOT NULL DEFAULT 0, failed_count INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS stream_state(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS xcom(id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER, task TEXT, key TEXT, value TEXT,
    UNIQUE(run_id,task,key));
CREATE TABLE IF NOT EXISTS contracts(task TEXT PRIMARY KEY,
    input_contract TEXT, output_contract TEXT);
CREATE TABLE IF NOT EXISTS lineage(id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER, task TEXT, source TEXT, target TEXT, operation TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS data_quality(id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT, run_id INTEGER, task TEXT, check_name TEXT, status TEXT,
    metric REAL, threshold REAL, details TEXT);
CREATE TABLE IF NOT EXISTS pipeline_registry(name TEXT PRIMARY KEY,
    version TEXT, description TEXT, kind TEXT, last_modified TEXT, task_count INTEGER);
CREATE TABLE IF NOT EXISTS alert_rules(id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT, enabled INTEGER DEFAULT 1, condition TEXT, last_triggered TEXT);
CREATE TABLE IF NOT EXISTS raw_attacks(ts TEXT, src_ip TEXT, dst_ip TEXT,
    protocol TEXT, attack_type TEXT, severity TEXT, anomaly REAL,
    PRIMARY KEY(ts,src_ip,dst_ip));
CREATE TABLE IF NOT EXISTS clean_attacks_elt(ts TEXT, src_ip TEXT, dst_ip TEXT,
    protocol TEXT, attack_type TEXT, severity TEXT, anomaly REAL,
    hour INTEGER, is_high_severity INTEGER, PRIMARY KEY(ts,src_ip,dst_ip));
CREATE TABLE IF NOT EXISTS datasets(
    id TEXT PRIMARY KEY, name TEXT NOT NULL, format TEXT NOT NULL,
    source_kind TEXT NOT NULL, source_uri TEXT NOT NULL,
    headers TEXT NOT NULL DEFAULT '[]', mapping TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'ready', row_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL, key_columns TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS dataset_events(
    id INTEGER PRIMARY KEY AUTOINCREMENT, dataset_id TEXT NOT NULL,
    row_number INTEGER NOT NULL, timestamp_value TEXT, source_value TEXT,
    category_value TEXT, score REAL, payload TEXT NOT NULL, created_at TEXT NOT NULL, fingerprint TEXT,
    UNIQUE(dataset_id,row_number));
CREATE TABLE IF NOT EXISTS dataset_rules(
    id INTEGER PRIMARY KEY AUTOINCREMENT, dataset_id TEXT NOT NULL,
    field TEXT NOT NULL, operator TEXT NOT NULL, rule_value TEXT NOT NULL,
    action TEXT NOT NULL, enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dataset_rule_results(
    id INTEGER PRIMARY KEY AUTOINCREMENT, rule_id INTEGER NOT NULL,
    dataset_id TEXT NOT NULL, event_id INTEGER NOT NULL, created_at TEXT NOT NULL,
    UNIQUE(rule_id,event_id));
CREATE TABLE IF NOT EXISTS dataset_tickets(
    id INTEGER PRIMARY KEY AUTOINCREMENT, rule_id INTEGER NOT NULL,
    dataset_id TEXT NOT NULL, event_id INTEGER NOT NULL, title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open', created_at TEXT NOT NULL,
    UNIQUE(rule_id,event_id));
CREATE UNIQUE INDEX IF NOT EXISTS uq_alert_identity
    ON alerts(ts,src_ip,dst_ip);
CREATE INDEX IF NOT EXISTS ix_dataset_events_dataset_row
    ON dataset_events(dataset_id,row_number);
CREATE INDEX IF NOT EXISTS ix_dataset_events_category
    ON dataset_events(dataset_id,category_value);
CREATE INDEX IF NOT EXISTS ix_dataset_events_score
    ON dataset_events(dataset_id,score);
CREATE INDEX IF NOT EXISTS ix_dataset_rules_enabled
    ON dataset_rules(dataset_id,enabled);

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_configs (
    name TEXT PRIMARY KEY, template TEXT NOT NULL, defaults TEXT NOT NULL,
    created_at TEXT NOT NULL, task_options TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS record_errors (
    id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INTEGER NOT NULL, task TEXT NOT NULL,
    dataset_id TEXT, row_number INTEGER, error TEXT NOT NULL,
    payload TEXT, created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_record_errors_run ON record_errors(run_id,id);
CREATE INDEX IF NOT EXISTS ix_runs_status_pipeline ON runs(status,pipeline);
CREATE INDEX IF NOT EXISTS ix_logs_run_id ON logs(run_id,id);
CREATE INDEX IF NOT EXISTS ix_task_runs_run_id ON task_runs(run_id,id);
CREATE INDEX IF NOT EXISTS ix_task_attempts_run_id ON task_attempts(run_id,id);

CREATE TABLE IF NOT EXISTS dataset_ingestions (
    run_id INTEGER PRIMARY KEY, dataset_id TEXT NOT NULL REFERENCES datasets(id),
    status TEXT NOT NULL, processed INTEGER NOT NULL DEFAULT 0,
    successful INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0,
    started TEXT NOT NULL, ended TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS ix_dataset_ingestions_dataset
    ON dataset_ingestions(dataset_id,run_id);
