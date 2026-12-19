CREATE TABLE IF NOT EXISTS sample_demo_stage (
    run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    dataset_id TEXT NOT NULL REFERENCES datasets(id) ON DELETE CASCADE,
    row_number INTEGER NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (run_id, dataset_id, row_number)
);
CREATE INDEX IF NOT EXISTS ix_sample_demo_stage_dataset
    ON sample_demo_stage(run_id, dataset_id, row_number);
