# Batch and Streaming Architecture

```text
Sources -> Batch Extract -> Transform -> Load -> Warehouse/Gold
CSV/Kafka/Event Source -> Normalize -> Validate -> Idempotent Store
                    -> Checkpoint/Commit -> Metrics/DLQ

Both modes -> Existing MiniFlow Engine -> DAG/Task state -> History/Logs
           -> Scheduler/Workers/Pools -> Monitoring/Quarantine/Lineage
```

Batch and Streaming remain inside the central Engine. Existing task functions retain their imports, while modular package wrappers provide clear responsibilities. CSV Replay is the always-available streaming demonstration. Kafka is disabled unless enabled and configured.
