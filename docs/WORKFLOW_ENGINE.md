# Workflow Engine

## Status

IMPLEMENTED: DAG validation, duplicate/missing/cycle checks, trigger rules, parallel task execution, priorities, in-memory pool limits, retries, exponential backoff, timeout/cancellation, crash recovery, rerun, stream resume, XCom persistence, and immutable workflow version records.

Each run stores its workflow version. Run details resolve dependencies from that version's persisted definition, so later edits do not rewrite the graph shown for historical runs. If a referenced version record is missing, detail retrieval reports an error instead of silently substituting the current definition. The dashboard arranges nodes by dependency depth, colors them from persisted task statuses, and supports keyboard selection for task details, attempts, metrics, output, and logs.

PARTIALLY IMPLEMENTED: distributed worker reassignment and persistent pool allocation recovery require a production worker process; the current implementation provides single-machine worker/pool APIs.

NOT IMPLEMENTED: visual graph authoring is not a full drag-and-drop editor.
