# Scheduler

IMPLEMENTED: interval schedules, five-field cron, persisted slots, enabled/paused state, maximum active-run protection, timezone parsing, and missed-overlap slot claims.

POLICY: catchup is currently unavailable and is rejected explicitly. Missed cron occurrences are skipped. Missed interval executions may run once on the next poll. Schedules use the configured IANA timezone; no catchup is performed across downtime.
