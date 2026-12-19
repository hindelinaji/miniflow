# SOC/SOAR

IMPLEMENTED: persisted alerts, event deduplication, playbooks, retries, timeout/cancellation, simulated firewall/isolation/reputation/notification actions, audit history, ticket records, alert status transitions, and explicit approval data structures.

CSV alert and replay imports accept common severity, risk-score, and source-status column names. When no risk column exists, a baseline risk estimate is calculated from severity and anomaly score; SOAR enrichment may refine it. Existing alerts are backfilled during schema migration. Imported source status is stored separately from workflow status; alert and ticket views display severity, risk, and workflow status.

NOT IMPLEMENTED: real external security response actions, threat-intelligence services, incident timeline UI, and destructive response automation are intentionally disabled.
