# API

Major endpoints:

- `GET /api/state`, `/api/pipelines`, `/api/runs`, `/api/run/{id}`
- `POST /api/trigger`, `/api/stop`, `/api/schedule`
- `GET /api/contracts`, `/api/contracts/versions`, `/api/lineage`, `/api/quality`, `/api/quarantine`
- `POST /api/contracts`, `/api/pools`, `/api/workers`
- `GET /api/workflows/{name}/versions`
- `GET /api/users`, `/api/workspaces`, `/api/kafka`, `/api/kafka/events?limit=100`, `/api/kafka/dlq`
- `POST /api/auth/login`, `/api/auth/logout`, `/api/users`, `/api/workspaces`
- `GET /api/datasets`, `/api/datasets/{id}/history`, `/api/datasets/{id}/records`
- `POST /api/datasets/upload`, `/api/datasets/rest`, `/api/datasets/database`
- `POST /api/streams/start`, `/api/streams/replay`, `/api/streams/pause`, `/api/streams/resume`
- `POST /api/kafka/start`, `/api/kafka/stop`
- `GET /api/metrics`, `/metrics`

Errors use JSON `{ "error": "..." }` with appropriate 400/401/403/404/409/413/500/503 status codes.
