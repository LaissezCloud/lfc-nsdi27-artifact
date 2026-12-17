# Finance ticker sidecar

Dependency-free Python service with a SQLite append-only run ledger. `POST
/api/v1/runs` stores a manifest and `POST /api/v1/runs/{run_id}/events` stores
canonical events. `GET /api/v1/runs/{run_id}/tree`, `/series`, `/events`, and
`/attribution` are the UI-facing query contract.

Applications may register a typed metric catalogue with
`POST /api/v1/runs/{run_id}/panels`; it is returned by the matching `panels`
endpoint and is rendered alongside the common run view.

## Connecting runs

The selector includes every run stored in the sidecar's local ledger. Use
**Connect run** for either of these additional sources:

- **Live remote dashboard:** enter the base URL of another finance-dashboard
  sidecar and optionally a specific run ID. The URL must be reachable from this
  container. A host-side SSH tunnel can be addressed as
  `http://host.docker.internal:<port>`.
- **Completed SQLite ledger:** start Compose with
  `LC_RUN_ARCHIVE_DIR=/path/to/archive`, then enter the container path
  `/run-archives/<relative-path>/run-ledger.sqlite3`. Attached ledgers are
  always opened read-only.

Connections are stored in the primary ledger and survive dashboard restarts.
The existing `/api/v1/runs/...` endpoints remain available for event producers;
the UI reads all sources through `/api/v1/connections/{connection_id}/...`.
