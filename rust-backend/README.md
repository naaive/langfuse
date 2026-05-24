# langfuse-backend (Rust)

A **single-binary** Rust rewrite of the Langfuse backend. It consolidates what
are two separate Node processes today (the Next.js API server and the standalone
worker) into one `tokio` process: an `axum` HTTP server plus an in-process
ingestion worker, sharing one set of Postgres / ClickHouse / Redis connections.

This is the first **production-parity vertical slice** of an incremental
migration, not a full port of the ~176k LOC TypeScript backend. The pieces that
are here are built to match the existing wire contract and infrastructure
exactly (same env vars, same auth scheme, same DB schemas, same response
shapes), so it is drop-in against an existing Langfuse Postgres + ClickHouse.

## What's implemented (at parity)

| Endpoint | Notes |
| --- | --- |
| `GET /api/public/health` | Honors `failIfDatabaseUnavailable` and `failIfNoRecentEvents`; same 200/503 bodies and version string as the TS handler. |
| `GET /api/public/ready` | Fails (500) once SIGTERM/SIGINT is received, mirroring `isSigtermReceived()`. |
| `GET /api/public/projects` | API-key auth, project-scope check, same JSON shape (`data[]` with `organization`, `metadata`, optional `retentionDays`). |
| `POST /api/public/ingestion` | Auth + suspension check, batch validation, async persistence via the in-process worker. Returns the same 207 multi-status body (`successes[]` / `errors[]`). |

**Auth** is a faithful port of `ApiAuthService.verifyAuthHeaderAndReturnScope`:

- Basic auth (public + secret key): SHA-256 fast-hash lookup
  (`createShaHash` with the double-hash salt scheme), Redis read-through cache
  (`api-key:<hash>`, TTL refresh, `api-key-non-existent` sentinel), and a bcrypt
  slow path that upgrades the stored `fast_hashed_secret_key`.
- Bearer auth (public key only): `scores` access level.
- Plan resolution mirrors `getOrganizationPlanServerSide` (cloud region / EE
  license key / `oss`).

**Ingestion** persists `trace-create` and the observation family
(`event/span/generation/agent/tool/chain/retriever/evaluator/embedding/guardrail`
creates + updates, plus legacy `observation-create/update`) into the ClickHouse
`traces` / `observations` tables via batched `JSONEachRow` inserts. `sdk-log` is
accepted as a no-op (as in TS).

## What's intentionally not here yet (next increments)

- `score-create` and `dataset-run-item-create` are validated and reported per-event
  as `422 Unsupported` rather than silently dropped.
- Cross-event field-level merging (the TS `IngestionService` read-merge-write).
  This slice relies on ClickHouse `ReplacingMergeTree(event_ts)` for last-write-wins
  dedup, which covers full-record updates but not partial-field merges.
- Durable queueing. Ingestion is buffered in-memory and flushed on a timer / batch
  size, and drained on graceful shutdown; a crash can drop the in-flight buffer.
  The durable S3 + queue path is the documented next hardening step.
- Rate limiting, S3 event archival, OTel ingestion, media, scores read APIs,
  tRPC surface, and the rest of the public REST API.

## Configuration

Uses the same environment variables as the TS deployment. See `.env.example`.
Required: `DATABASE_URL`, `CLICKHOUSE_URL`, `CLICKHOUSE_USER`, `SALT`.

## Run

```bash
cargo run --release        # reads .env / process env
# or
cargo build --release && ./target/release/langfuse-backend
```

## Test

```bash
cargo test
```

- Unit tests cover the crypto (cross-checked against an independent reference
  vector), timestamp/metadata/usage conversions, and batch validation/dispatch.
- `tests/clickhouse_integration.rs` runs the ClickHouse client and the ingestion
  worker against a mock HTTP server (no external services needed), verifying the
  `JSONEachRow` insert payload, query-parameter binding, and the worker flush path.

## Layout

```
src/
  main.rs            # binary: wires config, pools, server + worker, graceful shutdown
  lib.rs             # module root (also enables integration tests)
  config.rs          # env-based config (Langfuse-compatible)
  telemetry.rs       # tracing/log setup
  shutdown.rs        # SIGTERM tracking + graceful-shutdown signal
  error.rs           # AppError -> HTTP mapping (BaseError parity)
  state.rs           # shared AppState
  db/                # postgres (sqlx), redis (cache), clickhouse (HTTP)
  auth/              # crypto, types/plan resolution, ApiAuthService port
  ingestion/         # event models, batch processor, in-process worker
  api/               # health, projects, ingestion handlers + router
```
