# Cairn — architecture (condensed)

## Purpose
Ingest events of any type from many applications **reliably** and store them **comprehensively**, simply, fast, with minimal external dependencies.

## Runtime
`cairn` single Go binary, `--mode=api|worker|admin|all`. Companions: NATS JetStream, Postgres 17, Caddy (TLS; `/admin` internal only). DuckDB embedded (CGO).

```
clients (SDK TS/Kotlin/Swift, backends, curl) → Caddy → Ingest API
  → JetStream EVENTS (events.<org>.<app>, one message per request batch) → Worker → Postgres (hot window)
  → daily export (DuckDB) → Parquet archive (complete record) ← Query (DuckDB)
                                  └→ Delta log (optional) ← Spark, delta-rs, DuckDB `delta_scan`
Admin API / CLI / MCP → catalog (Postgres) → NOTIFY → API in-memory cache
```

## Patterns
Pipes and Filters inside (`Stage.Process(ctx, *Event) error`), Hexagonal at the borders (ports: `Publisher`, `Consumer`, `EventSink`, `CatalogReader`, `ArchiveStore`), metadata-driven behaviour from the catalog.

## Ingestion (`POST /v1/events`)
- Body: one object or an array. Only `code` is required.
- Server infers: `event_id` (UUIDv7), `schema_version` (latest active), `occurred_at` (from UUIDv7 timestamp, else receive time corrected by `sent_at`), org/app/env (from key), IP (truncated)/UA/locale/origin (headers).
- Optional: `actor_id, anonymous_id, device_id, session_id, tenant_id, trace_id, causation_id, app_version, context{}, payload{}`.
- Limits: 500 events, 1 MB, 32 KB/event, `occurred_at` ∈ [−7d, +5min].
- 202 only after JetStream PubAck; per-item rejections (`unknown_code, inactive_code, not_public, schema_invalid, version_unknown, time_out_of_window, too_large, trust_too_low`); unknown envelope fields ignored with a per-item warning; 400/401/403/413/429/503.
- Stages: Authenticate → Decode → ResolveCatalog → Infer → Validate → Enrich → Redact → Publish (`PublishAsync`; the accepted events of a request travel as one message, which concurrent requests of the same app may share, split at 512 KB; `Nats-Msg-Id` = hash of app and event ids; requests relying on it for retries are not shared).

## Reliability and dedup
Batch dedup (API) → JetStream dedup window (~10 min) → Postgres PK `(event_id, occurred_at)` with `ON CONFLICT DO NOTHING` → anti-join on imports. Worker: `FetchBytes(4 MB, 1s)` → `COPY` temp → `INSERT … ON CONFLICT` → `COMMIT` → ack; `MaxDeliver` → `EVENTS_DLQ`. JetStream `sync_interval: always` on single node. Stream `MaxBytes` gives backpressure (503).

## Data
- Postgres schemas: `catalog` (organizations, applications, ingest_keys, org_tokens, event_definitions, event_schemas, schema_attributes), `events` (monthly partitions by `occurred_at`, BRIN on times), `views` (generated typed views), `ops` (schema_migrations, catalog_audit, archive_manifest, erasure_requests).
- Event row: envelope columns + `context jsonb` + `payload jsonb` + `trust`.
- RLS by `org_id` (`SET app.org_id`). `CAIRN_TENANCY=single` (default org `default`) or `multi`.
- Parquet: `archive/org=/received_date=/app=/part-*.parquet`, fixed schema (envelope + JSON strings), sorted `(event_code, occurred_at)`, ZSTD; `_catalog/` snapshots and `_manifest/` (written last). Imports under `org=/imports/occurred_month=/`.
- Delta (`CAIRN_ARCHIVE_DELTA=true`, ADR 0005): `archive/org=<org>/_delta_log/` lists the parts in place, so each org's archive is a Delta table. Reconciled to the manifests (truth) under the maintenance lock; a purge swaps old for new parts in one commit before deleting the old files; a checkpoint is written every 10 commits.
- Attribute indexes are declared `ON ONLY` the partitioned events table (no rows read, writes not blocked) and built per partition with `CREATE INDEX CONCURRENTLY` in the background (`catalog.BuildIndexes`, also hourly and at startup, so an interrupted build is finished). New partitions get theirs with the partition.
- `HOT_WINDOW` (default 90d) in Postgres; `ARCHIVE_RETENTION` ceiling for Parquet (default none). Postgres is rebuildable (`cairn restore`).

## Catalog
Event code `<domain>.<entity>.<past_action>`, unique per app (or `scope: org` shared), immutable. Lifecycle draft → active → deprecated → retired. Each schema change = new version (compatible/breaking). Flags per event: `public`, `min_trust`, attribute `pii`, `indexed`. DB is source of truth; `cairn push/pull` sync `events.yaml`. MCP proposals become drafts.

## Identity and trust
- Admin: one global token (hash in `CAIRN_ADMIN_TOKEN_HASH`), always acts inside an explicit org. Developer: one token per org. Ingest keys per app+env: secret `cairn_sk_` and public `cairn_pk_` (origin allowlist, per-IP limit, public events only).
- Trust per event: `signed` (secret key, optional HMAC), `delegated` (short-lived token minted by the app backend), `public`, `imported`. `CAIRN_DEFAULT_MIN_TRUST`, overridable per app/event.
- Rate limit: in-memory token bucket per key (+IP for public keys).

## Query, ops, privacy
- DuckDB `all_events` = Parquet + not-yet-exported Postgres rows; `cairn query`, MCP `query`; read-only, timeouts, row limits.
- `/healthz`, `/readyz`, `/status`; self-telemetry events to app `_cairn`; slog JSON; `CAIRN_ALERT_WEBHOOK`.
- LGPD: `cairn subject export|purge` across Postgres, Parquet (rewrite + delete old versions) and a 7-day worker denylist; IP truncation; PII masked for developer token. Consent is the sending application's responsibility: it does not send events it has no consent for, and Cairn records none.

## SLO (reference: 4 vCPU/16 GB)
10M events/day, 5k events/s peak, p99 ingest < 50 ms, queryable < 5 s, zero loss after 202.
