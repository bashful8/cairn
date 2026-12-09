# ADR 0003 — Choices made while implementing

**Status:** accepted (2026-12-08; proposed 2026-12-07) — each one departs from or fills a gap in the architecture.

- The Postgres key is `(event_id, occurred_at, org_id)`, so one tenant cannot suppress another's events.
- `EVENTS` uses work-queue retention, so `MaxBytes` measures only the backlog.
- Data errors are dead-lettered at once; transient errors retry, and are dead-lettered after 20 deliveries.
- `events.events.archived_at` marks exported rows. Only those are pruned; late arrivals form a new part.
- The catalog snapshot in the archive includes key/token hashes and signing secrets, so a restore is complete. Protect the archive accordingly.
- `file://` archives require `CAIRN_ARCHIVE_ALLOW_LOCAL=true`.
- Developers may define and activate events; MCP may only write drafts.
- Compatibility classification is conservative: what cannot be proven safe is `breaking`.
- New settings: `CAIRN_STREAM_MAX_BYTES`, `CAIRN_RATE_KEY`, `CAIRN_RATE_IP`, `CAIRN_ADMIN_TOKEN_HASH`, `CAIRN_ALERT_WEBHOOK`, `CAIRN_SELF_TELEMETRY`, `CAIRN_S3_ENDPOINT`.
- `s3://` is a small SigV4 client on the standard library, so no new dependency. Deletion removes every object version.
- Self-telemetry (`cairn.status.reported`, hourly) goes to the default organization, so only with single tenancy.
- `indexed` attributes get partial hash indexes (equality only).
- `events.yaml` uses `gopkg.in/yaml.v3` (added to `deps.allow`). `push` never removes events absent from the
  file, and commits change by change.
- Not done: consent handling (the architecture does not define it).
- `github.com/marcboeker/go-duckdb` is deprecated upstream in favour of `github.com/duckdb/duckdb-go`; switching needs an allowlist change.

## Batched publishing (accepted 2026-12-07)

One JetStream message carries the accepted events of one request (split at 512 KB), so `sync_interval: always`
costs one disk sync per message instead of one per event. Consequences:

- The subject is `events.<org>.<app>`; consumers can no longer filter by event code at the broker.
- Stream dedup recognises only an identical set of event ids. A retry that regroups events relies on the
  Postgres key, which needs a stable `occurred_at` (sent by the client, or taken from a UUIDv7 `event_id`).
- A poisoned event is dead-lettered alone; its message is acknowledged once the others are stored.
- Superseded for concurrent requests by "Shared messages" below.

## Shared messages (accepted 2026-12-08)

Requests that arrive while their application's previous message is being synced share the next one; an idle
application publishes at once. Without this, one-event requests cost one sync to publish and one to
acknowledge, and delivery stalled (queryable after 29 s on 4 CPUs).

- The dedup id of a shared message differs from a retry's, so Postgres catches those retries. Requests holding
  an event whose retry would get another `occurred_at` (non-v7 `event_id` without a time, or a clock-skew
  correction) are never shared.
- A publish failure fails every request in the group.

## Build tag

ADR 0001 names the DuckDB-less build tag `nocgo`; the code uses `noduckdb`, since CGO stays enabled for `-race`.
