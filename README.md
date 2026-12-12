# Cairn

Universal event analytics: reliable ingestion, comprehensive storage, one Go binary.
Architecture: `docs/architecture.md` · Requirements: `docs/requirements.md` · Decisions: `docs/adr/`.

## Run it

```bash
export POSTGRES_PASSWORD=$(openssl rand -hex 16)
export ADMIN_TOKEN=$(openssl rand -hex 32)          # keep both somewhere safe
export CAIRN_ADMIN_TOKEN_HASH=$(printf %s "$ADMIN_TOKEN" | sha256sum | cut -d' ' -f1)
docker compose -f deploy/compose.yml up -d --wait
```

Set `CAIRN_DOMAIN=events.example.com` for TLS. `/admin` and `/status` answer only on `127.0.0.1:8080`.

## Send your first event

```bash
A=http://127.0.0.1:8080/admin/v1/orgs/default
H="Authorization: Bearer $ADMIN_TOKEN"

curl -H "$H" $A/apps -d '{"slug":"shop"}'
curl -H "$H" $A/apps/shop/keys -d '{"env":"prod","kind":"secret"}'     # answers with "key", shown once
KEY=cairn_sk_…                                                          # paste it here
curl -H "$H" $A/events -d '{"app":"shop","code":"sales.order.placed",
  "schema":{"type":"object","properties":{"total":{"type":"number"}},"required":["total"]}}'
curl -H "$H" $A/events/sales.order.placed/status -d '{"app":"shop","status":"active"}'

# Ingestion goes through Caddy (port 80, or your domain); the admin API above is on 8080.
curl http://localhost/v1/events -H "Authorization: Bearer $KEY" \
  -d '{"code":"sales.order.placed","payload":{"total":42}}'
# 202 {"accepted":1,"event_ids":["…"],"rejected":[]}
```

A 202 can still refuse individual events: check `rejected`. Accepted events are stored asynchronously, so they
show up in queries a few seconds later. A new event may take a moment to be accepted after activation.

Query it (the typed view is `views.default__shop__sales_order_placed` in Postgres):

```bash
docker compose -f deploy/compose.yml exec cairn cairn query "SELECT event_code, payload FROM all_events"
```

Views are named `<org>__<app or shared>__<code>` with `.` and `-` as `_`; long names are shortened with a hash. A code or organization whose view name is already taken
(`order_item.added` and `order.item_added`) is refused. Each view has the envelope, `payload` and one column per field.
`cairn query` sees `all_events` only, not these views. Views you build on them survive added fields; a change
that alters a column's type is refused until you drop yours.

Without Docker, run the same command with the binary and `CAIRN_PG_URL` set.

Event codes are `<domain>.<entity>.<past_action>` (lower case, digits, `_`). A developer token (`POST $A/token`) can list, define and
activate events of its organization.

## Use an SDK

Each queues events in memory and sends them in batches when you call `flush`. `url` is the ingest base URL.
Use a public key in apps that users can inspect. Check the returned report: `rejected`, `dropped`, `pending`.
Runnable samples are in `examples/`; `examples/run.sh` runs all three against the compose deployment.

```ts
// sdk/typescript
const cairn = new Cairn({ url: "https://events.example.com", key });
cairn.track("sales.order.placed", { payload: { total: 42 }, actor_id: "u1" });
const report = await cairn.flush();
```

```kotlin
// sdk/kotlin (blocking: flush off the main thread)
val cairn = Cairn("https://events.example.com", key)
cairn.track("sales.order.placed", mapOf("payload" to mapOf("total" to 42)))
val report = cairn.flush()
```

```swift
// sdk/swift
let cairn = Cairn(url: URL(string: "https://events.example.com")!, key: key)
try await cairn.track("sales.order.placed", fields: ["payload": ["total": 42]])
let report = await cairn.flush()
```

## Analyze with Spark (Delta)

`CAIRN_ARCHIVE_DELTA=true` makes each organization's archive a Delta table, listing the Parquet parts where they
are (no copy). Cairn is its only writer: keep your own derived tables elsewhere. For an archive that predates the
flag, run `cairn delta-sync` once; it also repairs a log that fell behind.

```python
# Spark 3.4+ with delta-spark 2.4+ (the timestamps are timestamp_ntz, UTC)
events = spark.read.format("delta").load("s3a://bucket/prefix/archive/org=default")
events = events.dropDuplicates(["app_id", "event_id"])   # an event can appear twice after a crash
events.where("event_code = 'sales.order.placed' AND occurred_at >= '2026-12-01'") \
      .selectExpr("get_json_object(payload, '$.total') as total").show()
```

The log is checked against delta-rs; the Spark and DuckDB (`delta_scan`) snippets are expected to work but have not
been run yet. `payload` and `context` are JSON strings. Reading the files directly bypasses PII masking: whoever can read the prefix is an admin.
Details and limits (erasure, time travel, checkpoints): `docs/adr/0005-delta-table-over-the-archive.md`.

## Event fields

Only `code` is required. Optional: `payload`, `context`, `event_id` (UUID), `occurred_at`, `sent_at`,
`schema_version`, `actor_id`, `anonymous_id`, `device_id`, `session_id`, `tenant_id`, `trace_id`, `causation_id`,
`app_version`. **Other fields are ignored,** and listed under `warnings` in the response. If your `sent_at` differs from the server clock by more than
5 minutes, `occurred_at` is shifted by the difference. Deprecated events are still accepted.

## Keep the catalog in a file

```bash
cairn pull > events.yaml     # --org=o in multi-org
cairn push events.yaml       # applies differences and prints them
```

```yaml
events:
  - code: sales.order.placed
    app: shop                # omit to share across the organization
    status: active           # omit to leave as it is (new events: draft)
    attributes: {email: {pii: true, indexed: true}}
    schema:
      type: object
      properties: {total: {type: number}, email: {type: string}}
```

Both talk to Postgres directly (`CAIRN_PG_URL`), like the other commands. With the compose deployment:
`docker compose -f deploy/compose.yml exec -T cairn cairn push /dev/stdin < events.yaml`.
Events missing from the file are left alone.

## Admin API (`/admin/v1`)

| Route | Who | Body |
|---|---|---|
| `POST /orgs` (multi-org only) | admin | `slug` |
| `POST /orgs/{org}/token` | admin | |
| `POST /orgs/{org}/apps` | admin | `slug`, `min_trust?` |
| `POST /orgs/{org}/apps/{app}/keys` | admin | `env`, `kind` (`secret`\|`public`), `origins?` |
| `DELETE /orgs/{org}/keys/{id}` | admin | |
| `GET /orgs/{org}/events` | admin, developer | |
| `POST /orgs/{org}/events` | admin, developer | `code`, `schema`, `app?`, `description?`, `public?`, `min_trust?`, `attributes?` |
| `POST /orgs/{org}/events/{code}/status` | admin, developer | `status`, `app?` |

A new schema version of an active event applies immediately; the response says if it is `compatible` or `breaking`.

## Trust

- **Secret key** → `signed`. Optionally send `X-Cairn-Signature`: hex HMAC-SHA256 of the body with the key's `signing_secret`.
- **Public key** → `public`, only for events flagged `public`, from the key's `origins`.
  A browser request from another origin is refused; requests without `Origin` (mobile apps, scripts) are accepted,
  so the list is not authentication.
- **Delegated**: your backend gives the client `base64url(JSON {"exp":unix,"actor_id":"…"})` + `.` +
  `base64url(HMAC-SHA256(signing_secret, first part))`, at most 1 hour ahead, sent as `X-Cairn-Delegated`.

## Operate

`cairn status | export | restore | delta-sync | query | import | subject export|purge | mcp | bench` (`cairn` with no
arguments prints usage). SDKs: `sdk/typescript`, `sdk/kotlin`, `sdk/swift`.

**Health.** `/healthz` (process up) and `/readyz` (Postgres and NATS reachable) need no token; they do not show a
stuck worker. `/status` (admin token) or `cairn status` does:

| Field | Healthy |
|---|---|
| `backlog_batches`, `backlog_oldest_seconds` | near 0; an age that keeps growing means events are not being stored |
| `dead_letters` | 0; each is logged as `dead-lettered`, `cairn dlq list` shows why, `cairn dlq replay` retries them, `cairn dlq discard` drops them for good |
| `unexported_rows` | 0 an hour after midnight UTC (counts complete days only) |
| `oldest_unexported`, `last_export` | less than 2 days old |
| `rejected_since_yesterday` | empty; counts refused events by app and reason, a few seconds behind |
| `delta` | per organization: `files` equals `parts`; `checkpoint` is the version of the latest checkpoint (-1 until 10 commits). Off unless `CAIRN_ARCHIVE_DELTA` is on; if they differ, `cairn delta-sync` repairs it |
| `indexes_building` | 0; indexed attributes are built per partition in the background and never block writes |
| `warning` | absent; set when the database cannot be read, a Delta table is behind, or unexported events near the query limit |

`hot_rows_estimate` is Postgres's own estimate and lags behind inserts.

Every hour the server logs `unhealthy`, and posts to `CAIRN_ALERT_WEBHOOK` if set, on: dead letters, a backlog
older than 5 minutes, an archive 2 days behind, or failed maintenance.

**Recovery point.** The archive holds complete UTC days, exported hourly. If Postgres is lost, events received
since the last exported day are lost with it, as are catalog changes since the last export: back up Postgres too
if that is too much.

To restore: start an empty Postgres, `cairn migrate`, then `cairn restore`, **before** `cairn serve`.

## Archive on S3

```
ARCHIVE_TARGET=s3://bucket/prefix
AWS_ACCESS_KEY_ID=…  AWS_SECRET_ACCESS_KEY=…  AWS_REGION=…
CAIRN_S3_ENDPOINT=…            # only for S3-compatible services (path-style)
```

The credentials need list, get, put and delete, including object versions.

## Known limits

- The default archive is a local volume (`file://`): back it up, or use `s3://` (below).
- An attribute flagged `indexed` is queryable by index only once its build finishes (`indexes_building` in
  status); writes are never blocked, but a build over a very large partition takes a while.
- Retries are deduplicated for good only when `occurred_at` is stable: send `occurred_at`, or a UUIDv7 `event_id`.
- Subject export and purge cover Postgres, the dead-letter stream and the archive, but not your own backups.
- A query loads all not-yet-exported rows into memory (cap: 1,000,000). Past the cap it is refused before anything
  is loaded, and `status` warns at 80%. Only complete UTC days are exported, so today's events stay in the cap
  until midnight UTC.
- SDK queues are in memory.
- Consent is the sending application's job: do not send what you have no consent for.
- Above about 1,000 events/s, send batches: one event per request misses the latency target (see below).
- Dead letters hold events that were acknowledged. `cairn dlq discard` drops them only with `--yes` (without it,
  it lists what would go), logs each one without its payload, and can target one with `--seq`.
- **Send events in batches where you can.** `scripts/slo.sh` runs the compose deployment on 4 CPUs at
  5,000 events/s (targets: p99 under 50 ms, queryable within 5 s, nothing lost):

  | Events per request | Accepted/s | p99 | Queryable after | Lost |
  |---|---|---|---|---|
  | 100 | 5,001 | 14 ms | 0.9 s | 0 |
  | 10 | 5,000 | 12 ms | 1.6 s | 0 |
  | 1, through Caddy | 4,998 | 640–990 ms | 2.2 s | 0 |
  | 1, directly to Cairn | 4,999 | 19 ms | 3.2 s | 0 |

  One-event requests meet the latency target through Caddy at 2,000/s (p99 25 ms) but not at 3,000/s
  (89 ms): at that request rate the proxy needs more than its share of 4 CPUs.

  Over HTTPS (`TLS=1 scripts/slo.sh`) batches of 100 and 10 meet every target (p99 15 ms and 14 ms).
  One-event requests do not: 4,798/s with p99 2.4 s on HTTP/1.1, and 3,640/s with p99 16 s when the load
  generator multiplexes them over HTTP/2. Nothing was lost. On HTTP/1.1 they are within target at 1,000/s
  (p99 13 ms, one run of two; the other reached 218 ms) and just over it at 2,000/s (53 ms).

## Development

Requirements: Go 1.25, Docker.

```bash
make up-test     # lightweight test stack (Postgres + NATS on tmpfs)
make check       # fmt, vet, dependency allowlist, unit + integration tests (-race), coverage; CI runs it on every push and pull request
make build       # bin/cairn
scripts/smoke.sh # builds the image and exercises deploy/compose.yml
git tag v0.1.0 && git push --tags   # publishes ghcr.io/<owner>/cairn:v0.1.0 (and :latest) with the version compiled in
scripts/slo.sh   # load targets on 4 CPUs (about 4 minutes; TLS=1 for HTTPS)
```

## License
Apache 2.0
