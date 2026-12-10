# Requirements

Each requirement is verified by automated tests (`T:`, tests carry `// Verifies: <id>`), scenario evaluations (`E:`), or both.

| ID | Requirement | Verified by | Milestone |
|---|---|---|---|
| R-ING-01 | An event acknowledged with 202 is never lost | T: e2e kill-worker/restart | M1 |
| R-ING-02 | Retries with the same `event_id` never duplicate | T: dedup layers | M2 |
| R-ING-03 | Invalid events are rejected per item with an actionable code | T: contract tests; E: integrator | M2 |
| R-ING-04 | Client sends only `code`; server infers the rest | T: inference tests; E: integrator | M2 |
| R-ING-05 | Server-derived fields cannot be set by clients | T: spoofing tests | M2 |
| R-ING-06 | The database is never overloaded; overload returns 503/429 | T: backpressure test | M7 |
| R-CAT-01 | Events must be registered before acceptance; catalog grows without code changes | T: register→send | M3 |
| R-CAT-02 | Schema changes are versioned and classified compatible/breaking | T: compatibility tests | M3 |
| R-CAT-03 | Typed views exist for every active event | T: viewgen tests; E: analyst | M3 |
| R-TEN-01 | Single-org by default, multi-org without code changes; orgs isolated | T: RLS isolation tests | M3 |
| R-SEC-01 | Admin and developer identities are separated; admin routes internal | T: authz tests | M3 |
| R-SEC-02 | Trust level recorded per event; min trust enforced | T: HMAC/delegated tests | M7 |
| R-ARC-01 | Every event ends up in Parquet; archive is self-describing | T: export + manifest tests | M4 |
| R-ARC-02 | Postgres can be fully rebuilt from the archive | T: e2e restore; E: operator | M4 |
| R-ARC-04 | The archive can be read as a Delta table (Spark, delta-rs, DuckDB) and always lists exactly the complete parts, also during erasure and retention | T: Delta log tests, e2e export/import/purge/prune; independent reader (delta-rs) | M4 |
| R-ARC-03 | Retention ceiling configurable; default keeps forever | T: prune tests | M4 |
| R-QRY-01 | One query sees hot and cold data without duplicates | T: before/after export equality | M5 |
| R-MCP-01 | An agent discovers existing events before proposing new ones | E: MCP agent | M6 |
| R-MCP-02 | MCP can only create drafts | T: authz tests | M6 |
| R-PRV-01 | A subject's data can be exported and erased in all layers | T: e2e purge | M7 |
| R-IMP-01 | Historical import is idempotent and bypasses the hot path | T: re-import test | M7 |
| R-OPS-01 | Operational state is visible without external tools | T: status tests; E: operator | M8 |
| R-PRF-01 | Meets SLOs on the reference profile (laptop profile for local) | T: `cairn bench` | M8 |
| R-DX-01 | Reference deployment starts with one compose file | T: compose smoke test | M1 |
| R-DX-02 | A new developer instruments and sends a new event in < 5 min using only docs | E: new developer | M3 |
| R-SDK-01 | TS, Kotlin and Swift SDKs pass the shared conformance suite | T: conformance | M9 |
| R-SIM-01 | No external services required beyond NATS, Postgres, Caddy, object storage | T: dependency audit (`go list -m all` allowlist) | M0 |
