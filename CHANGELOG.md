# Changelog

All notable changes follow [Conventional Commits](https://www.conventionalcommits.org) and [SemVer](https://semver.org).

## Unreleased

### Added
- `CAIRN_ARCHIVE_DELTA=true` keeps a Delta log next to the archive's Parquet parts, so Spark and other engines read each organization's archive as a table (ADR 0005); `cairn delta-sync` backfills or repairs it.
- M0 platform skeleton: `cairn serve|migrate|version`, environment configuration, migration runner, `/healthz` and `/readyz`, integration test helpers.
- Ingestion (`POST /v1/events`), JetStream worker, dead-letter stream, rate limits and trust levels.
- Catalog with versioned schemas, typed views, organizations, keys, tokens and the admin API.
- Parquet archive, restore, pruning, queries, historical import, subject export/purge, MCP server, status, bench.
- Reference compose deployment; TypeScript, Kotlin and Swift SDKs with a shared conformance suite.
- `s3://` archives, indexes for `indexed` attributes, hourly self-telemetry.
- `cairn push|pull` of `events.yaml`.
- The ingest response lists unknown event fields under `warnings`.
- Sample apps for the three SDKs, run end to end by `examples/run.sh`.
- `status` counts rejected events by app and reason.
- `cairn dlq list|replay` for dead-lettered events.
- Status shows backlog age and the oldest unexported event; alerts for a stuck worker or stale archive.

- `cairn status` reports each Delta table's version, listed parts against manifests, and latest checkpoint, and warns when a table is behind or unexported events near the query limit.
- `cairn dlq discard [--seq=n] --yes` drops dead letters deliberately; without `--yes` it only lists them.
- The Delta log gets a Parquet checkpoint every 10 commits, so readers do not replay the whole log.
- GitHub Actions: `make check` on every push and pull request; a `v*` tag publishes the image to ghcr.io.

### Fixed (from scenario evaluations)
- A schema change whose typed view cannot follow is refused whole; views built on typed views survive new fields.
- Clearer rejection and MCP messages; nullable fields keep their type in views.
- Restore brings back the catalog audit history.
- Subject export and purge cover the dead-letter stream.

- Events whose codes map to the same view name are refused; every view exposes `payload`.

- `status` answers while the events table is locked; `last_export` is no longer advanced by imports or purges.
- Dead-lettering is logged; typed views keep their column order after a restore.

- Queries accept one SELECT only: other statements could overwrite archive files.
- `import` refuses U+0000, which would have broken a later restore, and truncates IP addresses.

### Changed
- Attribute indexes no longer block writes: they are built per partition in the background (`indexes_building` in status).
- A query over too many unexported events is refused before they are read, and the error says what to do.
- The Delta sync keeps the log state in memory and reads only new commits.
- The accepted events of a request are published as one JetStream message, shared by concurrent requests.
- Caddy keeps more upstream connections; `cairn bench` sends at the requested rate and counts waiting time.
- The dependency check covers every module of `go list -m all`; transitive ones are listed in `deps.transitive`.
