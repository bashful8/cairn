# ADR 0005 — The archive is also a Delta table

**Status:** proposed (2026-12-10) — extends ADR 0001 ("Parquet as complete archive").

**Context:** Analysts need full control of the data with their own tools, Spark above all. `cairn query` is
read-only, row-limited and single-statement; it cannot be that. Reading the Parquet directory directly is
unsafe: Spark cannot tell a complete part from a leftover of a crash, sees old and new versions of a part
during an erasure, and cannot skip files.

**Decision:** With `CAIRN_ARCHIVE_DELTA=true`, each organization's archive (`archive/org=<org>/`) is a Delta
table. Cairn writes `_delta_log/` next to the existing Parquet parts and lists the parts in place; no data is
copied or converted.

- **Manifests stay the truth.** The log is reconciled to them: a sync commits the difference between the parts
  the manifests list and the parts the log lists. It is idempotent, so a crash, a failed sync or an archive that
  predates the flag converges with the next sync (`CatchUpDelta` runs in maintenance; `cairn delta-sync`
  by hand).
- **One writer.** Syncs run under the maintenance lock, so commits need no atomic put-if-absent from the store.
  Nobody else may write to the archive prefix; analysts keep their derived tables elsewhere.
- **Erasure and retention.** A purge writes the rewritten parts, then commits `remove` (old) plus `add` (new)
  in one entry, and only then deletes the old files. Readers never see a half-erased state. If the sync fails,
  the data is deleted anyway and the sync is retried: erasure outranks the table.
- **Unpartitioned, with statistics.** Parts carry no partition columns. Each `add` has the row count and the
  min/max of `event_code`, `occurred_at` and `received_at` (rounded outward to the log's millisecond precision),
  which is what lets engines skip files.
- **Timestamps are `timestamp_ntz`** because DuckDB writes them without a zone (UTC wall clock). The table
  therefore needs reader version 3 with the `timestampNtz` feature (expected: Delta 2.4+ / Spark 3.4+).
  **Verified** with delta-rs (schema, row counts, statistics, erasure) in `TestDeltaTableReadsWithDeltaRs`
  (set `CAIRN_TEST_DELTALAKE_PYTHON`). **Not yet run** against Spark or DuckDB's `delta` extension.

**Consequences:**

- The table is the union of all parts. A late arrival or an import may repeat an `event_id` that is already
  archived in rare crash cases; `cairn query` removes such duplicates, and a Spark user must too
  (`row_number() over (partition by app_id, event_id order by received_at) = 1`).
- Time travel to a version that listed an erased part fails (the file is gone), by design: the log keeps only
  paths, row counts and min/max of three columns, never event data.
- Raw access bypasses `maskPII` and the per-organization checks of `cairn query`. Whoever can read the prefix
  reads everything in it, PII included; give each organization its own credentials scope, and treat this
  access as admin access. Not solved here.
- **Checkpoints** (added after the first version): every 10 commits Cairn writes
  `_delta_log/<v>.checkpoint.parquet` and moves `_delta_log/_last_checkpoint`, so a reader replays at most the
  commits since then. The file is a single-part, classic checkpoint (protocol, metadata, adds; no tombstones)
  written with DuckDB from the log's own actions. Commits are never deleted, so Cairn itself ignores the
  checkpoint and keeps the log state in memory, reading only the commits it has not seen. A checkpoint that
  fails to write costs readers speed only and is retried by the next sync; `cairn status` shows the latest
  version per organization. **Verified** with delta-rs reading a table whose first commits were removed
  (`TestDeltaCheckpointReadsWithDeltaRs`); not yet with Spark. A log directory that has been compacted by
  someone else is refused, not repaired.
- `parts` written before this change have no stored size or statistics: the first sync measures their size
  (one download each on S3) and lists them with a row count only.
- Off by default. Parts always carry `bytes` and `stats` in their manifests, so turning the flag on later needs
  no rewrite.
