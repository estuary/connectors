# Changelog

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-09

### Fixed
- With `no_flow_document`, object, array and multi-type fields of loaded
  documents are JSON values rather than escaped JSON strings.
- A task split across shards triggers the dbt Cloud job once per sync instead of once per shard.
- A task split across shards no longer waits for its sync schedule while catching up on a backlog.

## 2026-12-08

### Changed
- Load and merge queries split the bound of an integer key into up to 8
  ranges at the widest gaps between its values, so a few outlying keys no
  longer widen the scan over everything in between.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and
  refer to it from each binding.

### Fixed
- A task no longer fails to start with `parsing state entry` when its state
  holds an entry left by a binding that was since removed, moved to another
  table or backfilled.

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.
- When using soft deletes, inferred deletes are no longer applied to bindings
  that exclude the `_meta/op` field.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-07
### Added
- The first slow query of each table in a run also logs, on its query
  profile line, the table's file count and size, its deletion vectors and the
  rows they delete, its statistics, clustering, Delta and Databricks table
  properties, whether predictive optimization is enabled, and a summary of
  the past 30 days of MERGEs, OPTIMIZEs and REORGs of the table, counted
  separately for the task, predictive optimization, other jobs and users,
  with the deletion vectors they added or removed. It also logs the SQL
  warehouse's version, type, size, channel, Photon and serverless settings,
  and cluster counts.

## 2026-11-06
### Changed
- A binding's MERGE reads its staged files directly, instead of first copying
  them into a staging table, unless the binding stores at least 1 GB of
  uncompressed data and another binding is stored after it in the same
  transaction. A copy is quicker only while later bindings are still
  uploading. Commits of a single binding, or of small batches, now run two
  fewer queries per binding.

## 2026-11-02
### Fixed
- A load of many bindings no longer runs out of memory, restarting the task,
  while it reads the documents its queries return. Each load query now
  downloads two files of its results at a time, instead of ten, so the
  queries that run at once hold no more results in memory than a single
  query did before loads ran concurrently.
- With Exclude Flow Document enabled, documents now load correctly when a
  top-level field contains special or non-ASCII characters, or has a custom
  projection name.
### Added
- A completed backfill now deletes a table's rows published before the
  backfill began, instead of leaving them in place until the next store
  overwrites or removes them. Controlled by the `truncate_after_backfill`
  feature flag, enabled by default; a binding without a `flow_published_at`
  column, or in delta-updates mode, is unaffected.

### Changed
- Changing the type of several columns of a table is faster: the temporary
  columns are added, and the original columns dropped, in one statement each
  instead of one statement per column.

## 2026-10-31
### Changed
- Log messages about the sync schedule now say when the next sync is and how
  to sync sooner, and explain in plain language when a sync does not wait for
  the schedule.

## 2026-10-29
### Fixed
- Load, staging and commit queries now carry the `materialization_name` query
  tag, so Databricks query history attributes them to the Estuary task.
  Previously only the queries that create and alter tables carried it.

## 2026-10-28
### Fixed
- A load no longer fails, restarting the task, when Databricks rate-limits
  the download of its results (`cloud fetch batch loader failed to download
  results: HTTP error 429`). Downloads that fail with a transient error are
  now retried with backoff, honoring the `Retry-After` header.

### Changed
- With `two_phase_loads`, a load restricts its read of documents to the files
  holding its matching rows for up to 10,000 matched files, instead of 5,000.
  Loads matching more files read every file within their key bounds.

## 2026-10-27
### Added
- Load, staging and commit queries that run for at least five seconds are
  logged with the metrics Databricks records of them in its query history:
  time spent queued, compiling, executing and returning results, and the
  files and bytes they read and pruned. Load and merge queries also log the
  key bounds they were restricted to. The metrics are fetched in the
  background, without holding up the transaction.
- A `two_phase_loads` feature flag, off by default. With it, each table's
  load first finds the files holding rows that match its keys, reading only
  the key columns, then reads documents from those files alone. Both queries
  read the same version of the table. Loads whose matching rows are
  concentrated in a few of the files they would otherwise read get faster,
  and a load that matches no rows skips reading documents altogether.

## 2026-10-26
### Changed
- A transaction's tables are loaded with one query each, up to five at a time,
  instead of in a single query.
- Load and merge queries on tables with a `TIMESTAMP` key column split the
  key range at wide gaps between the transaction's keys, so a few keys far
  from the rest no longer widen the scan to everything in between.

## 2026-10-22

### Added
- The connector status on the task page now shows what the materialization is
  doing, such as loading, staging or committing data, or waiting for its next
  scheduled sync.

## 2026-10-13
### Changed
- Load and merge queries on tables with a date-time key column now restrict
  the scan to each transaction's key range, exact for `TIMESTAMP` keys and
  by date for `STRING` keys.

## 2026-10-12
### Fixed
- A materialization that restarts partway through a commit no longer fails on
  every restart after it when a table's staging data was already cleaned up.

## 2026-10-07
### Changed
- A transaction's tables are committed concurrently, up to five at a time,
  instead of one after another.

## 2026-10-01
### Changed
- Updates to existing rows are copied into a Delta staging table once a
  table's rows are staged, and the commit's MERGE reads that table instead of
  the staged JSON files. In transactions with several tables, this loading
  overlaps with staging the remaining tables.

## 2026-09-29
### Fixed
- Each table's staged files are finished and uploaded as soon as the
  transaction's rows move on to the next table, instead of every table's file
  staying open until commit. Wide transactions no longer hold a compressor per
  table, and uploads overlap with writing the remaining tables.

## 2026-09-28
### Fixed
- Materializations using `OAuth2 M2M` credentials no longer fail every
  transaction with `pat auth: token is required`. Since 2026-09-23 the staging
  directory was created with a client that always used PAT authentication,
  regardless of the configured `auth_type`.

## 2026-09-23
### Changed
- Each transaction's staged files are uploaded into a directory of their own,
  and the load and MERGE queries read that directory as one relation with the
  files' schema given explicitly, instead of one schema-inferred scan per
  file. COPY INTO no longer infers column types either. Files staged by an
  earlier version and still pending in the checkpoint commit as before.

## 2026-09-17
### Fixed
- Fixed escaping of identifiers containing backslash character.

## 2026-09-02

### Changed
- The connector checkpoint now groups each table's pending work under its
  binding first and the staging shard's key range second, so a task can find
  everything staged for a table across all of its shards in one place.
  Checkpoints written by earlier versions are still recovered and cleared.
  Note for downgrades: versions predating this change refuse to parse the new
  layout — drain the task (let it idle at an acknowledged commit) before
  pinning an older image.

## 2026-08-26

### Fixed
- A commit query failing with `COPY_INTO_DUPLICATED_FILES_COPY_NOT_ALLOWED`
  is now retried with backoff instead of restarting the connector. The
  conflicting query is one of a previous connector process that was killed
  while it was still running, and the retry succeeds once it has finished.

## 2026-08-25

### Added
- `1m`, `2m30s`, and `20m` are now valid `Sync Frequency` values, filling the
  gaps between `30s`-`5m` and `15m`-`30m`.

## 2026-08-20

### Changed
- The `scale_out` feature flag is removed: multi-shard operation is always
  enabled, since scaled-out tasks only ever run under the v2 runtime. A
  `scale_out` flag still present in a task's configuration is ignored.
- A task scaled out to multiple shards now commits each table with a single
  `MERGE` (or `COPY INTO`) query covering every shard's staged files, instead
  of running one query per shard back to back. Single-shard tasks are
  unaffected. The connector checkpoint now uses the range-scoped format for
  all tasks — a single-shard task's entries nest under its full key range —
  and records the staged files and key bounds instead of pre-rendered
  queries. Note for downgrades: versions predating this change refuse to
  parse the new format — drain the task (let it idle at an acknowledged
  commit) before pinning an older image.

## 2026-08-18

### Changed
- Files staged to the Unity Catalog volume are now gzip-compressed, which
  reduces the amount of data uploaded to Databricks at the cost of additional
  CPU usage.


## 2026-08-04

### Changed
- A task scaled out to multiple shards now fails to start unless the
  `scale_out` feature flag is enabled, instead of running in a mode that
  could crash-loop on concurrent `COPY INTO` operations or silently lose
  documents when shards are scaled back down. Tasks running a single shard
  are unaffected. If you see this error, enable the `scale_out` feature
  flag (requires runtime v2) or scale the task back to a single shard.
