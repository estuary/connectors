# materialize-snowflake

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-15

### Added
- Tasks on the v2 materialization runtime can run on more than one shard
  with standard-updates bindings. The shard whose key range begins at zero
  applies every shard's staged files, and combines the shards' MERGE INTO
  statements into one per table.

### Fixed
- Tasks on the v2 materialization runtime that run on more than one shard now
  fail at startup only if a delta-updates binding writes through
  `snowpipe_streaming` or Snowpipe.

## 2026-12-14

### Fixed
- After a Snowpipe binding is backfilled, its old pipe is dropped once instead of on every transaction.
- Tasks no longer fail when the database or schema holding an old Snowpipe pipe is removed or becomes inaccessible.

## 2026-12-10

### Changed
- Tasks with hundreds of standard-updates bindings use less memory when many of those bindings receive data in the same transaction.

## 2026-12-09

### Fixed
- After a restart during a commit, the connector no longer loses rows or
  writes duplicate rows by re-running a store query that is still running.
- A task split across shards triggers the dbt Cloud job once per sync instead of once per shard.
- A task split across shards no longer waits for its sync schedule while catching up on a backlog.

## 2026-12-08

### Changed
- Load and merge queries split the bound of an integer key into up to 8
  ranges at the widest gaps between its values, so a few outlying keys no
  longer widen the scan over everything in between.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.
- When using soft deletes, inferred deletes are no longer applied to bindings
  that exclude the `_meta/op` field.
- The connector stores its state in a new layout, which it migrates to at the
  first transaction after the upgrade. Do not pin a task to an older image
  after it has run on this one, because the older image cannot read the new
  layout:
  - Bindings that use high-performance Snowpipe Streaming fail on the older
    image and must be backfilled.
  - The older image skips work that this one staged but had not yet applied.
    If that happens, moving the task back to a newer image fails at startup.

## 2026-12-02

### Added
- The first slow query of each table in a run also logs, on its query profile
  line, the table's rows, size, clustering key and micro-partition overlap on
  its key columns, and the warehouse's size, type, cluster counts and scaling
  policy.

### Fixed
- The partition counts logged with a slow merge query no longer count the
  table's partitions twice. A merge that scanned every partition of a table
  could be logged as scanning half of them.

## 2026-12-01

### Changed
- Logging in to Snowflake now gives up after a minute instead of 5, so an
  unreachable account is reported sooner.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-23

### Fixed
- A private key that is not an RSA key is now rejected with a clear
  configuration error instead of crashing the connector.

## 2026-11-17

### Changed
- Tasks with many bindings finish each transaction a little sooner, because
  the connector now deletes the staged files of all bindings at the same time
  instead of one binding after another.

### Fixed
- High-performance Snowpipe Streaming no longer rejects a null value in a
  column right after the column stops being required. The connector now makes
  Snowflake re-read the table's schema by adding a column named
  `FLOW_PIPE_REFRESH_<random>` and dropping it again at once.

## 2026-11-16

### Fixed
- High-performance Snowpipe Streaming transactions no longer wait 5–25 seconds
  for Snowflake to commit. The connector now checks for the commit after
  100 ms and backs off to every 2 seconds, instead of checking every 5 seconds.
- Large transactions no longer run out of memory while loading existing rows.

## 2026-11-13

### Fixed
- High-performance Snowpipe Streaming bindings that receive no new data for
  30 days no longer fail when their next document arrives.

## 2026-11-12

### Changed
- Staged files are uploaded once they reach 64 MB compressed instead of
  250 MB, so uploads overlap with writing and commits of large transactions
  start sooner.

## 2026-11-10

### Changed
- Load and merge queries restrict a string key to up to eight ranges split at
  the widest gaps between a transaction's keys, instead of one range from its
  smallest key to its largest. Transactions whose keys cluster with a few
  outliers, such as time-ordered IDs, can read less of the table.

## 2026-11-09

### Changed
- Waiting for a newly created Snowpipe pipe to become visible now gives up
  after 10 minutes instead of waiting indefinitely.

## 2026-11-06

### Changed
- A transaction's new rows are appended with COPY INTO, and only rows that
  already exist in the table go through MERGE INTO. Commits that mix updates
  with new rows are faster. The new rows are written in key order, so later
  queries can often skip more of the table.

## 2026-11-05

### Changed
- Updates that follow transactions of only new rows, such as the end of a
  backfill, may scan less of the destination table.

## 2026-11-03

### Added
- A completed backfill now deletes a table's rows published before the
  backfill began, instead of leaving them in place until the next store
  overwrites or removes them. Controlled by the `truncate_after_backfill`
  feature flag, enabled by default; a binding without a `flow_published_at`
  column, or in delta-updates mode, is unaffected.
- Load, commit and truncation queries that run for at least five seconds are logged with
  the metrics Snowflake records of them in its query history: time spent
  queued, blocked, compiling and executing, the bytes and partitions they
  scanned, and the bytes they spilled. Load and merge queries also log the key
  bounds they were restricted to. The metrics are read in the background,
  without holding up the transaction.

### Changed
- Tasks that run on more than one shard now fail at startup unless every
  binding writes through `snowpipe_streaming_v2`.

## 2026-11-02

### Fixed
- With Exclude Flow Document enabled, documents now load correctly when a
  top-level field has a custom projection name.

## 2026-10-31

### Changed
- Log messages about the sync schedule now say when the next sync is and how
  to sync sooner, and explain in plain language when a sync does not wait for
  the schedule.

## 2026-10-26

### Changed
- The `snowpipe_streaming_v2` write path now calls the Snowpipe Streaming REST
  API directly from the connector. The Python sidecar holding Snowflake's SDK,
  and its memory, are gone. Rows are written to local batch files as
  gzip-compressed NDJSON, and each file of up to 256 MiB of rows before
  compression is appended straight from disk. A batch that compresses to more
  than 4 MiB travels through the pipe's stage bucket instead, encrypted under
  the pipe's key.

## 2026-10-22

### Added
- The connector status on the task page now shows what the materialization is
  doing, such as loading, staging or committing data, or waiting for its next
  scheduled sync.

## 2026-10-15

### Fixed
- Delta-updates bindings using Snowpipe Streaming can now write to a schema
  whose name needs quoting, such as one containing a hyphen. Previously
  opening the streaming channel failed with "The supplied schema does not
  exist or is not authorized. (code 9)".

## 2026-10-13

### Changed
- Load and merge queries on tables with a date-time key column now restrict
  the scan to the date range of each transaction's keys.

## 2026-10-12

### Fixed
- A connection or login failure is now reported as that, instead of as a
  `TIMESTAMP_TYPE_MAPPING` query error. This also applies when the
  materialization is saved, so messages such as "incorrect username or
  password" are shown again.

## 2026-09-28

### Fixed
- Staged files are uploaded in 8 MiB parts, and the number of uploads in
  flight is capped across all tables based on the connector's memory limit.
  Previously each upload held about 192 MiB and every table could run five at
  once, so transactions touching several tables could exceed the memory limit
  and restart the task repeatedly.
- Each table's staged file is finished and sent to Snowflake as soon as the
  transaction's rows move on to the next table, instead of every table's file
  staying open until commit. Wide transactions no longer hold a compressor per
  table, and uploads overlap with writing the remaining tables.

## 2026-09-24

### Fixed
- Reduced memory used while uploading staged files, which since the
  2026-09-22 driver update could exceed the connector's memory limit and
  restart the task repeatedly when several large files for one table were
  uploaded at once.

## 2026-09-21

### Fixed
- When syncing automatic clustering, the connector now checks the clustering
  state of exactly the target table. Previously, a table in the same schema
  whose name differed only where the target's name has an underscore could be
  read instead, causing a clustering key to be dropped or kept incorrectly.

## 2026-09-12

### Fixed
- Support loading the `flow_document` from non-variant columns.  This can be
  used along with a custom DDL and castToString to store the flow_document as a
  string, which may be required if the document contains certain values.

## 2026-09-11

### Fixed
- Fix channel closed panic when debug logging is enabled.

## 2026-09-10

### Added
- New `snowpipe_streaming_v2` feature flag (off by default). Delta-updates
  bindings stream their rows to Snowflake through the high-performance Snowpipe
  Streaming architecture as they are materialized, so nothing is staged and each
  row is transmitted once. Requires key-pair (JWT) authentication and the
  `enable-runtime-v2` shard flag. A task missing either, or which also sets
  `snowpipe_streaming`, is rejected before anything in Snowflake is created or
  altered. The runtime flag can only be checked once the task runs, so a
  publication of a task without it logs a warning naming the flag.

### Changed
With `snowpipe_streaming_v2` set, delta-updates bindings behave as follows.
- Each binding writes through four channels per shard, one per equal key range
  of the shard's key-hash range, for a ceiling of 80 MB/s per shard. A shard
  split or join hands each surviving shard whole channels, which resume from
  their committed offset tokens, so a topology change loses nothing.
- Rows become visible in the destination slightly before the Flow transaction
  which produced them commits. Every committed transaction is still
  materialized exactly once, including across restarts.
- Backfilling a binding truncates its table like any other backfill, so grants
  on that table survive it, and the `retain_existing_data_on_backfill` feature
  flag applies to it the same way it applies to every other binding. The
  channels of the replaced binding are dropped when the backfill first opens.
- A binding moving onto this path first finishes the work its previous write
  path staged. Where that is impossible, the binding is rejected, naming the
  table and the count outstanding.
- Two tasks may not stream into one table; the second is rejected, naming the
  first. A task that was deleted or renamed leaves its channels on the table,
  and is named the same way, until the binding is backfilled with the
  `always_drop_tables_on_backfill` feature flag set, which drops the table and
  every channel on it.
- The one way off this path without a backfill is setting `snowpipe_streaming`
  while removing `snowpipe_streaming_v2`, on a task that keeps the V2 runtime.
  Documents Snowflake had committed beyond the checkpoint are then materialized
  again. Any other departure is rejected, naming the binding.
- A row Snowflake's ingestion rejects fails the transaction, reporting
  Snowflake's own description of what it rejected. Rejected rows cannot be
  re-sent, so the failure holds until the binding is backfilled.
- If the connector cannot establish which rows Snowflake already holds, such as
  after the same shard is split twice before its channels converged, it fails
  rather than duplicate or drop rows. Backfilling the binding recovers.

## 2026-08-25

### Added
- `1m`, `2m30s`, and `20m` are now valid `Sync Frequency` values, filling the
  gaps between `30s`-`5m` and `15m`-`30m`.

## 2026-08-24

### Fixed
- A `number` column no longer fails the transaction when it receives a whole
  number larger than the `int64` maximum. These values arrive as `uint64` or
  `big.Int`, and the connector now converts them to a float.

## 2026-07-23

### Changed
- Schema changes now first commit any transaction that was staged but not yet
  fully applied to the tables they affect, instead of leaving it to be applied
  afterwards. This prevents failures where staged data built against the
  previous table schema could no longer be applied after a column was added,
  made nullable, or had its type migrated.

### Fixed
- With the `retain_existing_data_on_backfill` feature flag enabled, backfilling
  a binding no longer risks losing the rows of a transaction that was committed
  but not yet fully applied to the destination: the pending transaction is now
  applied before the backfill takes effect.

## v1, 2022-07-27
- Beginning of changelog.
