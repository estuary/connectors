# materialize-bigquery

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-09

### Fixed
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

## 2026-12-02

### Added
- Load and commit queries that run for at least five seconds are logged as
  `query profile` lines with their job statistics, such as queue and
  execution time, slot time, bytes billed and performance insights, the keys
  and key bounds of the tables they read, and each table's size, partitioning
  and clustering on its first slow query.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-23

### Changed
- A Bucket Path with a `.` or `..` path segment is now rejected.

## 2026-11-21

### Fixed
- Changing a `BOOLEAN`, `INTEGER`, `FLOAT`, `BIGNUMERIC`, or `TIMESTAMP` column
  to `JSON` uses `TO_JSON` instead of `PARSE_JSON`, which only accepts strings.
  This should stop materializations from failing with `No matching signature
  for function PARSE_JSON` when a field's new type includes objects or arrays.
- Changing a `STRING` column to `JSON` keeps text that isn't valid JSON as a
  JSON string instead of setting it to NULL.

## 2026-11-11

### Changed
- Load and merge queries on tables with a `TIMESTAMP` key column bound it by
  the transaction's exact key range, rather than whole days, and split that
  range at wide gaps between the keys, so a few keys far from the rest no
  longer widen the scan to everything in between.
- Load and merge queries also split the range of a string key column at wide
  gaps between the transaction's keys. Ids that don't increase in byte order,
  such as Klaviyo's, which step from `z` to `A`, no longer widen the scan to
  most of the table when a transaction holds ids from both sides of a step.

### Fixed
- A materialization no longer fails to start when a selected field matches an
  existing column whose name differs only in capitalization.

## 2026-11-02

### Changed
- Changing the type of many columns at once is much faster: each step of the
  migration now alters all of a table's columns in one statement, instead of
  one statement per column that BigQuery's table update rate limit throttled.

## 2026-10-31

### Changed
- Log messages about the sync schedule now say when the next sync is and how
  to sync sooner, and explain in plain language when a sync does not wait for
  the schedule.

### Fixed
- With Exclude Flow Document enabled, documents now load correctly when a
  top-level field is a reserved word, contains special or non-ASCII characters,
  or has a custom projection name.

## 2026-10-22

### Added
- The connector status on the task page now shows what the materialization is
  doing, such as loading, staging or committing data, or waiting for its next
  scheduled sync.

### Changed
- The warning about rows a backfill did not delete now names every affected
  table instead of only the latest one.

## 2026-10-13

### Changed
- Load and merge queries on tables with a date-time key column now restrict
  the scan to the date range of each transaction's keys.

## 2026-10-12

### Added
- When a collection is backfilled, rows the backfill did not re-send are deleted
  from standard-updates tables once it completes, so documents removed from the
  source no longer linger in the destination. Delta-updates tables keep every
  row. A table that excludes the `flow_published_at` field is left unchanged,
  and a warning on the task page explains why.
  Disable it with the `no_truncate_after_backfill` feature flag. It is also
  disabled while `retain_existing_data_on_backfill` is enabled.

## 2026-10-09

### Fixed
- Validating or applying a materialization no longer fails when another task
  or shard drops a table in the dataset while the connector is listing it.

## 2026-09-22

### Fixed
- Publishing a materialization now fails with a clear error when the endpoint
  `dataset` exists in a location other than the configured `region`. Since
  2026-09-14, load results are written to the endpoint dataset even when every
  binding overrides its dataset, so such a configuration made every
  transaction fail with `Dataset ... was not found in location ...`.

## 2026-09-17

### Added
- New optional `partition_by` field on each table's resource configuration sets
  the table's
  [partitioning](https://cloud.google.com/bigquery/docs/partitioned-tables), for
  example `DATE(created_at)`, `TIMESTAMP_TRUNC(updated_at, MONTH)`,
  `_PARTITIONDATE` or `RANGE_BUCKET(id, GENERATE_ARRAY(0, 1000, 10))`. The
  expression is verified against BigQuery when the materialization is published,
  and is applied every time the connector creates the table, so partitioning now
  survives backfills that drop and re-create it. Because BigQuery only accepts
  partitioning at table creation, changing `partition_by` on an existing table
  requires backfilling the binding, which drops and re-creates the table.

## 2026-09-14

### Fixed
- A transaction whose load query returns more than 10 GB of documents no longer
  fails with `responseTooLarge`. Load results are now written to a
  per-transaction table in the endpoint dataset, named
  `flow_load_results_<materialization>_<range>_<uuid>`, which is deleted after
  read-back and expires after one day if a crash prevents the deletion.

### Changed
- Load results were previously held in an anonymous table in the billing
  project. They are now briefly stored in the endpoint dataset of the
  configured project, so that storage is attributed there.

## 2026-08-31

### Added
- Support for tasks scaled out to multiple shards.

## 2026-08-25

### Added
- `1m`, `2m30s`, and `20m` are now valid `Sync Frequency` values, filling the
  gaps between `30s`-`5m` and `15m`-`30m`.

## 2026-08-07

### Fixed
- A load query that reads a NULL `flow_document` now says so, and names the
  `Exclude Flow Document` option that addresses it. It previously reported
  `value[1] wrong type int64 expecting string`, giving the type of the binding
  index rather than of the document, which made it the same message regardless
  of cause.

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

## 2026-07-18

### Fixed
- Fixed a permanent `403 Access Denied: ... does not have permission to access policy
  tag ... on column flow_temp_table_N.cN` error when materializing to tables that use
  BigQuery column-level security (policy tags). The connector's internal staging table
  no longer inherits policy tags from destination columns; BigQuery enforced access
  control on that staging table regardless of the service account's Fine-Grained
  Reader grants, so no permissioning change could resolve the error.

## v1, 2022-07-27
- Beginning of changelog.
