# Changelog

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now `double`.

### Fixed
- An existing `string` or `variant` column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-15

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.
- When using soft deletes, inferred deletes are no longer applied to bindings
  that exclude the `_meta/op` field.

## 2026-12-14

### Added
- Bindings accept a `partition_by` that sets the partition spec of the table,
  such as `days(created_at), bucket(16, id)`. A new table is created with it,
  and a change to it makes a new partition spec the table's default.

### Changed
- A column type migration moves the table's partition spec onto the migrated
  column, and keeps the replaced column as `<name>_flow_retired_<id>` when a
  partition spec uses it.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-12-04

### Changed
- With EMR Serverless, only jobs that run for at least two minutes are logged
  as `query profile` lines.
- A slow merge job's committed snapshots are read from the catalog and logged
  under `commits`, so merge jobs no longer read them back on every run.
- Query profiles log a job run's wait before starting as `queuedMs`, snapshot
  summary counts under camelCase keys, and the EMR application under
  `warehouse` on each table's first slow job.

## 2026-12-02

### Added
- Load and merge jobs that run for at least five seconds are logged as
  `query profile` lines with what the job measured, such as each table's
  merge time, retries and committed snapshot summary, the EMR Serverless job
  run's wait, run time and billed resources, and each table's partitioning,
  sort order and current snapshot on its first slow job.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-25

### Changed
- Starting a task no longer loads every bound table from the catalog.

## 2026-11-23

### Changed
- A Bucket Path with a `.` or `..` path segment is now rejected.

## 2026-11-09

### Fixed
- Merges failed or silently skipped rows when the first line break in a
  transaction's staged data was a `\r\n` inside a string value. Affected
  merges also rewrote `\r\n` in string values to `\n`.
### Added
- A completed backfill now deletes a table's rows published before the
  backfill began, instead of leaving them in place until the next store
  overwrites or removes them. The deletion runs as part of the same Spark
  job that merges the transaction's own stores. Controlled by the
  `truncate_after_backfill` feature flag, enabled by default; a binding
  without a `flow_published_at` column is unaffected.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-10-31

### Changed
- Log messages about the sync schedule now say when the next sync is and how
  to sync sooner, and explain in plain language when a sync does not wait for
  the schedule.

### Fixed
- Bindings keyed on a date-time field could miss existing rows when keys in
  the same transaction had different fractional-second precisions or time
  zone offsets, inserting duplicates instead of updating them.

## 2026-09-30

### Fixed
- Retry ValidationException errors in an EMR job that can occur due to
  concurrent writers doing maintenance on the table.

## 2026-09-23

### Fixed
- Empty string values were written to string columns as the two-character
  string `""`. They are now written as empty strings. Null values are
  unaffected.

## 2026-09-13

### Added
- Objects, arrays, multi-type fields, and the root document can be stored as
  Iceberg format v3 `variant` columns instead of JSON strings, so they can be
  queried natively without `parse_json`. This is controlled by the
  `variant_columns` feature flag. Tables with a variant column are created as
  format v3, and an existing v2 table is upgraded to v3 when its first variant
  column is added. Collection keys stay string columns, `castToString` still
  forces a JSON string column, and string-encoded numbers keep their numeric
  columns. Values inside a variant keep their JSON types: strings stay
  strings, including those with a `format` annotation.
- Variant columns need the EMR Serverless application to run Spark 4 (release
  `emr-spark-8.0.0` or later); this is checked when the materialization is
  published. Set the `no_variant_columns` feature flag to keep JSON strings on
  an older application or a catalog without format v3 support.

### Changed
- Turning `variant_columns` on or off for an existing materialization converts
  the affected columns in place, in either direction, and keeps the existing
  rows; unlike materialize-s3-iceberg, no backfill is needed. When a column
  that held plain strings is converted to variant, a value that is itself valid
  JSON (such as `42` or `true`) becomes that JSON type. Existing
  materializations keep their JSON string columns until the flag is set.

## 2026-09-09

### Added
- Add support for overriding Spark executor defaults for jobs started by
  EMR.

## 2026-09-03

### Changed
- Use a client idempotency token to avoid duplicate merge jobs caused by
  connector restarts when possible.

## 2026-08-28

### Changed
- The commit schedule is now offset per materialization rather than per EMR
  application. Previously every materialization sharing an EMR Serverless
  application committed at the same instant, so its `maximumCapacity` had to
  cover the resulting spike rather than the average. Tasks are now spread across
  the sync interval. Commit cadence is unchanged; each task shifts to its own
  offset once, on upgrade.

### Added
- Add 4 hour limit to EMR job run time after which the job will be cancelled.

## 2026-08-25

### Added
- `1m`, `2m30s`, and `20m` are now valid `Sync Frequency` values, filling the
  gaps between `30s`-`5m` and `15m`-`30m`.

## 2026-07-29

### Added
- New advanced option `table_identifier_case` controls the casing of namespace
  and table names created by the materialization. It accepts `lowercase` (the
  default, which folds names to lower case), `uppercase` (folds names to upper
  case, needed for case-sensitive catalogs such as Snowflake's where unquoted
  identifiers resolve upper-case), and `preserve` (keeps names as written in the
  spec). This replaces the never-released `all_caps_table_names` and
  `all_caps_identifiers` options.
- New advanced option `field_name_case` controls the casing of column names
  created by the materialization, using the same values as
  `table_identifier_case`: `preserve` (the default, which names columns exactly
  as the collection names its fields), `lowercase`, and `uppercase`. Columns that
  already exist are matched case-insensitively and are never renamed, so this
  option only affects columns as they are created.

### Deprecated
- The advanced option `lowercase_column_names` is deprecated in favor of
  `field_name_case: lowercase`, which it remains equivalent to. Setting it
  alongside a `field_name_case` of `uppercase` or `preserve` is an error. It is
  no longer offered in the connector's configuration schema, but materializations
  that already set it continue to work.

### Fixed
- The namespace pre-created at apply time now always matches the namespace that
  tables are created in. Previously, a configured namespace containing upper
  case letters or special characters would additionally create an unused
  namespace with the verbatim configured name.
