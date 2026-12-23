# materialize-motherduck

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-08

### Changed
- Load and merge queries bound a `TIMESTAMP WITH TIME ZONE` key by the
  transaction's exact key values rather than whole days, and split the bound
  of a timestamp, date, text or integer key into up to 8 ranges at the widest
  gaps between its values, so a few outlying keys no longer widen the scan
  over everything in between.

### Fixed
- Load and merge queries bound a `UUID` key by its lowercase text, and no
  longer bound a `TIME` key. A bound taken from the text of the keys could
  exclude rows whose keys were in the transaction, which left their documents
  unmerged and stored twice: UUIDs that differ in letter case, and times that
  differ in precision or offset.

## 2026-12-04

### Changed
- Query profiles log a query's wait for resources as `queuedMs`, like other
  materializations, and no longer ask for the query ID of a failed statement.

## 2026-12-03

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.

## 2026-12-02

### Added
- Load and commit queries that run for at least five seconds are logged as
  `query profile` lines with their MotherDuck query ID, their query history
  metrics where the token may view them, the keys and key bounds of the
  tables they read, and each table's estimated rows and DuckLake files on its
  first slow query.

### Fixed
- Tasks no longer fail on a `format: time` value that ends in a lowercase `z`.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-23

### Changed
- A Bucket Path with a `.` or `..` path segment is now rejected.

## 2026-11-04

### Fixed
- A connection lost while committing a transaction can no longer insert the
  same rows twice.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-11-02

### Fixed
- With Exclude Flow Document enabled, documents now load correctly when a
  top-level field contains a single quote or has a custom projection name.

## 2026-10-31

### Changed
- Log messages about the sync schedule now say when the next sync is and how
  to sync sooner, and explain in plain language when a sync does not wait for
  the schedule.

### Fixed
- On DuckLake databases, a column whose field becomes optional now has its
  `NOT NULL` constraint dropped, so commits no longer fail when that field is
  missing.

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

## 2026-10-08

### Changed
- The integration test suite now runs against a MotherDuck organization owned
  service account instead of a personal account. Its `ci_testing` and
  `ci_testing_ducklake` databases are shared read-only with every member of
  the organization.

## 2026-10-05

### Added
- When a collection is backfilled, rows the backfill did not re-send are deleted
  from standard-updates tables once it completes, so documents removed from the
  source no longer linger in the destination. Delta-updates tables keep every
  row. A table that excludes the `flow_published_at` field is left unchanged,
  and a warning on the task page explains why.
  Disable it with the `no_truncate_after_backfill` feature flag. It is also
  disabled while `retain_existing_data_on_backfill` is enabled.

## 2026-10-02

### Fixed
- A DuckLake destination could fail a publication or restart a task with
  `Failed to commit DuckLake transaction` when another writer committed to the
  same database at the same moment. Creating, altering, dropping, and
  truncating tables, creating schemas, and starting a task now retry this
  conflict, waiting a little longer before each attempt.
- Retries of a failed data commit now wait before trying again, making them
  less likely to collide with the same concurrent writer.

## 2026-08-25

### Added
- `1m`, `2m30s`, and `20m` are now valid `Sync Frequency` values, filling the
  gaps between `30s`-`5m` and `15m`-`30m`.

## 2026-08-10

### Fixed
- Changing the type of a materialized column in a DuckLake destination failed
  with `Cannot change type of column ... only widening type promotions are
  allowed`, and because the change is applied while the task recovers, the
  materialization then failed on every restart. DuckLake never rewrites existing
  data files, so its in-place `ALTER COLUMN ... TYPE` accepts only lossless
  widening promotions. Column type changes in a DuckLake destination are now
  made by adding a column of the new type, converting the existing values into
  it, and renaming it over the original. Classic MotherDuck databases continue
  to use the in-place change.

## v1, 2023-10-31
- Beginning of changelog.
