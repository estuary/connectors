# materialize-sqlite

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-03

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

### Changed
- Inferred deletes now set `_meta/op` to `d` on the rows published before a
  completed backfill instead of deleting them.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-10-22

### Added
- The connector status on the task page now shows what the materialization is
  doing, such as loading, staging or committing data, or waiting for its next
  scheduled sync.

### Changed
- The warning about rows a backfill did not delete now names every affected
  table instead of only the latest one.

## 2026-10-01

### Added
- When a collection is backfilled, rows the backfill did not re-send are deleted
  once it completes, so documents removed from the source no longer linger in
  the destination. A table that excludes the `flow_published_at` field is left
  unchanged, and a warning on the task page explains why.
  Disable it with the `no_truncate_after_backfill` feature flag. It is also
  disabled while `retain_existing_data_on_backfill` is enabled.

### Fixed
- Updating an existing row no longer fails with a syntax error when the table has no columns besides its keys and `flow_document`.
- Restarting the connector against an existing database file no longer fails with `table flow_temp_table_<n> already exists`.

## v1, 2023-03-10

- Beginning of changelog.
