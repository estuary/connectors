# Changelog

## 2026-12-23

### Changed
- New columns for fields with integers and `format: number` strings are now numeric.

### Fixed
- An existing string or JSON column no longer needs a backfill when its field's schema widens to numbers and numeric strings.

## 2026-12-03

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

### Changed
- When using soft deletes, inferred deletes now set `_meta/op` to `d` on the
  rows published before a completed backfill instead of deleting them.

## 2026-12-02

### Added
- Load and commit queries that run for at least five seconds are logged as
  `query profile` lines with their query insights metrics, such as time to
  start and run, CPU time, data scanned and SQL pool pressure, the keys and
  key bounds of the tables they read, and each table's statistics and the
  warehouse's settings on its first slow query.

### Changed
- Load and commit queries are labelled with `OPTION (LABEL = '<uuid>')`.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-11
### Fixed
- Retry installing the fence and committing a transaction when Fabric
  Warehouse rolls it back on a deadlock or snapshot-isolation conflict,
  which can happen when multiple tasks write to the same schema.

## 2026-11-06
### Fixed
- Only populate the info schema from the tables that are referenced by this
  materialization's bindings.  This can crashes if there are multiple tasks
  materializing to the same schema.

## 2026-11-05
### Added
- A completed backfill now deletes a table's rows published before the
  backfill began, instead of leaving them in place until the next store
  overwrites or removes them. Controlled by the `truncate_after_backfill`
  feature flag, enabled by default; a binding without a `flow_published_at`
  column, or in delta-updates mode, is unaffected.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.
