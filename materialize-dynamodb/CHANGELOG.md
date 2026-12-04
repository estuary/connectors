# materialize-dynamodb

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-25

### Changed
- Starting a task no longer describes every bound table.

## 2026-11-16

### Added
- A completed backfill now deletes a table's rows published before the
  backfill began, instead of leaving them in place until the next store
  overwrites or removes them.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## v1, 2023-08-25

- Beginning of changelog.
