# Changelog

## 2026-12-23

### Changed
- Fields with integers and `format: number` strings are now stored as numbers instead of JSON text, or as plain text if the strings can be longer than 17 characters.

## 2026-12-08

### Changed
- When hard deletes are disabled, inferred deletes now set `_meta/op` to `d` on the rows published before a completed backfill instead of deleting them.
- When hard deletes are disabled, inferred deletes are no longer applied to bindings that exclude the `_meta/op` field.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-30

### Changed
- The `truncate_after_backfill` feature flag is now named `inferred_deletes`.

## 2026-11-25

### Changed
- Starting a task no longer looks up every bound table.

## 2026-11-23

### Added
- Rows published before a backfill began are now deleted from the table once
  the backfill completes.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.
