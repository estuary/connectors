# Changelog

## 2026-12-23

### Changed
- Fields with integers and `format: number` strings are now materialized by default.
- Fields with integers and `format: number` strings are now written as `DOUBLE` columns instead of JSON columns.

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-23

### Changed
- A Prefix with a `.` or `..` path segment is now rejected.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.
