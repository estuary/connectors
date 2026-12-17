# Changelog

## 2026-12-03

### Fixed

- The endpoint config schema no longer declares an invalid `format` on the `path` field, which caused publications to fail.

## 2026-11-19

### Fixed

- A file that was partly read when the task restarted is now read to the end instead of losing its remaining records.
