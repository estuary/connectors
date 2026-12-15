# materialize-google-sheets

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-25

### Added
- Rows published before a backfill began now have their `_meta/op` column set
  to `d` once the backfill completes.

## 2026-11-05

### Fixed
- A Google Sheets server error while writing rows can no longer insert the rows twice.
- Rate-limited requests now give up after 10 minutes instead of retrying forever.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## v2, 2022-09-16

- Add OAuth 2.0 authentication option.

## v1, 2022-07-27

- Beginning of changelog.
