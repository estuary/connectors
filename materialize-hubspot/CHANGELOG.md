# Changelog

## Unreleased

### Added
- Update Only binding option.  Existing records are updated and documents that
  do not match a record are skipped, no records are created.  With it a binding
  can match records by their Record ID (`hs_object_id`).

## 2026-12-07

### Added
- Support for materialization specs that list each source collection once and refer to it from each binding.

## 2026-11-04

### Fixed
- A HubSpot server error while creating records can no longer create the same
  records twice.

## 2026-11-03

### Changed
- Tasks split into multiple shards now fail to start with an error.

## 2026-11-29
### Added
- Added support for Custom Objects.

## 2026-07-21
### Added
- Initial release.
