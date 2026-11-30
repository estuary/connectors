# Changelog

## 2026-11-30

### Added
- Initial release of the Lob capture connector.

### Fixed
- Prevent slow or resumed backfills from overwriting newer mail statuses.
- Checkpoint poll times and keep mail creation windows continuous across long intervals and pauses.
- Omit account-unavailable resources reported with HTTP 422 and an `_not_allowed` error code.
- Read uploads with a plain GET and parse the bare array response.

### Changed
- Default mail polling to every 30 minutes; full refresh resources remain hourly.
