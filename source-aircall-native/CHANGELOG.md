# Changelog

## 2026-12-24

### Changed
- After a rate limit error, the connector stops sending requests for 60 seconds, or for as long as Aircall's response says to wait.

## 2026-10-15

### Fixed
- The `calls` backfill no longer starts over from the beginning each time the capture restarts.
- Captures no longer stall when they hit Aircall's API rate limit.

## 2026-09-28

### Added
- Initial release of the Aircall capture connector.
