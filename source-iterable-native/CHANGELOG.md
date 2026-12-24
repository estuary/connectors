# Changelog

## 2026-12-24

### Changed
- After a rate limit error from `/lists/getUsers` or `/campaigns/metrics`, the connector stops sending requests to that endpoint for 60 seconds, or for as long as Iterable's response says to wait.

## 2026-11-23

### Changed
- The connector refuses to download an export file unless its URL uses HTTPS.

## 2026-09-21

### Fixed
- The `campaigns` stream now captures campaigns when they start and finish.

## 2026-08-05

### Fixed
- Bindings now report a source-defined schema for their key fields, which raises the
  number of fields a collection's inferred schema can track from 1,000 to 10,000.
