# source-snowflake

## 2026-12-15

### Added
- Support for capture specs that list each collection once and refer to it from each binding.

## 2026-11-23

### Fixed
- A private key that is not an RSA key is now rejected with a clear
  configuration error instead of crashing the connector.

## 2026-10-12

### Fixed
- A connection or login failure is now reported as that, instead of as a table
  discovery error.

## 2026-09-02

### Fixed
- Dynamic table discovery is now scoped to the capture database. Previously a
  same-named dynamic table in another database could cause a captured table to
  disappear from discovery.

## 2026-07-30

### Changed
- Captures no longer run discovery twice when they start up.
- The timing of mid-capture rediscovery is now spread out rather than fixed, so
  captures which started at the same moment no longer query the catalog in
  lockstep every interval. The average rate of rediscovery is unchanged.
