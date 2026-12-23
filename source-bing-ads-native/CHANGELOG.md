# Changelog

## 2026-12-22

### Fixed
- Captures no longer fail and restart when their Microsoft access token expires.

## 2026-12-18

### Fixed
- The web app now flags a start date without a time, instead of failing to save the capture.

## 2026-12-09

### Fixed
- Signing in with Microsoft in the web app now completes instead of stopping after the sign-in window closes.

## 2026-12-07

### Added
- New `reports` option captures custom reports with the report type, aggregation and columns you choose.
- A publication checks each new or changed custom report with Microsoft and reports the columns it rejects.

### Fixed
- A backfill that resumes after a long pause no longer requests days older than Microsoft keeps.

## 2026-12-03

### Changed
- Small reports finish sooner, because report jobs are checked from one second instead of every 15 seconds.

### Fixed
- A campaign or ad group deleted during a run no longer fails the entity streams.
- Report downloads that take longer than five minutes no longer fail.
- Errors name the failed account and report request, and rejected credentials say to re-authenticate.

## 2026-10-27

### Added
- Initial release of the Bing Ads capture connector.
