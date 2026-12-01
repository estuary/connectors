# Changelog

## 2026-11-30

### Changed
- Testing or publishing a capture no longer checks its credentials or Company ID.

### Fixed
- Testing or publishing a capture no longer exchanges its refresh token with Intuit. This may stop captures from failing at startup with a refresh token that passed testing.
