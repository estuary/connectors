# Changelog

## 2026-12-10

### Fixed
- Dates in API requests are sent in UTC with a `Z` instead of a `+00:00` offset, which Mailchimp rejects with a 400 error on the `email_activity` stream.

## 2026-11-23

### Changed
- API keys are rejected if their data center suffix contains characters other than letters, digits, and dots.

## 2026-07-24

### Added
- Initial release of the Mailchimp capture connector.
