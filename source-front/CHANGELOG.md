# Changelog

## 2026-12-04

### Fixed

- Front's conversation search doesn't accept dates before 2001-09-09T01:46:40Z, so the default start date is now that date and earlier start dates are rejected. The `conversations` stream no longer fails with `Unsupported search modifier provided.` when the start date is left blank.
