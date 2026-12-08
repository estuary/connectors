# Changelog

## 2026-12-08

### Changed
- `scorecards` captures one document per answered scorecard, read from `answeredScorecards` and keyed on `answeredScorecardId`. Before, every review of the same scorecard collapsed into one document keyed on `scorecardId`. Existing `scorecards` bindings need a backfill, with the collection re-created, to pick up the new key.
- `scorecards` includes scorecards that Gong AI filled in, alongside those a person filled in.
- `scorecards` fetches one whole date at a time, once that date is over in every time zone.

## 2026-11-23

### Changed
- `region` only accepts letters, digits, dots, and hyphens.
