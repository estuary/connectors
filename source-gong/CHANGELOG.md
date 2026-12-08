# Changelog

## 2026-12-08

### Changed
- `scorecards` captures one document per answered scorecard, read from `answeredScorecards` and keyed on `answeredScorecardId` instead of `scorecardId`. Before, the stream read the wrong response key and captured no documents, so the key change and the backfill it triggers lose nothing.
- `scorecards` includes scorecards that Gong AI filled in, alongside those a person filled in.
- `scorecards` fetches one whole date at a time, once that date is over in every time zone.

## 2026-11-23

### Changed
- `region` only accepts letters, digits, dots, and hyphens.
