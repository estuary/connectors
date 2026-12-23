# Changelog

## 2026-12-08

### Changed
- `scorecards` is replaced by `answered_scorecards`, which captures one document per answered scorecard, read from `answeredScorecards` and keyed on `answeredScorecardId`. `scorecards` read the wrong response key and never captured a document, so dropping it loses nothing.
- `answered_scorecards` includes scorecards that Gong AI filled in, alongside those a person filled in.
- `answered_scorecards` fetches one whole date at a time, once that date is over in every time zone.

## 2026-11-23

### Changed
- `region` only accepts letters, digits, dots, and hyphens.
