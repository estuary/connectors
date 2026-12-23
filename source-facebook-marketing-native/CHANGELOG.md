# Changelog

## 2026-12-18

### Changed
- When Facebook keeps failing an insights job for a single ad, the connector
  splits the job into shorter date ranges before it splits the job's fields.
  This may reduce memory use on accounts with long incremental windows.
- Insights streams that are more than 7 days behind catch up 7 days at a time
  and save their progress after each step. This may help insights streams that
  keep restarting from the same date.

### Fixed
- Insights jobs split right away when Facebook refuses to send their results
  and asks for less data. This may let stuck insights backfills make progress.

## 2026-12-16

### Changed
- Insights streams fail instead of skipping data if Facebook lists a campaign,
  ad set, or ad without its ID.

## 2026-12-15

### Changed
- Log messages from streams other than insights, such as rate-limit waits,
  now show which binding they came from.
- Insights streams use less memory by limiting how many jobs download results
  at once across the capture, and how many downloaded rows wait to be emitted.

## 2026-12-14

### Fixed
- A request that Facebook rejects with its rate-limit error (code 613) is sent
  again after a random, growing wait instead of being counted as a failed
  request. This may reduce task restarts on captures that hit Facebook's rate
  limits. The task fails if a request is still rate limited after an hour of
  waiting.

## 2026-10-28

### Fixed
- The activities stream now only requests events newer than its cursor,
  where previously every pass downloaded the week of activity Facebook
  returns by default.

## 2026-10-27

### Changed
- The `ad_account`, `ad_creatives` and `custom_conversions` snapshots use less
  memory. They now request each account's resources one at a time, instead of
  requesting all accounts concurrently and buffering their data in memory. On
  captures with several large accounts, these snapshots may take longer.

## 2026-08-19

### Fixed
- Ads Insights jobs that Facebook refuses to run are now retried with
  progressively smaller sets of fields. Previously a single ad the API could not
  report on would fail the entire capture, and since the day's cursor only
  advances once every ad succeeds, each restart retried the same day
  indefinitely.

### Changed
- When Facebook will not return a particular field for an ad on a given day, that
  field is now omitted from the record rather than the record being lost. The
  omission is reported in the connector logs.
