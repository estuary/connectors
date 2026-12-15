# Changelog

## 2026-12-08

### Added

- `Persons` documents include `distinct_ids`, the sorted list of distinct ids that belong to each person. Merges do not change `last_seen_at`, so each poll also reads the persons named on merge events (`$identify`, `$create_alias`, `$merge_dangerously`), and a merged id arrives on the next poll. A merge event timestamped more than an hour or two in the past, such as one sent late by an offline device, is not seen this way.
- New `Insights` binding: saved insights and insights on a dashboard, from every project, with the results PostHog last computed for each. The connector never asks PostHog to compute results, so `result` is null when PostHog has no cached results for an insight. Each run re-reads every insight, because PostHog changes an insight's results without changing `last_modified_at`. Needs the `insight:read` scope.
- New `EventPropertyDefinitions`, `PersonPropertyDefinitions` and `SessionPropertyDefinitions` bindings: the properties PostHog has seen in every project, with each one's data type, and its description where PostHog returns one. Each run re-reads the full lists. The event and person bindings need the `property_definition:read` scope; the session binding needs `query:read`.

### Changed

- `Projects` now captures each project's full settings, such as `app_urls`, `test_account_filters`, `data_attributes`, `anonymize_ips`, `session_recording_opt_in` and `primary_dashboard`, instead of the basic fields the project list returns. The connector makes one extra request per project on each snapshot. The settings endpoint also returns `heatmaps_screenshot_secret` and `live_events_token`, which are left out of the collection.

## 2026-11-25

### Fixed

- `Events` and `Persons` no longer skip rows that share a timestamp with the end of a page of results.
- `Persons` now captures persons added later in the same hour as the previous poll.
- `Persons` now captures changes made to a person later in the same hour.
- `Events` and `Persons` no longer delay or skip data after PostHog receives an event dated in the future.
- `Events` and `Sessions` backfills no longer lose a document when they pause to checkpoint.
- `Events` keeps only recent events in memory instead of every event it has captured. Memory use grew without limit during a large backfill.

### Changed

- The `Events` backfill reads one day of events per query instead of the whole range since the start date. This may let the backfill finish on projects where a query over the whole range took longer than PostHog's 10-second limit.
- `Events` and `Sessions` wait a full interval between polls instead of polling back to back on busy projects.
- `Persons` emits every person seen since the start of the previous hour on each poll instead of only persons whose `last_seen_at` changed. A person is emitted again on every poll while they stay in that range, so the collection receives more documents.

## 2026-10-02

### Fixed

- `Events` no longer runs a second, redundant backfill per project, which emitted duplicate documents.

## 2026-09-29

### Added

- Added `Sessions` binding to capture PostHog sessions via HogQL.
