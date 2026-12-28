# Changelog

## 2026-12-28

### Fixed

- The `profiles` and `global_exclusions` streams now retry 501, 502 and 503 responses from Klaviyo, like every other stream. Previously a brief outage on Klaviyo's side, such as a `503 Service Unavailable`, failed the capture at once instead of being retried.

## 2026-08-05

### Fixed

- Datetime values Klaviyo returns space-separated are now normalized to RFC3339 in every stream. Previously only `profiles` and `global_exclusions` were covered, so `campaigns`, `lists`, `metrics`, `flows`, `email_templates`, archived records, and the free-form `event_properties` of `events` kept the space-separated form, and materializations of fields inferred as `format: date-time` failed with `cannot parse ... as "T"`.
- Free-text values that end in a newline are no longer mistaken for datetimes and rewritten.
