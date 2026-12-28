# source-http-file

## 2026-12-28

### Fixed
- A 5xx, 429 or connection error when fetching the file is retried up to five times over about a minute, honouring the host's `Retry-After` up to 30 seconds, instead of failing the capture. Other 4xx responses still fail at once, and a host that keeps failing is reported with the same error as before.

## v1, 2022-07-27
- Beginning of changelog.
