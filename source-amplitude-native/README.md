# `source-amplitude-native`

`source-amplitude-native` is a capture connector built with the `estuary-cdk` for capturing data from Amplitude. This README documents non-standard API behavior and connector design decisions. The requests behind each observation are in the Bruno collection under `bruno/`.

## Notable API Features and Behaviors

### Export Zips Can't Be Read While They Download

The [Export API](https://amplitude.com/docs/apis/analytics/export) returns a zip that holds one or more `.json.gz` files, each with one JSON event per line. A zip is its files written one after another, followed by an index of all of them. A reader that works through a zip as it downloads hasn't seen the index yet, so it needs each file's size in front of the file to know where the file ends. Amplitude's zip leaves that size blank and writes it after the file.

```
A zip that can be read while it downloads:
  [size][ file 1 ][size][ file 2 ][index]

Amplitude's export:
  [ ?? ][ file 1 ][size][ ?? ][ file 2 ][size][index]
```

The CDK's `UnzipStream` reads zips while they download, and it fails on this layout with `NotStreamUnzippable`. Python's `zipfile` can read it because it reads the index first, but that takes the whole zip. [Reading an Export From a Temporary File](#reading-an-export-from-a-temporary-file) describes what the connector does about it.

### Export Delay and 404 Responses

Amplitude's docs say an hour's events can take 2 hours after the hour ends to become exportable: "data sent between 8 and 9 PM begins loading at 9 PM and becomes available through the Export API at 11 PM." An export selects events by `server_upload_time`, which is when Amplitude received them, not by `event_time`.

The Export API answers `404` when it has no export files for the requested hours. An hour that had no events and an hour that isn't exportable yet return the same `404`, so the connector can only tell them apart by how long ago the hour ended.

### Export Limits

- Amplitude allows 360 Export requests per hour per API key and answers `429` beyond that. The CDK's rate limiting only slows down after it sees a `429`, so the connector starts its Export requests at least 11 seconds apart. The backfill and the incremental read share that spacing.
- Amplitude answers `504` when an export times out. The CDK retries a server error forever by default, which would stall the stream without failing the task, so the connector gives up on a window after 5 attempts.

### Event Timestamps

Amplitude's docs describe an event's timestamps as UTC and ISO 8601, but the Export API writes them with a space and no time zone. The connector rewrites them before validation:

| Input | Emitted |
|-------|---------|
| `2026-12-29 21:45:13.678000` | `2026-12-29T21:45:13.678000Z` |

That lets Flow's schema inference detect these fields as date-times. It applies to `client_event_time`, `client_upload_time`, `event_time`, `processed_time`, `server_received_time`, and `server_upload_time`. The connector fails on a string in any other form instead of passing it through. It doesn't change a value that isn't a string.

### Date Cutoff on Average Session Length

`/api/2/sessions/average` refuses a date range that starts before a cutoff date. The response is a `403` whose error names the `cutoff_date`. In our test project, the cutoff was 366 days before the day of the request. A range that starts on the cutoff date is accepted. A range that starts before it is refused as a whole, even when most of its days are after the cutoff.

Amplitude's docs don't mention the cutoff. `/api/2/users` accepted a range that started in 2010.

### Dates in the Dashboard REST API

The two daily endpoints write a day differently.

| Endpoint | A day in `xValues` |
|---|---|
| `/api/2/users` | `2026-12-24` |
| `/api/2/sessions/average` | `2026-12-24T00:00:00` |

Days are counted in the project's time zone, and no endpoint says which zone that is. A day with no data comes back as `0`, and so does a day that hasn't started yet, so a `0` doesn't show that a day is over.

---

## Design Decisions

### Reading an Export From a Temporary File

Because an export zip [can't be read while it downloads](#export-zips-cant-be-read-while-they-download), the `events` stream saves each export to a temporary file, opens it with `zipfile`, and decompresses each `.json.gz` file from there. The connector's memory use stays flat however many events an export has. The cost is disk space for one zip per Export request, and the temporary file is deleted once the export is read.

### `events` Windows

The `events` stream reads the Export API in windows of `advanced.window_size` hours, 1 by default. One Export request covers one window.

Once Amplitude's 2-hour export delay has passed for a window, the connector reads the window once and moves its cursor to the window's end, whether or not the window had events. An event that arrives late is still captured because Amplitude files it under the hour it was received in.

The backfill reads the newest window first and works back to `start_date`. The default `start_date` is 2014-11-12, which is years before most projects' first event, so reading newest-first captures a project's history before the years it has no events for. At one request every 11 seconds, a backfill of 1-hour windows from the default `start_date` takes about two weeks. A larger `window_size` shortens it.

### Daily Metric Streams

`active_users` and `average_session_length` emit one document per day, keyed on `date`. Amplitude returns the days and their values as two parallel lists, and `date` and `value` are the connector's names for one pair.

Amplitude's docs say "The user count for an earlier date can fluctuate over time", and they name no point after which a day's value is final. So each time a new day has finished, the incremental read covers the 30 days that end at that day, which reads a day again for about a month after it ends. Amplitude gives no number for how long a day keeps changing, so 30 days is our choice. One request covers it.

The backfill reads every day from the newest finished day back to `start_date`. It sends one request per 30 days because a request's cost grows with the days it covers, and Amplitude limits the total cost of the requests running at the same time.

The connector treats a day as finished once it has ended in UTC-12, which is the last time zone to finish a calendar day. That holds whichever [time zone](#dates-in-the-dashboard-rest-api) the project counts days in.

For `average_session_length`, the backfill ends at Amplitude's [cutoff date](#date-cutoff-on-average-session-length) when `start_date` is earlier, so it covers about the last year.
