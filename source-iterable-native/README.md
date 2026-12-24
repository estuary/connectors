# `source-iterable-native`

`source-iterable-native` is a capture connector built with the `estuary-cdk` for capturing data from Iterable. This README documents non-standard API behavior and connector design decisions.

## Notable API Features and Behaviors

### Malformed Datetime Strings

Iterable returns datetime strings in non-ISO 8601 formats. The connector normalizes these before validation:

| Input | Normalized |
|-------|------------|
| `2026-01-14 06:20:22 +00:00` | `2026-01-14T06:20:22+00:00` |
| `2025-12-19T22:43:34.134105.000Z` | `2025-12-19T22:43:34.134105Z` |

Fixing these datetimes allows Flow's schema inference to infer datetime formats for these fields.

### Rate Limits

Some endpoints have lower rate limits than the rest of the API:

| Endpoint | Rate Limit |
|----------|------------|
| `/lists/getUsers` | 5 requests/minute |
| `/campaigns/metrics` | 10 requests/minute |

The connector sends requests to each of these endpoints through a rate limiter of its own, which spaces them evenly and pauses for a minute after a rate limit error.


### `/lists/getUsers` challenges

The `/lists/getUsers` endpoint has limitations that make capturing data from it challenging. It has a restrictive 5 requests per minute rate limit. The response includes all users in a list, and it can take the Iterable API multiple minutes to respond with all user ids; we've observed responses take 80+ minutes for lists with over a million users. There's no pagination, so all users must be fetched in a single request, and the ordering of users within the response is non-deterministic.

---

## Design Decisions

### Project Types and User Identification

The configured [project type](https://support.iterable.com/hc/en-us/articles/9216719179796-Project-Types-and-Unique-Identifiers) determines the `users` stream primary key:

| Project Type | Primary Key |
|--------------|-------------|
| Email-based | `email` |
| UserID-based | `itblUserId` |
| Hybrid | `itblUserId` |

### Synthetic IDs for Events

Events lack a natural unique identifier, and the identifying fields vary by event type. The connector computes a synthetic ID (`_estuary_id`) by hashing `createdAt`, `email`, `itblUserId`, `campaignId`, `eventName`, and `eventType`.

### Eventual Consistency and Lookback Windows

Iterable's export data is eventually consistent. The connector uses a dual-cursor strategy: a realtime cursor at the current position, and a lookback cursor that trails behind it (see `EVENTUAL_CONSISTENCY_LAG`). Data missed during the realtime pass gets captured during the lookback pass.

#### Offline Events

Iterable's mobile SDKs queue events when offline, sending them later with two timestamps: `createdAt` (when triggered) and `sentAt` (when sent). It is unclear whether Iterable's export API filters by `createdAt` alone or by `max(createdAt, sentAt)`.

Reference: https://support.iterable.com/hc/en-us/articles/360035395671-Tracking-Events-and-Purchases-with-Iterable-s-Mobile-SDKs#offline-events-processing

### Campaign Change Detection

Iterable leaves a campaign's `updatedAt` at its last edit when the campaign starts or finishes. A campaign scheduled at 19:04 and sent at 23:00 still reports an `updatedAt` of 19:04 once it is `Finished`, so an `updatedAt` watermark never re-reads campaigns after they send.

Each poll of the `campaigns` stream instead scans every campaign and emits those with any of `updatedAt`, `startAt`, or `endedAt` inside `(cursor, horizon]`. The scan is sorted by the immutable `id` so pages stay stable while campaigns change underneath it. The horizon is fixed when the scan starts and trails the current time by `CAMPAIGNS_HORIZON_MARGIN`, so a change made mid-scan lands in the next poll's window rather than being lost. The cursor advances to the newest of the emitted campaigns' timestamps, never to the horizon: if Iterable serves a stale view of the list, the cursor waits with it instead of moving past changes the view has yet to show. The `/campaigns` API has no timestamp filter and cannot sort by `endedAt`, which is why the window is applied client-side over a full scan.

### Campaign Metrics Filtering

The connector conditionally fetches metrics for campaigns depending on the campaign's state:

- **Pre-launch campaigns** (Draft, Recurring, Scheduled): Skipped (no metrics)
- **In-progress campaigns** (Ready, Running, Recalling): Always fetched
- **Final state campaigns** (Aborted, Archived, Finished, Recalled): Fetched if the campaign ended within 15 days to capture late-arriving attributions

### `list_users` Stream

The `list_users` stream captures list membership data (which users belong to which lists) via the `/lists/getUsers` endpoint. This endpoint has [challenging API limitations](#listsgetusers-challenges) that make snapshotting the entire set of lists' users unfeasible; the snapshot would take hours to days to complete, and would prevent the connector from gracefully exiting in a timely manner.

Instead of taking a snapshot of all lists' users in a single invocation, the connector uses periodic, scheduled backfills to fetch updates to lists' users. On each `backfill_list_users` invocation, the connector fetches a single list's users, then yields control back to the CDK. This keeps the connector more responsive during graceful shutdowns and able to make incremental progress when backfilling `list_users`.

#### Retry and Deduplication

Because responses can take 80+ minutes and may fail mid-stream, the connector retries failed requests up to three times and tracks emitted user IDs in memory in order to deduplicate after a retry.
