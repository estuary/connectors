# source-facebook-marketing-native architecture

Maintainer notes on how this connector works, what runs at the same time, and
the rules to keep when changing it. Paths are under
`source_facebook_marketing_native/` unless they start with `tests/`.

## What it captures

The connector reads one or more Facebook ad accounts through the Graph API. Its
streams fall into three groups, and each group reads data differently.

| Group | Streams | How a binding reads |
|---|---|---|
| Snapshots | `ad_account`, `ad_creatives`, `custom_conversions` | Lists every configured account's records once an hour and replaces the collection's contents with them. |
| Listing streams | `campaigns`, `ad_sets`, `ads`, `activities`, `images`, `videos` | Reads records changed since its cursor once an hour, plus a backfill from `start_date`. |
| Insights | `ads_insights`, `ads_insights_age_and_gender`, `ads_insights_country`, `ads_insights_region`, `ads_insights_comscore_market`, `ads_insights_platform_and_device`, `ads_insights_action_type`, and any custom insights in the config | Requests daily metrics through Facebook's async insights jobs once an hour, plus a backfill one day at a time from `start_date`. |

Graph API edges are the endpoints that list an account's objects, such as
`/act_{account}/campaigns`. Listing streams and every snapshot except
`ad_account` read edges.

Listing streams and insights keep a separate cursor for each account. The CDK
runs each of these bindings as one incremental task and one backfill task per
account, so a capture with 6 accounts runs 6 of each for every binding.
Snapshots run as one task per binding.

## Modules

| File | What it does |
|---|---|
| `__init__.py` | The `Connector` class. Discover, validate, and open build the resource list with `resources.all_resources`. |
| `resources.py` | Builds one CDK resource per stream, binds each fetch function to its account with `functools.partial`, creates one insights job manager per account, and adds state for accounts added to the config. |
| `api.py` | The fetch functions the CDK calls. They turn a cursor into request parameters, call the client or the job manager, check records against the cursor, and yield documents and new cursors. |
| `client.py` | `FacebookAPIClient`, which reads edges. It builds the URL, pages through results with `after` cursors, parses them into the stream's model, and handles retries and permission errors. It also holds the shared response and error models. |
| `insights/manager.py` | `FacebookInsightsJobManager`, which runs insights jobs. It splits failed jobs, submits and polls jobs, downloads their results, limits how many run at once, and hands rows to the fetch functions. |
| `insights/types.py`, `insights/errors.py`, `insights/metrics.py` | The job manager's job and response types, its error classification, and its progress counters. |
| `rate_limit.py` | `request_with_rate_limit_retry`, which every Graph API request goes through except the credential checks in `utils.py`. |
| `permissions.py` | `PermissionManager`, which drops `ad_account` fields that the user's role on an account can't read. |
| `models.py` | The endpoint config, the document model for every stream, and `build_custom_ads_insights_model` for custom insights. |
| `fields.py`, `enums.py` | Valid insights fields, breakdowns, and action breakdowns, and the enums for levels, stream names, and cursor fields. |
| `constants.py` | The API version, the base URL, and the sourced schemas for `ad_account` and `ad_creatives`. |
| `utils.py` | Credential and account-access checks. Only discover runs them. |

The fetch functions reach the Graph API through two separate paths. Snapshots
and listing streams go through the client, and insights go through the job
manager. Both paths send their requests through `rate_limit.py`.

```mermaid
flowchart TD
    cdk["CDK tasks"]
    api["Fetch functions<br/>(api.py)"]
    client["FacebookAPIClient<br/>(client.py)"]
    perms["PermissionManager<br/>(permissions.py)"]
    manager["FacebookInsightsJobManager<br/>(insights/manager.py, one per account)"]
    rl["request_with_rate_limit_retry<br/>(rate_limit.py)"]
    http["CDK HTTPSession"]
    fb["Graph API"]

    cdk --> api
    api -->|"snapshots and listing streams"| client
    api -->|"insights"| manager
    client --> perms
    client --> rl
    perms --> rl
    manager --> rl
    rl --> http
    http --> fb
```

## Requests and errors

Every request goes through the CDK's `HTTPSession`, which adds the OAuth token
and retries failed requests. The connector adds two layers on top:

- `rate_limit.py` handles Facebook's rate-limit error (code 613), which can come
  back as an HTTP error or inside a 200 response. It waits a random time between
  half of a cap and the cap, then sends the request again. The cap starts at
  10 s and doubles after each rate-limited attempt, up to 300 s. After an hour
  of waiting in total, it raises `RateLimitWaitExceededError`, which fails the
  capture. That error is deliberately not an `HTTPError` or a
  `FacebookAPIError`, so the insights job manager can't mistake a rate limit for
  a job Facebook refuses to run.
- `client.py` gives the CDK a `should_retry` callback for server errors on edge
  requests. It allows up to 15 retries, and it halves the request's `limit`
  (down to 1) when Facebook's message suggests the page was too large.

Each task sends one edge request at a time, and nothing else limits how many
edge requests run at once.

`PermissionManager` looks up the user's roles on each account and leaves
`ad_account` fields that need `MANAGE` or `business_management` out of the
request. If the lookup fails, it treats the user as having no roles. If an edge
request still fails with a permission error that names `owner` or
`funding_source_details`, the client drops that field and sends the request
once more.

## Snapshots

`snapshot_resource` and `snapshot_ad_creatives` in `api.py` list one account at
a time and yield records as they arrive. Listing accounts at the same time would
keep every account's records in memory at once, which could run the connector
out of memory. The CDK commits a snapshot's documents only when the whole
listing finishes, so a snapshot that keeps running out of memory never captures
anything.

`ad_creatives` never downloads thumbnails. `resources.py` passes
`fetch_thumbnail_images=False`, so the advanced config option with that name
has no effect.

With the `sourced_schemas` feature flag, `ad_account` and `ad_creatives` emit
the sourced schemas in `constants.py` when they open.

## Listing streams

For each account, a binding's backfill covers `start_date` up to its cutoff. The
cutoff is the time the connector created the binding's state for that account.
The binding's incremental task covers everything after its cursor, and moves the
cursor to the newest record it read once a pass ends. How a stream bounds its
requests depends on what its edge supports:

- `campaigns`, `ad_sets`, and `ads` filter on `updated_time` in the request. The
  incremental task asks for records updated after its cursor, and the backfill
  asks for records between `start_date` and the cutoff. With `include_deleted`,
  they also ask for every `delivery_info` status, including the deleted ones.
- `activities` sends `since` and compares each record's `event_time` with the
  cursor, because `since` only takes whole seconds.
- `images` and `videos` can't be filtered, and their records come back newest
  first. The incremental task reads until it reaches a record at or before its
  cursor. The backfill reads every page and keeps the records between
  `start_date` and the cutoff. Facebook returns deleted images even when they
  aren't asked for, so the incremental task drops them unless `include_deleted`
  is set.

## Insights

### Facebook's async insights jobs

Facebook computes an insights report as an async job. The connector submits the
request (`POST /act_{account}/insights`), polls the job's status every 30 s
until Facebook finishes it, and then downloads the results in pages of 100 rows.
Every request asks for one row per day (`time_increment=1`). A job that hasn't
finished after an hour counts as failed.

### Date ranges

- The incremental task (`fetch_changes_insights`) sends its cursor's date as
  `since` and today's date as `until`. On its first pass of each UTC day, it
  moves `since` back `insights_lookback_window` days (28 by default), because
  Facebook keeps updating a day's metrics for up to 28 days. It emits the whole
  range's documents before it moves the cursor, so a restart repeats the whole
  range.
- The backfill task (`fetch_page_insights`) sends one day as `since` and the
  next day as `until`, then moves forward one day, from `start_date` up to the
  cutoff.

Custom insights use the top-level `start_date` and `insights_lookback_window`.
The fields with those names in each custom insight's config have no effect.

### The job manager

`resources.py` creates one `FacebookInsightsJobManager` per account, and every
insights binding for that account shares it, including custom insights. Each
call to `fetch_insights` handles one binding's date range for one account:

1. `fetch_insights` is an async generator. It starts with one job for the whole
   account.
2. It runs each job in its own asyncio task, which this doc calls a job task, up
   to `MAX_PENDING_PER_FETCH` (100) per call. A job task holds an account slot
   while it submits, polls, and downloads. Each account has
   `MAX_CONCURRENT_JOBS` (100) account slots, which all of its insights bindings
   share. A capture with 6 accounts can run 600 jobs at once.
3. A job task puts each row it downloads into the call's results queue, which is
   an unbounded `asyncio.Queue`.
4. The generator wakes when a job task finishes or after 0.1 s, passes
   everything in the queue to its caller, and queues the jobs that a failed job
   split into.
5. When a job task fails with `CannotSplitFurtherError` or an unexpected error,
   the generator cancels the call's other job tasks and raises, which fails the
   capture. The generator's `finally` block only logs, so if the generator is
   closed any other way, its job tasks keep running.

### When a job fails

| Failure | What the job manager does |
|---|---|
| Rate limited (code 613) | Nothing. `rate_limit.py` waits it out before the job manager sees it. |
| Data-limit error (code 100, subcode 1487534) | Splits the job right away. |
| Another Facebook error, a failed or skipped job, or a timeout | Submits the job again, up to 3 attempts in all, then splits it. |
| An `HTTPError` without a Facebook error in it | Raises, which fails the capture, so a network problem is never mistaken for Facebook refusing a request. |

A split narrows the job by entity first:

- An account job asks Facebook which campaigns have insights in the date range
  or the 29 days before it. It splits them into two jobs with half each.
- A job for several campaigns, ad sets, or ads splits its list in half.
- A job for one campaign looks up its ad sets, and a job for one ad set looks up
  its ads. Either one splits what it found into two jobs with half each.
- A job for one ad can't be narrowed by entity, so the job manager splits its
  fields instead.

When a lookup finds only one entity, the split makes one job. When it finds
none, the split makes no jobs, because there's no data to request. The lookups
run in the same job task as the failed job, so they hold its account slot.

A field split (`_execute_field_split`) halves the list of fields until each part
succeeds, and every part keeps the key fields. A field that fails twice on its
own is dropped and logged, and the date range's documents go out without it. A
part's fields also count as dropped when it returns no rows while another part
returns rows. Nothing in the documents marks a dropped field, so the "Incomplete
data" warning is the only record of it. If every field fails, or Facebook
returns a row without one of the key columns, the job manager raises
`CannotSplitFurtherError` instead of letting the cursor move past data it didn't
get. The parts run one after another inside the job's account slot, and their
rows stay in memory until every part has finished and the parts are merged on
the model's full primary key.

Here's an example of one account job splitting. Every failure in it is the
data-limit error, so each failed job splits right away. Every box is a separate
Facebook job. The two parts in the dashed group run one after another inside
ad Y's account slot. A job that splits frees its account slot, and the generator
runs the new jobs alongside the call's other jobs, up to the limits above.

```mermaid
flowchart TD
    account["Account job<br/>fails, and the lookup finds 4 campaigns"]
    c12["Campaigns 1–2<br/>fails"]
    c34["Campaigns 3–4<br/>fails"]
    c1["Campaign 1<br/>succeeds"]
    c2["Campaign 2<br/>succeeds"]
    c3["Campaign 3<br/>succeeds"]
    c4["Campaign 4<br/>fails, and the lookup finds 2 ad sets"]
    adsetA["Ad set A<br/>succeeds"]
    adsetB["Ad set B<br/>fails, and the lookup finds 2 ads"]
    adX["Ad X<br/>succeeds"]
    adY["Ad Y<br/>fails, so its fields are split"]
    subgraph fieldsplit["Field split: parts run one after another inside ad Y's account slot"]
        part1["Key fields + first half of the others<br/>succeeds"]
        part2["Key fields + second half of the others<br/>succeeds"]
    end

    account --> c12
    account --> c34
    c12 --> c1
    c12 --> c2
    c34 --> c3
    c34 --> c4
    c4 --> adsetA
    c4 --> adsetB
    adsetB --> adX
    adsetB --> adY
    adY --> part1
    adY --> part2

    style fieldsplit stroke-dasharray: 5 5
```

## Memory

- Insights rows that have been downloaded and parsed but not yet emitted:
  - A job that's downloading holds its current page. While it requests the next
    page, it still holds the previous one, because `_fetch_job_results` only
    replaces `response` once the next page has arrived.
  - Rows wait in each `fetch_insights` call's unbounded queue until its
    generator drains it, which can take a while when the CPU is busy.
  - A field split holds every finished part's rows until the split finishes.
- A parsed insights row takes about four times its JSON size. In a local
  benchmark with synthetic rows of about 3.8 KiB of JSON, a parsed row took
  about 17 KiB, so a page of 100 rows took about 1.7 MiB. With 6 accounts and
  100 jobs per account downloading at once, memory reached the 1 GiB connector
  limit.
- `FacebookAPIClient.fetch_all` also holds its previous page while it requests
  the next one, but each task has only one edge request in flight.
- Documents don't pile up in memory between checkpoints, because the CDK writes
  them to a temporary file once they pass 1 MB.

## Rules to keep

- An insights cursor must never move past data the connector didn't get.
  Unrecoverable insights failures raise instead of returning fewer rows, and the
  job manager checks every row for its key columns before merging field-split
  parts.
- A rate-limited request is never a failed request. Treating one as a failure
  would split jobs and send even more requests while Facebook is limiting them.
- Only Facebook's own error responses count as Facebook refusing a request.
  Transport errors propagate.
- The field-split join key is the model's full primary key, including the
  breakdown columns that Facebook returns without being asked for them. Joining
  on fewer columns would merge different breakdown rows into one document.
- Snapshots list accounts one at a time.

## Tests

- `tests/unit` covers the client, permission filtering, the rate-limit helper,
  and parts of the job manager.
- `tests/integration/test_job_manager.py` drives the job manager against
  `MockHTTPSession` from `tests/factories/http.py`. The mock answers without
  giving control back to the event loop, so jobs in these tests never overlap. A
  test of concurrency has to make requests wait on something, such as an
  `asyncio.Event`.
- `tests/e2e` compares the spec and discover output with snapshots.
