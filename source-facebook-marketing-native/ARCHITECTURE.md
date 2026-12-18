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

| File | What it does | Depends on |
|---|---|---|
| `__init__.py` | The `Connector` class. Discover, validate, and open build the resource list with `resources.all_resources`. | `resources` |
| `resources.py` | Builds one CDK resource per stream, binds each fetch function to its account with `functools.partial`, and adds state for accounts added to the config. It creates one `GraphAPIClient`, one `EdgeClient`, and one `InsightsScheduler`, which every binding shares. | `api`, `edge_client`, `graph_api_client`, `insights/scheduler`, `utils` |
| `api.py` | The fetch functions the CDK calls. They turn a cursor into request parameters, call the edge client or the insights scheduler, check records against the cursor, and yield documents and new cursors. | `edge_client`, `insights/scheduler` |
| `edge_client.py` | `EdgeClient`, which reads edges and the ad account itself. It builds the URL, pages through results with `after` cursors, parses them into the stream's model, and handles server errors and permission errors. | `graph_api_client`, `permissions` |
| `permissions.py` | `PermissionManager`, which drops `ad_account` fields that the user's role on an account can't read. | `graph_api_client` |
| `graph_api_client.py` | `GraphAPIClient`, which sends Graph API requests and waits out Facebook's rate limit. Every Graph API request goes through it except the credential checks in `utils.py`. It also holds `parse_facebook_error`, which reads Facebook's error out of an `HTTPError`. | CDK `HTTPSession` |
| `insights/scheduler.py` | `InsightsScheduler`, which decides when each insights job runs. It limits how many run at once, runs each `fetch_insights` call's jobs, and hands their rows to the fetch functions. | `insights/runner`, `insights/job_client` |
| `insights/runner.py` | `JobRunner`, which runs one job. It retries the job when Facebook fails it. When it keeps failing, it splits the job by entity, or by date once the job is down to one ad. | `insights/field_split`, `insights/job_client` |
| `insights/field_split.py` | `FieldSplitter`, which splits the fields of a job for one ad and one day when the job keeps failing, then merges the parts back into whole rows. | `insights/job_client` |
| `insights/job_client.py` | `InsightsJobClient`, which makes the Graph API calls for Facebook's async insights jobs. It submits jobs, polls them, downloads their rows, and looks up the entity IDs a job splits into. | `graph_api_client` |
| `insights/types.py`, `insights/errors.py`, `insights/metrics.py` | Jobs and their outcomes, the data-limit error check, and progress counters. | `graph_api_client` (`errors.py` only) |
| `models.py` | Every Pydantic model: the endpoint config, the document model for every stream, the Graph API's response and error models, and `build_custom_ads_insights_model` for custom insights. | |
| `fields.py`, `enums.py` | Valid insights fields, breakdowns, and action breakdowns, and the enums for levels, stream names, and cursor fields. | |
| `constants.py` | The API version, the base URL, and the sourced schemas for `ad_account` and `ad_creatives`. | |
| `utils.py` | Credential and account-access checks. Only discover runs them, and they send their requests with the CDK's `HTTPSession` directly. | CDK `HTTPSession` |

The "Depends on" column leaves out `models.py`, `fields.py`, `enums.py`, and
`constants.py`, which most modules use. Dependencies run one way, from the
fetch functions toward `GraphAPIClient`, as the diagram below shows. Snapshots
and listing streams go through `EdgeClient`, and insights go through
`InsightsScheduler`. Nothing in `runner.py`, `field_split.py`, or
`job_client.py` imports the scheduler, so none of them knows how jobs are
scheduled.

```mermaid
flowchart TD
    cdk["CDK tasks"]
    api["Fetch functions<br/>(api.py)"]
    edge["EdgeClient<br/>(edge_client.py)"]
    perms["PermissionManager<br/>(permissions.py)"]
    scheduler["InsightsScheduler<br/>(insights/scheduler.py, one per capture)"]
    runner["JobRunner<br/>(insights/runner.py)"]
    fieldsplit["FieldSplitter<br/>(insights/field_split.py)"]
    jobclient["InsightsJobClient<br/>(insights/job_client.py)"]
    graphapi["GraphAPIClient<br/>(graph_api_client.py)"]
    http["CDK HTTPSession"]
    fb["Graph API"]

    cdk --> api
    api -->|"snapshots and listing streams"| edge
    api -->|"insights"| scheduler
    edge --> perms
    edge --> graphapi
    perms --> graphapi
    scheduler --> runner
    runner --> fieldsplit
    runner --> jobclient
    fieldsplit --> jobclient
    jobclient --> graphapi
    graphapi --> http
    http --> fb
```

## Requests and errors

Every request goes through the CDK's `HTTPSession`, which adds the OAuth token
and retries failed requests. The connector adds two layers on top:

- `GraphAPIClient.request` handles Facebook's rate-limit error (code 613), which
  can come back as an HTTP error or inside a 200 response. It waits a random
  time between half of a cap and the cap, then sends the request again. The cap
  starts at 10 s and doubles after each rate-limited attempt, up to 300 s. After
  an hour of waiting in total, it raises `RateLimitWaitExceededError`, which
  fails the capture. That error is deliberately not an `HTTPError` or a
  `FacebookAPIError`, so the insights job runner can't mistake a rate limit for
  a job Facebook refuses to run.
- `EdgeClient` gives the CDK a `should_retry` callback for server errors on edge
  requests. It allows up to 15 retries, and it halves the request's `limit`
  (down to 1) when Facebook's message suggests the page was too large. The
  callback reads the error's body itself instead of using
  `parse_facebook_error`. Insights results downloads pass a callback that stops
  retrying when Facebook refuses the download as too much data, so the job can
  split (see [When a job fails](#when-a-job-fails)). It retries any other
  server error without a limit. Other insights requests pass no callback, so
  the CDK retries their server errors without a limit too.

Each task sends one edge request at a time, and nothing else limits how many
edge requests run at once.

Every method that sends a request takes the caller's logger, from the fetch
functions down to `GraphAPIClient.request`. The fetch functions pass the logger
the CDK gives each binding, so a line about a retry or a wait names the binding
that sent the request.

`PermissionManager` looks up the user's roles on each account and leaves
`ad_account` fields that need `MANAGE` or `business_management` out of the
request. If the lookup fails, it treats the user as having no roles. If an edge
request still fails with a permission error that names `owner` or
`funding_source_details`, `EdgeClient` drops that field and sends the request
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
Facebook sometimes refuses to send a finished job's results with an HTTP 500
saying "Please reduce the amount of data you're asking for", even for a page of
1 row. The download stops at the first refusal, and the job splits right away.
Every request asks for one row per day (`time_increment=1`). A job that hasn't
finished after an hour counts as failed. The poll interval, the timeout, the
page sizes, the lookup window, and the retries of a failed status check are set
in `insights/job_client.py`.

### Date ranges

- The incremental task (`fetch_changes_insights`) sends its cursor's date as
  `since` and today's date as `until`. On its first pass of each UTC day, it
  moves `since` back `insights_lookback_window` days (28 by default), because
  Facebook keeps updating a day's metrics for up to 28 days. It emits the whole
  range's documents before it moves the cursor, so a restart repeats the whole
  range.
- When the incremental task's cursor is more than `INSIGHTS_CATCH_UP_DAYS` (7)
  days old, it catches up before the first pass of the day. Each call reads the
  7 oldest days the first pass would read, moves the cursor forward 7 days, and
  returns. Each chunk starts the day after the previous one ended, and every
  day a chunk reads is past the lookback, so the first pass won't read it
  again. Once the cursor is 7 days old or newer, the first pass of the day
  reads the rest.
- The backfill task (`fetch_page_insights`) sends one day as `since` and the
  next day as `until`, then moves forward one day, from `start_date` up to the
  cutoff.

Custom insights use the top-level `start_date` and `insights_lookback_window`.
The fields with those names in each custom insight's config have no effect.

### The scheduler

`resources.py` creates one `InsightsScheduler` for the whole capture, and every
insights binding shares it, including custom insights. The scheduler creates
an account's semaphore when the first `fetch_insights` call for that account
starts. Each call to `fetch_insights` handles one binding's date range for one
account:

1. `fetch_insights` is an async generator. It starts with one job for the whole
   account.
2. It runs each job in its own asyncio task, which this doc calls a job task, up
   to `MAX_PENDING_PER_FETCH` (100) per call. A job task runs one job with
   `JobRunner.run`, and holds an account slot while it submits, polls, and
   downloads. Each account has `MAX_CONCURRENT_JOBS` (100) account slots, which
   all of its insights bindings share. A capture with 6 accounts can run 600
   jobs at once. While a job task downloads results, it also holds one of the
   capture's download slots (`MAX_CONCURRENT_DOWNLOADS`, 60).
3. A job task puts each row it downloads into the call's results queue, which
   holds up to `RESULT_QUEUE_MAX_SIZE` (100) items. When the queue is full, the
   job task waits and keeps its download slot, so downloads go no faster than
   rows are emitted. After its last row, the job task puts a `JobFinished`
   message, or a `JobFailed` message if the job raised.
4. The generator takes items off the queue in order. It passes rows to its
   caller, and for each `JobFinished` it queues the jobs that the finished job
   split into, if any.
5. When a `JobFailed` message arrives, the generator raises the job's error,
   which fails the capture. The generator's `finally` block cancels the call's
   remaining job tasks, so they stop however the generator stops, including when
   its caller closes it early.

Here's one job's life in a `fetch_insights` call. The shaded areas show when
the job holds each kind of slot.

```mermaid
sequenceDiagram
    participant gen as fetch_insights generator
    participant queue as Results queue<br/>(up to 100 items)
    participant task as Job task
    participant fb as Facebook

    gen->>task: start the job
    rect rgb(232, 240, 254)
        Note over queue,fb: Holds an account slot (100 per account)
        task->>fb: submit the job
        loop until Facebook finishes the job
            task->>fb: check its status
        end
        rect rgb(254, 243, 224)
            Note over queue,fb: Also holds a download slot (60 per capture)
            loop each page of results
                task->>fb: request the page
                fb-->>task: up to 100 rows
                task->>queue: add each row, waiting while the queue is full
                queue-->>gen: next row, passed on to the caller
            end
        end
    end
    task->>queue: JobFinished, or JobFailed if the job raised
    queue-->>gen: JobFinished or JobFailed
```

### When a job fails

| Failure | What the job runner does |
|---|---|
| Rate limited (code 613) | Nothing. `GraphAPIClient` waits it out before the runner sees it. |
| Data-limit error (code 100, subcode 1487534), or code 1 with "Please reduce the amount of data you're asking for" | Splits the job right away. |
| Another Facebook error, a failed or skipped job, or a timeout | Submits the job again, up to `MAX_RETRIES` (3) attempts in all, then splits it. |
| An `HTTPError` without a Facebook error in it | Raises, which fails the capture, so a network problem is never mistaken for Facebook refusing a request. |

A split narrows the job by entity first:

- An account job asks Facebook which campaigns have insights in the date range
  or the 29 days before it. It splits them into two jobs with half each.
- A job for several campaigns, ad sets, or ads splits its list in half.
- A job for one campaign looks up its ad sets, and a job for one ad set looks up
  its ads. Either one splits what it found into two jobs with half each.
- A job for one ad can't be narrowed by entity, so it splits its date range
  into two jobs for the same ad. Facebook's `until` is inclusive, so a job for
  2024-01-01 to 2024-01-10 splits into 2024-01-01 to 2024-01-05 and 2024-01-06
  to 2024-01-10. The [Ad Account Insights reference](https://developers.facebook.com/docs/marketing-api/reference/ad-account/insights/)
  defines `until` as "to the beginning midnight of the following day". Each half retries on its own and splits again if it keeps
  failing.
- A job for one ad and one day can't be narrowed any further, so the runner
  hands it to `FieldSplitter`, which splits its fields instead.

The date split comes before the field split because a field split holds every
part's rows until its last part finishes, and a field it drops is missing from
every day of its range. A job split by date downloads one page at a time like
any other job.

When a lookup finds only one entity, the split makes one job. When it finds
none, the split makes no jobs, because there's no data to request. A lookup row
whose ID is missing, null, or empty fails the capture. The lookups run in the
same job task as the failed job, so they hold its account slot.

A field split (`FieldSplitter.run`) halves the list of fields until each part
succeeds, and every part keeps the key fields. A field that fails
`MAX_FIELD_LEAF_RETRIES` (2) times on its own is dropped and logged, and the
day's documents go out without it. A part's fields also count as dropped
when it returns no rows while another part returns rows. Nothing in the
documents marks a dropped field, so the "Incomplete data" warning is the only
record of it. If every field fails, or Facebook returns a row without one of the
key columns, the field split raises `CannotSplitFurtherError` instead of letting
the cursor move past data it didn't get. The parts run one after another inside
the job's account slot, and each part holds a download slot only while it
downloads. Their rows stay in memory until every part has finished and the parts
are merged on the model's full primary key.

Here's an example of one account job for two days splitting. Every failure in
it is the data-limit error, so each failed job splits right away. Every box is a
separate Facebook job. The two parts in the dashed group run one after another
inside the account slot of ad Y's job for day 2. A job that splits frees its
account slot, and the generator runs the new jobs alongside the call's other
jobs, up to the limits above.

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
    adY["Ad Y<br/>fails, so its dates are split"]
    adYday1["Ad Y, day 1<br/>succeeds"]
    adYday2["Ad Y, day 2<br/>fails, so its fields are split"]
    subgraph fieldsplit["Field split: parts run one after another in day 2's account slot"]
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
    adY --> adYday1
    adY --> adYday2
    adYday2 --> part1
    adYday2 --> part2

    style fieldsplit stroke-dasharray: 5 5
```

## Memory

- Insights rows that have been downloaded and parsed but not yet emitted:
  - A job that's downloading holds the page it's handing over.
    `InsightsJobClient._fetch_rows` drops each page before it requests the next
    one, so a job never holds two. Downloads and entity lookups both page
    through that loop.
  - Up to one page of rows waits in each `fetch_insights` call's results
    queue. A job task gives up its download slot once its last row is in the
    queue, so the download limit doesn't cover these rows.
  - A field split holds every finished part's rows until the split finishes.
    It only runs for one ad and one day, so it holds at most one day of rows
    for one ad.
  - Apart from field splits, downloaded rows that haven't been emitted come to
    about 60 pages plus one page per running call, or about 100 MiB plus
    1.7 MiB per call.
- A parsed insights row takes about four times its JSON size. In a local
  benchmark with synthetic rows of about 3.8 KiB of JSON, a parsed row took
  about 17 KiB, so a page of 100 rows took about 1.7 MiB. With 6 accounts and
  100 jobs per account downloading at once, memory reached the 1 GiB connector
  limit, which is why downloads are limited across the capture.
- `EdgeClient.fetch_all` holds its previous page while it requests the
  next one, but each task has only one edge request in flight.
- Documents don't pile up in memory between checkpoints, because the CDK writes
  them to a temporary file once they pass 1 MB.

## Rules to keep

- An insights cursor must never move past data the connector didn't get.
  Unrecoverable insights failures raise instead of returning fewer rows, and the
  field split checks every row for its key columns before merging its parts.
- A rate-limited request is never a failed request. Treating one as a failure
  would split jobs and send even more requests while Facebook is limiting them.
- Only Facebook's own error responses count as Facebook refusing a request.
  Transport errors propagate.
- The field-split join key is the model's full primary key, including the
  breakdown columns that Facebook returns without being asked for them. Joining
  on fewer columns would merge different breakdown rows into one document.
- Snapshots list accounts one at a time.
- Clients log with the logger their caller passes in, so every line names the
  binding it's for.
- A `fetch_insights` call cancels its jobs however it stops. A job left running
  for a caller that's gone would wait forever for room in the call's results
  queue, holding its account slot and a download slot.
- Every job task puts exactly one `JobFinished` or `JobFailed` message after its
  last row, unless `fetch_insights` cancelled it. `fetch_insights` counts those
  messages to know when it's done, so a job task that ended without one would
  leave it waiting forever. A job that raises `CancelledError` without being
  cancelled puts a `JobFailed`.
- A job holds a download slot only while it downloads, never while it submits
  or polls, because polling can take minutes.
- No job waits for a download slot while it holds one. If enough jobs did that
  at once to fill every slot, each would wait forever for a slot another holds.

## Tests

- `tests/unit` has one file per module it tests, named after the module, such
  as `test_runner.py` for `insights/runner.py`.
- `tests/integration/test_scheduler.py` drives
  `InsightsScheduler.fetch_insights` against `MockHTTPSession` from
  `tests/factories/http.py`. The mock answers without giving control back to the
  event loop, so jobs in these tests only overlap when one waits for room in the
  results queue. A test of concurrency has to give the mock a handler that waits
  on something, such as an `asyncio.Event`.
- `tests/e2e` compares the spec and discover output with snapshots.
