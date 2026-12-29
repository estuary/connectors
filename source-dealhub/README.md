# DealHub CPQ capture

See [connector documentation](../docs/reference/Connectors/capture-connectors/dealhub.md) for setup and configuration.

The connector takes a full snapshot of each collection every hour by default, or once a day for quotes and line_items.

| Collection | Contents |
| --- | --- |
| quotes | Quote status, upgrade flag, and available details |
| line_items | One row per product line on each quote, with `dealhub_quote_id` |
| users | User profiles and activation status |
| versions | Catalog versions across all statuses |
| products | Products, prices by currency, and attributes from ACTIVE versions |

## How it works

Start in `models.py` for the configuration, saved state and response shapes. `__init__.py` handles discovery, validation and opening the capture. `resources.py` sets up authentication and connects each collection to its `snapshot_*` function in `api.py`. The CDK's `_binding_snapshot_task` owns row IDs, deletes and checkpoints, and `SyncRecorder` in `resources.py` records how each sync went.

Each collection is keyed on `/_meta/row_id`, the document's position in the snapshot. When a snapshot returns fewer rows than the last one, the connector deletes the rows past the new end.

## Authentication

Ask a DealHub CPQ administrator to generate an API token. Set `credentials.access_token` in the endpoint configuration. The connector sends it as a Bearer token. The default API host is `https://api.dealhub.io`. Set `advanced.base_url` to use another DealHub host. It must be an `https://` URL. `https://app.dealhub.io` is one alternate host; on 2026-12-11 it returned the same quotes as the default host for the same token.

## Quote details and limits

The connector lists quotes in pages of 50, then reads one quote's details at a time, starting a request at most every two seconds. The quotes and line_items snapshots share that limit. Each detail read makes DealHub call the customer's CRM about ten times, and faster reads used up a customer's CRM request limit, so DealHub asked for this pace. A sync of both collections takes at least four seconds per quote, about 1.8 hours for 1,600 quotes, plus four more for each refused quote. Retries after a rate limit (HTTP 429) or server error keep to the same pace. When a connection drops or gets no answer within a minute, the CDK can send the request up to 16 times without the two-second wait. A quote that gets only server or connection errors for five minutes is set aside and read again after the others. If it still fails then, the snapshot fails and names the quote, because a server error doesn't say the quote's details are gone. Twelve quotes set aside fail it early. A quote that fails sync after sync doesn't fail it for good (see [Quotes that keep failing](#quotes-that-keep-failing)). It requests `summary`, `approvals`, `answers`, and `deal_room_info`. The line_items collection makes a second request per quote for `line_items` alone. Each interval, the two collections together make about two detail requests per quote, and each reads the whole quote list, so the list is read twice. A line item's `id` is unique only within its quote. DealHub returned HTTP 400 with error code 10 for every tested request using the `info` or `all` feature, so the connector omits both.

Some quotes return that same error for every detail feature. Its message only says "Something went wrong. Try again or contact DealHub support.", so the connector reads those quotes once more after the rest of the list, at least five minutes after the refusal, so a short outage can pass. If DealHub still refuses a quote, the connector preserves its list fields, sets `details_available` to `false`, and logs the total once per snapshot. Successful detail reads set the flag to `true`. Quotes that were read again come last in both collections. Quotes refused twice have no line items, and the line_items snapshot logs their count once. If DealHub refuses, or answers "not found" for, every listed quote and there are at least 10, the snapshot fails instead of replacing the stored rows, since that points at the token's permissions rather than single quotes. The exception is when every refused quote is a draft marked as needing an upgrade and at most half of the list is "not found". An account that holds only drafts marked as needing an upgrade syncs normally. An account with fewer than 10 quotes doesn't fail that check, so one whose only quotes are refused drafts still captures the other collections.

Two more checks protect stored rows, because error code 10 doesn't tell a temporary failure from a lasting one. The snapshot fails when DealHub refuses over 5 more quotes than in the last good sync, or over 5% of the list if that is higher. If the list has grown since then, that many more are allowed on top, since new quotes have nothing stored to lose. In an account with at least 10 quotes, it also fails when more than half are refused without being marked as needing an upgrade, unless that was already so in the last good sync, or there are no more of them than then plus the growth of the list. Every attempt then fails until the count comes down. If DealHub really refuses those quotes for good, a backfill with a dataflow reset accepts it, since it clears the earlier counts and the rows. It doesn't help when no quote at all can be read. Both checks compare counts, not quotes. So if refused quotes are deleted and an outage then refuses about as many others, the sync passes, and those lose their details or line items until the next good sync. State from an image that didn't save the counts only gets the second check on its first sync.

The line_items snapshot also fails, at any account size, if quotes were refused or marked as needing an upgrade, no other quote has line items, and the last snapshot had rows. If every listed quote answers "not found", the snapshot fails whatever the count, since the list was just read.

A draft that needs an upgrade (`quote_upgrade_required` is `true`) can instead get HTTP 200 with only its ID, status and upgrade flag, or with an empty list of line items. It has no details or line items in the collections, like a refused quote, but it isn't read again and doesn't count as refused in the checks above. If a response has no `line_items` field and the flag is not set, the line_items snapshot fails, since reading it as "no line items" would delete the quote's stored rows. The quotes snapshot treats a response with none of the requested parts and no flag as refused. A `false` flag does not mean details are available: every quote refused with error code 10 on 2026-12-17 had it set to `false`.

An empty quote list fails the quotes and line_items snapshots when their last snapshot had rows, instead of deleting every stored row. If every quote really was deleted, backfill the two bindings with a dataflow reset. A backfill alone leaves the old rows in the collections.

A quote deleted after the list is read gets HTTP 400 with the plain-text body `Entity (ID = ...) not found.` from the detail endpoint. The connector skips that quote in both quotes and line_items and logs the count once per snapshot.

line_items rows are keyed by position, not by quote. When a quote becomes refused or is deleted, its line items drop out of the snapshot, the later rows shift up, and the rows past the new end are deleted.

DealHub provides neither a modification timestamp nor a changed-since filter. The connector reads the whole quote list before any details. Quotes created or deleted while the offset pages are being read can shift the results: a quote listed twice is kept once, and the next snapshot picks up one that was skipped. DealHub accepts offsets through 10,000, so a snapshot can read at most 10,050 quotes. If DealHub reports more, the quotes and line_items snapshots both fail before committing any documents or deletes. The offset advances by the number of rows received, so a page shorter than its limit skips nothing. DealHub has not sent one with more results to come: on 2026-12-23 every such page was full, and a limit above the maximum (50 for quotes, 1,000 for products) got HTTP 400. A page that reports more results but has no rows fails the snapshot instead of looping. The products pages work the same way.

users and versions have no paging. DealHub's [API reference](https://developers.dealhub.io/reference/getusers) says the users request returns all users, and on 2026-12-23 it ignored `limit`, `offset` and `page`. That test account has only 10 users, so it can't show whether a large list is cut off.

## Quotes that keep failing

One quote whose requests always get server errors or time out would otherwise block quotes and line_items for good. When such a quote fails its second read, the connector reads another quote that DealHub returned earlier in that sync. If DealHub returns that one too, the failure counts for the quote, and the sync fails after the other quotes to read again. If it doesn't, that is an outage: the sync fails at once and the failure doesn't count. If the other quote took over ten seconds, an outage may have ended in the meantime, so the failing quote is read once more first.

Each collection keeps its own counts in `sync_history.failing_quotes`, so they survive restarts. After three failed syncs in a row on the same quote, the next sync finishes without it: the quotes collection keeps its list fields with `details_available` set to `false`, the line_items collection has no rows for it, and a warning names its ID. These quotes don't count as refused. Every sync still reads the quote, at the end, so it recovers by itself. Its count is cleared when DealHub returns it, refuses it twice or no longer finds it. A failed sync that didn't get to the quote leaves its count as it was.

With the waits after failed syncs, that takes seven hours plus the time of the syncs. It is less if the binding's interval is under four hours, and more if other failures came just before. A sync still fails, however often, when:

- 12 quotes without three failed syncs behind them are set aside.
- DealHub returned no other quote with its details or line items in that sync, as in an account with one quote, or where all the others are refused or need an upgrade.
- No line items are left and the last line_items snapshot had rows. The error then names the failing quotes.

So an outage of every quote always fails the sync. One that affects the same few quotes in all those syncs looks the same as broken quotes, and those lose their details or line items until the next good sync.

A backfill clears the counts. With a dataflow reset, the collection then stays empty until the quote has failed three more syncs, and with 12 or more broken quotes it can't fill again until DealHub fixes some. Images from before this check can't load state with a count in it, so don't go back to one while a quote is failing.

## Schedules

Each binding can have a `schedule`, a cron expression in UTC, instead of its interval. The field has the same name as in the CDK's `ResourceConfigWithSchedule`, but that class starts a backfill at each scheduled time, which would clear the row count that deletes depend on and the `sync_history` described below. Here a schedule only changes when the next snapshot starts, and the saved state stays.

A new binding syncs once at once, then at its scheduled times. Adding or changing a schedule on a capture that has synced starts no sync before the next scheduled time. The connector saves the schedule and when it first saw it in `schedule_state`, so that times before then don't count as missed. If the capture was stopped or still syncing at one or more scheduled times, it syncs once as soon as it can.

The CDK restarts a capture 24 hours after it started, and cancels a snapshot still running 30 minutes later. To keep that away from a long scheduled sync of quotes or line_items, the capture restarts itself one minute before the sync if it has been running for over an hour and isn't reading quotes. The sync then has almost a full day. Give quotes and line_items the same schedule: when one of them is being read as the other is due, the capture can't restart, and the daily restart can cut the second one off. Publishing a change to the capture also restarts it, and still cancels a running snapshot, which then starts over at once unless the change was to its schedule.

## Failed syncs

An error stops the capture, and the runtime starts it again at once. The CDK saves a snapshot's time only when it succeeds, so it would then read every quote again immediately. To prevent that, the connector saves the time and number of failures in `sync_history`, next to the CDK's snapshot state, before it raises the error, and waits up to ten minutes for Flow to store it. The next attempt waits an hour after the first failure, then two, four and so on, up to 16 hours or the binding's interval, whichever is shorter. With a schedule, the limit is 16 hours, and the next attempt doesn't wait for the next scheduled time. A failed sync is never recorded as a good one. A backfill clears the record, so the next attempt starts at once. Don't use one without a dataflow reset to retry sooner: it also turns off the checks above and leaves old rows in the collection. The CDK retries server errors on every other request without giving up, so those don't count as failed syncs.

When one binding fails while another is reading quotes, the error is logged at once but stops the capture only after that read is done, so hours of paced reads aren't lost. The CDK's daily restart still cancels a snapshot that is running 30 minutes later, and that snapshot starts over.

## Local preview

The local capture in `test.flow.yaml` reads `config.yaml` from this directory and has no bindings. The committed file holds a placeholder token, which is enough for the spec and discover snapshot tests because they make no API calls. To preview against a real account, put a token in a copy of the file outside the repository and point a flow.yaml at it, then run `flowctl preview --source <that flow.yaml>`.
