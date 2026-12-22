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

Start in `models.py` for the configuration and response shapes. `__init__.py` handles discovery, validation and opening the capture. `resources.py` sets up authentication and connects each collection to its `snapshot_*` function in `api.py`. The CDK's `_binding_snapshot_task` owns row IDs, deletes and checkpoints.

Each collection is keyed on `/_meta/row_id`, the document's position in the snapshot. When a snapshot returns fewer rows than the last one, the connector deletes the rows past the new end.

## Authentication

Ask a DealHub CPQ administrator to generate an API token. Set `credentials.access_token` in the endpoint configuration. The connector sends it as a Bearer token. The default API host is `https://api.dealhub.io`. Set `advanced.base_url` to use another DealHub host. It must be an `https://` URL. `https://app.dealhub.io` is one alternate host; on 2026-12-11 it returned the same quotes as the default host for the same token.

## Quote details and limits

The connector lists quotes in pages of 50, then reads one quote's details at a time, starting a request at most every two seconds. The quotes and line_items snapshots share that limit. Each detail read makes DealHub call the customer's CRM about ten times, and faster reads used up a customer's CRM request limit, so DealHub asked for this pace. A sync of both collections takes at least four seconds per quote, about 1.8 hours for 1,600 quotes, plus four more for each refused quote. Retries after a rate limit (HTTP 429) or server error keep to the same pace, and one quote gets ten attempts at a server error before the snapshot fails. It requests `summary`, `approvals`, `answers`, and `deal_room_info`. The line_items collection makes a second request per quote for `line_items` alone. Each interval, the two collections together make about two detail requests per quote, and each reads the whole quote list, so the list is read twice. A line item's `id` is unique only within its quote. DealHub returned HTTP 400 with error code 10 for every tested request using the `info` or `all` feature, so the connector omits both.

Some quotes return that same error for every detail feature. Its message only says "Something went wrong. Try again or contact DealHub support.", so the connector reads those quotes once more after the rest of the list, at least five minutes after the refusal, so a short outage can pass. If DealHub still refuses a quote, the connector preserves its list fields, sets `details_available` to `false`, and logs the total once per snapshot. Successful detail reads set the flag to `true`. Refused quotes come last in both collections. They have no line items, and the line_items snapshot logs their count once. If DealHub refuses, or answers "not found" for, every listed quote and there are at least 10, the snapshot fails instead of replacing the stored rows, since that points at the token's permissions rather than single quotes. It also fails when DealHub refuses more than half of the listed quotes and neither the list nor the detail response marks them as needing an upgrade, since that looks like an outage. With fewer than 10 quotes, it only logs a warning, so a small account whose only quotes are refused drafts still captures the other collections. The line_items snapshot does fail at any size if quotes were refused, no other quote has line items, and the last snapshot had rows. If every listed quote answers "not found", the snapshot fails whatever the count, since the list was just read.

A draft that needs an upgrade (`quote_upgrade_required` is `true`) can instead get HTTP 200 with only its ID, status and upgrade flag. The connector treats it like a refused quote in both collections, without reading it again. If a response has no `line_items` field and the flag is not set, the line_items snapshot fails, since reading it as "no line items" would delete the quote's stored rows. The quotes snapshot treats a response with none of the requested parts and no flag as refused. A `false` flag does not mean details are available: every quote refused with error code 10 on 2026-12-17 had it set to `false`.

An empty quote list fails the quotes and line_items snapshots when their last snapshot had rows, instead of deleting every stored row. If every quote really was deleted, backfill the two bindings with a dataflow reset. A backfill alone leaves the old rows in the collections.

A quote deleted after the list is read gets HTTP 400 with the plain-text body `Entity (ID = ...) not found.` from the detail endpoint. The connector skips that quote in both quotes and line_items and logs the count once per snapshot.

line_items rows are keyed by position, not by quote. When a quote becomes refused or is deleted, its line items drop out of the snapshot, the later rows shift up, and the rows past the new end are deleted.

DealHub provides neither a modification timestamp nor a changed-since filter. The connector reads the whole quote list before any details. Quotes created or deleted while the offset pages are being read can shift the results: a quote listed twice is kept once, and the next snapshot picks up one that was skipped. DealHub accepts offsets through 10,000, so a snapshot can read at most 10,050 quotes. If DealHub reports more, the quotes and line_items snapshots both fail before committing any documents or deletes. A page that reports more results but cannot advance the offset (a limit of 0 or less, or no rows) also fails the snapshot instead of looping. The products pages have the same check.

## Local preview

The local capture in `test.flow.yaml` reads `config.yaml` from this directory and has no bindings. The committed file holds a placeholder token, which is enough for the spec and discover snapshot tests because they make no API calls. To preview against a real account, put a token in a copy of the file outside the repository and point a flow.yaml at it, then run `flowctl preview --source <that flow.yaml>`.
