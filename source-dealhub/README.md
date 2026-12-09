# DealHub CPQ capture

The connector takes a full snapshot of each collection every hour by default.

| Collection | Contents |
| --- | --- |
| quotes | Quote status, upgrade flag, and available details |
| line_items | One row per product line on each quote, with `dealhub_quote_id` |
| users | User profiles and activation status |
| versions | Catalog versions across all statuses |
| products | Products, prices by currency, and attributes from ACTIVE versions |

Each collection is keyed on `/_meta/row_id`, the document's position in the snapshot. When a snapshot returns fewer rows than the last one, the connector deletes the rows past the new end.

## Authentication

Ask a DealHub CPQ administrator to generate an API token. Set `credentials.access_token` in the endpoint configuration. The connector sends it as a Bearer token. The default API host is `https://api.dealhub.io`. Set `advanced.base_url` to use an alternate DealHub host such as `https://app.dealhub.io`.

## Quote details and limits

The connector lists quotes in pages of 50 and requests details for up to five quotes concurrently per collection, so the quotes and line_items snapshots can send up to ten requests at once. It requests `summary`, `approvals`, `answers`, and `deal_room_info`. The line_items collection makes a second request per quote for `line_items` alone, so each snapshot makes about two detail requests per quote. A line item's `id` is unique only within its quote. DealHub returned HTTP 400 with error code 10 for every tested request using the `info` or `all` feature, so the connector omits both.

Some quotes return that same error for every detail feature. The connector preserves their list fields, sets `details_available` to `false`, and logs the total once per snapshot. Successful detail reads set the flag to `true`. Those quotes have no line items, and the line_items snapshot logs their count once. If DealHub refuses every quote, the snapshot fails instead of replacing the stored rows, since that points at the token's permissions rather than single quotes. The upgrade flag does not predict detail availability.

DealHub provides neither a modification timestamp nor a changed-since filter. The connector reads the whole quote list before any details. Quotes created or deleted while the offset pages are being read can shift the results: a quote listed twice is kept once, and the next snapshot picks up one that was skipped. DealHub accepts offsets through 10,000, so a snapshot can read at most 10,050 quotes. If DealHub reports more, capture fails before committing any documents or deletes from that quotes snapshot.

## Local preview

The local capture in `test.flow.yaml` reads `config.yaml` from this directory. The committed file holds a placeholder token, which is enough for the spec and discover snapshot tests because they make no API calls. To preview against a real account, put a token in a copy of the file outside the repository and point a flow.yaml at it, then run `flowctl preview --source <that flow.yaml>`.
