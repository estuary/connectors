---
description: Capture Lob mail pieces and supporting resources into Estuary collections using API key authentication and a configurable lookback for delivery updates.
---

# Lob

This connector captures data from [Lob](https://www.lob.com/) into Estuary collections. Lob provides APIs for creating, sending, and tracking direct mail.

:::note
Some resources depend on your Lob plan. Lob makes self mailers, snap packs, booklets and billing groups available to Enterprise edition accounts, and buckslips and cards require ordered inventory. Discovery omits any resource your account cannot access, so these appear only when your account has them.
:::

## Supported data resources

The connector supports the following resources through the [Lob API](https://docs.lob.com/):

| Resource | Replication mode | Collection key | Default interval |
|---|---|---|---|
| [`letters`](https://docs.lob.com/#tag/Letters/operation/letters_list) | Incremental with lookback | `/id` | `PT30M` |
| [`postcards`](https://docs.lob.com/#tag/Postcards/operation/postcards_list) | Incremental with lookback | `/id` | `PT30M` |
| [`checks`](https://docs.lob.com/#tag/Checks/operation/checks_list) | Incremental with lookback | `/id` | `PT30M` |
| [`self_mailers`](https://docs.lob.com/#tag/Self-Mailers/operation/self_mailers_list) | Incremental with lookback | `/id` | `PT30M` |
| [`snap_packs`](https://docs.lob.com/#tag/Snap-Packs/operation/snap_packs_list) | Incremental with lookback | `/id` | `PT30M` |
| [`booklets`](https://docs.lob.com/#tag/Booklets/operation/booklets_list) | Incremental with lookback | `/id` | `PT30M` |
| [`addresses`](https://docs.lob.com/#tag/Addresses/operation/addresses_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`templates`](https://docs.lob.com/#tag/Templates/operation/templates_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`campaigns`](https://docs.lob.com/#tag/Campaigns/operation/campaigns_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`buckslips`](https://docs.lob.com/#tag/Buckslips/operation/buckslips_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`cards`](https://docs.lob.com/#tag/Cards/operation/cards_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`uploads`](https://docs.lob.com/#tag/Uploads/operation/uploads_list) | Full refresh | `/_meta/row_id` | `PT1H` |
| [`billing_groups`](https://docs.lob.com/#tag/Billing-Groups/operation/billing_groups_list) | Full refresh | `/_meta/row_id` | `PT1H` |

Each available resource is mapped to a separate collection. Discovery checks access to every resource and omits those that return HTTP 403, HTTP 404, or HTTP 422 with an `error.code` ending in `_not_allowed`. Availability depends on your account and API key; HTTP 401 fails discovery as an authentication error, and other HTTP 422 responses also fail discovery.

API fields retain their original names and values, including nested objects, arrays, and nulls. Uploads retain their camelCase fields, such as `dateCreated` and `dateModified`. Estuary adds capture metadata under `_meta`.

## Replication behavior

### Mail pieces

The connector first backfills mail created from `start_date` up to a fixed cutoff. Backfills checkpoint progress by creation time. After an interruption, a backfill resumes at the later of the saved timestamp and your current `start_date`, including all mail created at that time. Polling for each mail resource starts only after its backfill has completed, so a slow or resumed backfill cannot overwrite a newer polled status.

Each poll reads mail created from `lookback_days` before the previous poll's upper bound through a new upper bound, bounded by `start_date`. The first poll uses the backfill cutoff as the previous upper bound. This retains the lookback across long backfills and outages, so mail in that window is read again for status changes even if it has since aged out. Polls trail the present by approximately 61 seconds, so newly created mail becomes eligible on a later poll.

Recent mail is captured again even when unchanged. These overlapping reads capture changes to tracking events, delivery dates, and statuses without relying on a modification timestamp. The collection key `/id` identifies each mail piece across polls.

Once caught up, status changes on mail older than `lookback_days` are not captured. Hard deletions are not captured. A record that becomes visible only after its creation window has been read and aged out of the lookback can also be missed. Increase `lookback_days` if you need to observe older mail. A new backfill is needed to refresh mail outside that window.

For a given mail volume, `lookback_days` multiplied by poll frequency sets API cost: longer lookbacks and shorter intervals require more API requests because each poll re-reads the whole window. Mail streams default to `PT30M` (every 30 minutes).

### Full refresh resources

The connector reads each full refresh resource in its entirety on every interval, without date filters. When its contents change, all rows are captured again, including unchanged rows. An unchanged resource may also be captured once more after the initial snapshot; subsequent identical snapshots are suppressed.

Uploads are read with a plain GET without query parameters and returned as a bare array. Other full refresh resources use paginated lists.

These collections use the positional key `/_meta/row_id`, which is managed by Estuary and is separate from Lob's `id`. When a snapshot shrinks, Estuary emits deletion records for trailing row positions so the collection reflects the current contents.

## Prerequisites

You need a Lob API key with read access to the resources you want to capture. Use a key beginning with `test_` for test data or `live_` for live data. The connector authenticates using HTTP Basic authentication with the API key as the username and an empty password.

## Configuration

You configure connectors in the Estuary web app or by editing the catalog specification. See [connectors](../../../concepts/connectors.md#using-connectors) to learn more.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| `/credentials/credentials_title` | Authentication Method | Set to `API Key`. | string | `API Key` |
| **`/credentials/api_key`** | API Key | Your secret Lob API key. | string | Required |
| `/start_date` | Start Date | Earliest mail creation time to capture, in RFC3339 format with a time zone. Does not restrict full refresh resources. | string | `2010-01-01T00:00:00Z` |
| `/lookback_days` | Lookback Days | Positive number of days of recent mail to read again on each poll. | integer | `30` |
| `/api_base_url` | API Base URL | Advanced override used for every API request, including discovery. Continuation URLs must remain on this origin and base path. | string | `https://api.lob.com/v1` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the Lob resource to capture. | string | Required |
| `/interval` | Interval | Time between polls, as a positive ISO 8601 duration. | string | `PT30M` for mail, `PT1H` for full refresh resources |

If you omit `interval` from a catalog binding, the connector uses the default for that resource. Rate limits can delay a poll. The connector waits for Lob's retry time and retries the same request.

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-lob:v1
        config:
          credentials:
            credentials_title: API Key
            api_key: <secret>
          start_date: "2010-01-01T00:00:00Z"
          lookback_days: 30
    bindings:
      - resource:
          name: letters
          interval: PT30M
        target: ${PREFIX}/letters
      - resource:
          name: uploads
          interval: PT1H
        target: ${PREFIX}/uploads
```
