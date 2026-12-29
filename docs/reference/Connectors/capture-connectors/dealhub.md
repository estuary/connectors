---
description: Capture DealHub CPQ data with Estuary's connector, including quotes, quote line items, users, catalog versions, and products, using API token authentication.
---

# DealHub

This connector captures data from DealHub CPQ into Estuary collections.

[DealHub](https://dealhub.io/) is a quoting platform (CPQ: configure, price, quote) for sales teams.

## Supported data resources

The following data resources are supported through the DealHub API:

* quotes: quote status, upgrade flag, and quote details where DealHub returns them
* line_items: one row per product line on each quote, with `dealhub_quote_id`
* users: user profiles and activation status
* versions: catalog versions in every status
* products: products, prices by currency, and attributes from ACTIVE versions

By default, each resource is mapped to an Estuary collection through a separate binding.

DealHub has no modification timestamp or changed-since filter, so every resource is refreshed in full on each sync: once a day by default for quotes and line_items, and hourly for the others. Each collection is keyed on `/_meta/row_id`, the document's position in the snapshot. When a snapshot has fewer rows than the last one, the rows past the new end are deleted.

The quotes and line_items resources make one detail request per quote each. DealHub may call your CRM for each of those requests, so the connector sends at most one every two seconds, across both resources. A sync of both takes at least four seconds per quote, or about 1.8 hours for 1,600 quotes, and longer if DealHub refuses some of them. Keep the interval for those bindings well above that time.

Some quotes are refused by DealHub's detail endpoint, and some drafts that need an upgrade come back without details. The connector reads refused quotes once more at the end of the sync, at least five minutes later. If DealHub still refuses them, it keeps their list fields and sets `details_available` to `false`, and they have no line items. If DealHub stops returning details for a quote, that quote's existing line items are removed from the collection. If DealHub refuses, or answers "not found" for, every quote in an account with 10 or more quotes, the sync fails instead of replacing the stored rows, since that points at the token's permissions. An account with only drafts that need an upgrade syncs normally. The sync also fails, and keeps the stored rows, if DealHub refuses clearly more quotes than in the last good sync (over 5 more, or over 5% of all quotes if that is higher), newly refuses more than half of them, returns an empty quote list when the last sync had rows, or no longer returns any line items because of refusals or needed upgrades. These are usually temporary. If DealHub confirms that the change is lasting, backfill the binding with a dataflow reset to accept it. A quote deleted while a sync is running is skipped.

If DealHub's requests for one quote keep failing with server errors or timeouts while it returns other quotes, the sync fails. After three failed syncs in a row on the same quote, the next sync finishes without it, and the logs show a warning with its ID to send to DealHub support. In quotes, it keeps its list fields with `details_available` set to `false`. In line_items, its rows are removed. Every sync tries the quote again, so its data comes back once DealHub returns it. The sync still fails if DealHub returns no quote's details at all, if 12 or more quotes newly fail, or if no line items would be left. Don't backfill with a dataflow reset while a quote is failing: the collection would stay empty for several more syncs.

When a sync fails, the stored rows stay as they were, and the next attempt waits: one hour after the first failure, then two, four and so on, up to 16 hours or the binding's interval, whichever is shorter. With a schedule, the limit is 16 hours.

### Schedules

To start syncs at a set time, give a binding a `schedule`: a cron expression in UTC. For example, `0 23 * * *` starts a sync every day at 23:00 UTC. The time doesn't follow daylight saving changes. The binding's interval is then not used.

A new binding still syncs once right away. Adding a schedule to a capture that is already running keeps its data, and the next sync starts at the next scheduled time. If a sync is still running at a scheduled time, or the capture was stopped, one sync starts as soon as it can, however many times were missed. Give quotes and line_items the same schedule, and leave more time between their syncs than a sync of both takes. Otherwise, the connector's daily restart can cut a long sync off, and it starts over. Publishing a change to the capture while a sync is running stops that sync.

## Prerequisites

* A DealHub API token. A DealHub CPQ administrator can generate one under **System Settings > API Settings**.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification files.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the DealHub source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials/credentials_title`** | Credentials Title | Set to `API Key`. | string | Required |
| **`/credentials/access_token`** | API Token | Your DealHub API token. A DealHub CPQ administrator can generate one under System Settings > API Settings. | string | Required |
| `/advanced/base_url` | Base URL | DealHub API host, as an https:// URL. Leave as is unless DealHub support says otherwise. | string | `https://api.dealhub.io` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Resource in DealHub from which collections are captured. | string | Required |
| `/interval` | Interval | Interval between data syncs. Discovery sets `P1D` for quotes and line_items; set it yourself if you write the specification by hand. Not used when a schedule is set. | string | `PT1H` |
| `/schedule` | Schedule | When to start each sync, as a cron expression in UTC. Leave empty to use the interval. | string | |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-dealhub:v1
        config:
          credentials:
            credentials_title: API Key
            access_token: <secret>
    bindings:
      - resource:
          name: quotes
          interval: P1D
        target: ${PREFIX}/quotes
      - resource:
          name: line_items
          interval: P1D
        target: ${PREFIX}/line_items
      - resource:
          name: users
        target: ${PREFIX}/users
      - resource:
          name: versions
        target: ${PREFIX}/versions
      - resource:
          name: products
        target: ${PREFIX}/products
```
