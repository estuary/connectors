---
description: Capture Fleetio records into Estuary collections using your API key and account token.
---

# Fleetio

This connector captures data from [Fleetio](https://www.fleetio.com/) into Estuary collections. Fleetio is a fleet management platform for vehicles, maintenance, and operations.

## Supported data resources

The resource links open Fleetio’s shared guide to paginated lists.

| Resource | Capture method | Collection key |
|---|---|---|
| [`accidents`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`fuel_entries`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`issues`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`service_entries`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`expense_entries`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`purchase_orders`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`vehicle_assignments`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`submitted_inspection_forms`](https://developer.fleetio.com/docs/overview/pagination) | Incremental | `/id` |
| [`vehicles`](https://developer.fleetio.com/docs/overview/pagination) | Full refresh | `/_meta/row_id` |
| [`contacts`](https://developer.fleetio.com/docs/overview/pagination) | Full refresh | `/_meta/row_id` |
| [`parts`](https://developer.fleetio.com/docs/overview/pagination) | Full refresh | `/_meta/row_id` |

Each resource maps to a separate collection. The connector preserves Fleetio's fields and types, including the integer `id`, and adds Estuary's `_meta` metadata.
All resources default to a five-minute polling interval.

**Incremental resources** start with a backfill of records last updated on or after `start_date`. The connector saves progress after each page.
Subsequent syncs capture new and updated records using Fleetio's `updated_at` filters. Submitted inspection forms support these filters but omit `updated_at` from the response.
The connector allows about 61 seconds for recent updates to become readable. It saves progress only after reading every page in an update window.

**Full refresh resources** include vehicles, contacts, and parts. Fleetio omits archived records from these lists.
The connector reads each list in full on every sync so that archived or deleted records drop out of the snapshot.
When a snapshot changes, the connector emits every row, including unchanged rows. When nothing has changed, it emits no documents, except that the sync after a first capture or after a list grows emits every row once more.
The collection key is the row's position in the snapshot.

### Limitations

Fleetio's REST API has no deleted-record feed. Incremental resources miss hard deletes.
The connector does not capture child resources or separate streams of archived records.

## Prerequisites

- A Fleetio account with API access.
- An API key and account token from the **API Keys** page in Fleetio's settings.
- Permission to read each selected resource.

Your Fleetio plan determines whether you can access accidents and purchase orders.
Discovery omits resources that return HTTP 403. If an enabled binding returns 403, restore access or disable the binding before validating again.
If discovery or validation fails with HTTP 401, check your API key and account token.

The connector specifies [API version `2025-05-05`](https://developer.fleetio.com/blog/release-2025-05-05) in the `X-Api-Version` header.
It limits requests across resources to 40 per minute and respects `Retry-After` when Fleetio returns HTTP 429.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification files.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/account_token`** | Account Token | Fleetio account token. Treated as a secret. | string | Required |
| `/credentials/credentials_title` | Authentication Method | Set to `Private App Credentials`. | string | `Private App Credentials` |
| **`/credentials/access_token`** | API Key | Fleetio API key. Treated as a secret. | string | Required |
| `/start_date` | Start Date | Enter an RFC 3339 timestamp with a time zone. All incremental resources include records last updated at or after this time. Full refreshes ignore this setting. | string | `2010-01-01T00:00:00Z` |
| `/api_base_url` | API Base URL | Base URL for all requests, including permission checks. Include the `/api` path without a version number. | string | `https://secure.fleetio.com/api` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Choose a [supported resource](#supported-data-resources) that your API key can read. | string | Required |
| `/interval` | Interval | Time between syncs, expressed as an ISO 8601 duration. | string | `PT5M` |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-fleetio:v1
        config:
          account_token: <account-token>
          credentials:
            credentials_title: Private App Credentials
            access_token: <api-key>
          start_date: "2020-01-01T00:00:00Z"
    bindings:
      - resource:
          name: accidents
          interval: PT5M
        target: ${PREFIX}/accidents
      - resource:
          name: vehicles
          interval: PT5M
        target: ${PREFIX}/vehicles
      - resource:
          name: contacts
          interval: PT5M
        target: ${PREFIX}/contacts
      - resource:
          name: parts
          interval: PT5M
        target: ${PREFIX}/parts
```
