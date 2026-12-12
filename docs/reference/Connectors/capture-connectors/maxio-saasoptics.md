---
description: Use the Maxio Core connector to capture accounts, customers, contracts, transactions, invoices, items, payments and revenue entries from Maxio Core, formerly SaaSOptics.
---

# Maxio Core

This connector captures data from Maxio Core, formerly SaaSOptics, through the [Maxio Core API](https://docs.maxio.com/getting-started/maxio-platform-basics/important-concepts/get-started-with-the-maxio-core-api) into Estuary collections. Maxio Advanced Billing, formerly Chargify, is a separate product with its own API, and this connector doesn't capture it.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| accounts | Full refresh |
| customers | Incremental |
| contracts | Incremental |
| transactions | Incremental |
| invoices | Incremental |
| items | Incremental |
| payments | Incremental |
| revenue_entries | Incremental |

By default, each resource is mapped to an Estuary collection through a separate binding. Records deleted in Maxio Core are captured as deletions.

:::tip
Customers are captured as they change. As a safeguard against any change that doesn't update a customer's last-modified time, the `customers` binding also re-reads every customer weekly, on Sundays at 06:00 UTC. Change the binding's schedule to re-read them more or less often.
:::

### Limitations

- A change is captured 5 to 10 minutes after it is made at the default interval.
- An invoice that Maxio Core holds without a change timestamp is captured only when the `invoices` binding is backfilled. One created afterwards is not captured until the next backfill.
- For the other resources, records without a change timestamp are not captured. The connector logs a warning at the end of a backfill when a resource holds any.

## Prerequisites

- The Core API add-on, which Maxio Support enables per account.
- A Core API token, created under **Admin > API Tokens** on the **Core API** tab, by a user with at least the Report User role.
- Your account URL: the address you open Maxio Core at, up to and including the namespace, such as `https://<server>.saasoptics.com/<namespace>/`.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Maxio Core source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/account_url`** | Account URL | The address you open your Maxio Core account at, up to and including its namespace. | string | Required |
| **`/credentials/credentials_title`** | Authentication | Name of the credentials set. Set to `API Token`. | string | Required |
| **`/credentials/access_token`** | API Token | Maxio Core API token, created under Admin > API Tokens on the Core API tab. | string | Required |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Records last changed before this date are not backfilled. If left blank, all records are backfilled. | string | |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. | string | PT5M, or PT1H for `accounts` |
| `/schedule` | Schedule | Cron schedule for re-reading every record of the resource. | string | `0 6 * * 0` for `customers` |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-maxio-saasoptics:v1
        config:
          account_url: https://<server>.saasoptics.com/<namespace>/
          credentials:
            credentials_title: API Token
            access_token: <secret>
    bindings:
      - resource:
          name: contracts
        target: ${PREFIX}/contracts
      - resource:
          name: customers
          schedule: "0 6 * * 0"
        target: ${PREFIX}/customers
      {...}
```
