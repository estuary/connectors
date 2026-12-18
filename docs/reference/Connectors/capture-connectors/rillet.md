---
description: Use the Rillet connector to sync customers, invoices, bills, journal entries, and other accounting data from Rillet using an API key.
---

# Rillet

This connector captures data from [Rillet](https://docs.api.rillet.com/docs/getting-started) into Estuary collections.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [accounts](https://docs.api.rillet.com/reference/list-all-accounts) | Full Refresh |
| [subsidiaries](https://docs.api.rillet.com/reference/list-all-subsidiaries) | Full Refresh |
| [products](https://docs.api.rillet.com/reference/list-all-products-1) | Full Refresh |
| [customers](https://docs.api.rillet.com/reference/list-all-customers-1) | Incremental |
| [contracts](https://docs.api.rillet.com/reference/list-all-contracts-1) | Full Refresh |
| [invoices](https://docs.api.rillet.com/reference/list-all-invoices-1) | Incremental |
| [invoice_payments](https://docs.api.rillet.com/reference/list-all-invoices-payments) | Incremental |
| [credit_memos](https://docs.api.rillet.com/reference/list-all-credit-memos) | Incremental |
| [vendors](https://docs.api.rillet.com/reference/list-all-vendors-1) | Incremental |
| [vendor_credits](https://docs.api.rillet.com/reference/list-all-vendor-credits) | Incremental |
| [bills](https://docs.api.rillet.com/reference/list-all-bills-1) | Incremental |
| [charges](https://docs.api.rillet.com/reference/list-all-charges) | Incremental |
| [reimbursements](https://docs.api.rillet.com/reference/list-all-reimbursements) | Incremental |
| [journal_entries](https://docs.api.rillet.com/reference/list-all-journal-entries) | Incremental |
| [bank_accounts](https://docs.api.rillet.com/reference/list-all-bank-accounts) | Full Refresh |
| [bank_transactions](https://docs.api.rillet.com/reference/list-all-bank-transactions) | Incremental |
| [tax_rates](https://docs.api.rillet.com/reference/list-all-tax-rates) | Full Refresh |
| [fields](https://docs.api.rillet.com/reference/get-fields) | Full Refresh |

By default, each resource is mapped to an Estuary collection through a separate binding.

## Prerequisites

To set up the Rillet source connector, you'll need a Rillet API key. Rillet has to enable API access for your organization before you can create one, so contact your Rillet team to turn it on. Once it's enabled, you can create and manage API keys on the [API access](https://app.rillet.io/settings/api-access) page of your organization settings.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Rillet source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials/access_token`** | API Key | Your Rillet API key. | string | Required |
| `/credentials/credentials_title` | Credentials Title | Name of the credentials set. Set to `API Key`. | string | `API Key` |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Incremental resources only capture records last updated after this date. Full refresh resources ignore it. If left blank, all history is captured. | string | |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. | string | PT5M for incremental resources, PT1H for full refresh resources |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-rillet:v1
        config:
          credentials:
            credentials_title: API Key
            access_token: <secret>
          start_date: 2024-01-01T00:00:00Z
    bindings:
      - resource:
          name: invoices
        target: ${PREFIX}/invoices
      - resource:
          name: accounts
        target: ${PREFIX}/accounts
```
