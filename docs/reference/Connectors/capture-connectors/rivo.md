---
description: Use the Rivo connector to sync customers, points, redemptions, rewards, and referrals from a Shopify store, using API key authentication.
---

# Rivo

This connector captures data from [Rivo](https://www.rivo.io), a loyalty and referrals app for Shopify, into Estuary collections.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [customers](https://developer-docs.rivo.io/reference/list-all-customers) | Incremental, with a daily full read |
| [points_events](https://developer-docs.rivo.io/reference/list-all-points-events) | Incremental, with a daily full read |
| [points_redemptions](https://developer-docs.rivo.io/reference/list-points-purchases) | Incremental, with a daily full read |
| [referrals](https://developer-docs.rivo.io/reference/list-all-referrals) | Incremental, with a daily full read |
| [rewards](https://developer-docs.rivo.io/reference/list-all-rewards) | Full Refresh |
| [earning_rules](https://developer-docs.rivo.io/reference/list-all-earning-rules) | Full Refresh |
| [vip_tiers](https://developer-docs.rivo.io/reference/list-all-vip-tiers) | Full Refresh |

By default, each resource is mapped to an Estuary collection through a separate binding.

:::warning
**Discount codes are captured by default.** The `points_redemptions` and `referrals` resources include the discount codes Rivo issued, and codes that haven't been used yet may still work at checkout. Anyone who can read the collection or your destination table can see them. To leave them out, turn off **Capture Discount Codes** in the endpoint's advanced settings. This doesn't remove codes that were already captured: backfill both bindings to replace those rows in your destination. Earlier versions of the rows stay in the collection. With the setting off, every field on a redemption or referral with "code" or "coupon" in its name is left out, except times, such as when a code was used. Codes typed into notes or other text are not removed. Customers' refer-a-friend links, `referral_code` and `referral_url`, are always captured.
:::

:::tip
Rivo doesn't report when a customer, points event, or redemption changes. New points events and redemptions arrive within minutes, and are captured a second time about an hour later to catch any that showed up late. Customers are found by their Shopify id, so one that is newer than all the others arrives within minutes too. For these three resources, everything else arrives the next time the whole table is read:

- A change to an existing row, such as a refund, a used code, or a new points balance.
- A customer that Rivo lists after a newer one was captured. New customers take up to a minute to show up in Rivo, so on a store with many sign-ups expect some every day. A referred friend can take hours.
- A points event or redemption that shows up late, with an `applied_at` more than an hour old.

By default the whole table is read every day at 00:00 UTC, for `referrals` as well. Use the `schedule` setting on each binding to read more or less often. Changing it can start a full read right away.

Every full read captures the whole table again, changed or not, and adds to your data volume. Tables are read 250 rows at a time, one page after another, so a table with millions of rows can take hours. If a read is still running when the next one is due, the next one starts as soon as it ends. The connector sends at most 10 requests a second, which count toward your store's Rivo API limit along with your other apps' requests.

If your store has a lot of points history, you can set the `schedule` of `points_events` to weekly, for example `0 0 * * 0`. New points events still arrive within minutes, but what waits for a full read can then take up to a week to show, instead of a day.
:::

Customers, points events, redemptions, and referrals that are deleted in Rivo are not removed from their collections. Deleted rewards, earning rules, and VIP tiers are. Those three are read in full every time, so they don't need a backfill. If you do run one, reset their collections too, or rows deleted earlier can stay behind.

Points events and redemptions each include a copy of the customer, with their name, email and birthday. Referrals include the friend's email and sign-up IP address. Deleting a customer in Rivo doesn't remove these.

`points_events` rows have both `points_amount`, which has no sign, and `points_diff`, which is negative when points are taken away. For a customer's current balance, use `points_tally` on `customers`, which updates with each full read.

## Prerequisites

To set up the Rivo source connector, you'll need a Rivo API key. In the Rivo app in Shopify, go to **Settings > Developer Toolkit** to create one. The Developer Toolkit is part of Rivo's Plus plan.

A store has a single API key, and it can write as well as read. The connector only reads. Regenerating the key in Rivo stops the old one from working, so update the connector when you do. If you switch to a different store's key, backfill every binding.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Rivo source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials/credentials_title`** | Authentication Method | Name of the credentials set. Set to `API Key`. | string | Required |
| **`/credentials/access_token`** | API Key | Your Rivo API key. | string | Required |
| `/advanced/capture_discount_codes` | Capture Discount Codes | Include the discount codes on points redemptions and referrals. | boolean | `true` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. Must be more than zero. | string | `PT5M` |
| `/schedule` | Full Read Schedule | When to read the whole table again, as a cron expression in UTC. If left empty, or left out of a binding you write by hand, the table is only read in full once, so later changes and rows that show up late may never be captured. Has no effect on `rewards`, `earning_rules`, and `vip_tiers`, which are always read in full. | string | Discovery sets `0 0 * * *` for `customers`, `points_events`, `points_redemptions`, and `referrals` |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-rivo:v1
        config:
          credentials:
            credentials_title: API Key
            access_token: <secret>
          advanced:
            capture_discount_codes: true
    bindings:
      - resource:
          name: customers
          interval: PT5M
          schedule: 0 0 * * *
        target: ${PREFIX}/customers
      - resource:
          name: points_redemptions
          interval: PT5M
          schedule: 0 0 * * *
        target: ${PREFIX}/points_redemptions
      - resource:
          name: rewards
          interval: PT5M
        target: ${PREFIX}/rewards
      {...}
```
