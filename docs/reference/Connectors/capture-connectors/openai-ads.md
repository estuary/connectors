---
description: Use the OpenAI Ads connector to sync ChatGPT ad accounts, campaigns, ad groups, ads, audiences, conversion settings, product feeds, and daily, hourly, segmented and conversion insights reports, using an Advertiser API key.
---

# OpenAI Ads

This connector captures data from the [OpenAI Ads API](https://developers.openai.com/ads) (ads in ChatGPT) into Estuary collections.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [ad_account](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account) | Full Refresh |
| [campaigns](https://developers.openai.com/ads/reference/resources/campaigns/methods/list_campaigns) | Full Refresh |
| [ad_groups](https://developers.openai.com/ads/reference/resources/ad_groups/methods/list_ad_groups) | Full Refresh |
| [ads](https://developers.openai.com/ads/reference/resources/ads/methods/list_ads) | Full Refresh |
| [custom_audiences](https://developers.openai.com/ads/reference/resources/custom_audiences/methods/list_custom_audiences) | Full Refresh |
| [conversion_pixels](https://developers.openai.com/ads/reference/resources/conversions/methods/list_conversion_sources) | Full Refresh |
| [conversion_event_settings](https://developers.openai.com/ads/reference/resources/conversions/methods/list_conversion_event_settings) | Full Refresh |
| [spend_limit_windows](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_spend_limit_windows) | Full Refresh |
| [feeds](https://developers.openai.com/ads/reference/resources/feeds/methods/list_product_feeds) | Full Refresh |
| [ad_account_insights_daily](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [campaign_insights_daily](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_group_insights_daily](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_insights_daily](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_account_insights_hourly](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [campaign_insights_hourly](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_group_insights_hourly](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_insights_hourly](https://developers.openai.com/ads/reference/resources/ad_account/methods/get_ad_account_insights) | Incremental |
| [ad_insights_by_country](https://developers.openai.com/ads/api-reference/insights#segments) | Incremental |
| [ad_insights_by_device](https://developers.openai.com/ads/api-reference/insights#segments) | Incremental |
| [ad_insights_by_platform](https://developers.openai.com/ads/api-reference/insights#platform-breakdown) | Incremental |
| [ad_insights_by_product](https://developers.openai.com/ads/api-reference/insights#segments) | Incremental |
| [campaign_conversions](https://developers.openai.com/ads/reference/resources/conversions/methods/post_conversion_insights) | Incremental |
| [ad_group_conversions](https://developers.openai.com/ads/reference/resources/conversions/methods/post_conversion_insights) | Incremental |
| [ad_conversions](https://developers.openai.com/ads/reference/resources/conversions/methods/post_conversion_insights) | Incremental |

Some resources are only offered when the ad account has the matching feature. `spend_limit_windows` needs postpaid invoice billing, `conversion_pixels` needs pixel management, and the hotel partition of `feeds` needs Hotel feed API access. Resources the account can't read aren't offered during discovery. The segmented insights collections are always offered. When the account isn't enabled for a segment, its collection stays empty and the connector logs a warning. A segment enabled later is only captured from then on, back to the lookback, so re-backfill its collection to capture older days.

The segmented insights collections report at ad level and carry `ad_group_id` and `campaign_id`, so they can be rolled up to campaign level downstream.

:::tip
OpenAI restates report rows for weeks as conversions are attributed and spend finalizes. Every sweep of the daily, segmented and conversions reports therefore re-reads `/advanced/insights_lookback_days` (32 by default: the 30-day click attribution window plus processing time) behind its cursor. Hourly reports re-read `/advanced/hourly_insights_lookback_days` (3 by default). Conversions collections never re-read fewer days than the click attribution window plus two.

Report days are days in the ad account's timezone. Insights rows carry a `timezone` field that reads `UTC`, but `readable_time` is the account-local day or hour and `start_time`/`end_time` are the authoritative unix timestamps. Changing the ad account's timezone re-buckets history; re-backfill the report collections afterwards. Changing any attribution setting restates conversions, so re-backfill the daily insights and conversions collections after doing so.

OpenAI serves daily insights and conversions for the most recent 365 days, and hourly and product-segmented insights for about 30 days. A `start_date` older than that is moved up to the earliest day each report still serves. Cost-per-action, post-click conversion rate and attributed sales are available on the daily insights reports only from 2026-04-15, so their rows for earlier days don't include those fields. The conversions collections carry attributed sales for every day.
:::

:::info
Archived campaigns and ad groups are no longer returned by the OpenAI Ads API's list endpoints, and archiving is irreversible. They therefore disappear from the `campaigns` and `ad_groups` collections when archived, and materializations treat them as deleted. Their report rows remain in the insights and conversions collections. Ad groups and ads under an archived parent are still captured, and their parent ID is recovered from the account's audit log while that history is retained.

Before 2026-09-10 the platform breakdown reported all web traffic as `web`. Later rows split it into `desktop_web`, `ios_web` and `android_web`.
:::

## Prerequisites

To set up the OpenAI Ads source connector, you'll need:

* An OpenAI Ads Advertiser API key. Create one in [Ads Manager](https://ads.openai.com/settings) under **Settings**. Each key is scoped to a single ad account, so capture each ad account with its own capture.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the OpenAI Ads source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials/access_token`** | API Key | An OpenAI Ads Advertiser API key, created in Ads Manager under Settings. Each key is scoped to a single ad account. | string | Required |
| **`/credentials/credentials_title`** | Authentication Method | Name of the credentials set. Set to `API Key`. | string | Required |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Any data generated before this date will not be replicated. If left blank, the start date will be set to 30 days before the present. Daily reports serve the most recent 365 days, hourly and product reports about 30 days; earlier dates are skipped. | string | |
| `/advanced/insights_lookback_days` | Insights Lookback (Days) | Number of days re-read on every sweep for daily, segmented and conversions reports. Values below the click attribution window + 2 days can miss late conversions. | integer | `32` |
| `/advanced/hourly_insights_lookback_days` | Hourly Insights Lookback (Days) | Number of days re-read on every sweep for hourly insights reports. | integer | `3` |
| `/advanced/attribution_window_days` | Attribution Window (Days) | Click attribution window for conversion metrics: `7`, `14` or `30`. | integer | `30` |
| `/advanced/view_through_attribution_window_days` | View-Through Attribution Window (Days) | View attribution window for conversion metrics: `0` or `1`. | integer | `1` |
| `/advanced/attribution_time_basis` | Attribution Time Basis | Whether conversions are dated by the ad interaction (`ad_event_time`) or by the conversion itself (`conversion_time`). | string | `ad_event_time` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. | string | |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-openai-ads:v1
        config:
          credentials:
            credentials_title: API Key
            access_token: <secret>
          start_date: 2026-01-01T00:00:00Z
    bindings:
      - resource:
          name: campaigns
        target: ${PREFIX}/campaigns
      - resource:
          name: ad_insights_daily
        target: ${PREFIX}/ad_insights_daily
      - resource:
          name: campaign_conversions
        target: ${PREFIX}/campaign_conversions
      {...}
```
