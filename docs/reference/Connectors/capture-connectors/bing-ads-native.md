---
description: Capture Microsoft Advertising (Bing Ads) accounts, campaigns, ad groups, ads, asset groups and performance reports with Estuary. Build custom reports with the report type, aggregation and columns you choose.
---

# Microsoft Advertising (Bing Ads)

This connector captures data from [Microsoft Advertising](https://learn.microsoft.com/en-us/advertising/guides/?view=bingads-13), formerly Bing Ads, into Estuary collections.

## Features

| Feature | Availability | Notes |
| --- | --- | --- |
| Data sync interval | ✅ | Configure the sync interval for each data resource |
| Custom reports | ✅ | Choose the report type, aggregation and columns of your own reports |

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [accounts](https://learn.microsoft.com/en-us/advertising/customer-management-service/searchaccounts?view=bingads-13) | Full Refresh |
| [campaigns](https://learn.microsoft.com/en-us/advertising/campaign-management-service/getcampaignsbyaccountid?view=bingads-13) | Full Refresh |
| [ad_groups](https://learn.microsoft.com/en-us/advertising/campaign-management-service/getadgroupsbycampaignid?view=bingads-13) | Full Refresh |
| [ads](https://learn.microsoft.com/en-us/advertising/campaign-management-service/getadsbyadgroupid?view=bingads-13) | Full Refresh |
| [asset_groups](https://learn.microsoft.com/en-us/advertising/campaign-management-service/getassetgroupsbycampaignid?view=bingads-13) | Full Refresh |
| [account_performance_report_daily](https://learn.microsoft.com/en-us/advertising/reporting-service/accountperformancereportrequest?view=bingads-13) | Incremental |
| [campaign_performance_report_daily](https://learn.microsoft.com/en-us/advertising/reporting-service/campaignperformancereportrequest?view=bingads-13) | Incremental |
| [ad_group_performance_report_daily](https://learn.microsoft.com/en-us/advertising/reporting-service/adgroupperformancereportrequest?view=bingads-13) | Incremental |
| [ad_performance_report_daily](https://learn.microsoft.com/en-us/advertising/reporting-service/adperformancereportrequest?view=bingads-13) | Incremental |
| [keyword_performance_report_daily](https://learn.microsoft.com/en-us/advertising/reporting-service/keywordperformancereportrequest?view=bingads-13) | Incremental |
| [budget_summary_report](https://learn.microsoft.com/en-us/advertising/reporting-service/budgetsummaryreportrequest?view=bingads-13) | Incremental |
| [Custom reports](#custom-reports) | Incremental |

By default, each resource is mapped to an Estuary collection through a separate binding.

The built-in reports have one row for each day. For hourly, weekly or monthly rows, or for another report type such as a geographic or search query report, add a [custom report](#custom-reports).

## Prerequisites

To set up the connector, you'll need:

* A Microsoft Advertising user with access to the accounts you want to capture.
* A Microsoft identity for that user. Sign-in with a Google identity is not supported.

You don't need your own developer token. Estuary supplies one.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Microsoft Advertising source connector.

### Properties

#### Endpoint

The connector authenticates with OAuth2. Sign in with Microsoft in the Estuary web app, which fills in the credentials.

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials`** | Authentication | OAuth2 credentials, filled in when you sign in with Microsoft. | object | Required |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Data generated before this date is not captured. Reports start no earlier than Microsoft keeps them. See [retention](#retention). | string | 30 days before the present |
| `/account_ids` | Account IDs | The numeric Account IDs to capture, not the 8-character account numbers. If left blank, every account the user can access is captured. | array | `[]` |
| `/reports` | Custom Reports | Reports to capture in addition to the built-in reports. See [custom reports](#custom-reports). | array | `[]` |
| _`/reports/-/name`_ | Report Name | Lowercase letters, digits and underscores, starting with a letter. The report is captured into a collection named `custom_report_` followed by this name. | string | Required |
| _`/reports/-/report_type`_ | Report Type | The Microsoft Advertising report to request, such as `GeographicPerformance`. | string | Required |
| _`/reports/-/aggregation`_ | Aggregation | The time period that each row covers. One of `Hourly`, `Daily`, `Weekly`, `WeeklyStartingMonday` or `Monthly`. | string | `Daily` |
| _`/reports/-/columns`_ | Columns | The report columns to request, as Microsoft names them, such as `CampaignId` or `Clicks`. | array | Required |
| `/advanced/lookback_window_days` | Lookback Window Days | Number of days of report data to fetch again one time a day, to pick up late conversions and invalid-traffic credits. `0` turns this off. Maximum `90`. | integer | `30` |
| `/advanced/is_sandbox` | Use Sandbox Environment | Capture from the Microsoft Advertising sandbox instead of production. Requires sandbox credentials. | boolean | `false` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. | string | `PT1H`, or `PT24H` for weekly and monthly custom reports |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-bing-ads-native:v1
        config:
          credentials:
            credentials_title: OAuth Credentials
            client_id: <secret>
            client_secret: <secret>
            refresh_token: <secret>
          start_date: "2026-01-01T00:00:00Z"
          account_ids: []
          reports:
            - name: geo_weekly
              report_type: GeographicPerformance
              aggregation: Weekly
              columns:
                - CampaignId
                - Country
                - State
                - Impressions
                - Clicks
                - Spend
    bindings:
      - resource:
          name: campaign_performance_report_daily
          interval: PT1H
        target: ${PREFIX}/campaign_performance_report_daily
      - resource:
          name: custom_report_geo_weekly
          interval: PT24H
        target: ${PREFIX}/custom_report_geo_weekly
```

## Custom reports

A custom report is a report with the report type, aggregation and columns you choose. Each one becomes its own binding and collection, named `custom_report_` followed by the report's name.

To add a custom report:

1. Edit the capture, and add an entry under **Custom Reports**.
2. Set the **Report Name**, the **Report Type** and the **Aggregation**.
3. List the **Columns**, as Microsoft names them. Microsoft lists the columns of each report type in its [column value sets](https://learn.microsoft.com/en-us/advertising/reporting-service/reporting-value-sets?view=bingads-13).
4. Discover again, enable the new binding and publish.

Rules for the columns:

* Include at least one statistic, such as `Impressions` or `Clicks`.
* When you request a name or status, the connector adds the ID column of what it describes. For example, it adds `CampaignId` for `CampaignName`, and `KeywordId` for `Keyword`. It does this only where the report type has that ID column.
* `TimePeriod` is always requested. You don't need to list it.
* Some report types need certain columns. For example, a `SearchQueryPerformance` report needs `SearchQuery`. The connector names the columns that are missing.
* Some columns can't be requested together. Microsoft documents these [column restrictions](https://learn.microsoft.com/en-us/advertising/guides/reports?view=bingads-13#columnrestrictions).

When you publish, the connector asks Microsoft to accept each new or changed report. If Microsoft rejects one, the publication fails with Microsoft's reason.

### Supported report types

`AccountPerformance`, `AdDynamicTextPerformance`, `AdExtensionByAd`, `AdExtensionByKeyword`, `AdExtensionDetail`, `AdGroupPerformance`, `AdPerformance`, `AgeGenderAudience`, `AppsPerformance`, `AssetGroupPerformance`, `AssetPerformance`, `AudiencePerformance`, `BidStrategy`, `CampaignPerformance`, `CombinationPerformance`, `ConversionPerformance`, `DestinationUrlPerformance`, `DSAAutoTargetPerformance`, `DSACategoryPerformance`, `DSASearchQueryPerformance`, `FeedItemPerformance`, `GeographicPerformance`, `GoalsAndFunnels`, `HotelDimensionPerformance`, `HotelGroupPerformance`, `KeywordPerformance`, `ProductDimensionPerformance`, `ProductPartitionPerformance`, `ProductPartitionUnitPerformance`, `ProductSearchQueryPerformance`, `ProfessionalDemographicsAudience`, `PublisherUsagePerformance`, `SearchInsightPerformance`, `SearchQueryPerformance`, `SearchTermLandingPage`, `ShareOfVoice` and `UserLocationPerformance`.

### Collection keys

The key of a custom report's collection is the account, the time period and the attribute columns you request. Statistics are never part of the key.

A name or status is not part of the key. Its ID column, which the connector adds, is. A setting is left out of the key when the column that identifies its owner is in the report. Where a report type has no ID column for a name, the name is part of the key. If that name later changes, the documents captured under the old name stay in the collection.

### Changing a custom report

:::warning
If you change a report's type, its aggregation or its attribute columns, the documents already captured no longer match the new ones. Reset the collection and backfill the binding when you make such a change. The connector refuses the change otherwise.
:::

You can add or remove statistic columns without a backfill. Earlier documents then lack the new columns.

### Weekly and monthly reports

A weekly or monthly report has one row for each period. The row of the period in progress is captured on every sync and replaced until the period is over. `Weekly` rows start on Sunday, and `WeeklyStartingMonday` rows start on Monday.

A weekly or monthly report starts with the whole week or month that holds the start date.

### When you need a custom report

The built-in reports have daily rows. You can build many weekly or monthly numbers from them yourself:

* Counts and amounts add up across days: `Impressions`, `Clicks`, `Spend`, `Conversions`, `Revenue`, `Assists`, `PhoneCalls` and the other counts.
* Ratios can be computed again from their parts. For example, `Ctr` is clicks divided by impressions, `AverageCpc` is spend divided by clicks, and `ConversionRate` is conversions divided by clicks. Don't average the daily ratios.
* `AveragePosition` must be weighted by each day's impressions.

Add a custom report with the aggregation you need when:

* You need hourly rows. They can't be built from daily rows.
* You need impression share statistics, such as `ImpressionSharePercent`, for a week or a month. They depend on impressions the ad was eligible for, which no report returns, so daily values can't be combined.
* You need a report type or a column that the built-in reports don't have.

## Sync and backfill time

The connector requests one report job for each account, report and date range, and runs up to 10 jobs at a time.

* **Backfills.** A backfill requests the history in ranges of about 30 days. With many accounts and a start date years back, that is thousands of jobs, and the backfill can take a day or more. For example, 100 accounts with the 6 built-in reports and 36 months of history need about 22,000 jobs. An earlier start date, more accounts and more custom reports all add to it.
* **Sync interval.** Each sync fetches the recent days of every report for every account. If you capture many accounts and a sync takes longer than the interval, set a longer **Interval** on the report bindings, or list fewer accounts in **Account IDs**.
* **Lookback.** One time a day, each report fetches the days of the lookback window again. A shorter **Lookback Window Days** makes that sync faster, but later corrections to older days are then not captured.

## Retention

Microsoft keeps most report data for 36 months, and the budget summary report for 24 months. Some data is kept for less:

* Hourly data is kept for 6 months for most report types.
* Hourly search query and goal data is kept for 1 month.
* Hourly geographic and user location data is kept for 14 days.
* Share of voice data is kept for 6 months, and asset performance data for 30 days.

A report starts at the later of your start date and the first day Microsoft still keeps. See Microsoft's [retention table](https://learn.microsoft.com/en-us/advertising/guides/report-data-retention-time-periods?view=bingads-13).

## Limitations

* Report values are captured as strings, as Microsoft's report files hold them.
* Report days are days in London time (GMT, with British Summer Time). There is no time zone setting.
* If one of the selected accounts can't be read, every binding fails until that account is removed from **Account IDs** or its access is restored.
* The list of accounts is read when the task starts. A new account is picked up at the next restart.
* Microsoft adds columns to reports and removes them over time. A custom report that requests a removed column fails until you edit its columns.
