---
description: Use the Marketo connector to capture leads, activities, activity types, campaigns, lists, and programs, using a Marketo custom service's Client ID and Client Secret.
---

# Marketo

This connector captures data from Marketo into Estuary collections.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [activities](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-activity-extract) | Incremental |
| [activity_types](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/lead-database/activities) | Full Refresh |
| [campaigns](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/assets/smart-campaigns) | Incremental |
| [leads](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-lead-extract) | Incremental |
| [lists](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/assets/static-lists) | Incremental |
| [programs](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/assets/programs) | Incremental |

By default, each resource is mapped to an Estuary collection through a separate binding. The `activities` resource is the exception. It has one binding and one collection for each activity type in your Marketo account, such as `activities_fill_out_form` and `activities_send_email`. The "Delete Lead" activity type is not captured.

:::tip
The `leads` and `activities` resources are read with Marketo's [Bulk Extract API](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-extract). Marketo limits how much data an account can export each day (500 MB by default), and every integration that uses Bulk Extract shares that limit. Once an account reaches the limit, Marketo rejects new exports until the limit resets, and the capture fails until then.
:::

## Prerequisites

To set up the Marketo source connector, you'll need:

- A Marketo [API-only user](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/custom-services) whose role has the **Read-Only Activity**, **Read-Only Assets**, and **Read-Only Lead** permissions. Marketo may show the last one as **Read-Only Person**.
- A Marketo [custom service](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/custom-services) for that user. Its Client ID and Client Secret are shown in Marketo under **Admin > Integration > LaunchPoint** when you select **View Details** on the service.
- Your Munchkin Account ID, such as `123-ABC-456`. It's the part before `.mktorest.com` in the REST API endpoint shown in Marketo under **Admin > Integration > Web Services**.
- To capture `leads`, a Marketo subscription that supports the `updatedAt` filter of the [Bulk Lead Extract API](https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-lead-extract). Marketo doesn't offer this filter on every subscription, and Marketo Support can enable it. Without the filter, the `leads` binding fails with Marketo's error 1035 ("Unsupported filter type for target subscription").

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Marketo source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/munchkin_id`** | Munchkin Account ID | The Munchkin Account ID of your Marketo instance, such as `123-ABC-456`. | string | Required |
| **`/credentials/credentials_title`** | Authentication Method | Name of the credentials set. Set to `OAuth Credentials`. | string | Required |
| **`/credentials/client_id`** | Client ID | The Client ID of your Marketo custom service. | string | Required |
| **`/credentials/client_secret`** | Client Secret | The Client Secret of your Marketo custom service. | string | Required |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Leads and activities created before this date are not backfilled. If left blank, the start date will be set to 30 days before the present. | string | |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/activityTypeId` | Activity Type ID | The ID of the Marketo activity type this binding captures. Only activity bindings set it. | string | |
| `/interval` | Interval | Interval between data syncs. | string | |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-marketo-native:v1
        config:
          credentials:
            credentials_title: OAuth Credentials
            client_id: <secret>
            client_secret: <secret>
          munchkin_id: 123-ABC-456
          start_date: 2024-01-01T00:00:00Z
    bindings:
      - resource:
          name: leads
        target: ${PREFIX}/leads
      - resource:
          name: activities
          activityTypeId: "2"
        target: ${PREFIX}/activities_fill_out_form
      {...}
```
