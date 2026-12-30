---
description: Use the Amplitude connector to sync events, active user counts, average session lengths, cohorts, and chart annotations, using API key authentication.
---

# Amplitude

This connector captures data from Amplitude into Estuary collections.

## Supported data resources

The following data resources are supported:

| Resource | Replication Mode |
|----------|------------------|
| [active_users](https://amplitude.com/docs/apis/analytics/dashboard-rest#get-active-and-new-user-counts) | Incremental |
| [annotations](https://amplitude.com/docs/apis/analytics/chart-annotations#get-all-annotations) | Full Refresh |
| [average_session_length](https://amplitude.com/docs/apis/analytics/dashboard-rest#get-average-session-length) | Incremental |
| [cohorts](https://amplitude.com/docs/apis/analytics/behavioral-cohorts#get-all-cohorts) | Full Refresh |
| [events](https://amplitude.com/docs/apis/analytics/export) | Incremental |

By default, each resource is mapped to an Estuary collection through a separate binding.

## Prerequisites

To set up the Amplitude source connector, you'll need the [API key and secret key](https://amplitude.com/docs/apis/authentication) of the Amplitude project you want to capture.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the Amplitude source connector.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/credentials/credentials_title`** | Authentication Method | Name of the credentials set. Set to `API Key`. | string | Required |
| **`/credentials/api_key`** | API Key | The API key of the Amplitude project. | string | Required |
| **`/credentials/secret_key`** | Secret Key | The secret key of the Amplitude project. | string | Required |
| `/data_region` | Data Region | The data center that hosts the Amplitude project. One of `US` or `EU`. | string | `US` |
| `/start_date` | Start Date | UTC date and time in the format `YYYY-MM-DDTHH:MM:SSZ`. Any data generated before this date will not be replicated. Must be on or after `2014-11-12T00:00:00Z`. | string | `2014-11-12T00:00:00Z` |
| `/advanced/window_size` | Window Size | Window size in hours for requests to Amplitude's Export API. | integer | `1` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs. | string | `PT5M` for `events`, `PT1H` for all other streams |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-amplitude-native:v1
        config:
          credentials:
            credentials_title: API Key
            api_key: <secret>
            secret_key: <secret>
          data_region: US
          start_date: 2024-01-01T00:00:00Z
    bindings:
      - resource:
          name: events
        target: ${PREFIX}/events
      - resource:
          name: active_users
        target: ${PREFIX}/active_users
      - resource:
          name: annotations
        target: ${PREFIX}/annotations
      {...}
```
