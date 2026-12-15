---
description: Use the PostHog connector to capture organizations, projects, persons, cohorts, annotations, insights, property definitions, events, sessions, and feature flags, using API key authentication.
---

# PostHog

This connector captures data from PostHog into Estuary collections.

## Supported data resources

The connector captures the following PostHog resources:

**Snapshot resources** (full refresh each sync interval):

- Annotations
- Cohorts
- Event Property Definitions
- Insights
- Organizations
- Person Property Definitions
- Projects
- Session Property Definitions

**Incremental resources** (cursor-based change tracking):

- Events
- Feature Flags
- Persons
- Sessions

:::info
The connector automatically discovers and captures data from all projects within the specified organization. You do not need to configure individual projects.
:::

### Notes on specific resources

- **Persons** documents include `distinct_ids`, the sorted list of distinct ids that belong to each person. When PostHog merges an id into a person (`$identify`, `$create_alias` or `$merge_dangerously`), the merge does not change the person's `last_seen_at`, so the connector also reads the persons named on merge events and the new id arrives on the next poll. A merge event timestamped more than an hour or two in the past, such as one sent late by an offline device, is not seen this way. Other changes to an existing person, such as new properties, are captured when PostHog updates its `last_seen_at` or when it is named on a merge event; otherwise they wait for one of those.
- **Projects** documents include each project's full settings. The two credentials PostHog returns with them, `heatmaps_screenshot_secret` and `live_events_token`, are left out.
- **Insights** covers the insights that are saved or on a dashboard listed in PostHog. An insight on a dashboard can have `saved: false`, for example when PostHog created it from a template. An unsaved insight taken off its last dashboard is removed from the collection on the next run, as a deleted insight is. Documents include the results PostHog last computed and cached for each insight. The connector never asks PostHog to compute results, so `result` is null when PostHog has no cached results.

## Prerequisites

- A PostHog account on [US Cloud](https://app.posthog.com), [EU Cloud](https://eu.posthog.com), or a self-hosted instance.

- A [Personal API Key](https://posthog.com/docs/api#personal-api-keys) with the appropriate scopes for the resources you want to capture:

  | Scope               | Resources       |
  | ------------------- | --------------- |
  | `cohort:read`       | Cohorts         |
  | `feature_flag:read` | Feature Flags   |
  | `annotation:read`   | Annotations     |
  | `insight:read`      | Insights        |
  | `property_definition:read` | Event Property Definitions, Person Property Definitions |
  | `query:read`        | Events, Persons, Sessions, Session Property Definitions |

  A wildcard scope grants access to all resources.

- Your **Organization ID** (UUID), which you can find in your PostHog organization settings.

:::info
Resources that your API key doesn't have the required scopes to access are automatically omitted during discovery.
:::

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the Data Flow specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the PostHog source connector.

### Properties

#### Endpoint

| Property                       | Title           | Description                                                                                                                                                      | Type   | Required/Default          |
| ------------------------------ | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ | ------------------------- |
| **`/credentials`**             | Authentication  | Personal API Key credentials for PostHog.                                                                                                                        | object | Required                  |
| **`/credentials/credentials`** | API Key         | PostHog Personal API Key.                                                                                                                                        | string | Required                  |
| **`/organization_id`**         | Organization ID | UUID of the PostHog organization to capture data from. The connector captures from all projects within this organization.                                        | string | Required                  |
| `/base_url`                    | Base URL        | PostHog API base URL. Use `https://app.posthog.com` for US Cloud, `https://eu.posthog.com` for EU Cloud, or a custom URL for self-hosted instances.              | string | `https://app.posthog.com` |
| `/start_date`                  | Start Date      | UTC date and time in the format YYYY-MM-DDTHH:MM:SSZ. Data added on and after this date will be captured. If left blank, defaults to 30 days before the present. | string | 30 days ago               |

#### Bindings

| Property    | Title    | Description                   | Type   | Required/Default |
| ----------- | -------- | ----------------------------- | ------ | ---------------- |
| **`/name`** | Name     | Name of the PostHog resource. | string | Required         |
| `/interval` | Interval | Interval between data syncs.  | string | PT5M             |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-posthog:v1
        config:
          credentials:
            credentials: <secret>
          organization_id: "your-organization-uuid"
          base_url: https://app.posthog.com
          start_date: "2024-01-01T00:00:00Z"
    bindings:
      - resource:
          name: Events
          interval: PT5M
        target: ${PREFIX}/Events
      - resource:
          name: Persons
          interval: PT5M
        target: ${PREFIX}/Persons
      - resource:
          name: Sessions
          interval: PT5M
        target: ${PREFIX}/Sessions
      - resource:
          name: FeatureFlags
          interval: PT5M
        target: ${PREFIX}/FeatureFlags
      {...}
```
