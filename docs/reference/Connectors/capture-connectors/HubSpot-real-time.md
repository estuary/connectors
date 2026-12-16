---
description: Keep HubSpot CRM and marketing data fresh in downstream systems with Estuary, from contacts and deals to tickets, workflows, and custom objects.
---

# HubSpot ( Real-Time )

This connector captures data from HubSpot into Estuary collections.

## Supported HubSpot Resources

The connector automatically discovers bindings for the following HubSpot resources:

| Resource | Replication Mode |
| --- | --- |
| [Campaigns](https://developers.hubspot.com/docs/api-reference/marketing-campaigns-public-api-v3/guide) | Incremental |
| [Companies](https://developers.hubspot.com/docs/api/crm/companies) | Incremental |
| [Contact List Memberships](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/guide#manage-list-membership) | Incremental |
| [Contact Lists](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/guide) | Incremental |
| [Contacts](https://developers.hubspot.com/docs/api/crm/contacts) | Incremental |
| [Conversation Channel Accounts](https://developers.hubspot.com/docs/api-reference/latest/conversations/conversations/guide) | Snapshot |
| [Conversation Channels](https://developers.hubspot.com/docs/api-reference/latest/conversations/conversations/guide) | Snapshot |
| [Conversation Inboxes](https://developers.hubspot.com/docs/api-reference/latest/conversations/conversations/guide) | Snapshot |
| [Conversation Messages](https://developers.hubspot.com/docs/api-reference/latest/conversations/conversations/guide) | Incremental |
| [Conversation Threads](https://developers.hubspot.com/docs/api-reference/latest/conversations/conversations/guide) | Incremental |
| [Custom Objects](https://developers.hubspot.com/docs/api/crm/crm-custom-objects) | Incremental |
| [Deal Pipelines](https://developers.hubspot.com/docs/api-reference/latest/crm/pipelines/guide) | Snapshot |
| [Deals](https://developers.hubspot.com/docs/api/crm/deals) | Incremental |
| [Email Events](https://developers.hubspot.com/docs/methods/email/get_events) | Incremental |
| [Engagements](https://developers.hubspot.com/docs/api/crm/engagements) | Incremental |
| [Feedback Submissions](https://developers.hubspot.com/docs/api/crm/feedback-submissions) | Incremental |
| [Form Submissions](https://developers.hubspot.com/docs/reference/api/marketing/forms/v1) | Incremental |
| [Forms](https://developers.hubspot.com/docs/reference/api/marketing/forms/v3) | Snapshot |
| [Goals](https://developers.hubspot.com/docs/api-reference/crm-goal-targets-v3/guide) | Incremental |
| [Leads](https://developers.hubspot.com/docs/api-reference/legacy/crm/objects/leads/guide) | Incremental |
| [Line Items](https://developers.hubspot.com/beta-docs/guides/api/crm/objects/line-items) | Incremental |
| [Marketing Emails](https://developers.hubspot.com/docs/api-reference/marketing-marketing-emails-v3/marketing-emails/get-marketing-v3-emails) | Incremental |
| [Marketing Event Participants](https://developers.hubspot.com/docs/api-reference/legacy/marketing/marketing-events/participant-state/get-breakdown) | Snapshot |
| [Marketing Events](https://developers.hubspot.com/docs/api-reference/legacy/marketing/marketing-events/guide) | Snapshot |
| [Orders](https://developers.hubspot.com/docs/api-reference/crm-orders-v3/guide) | Incremental |
| [Owners](https://developers.hubspot.com/beta-docs/reference/api/crm/owners/v2) | Snapshot |
| [Products](https://developers.hubspot.com/beta-docs/guides/api/crm/objects/products) | Incremental |
| [Properties](https://developers.hubspot.com/docs/api/crm/properties) | Snapshot |
| [Tickets](https://developers.hubspot.com/docs/api/crm/tickets) | Incremental |
| [Workflows](https://developers.hubspot.com/docs/api-reference/legacy/create-manage-workflows-v3/get-automation-v3-workflows) | Incremental |

## Prerequisites

OAuth2 is used to authenticate the connector with HubSpot. A HubSpot account is required for the OAuth2 authentication process.

### Permissions and OAuth scopes

During the OAuth flow, HubSpot may present scopes that include permission to create, update, or delete data. This is due to how HubSpot groups permissions and exposes certain read APIs behind combined read/write scopes.

The HubSpot ( Real-Time ) connector uses these credentials only to read data from HubSpot and does not create, update, or delete CRM objects or other resources in your HubSpot account. All operations performed by this connector are read-only capture operations into Estuary collections.

## Configuration

You configure connectors either in the Estuary web app, or by directly editing the catalog specification file.
See [connectors](../../../concepts/connectors.md#using-connectors) to learn more about using connectors. The values and specification sample below provide configuration details specific to the HubSpot Real-Time connector.

#### Endpoint

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| `/capturePropertyHistory` | Capture Property History | Include historical data for changes to properties of HubSpot objects in captured documents. | boolean | Default: `false` |
| **`/credentials`** | Credentials | OAuth2 credentials | object | Required |
| **`/credentials/credentials_title`** | Credentials | Name of the credentials set | string | Required, `"OAuth Credentials"` |
| **`/credentials/client_id`** | OAuth Client ID | The OAuth app's client ID. | string | Required |
| **`/credentials/client_secret`** | OAuth Client Secret | The OAuth app's client secret. | string | Required |
| **`/credentials/refresh_token`** | Refresh Token | The refresh token received from the OAuth app. | string | Required |
| `/useLegacyNamingForCustomObjects` | Use Legacy Naming for Custom Objects | Controls how custom objects are named to avoid conflicts with standard HubSpot objects. When `false` (default), custom object bindings are prefixed with `custom_` (e.g., `custom_form_submissions`) to prevent naming collisions. When `true`, uses legacy behavior where custom objects can have the same name as standard objects, causing the custom object to shadow the standard object (e.g., a custom "form_submissions" object would replace the standard Form Submissions resource). This field is hidden in the dashboard and can only be edited via `flowctl`. Contact Estuary Support before changing this value, as it affects the names of discovered resources and collections. | boolean | Default: `false` |

#### Bindings

| Property | Title | Description | Type | Required/Default |
|---|---|---|---|---|
| **`/name`** | Data resource | Name of the data resource. | string | Required |
| `/interval` | Interval | Interval between data syncs | string |          |
| `/schedule` | Calculated Property Refresh Schedule | The schedule for refreshing this binding's [calculated properties](#calculated-properties). Accepts a cron expression. For example, a schedule of `55 23 * * *` means the binding will refresh calculated properties at 23:55 UTC every day. If left empty, the binding will not refresh calculated properties. | string | 55 23 * * * |

### Sample

```yaml
captures:
  ${PREFIX}/${CAPTURE_NAME}:
    endpoint:
      connector:
        image: ghcr.io/estuary/source-hubspot-native:v1
        config:
          capturePropertyHistory: false
          credentials:
            client_id: <secret>
            client_secret: <secret>
            credentials_title: OAuth Credentials
            refresh_token: <secret>
          useLegacyNamingForCustomObjects: false
    bindings:
      - resource:
          name: companies
          schedule: "55 23 * * *"
        target: ${PREFIX}/${COLLECTION_NAME}
```

## Conversations

The `conversation_threads`, `conversation_messages`, `conversation_inboxes`, `conversation_channels` and `conversation_channel_accounts` bindings capture HubSpot's [Conversations Inbox](https://knowledge.hubspot.com/inbox/use-the-conversations-inbox), including chat, email, Facebook Messenger and WhatsApp conversations. They're discovered only when the connector is granted the `conversations.read` scope. Captures authenticated before this scope was requested must re-authenticate to discover them.

`conversation_messages` holds one document per message, keyed by `threadId` and `id`:

- `type` tells customer-facing messages (`MESSAGE`, `WELCOME_MESSAGE`) apart from internal comments (`COMMENT`) and thread events (`ASSIGNMENT`, `THREAD_STATUS_CHANGE`, `THREAD_INBOX_CHANGE`).
- `direction` is `INCOMING` or `OUTGOING`, and `channelId` and `channelAccountId` resolve through `conversation_channels` and `conversation_channel_accounts`.
- `createdByActorType`, and `actorType` on each of `senders` and `recipients`, name the kind of actor: `AGENT` (a HubSpot user), `VISITOR` (a contact), `EMAIL`, `INTEGRATOR`, `LLM` (a HubSpot AI agent) or `SYSTEM`. They're `null` for an actor of any other kind. `client.clientType` tells messages sent through HubSpot apart from those sent by integrations or the system.
- Actor IDs keep HubSpot's prefixes: the number after `A-` is an owner's `userId`, and the number after `V-` is a contact's `id`.

Threads carry `associatedContactId`, `inboxId`, `assignedTo` (an `A-` actor ID) and, for threads linked to a ticket, `threadAssociations.associatedTicketId`.

Known limitations:

- Threads and messages are picked up when a message is added to a thread. A change to a thread's status or assignee shows up in `conversation_messages` as an `ASSIGNMENT` or `THREAD_STATUS_CHANGE` message. The thread document itself may not update until the thread's next message. A change to an existing message, such as its delivery status, is also captured only with the thread's next message.
- Archived (trashed) threads are captured by the backfill. Archiving a thread later isn't captured, and messages of archived threads aren't captured.
- Messages are read per thread, so inboxes with many active threads use more of HubSpot's API rate limit.
- HubSpot only holds WhatsApp messages sent or received after the WhatsApp Business account was connected to HubSpot, so earlier history can't be captured.
- Messages and sender details can contain personal data.

## Calculated Properties

HubSpot CRM objects can contain [calculated properties](https://knowledge.hubspot.com/properties/create-calculation-properties), properties whose values are calculated at query time. Since calculated properties do not maintain state in HubSpot, calculated property updates do not update the associated record's `updatedAt` timestamp. The HubSpot connector uses the `updatedAt` timestamp to incrementally detect changes, and since calculated property updates don't update the `updatedAt` timestamp, calculated property updates are not incrementally captured by the connector.

To address this challenge, the HubSpot connector is able to refresh the values of calculated properties on a schedule after the initial backfill completes. This is controlled at a binding level by the cron expression in the [`schedule` property](#bindings). When a scheduled calculated property refresh occurs, the connector fetches every record's current calculated property values and merges them into the associated collection using [`merge` reduction strategies](/reference/reduction-strategies/merge).

Note that calculated property refreshes emit partial documents containing only the record's key and calculated property values. By default, these are combined with previously captured complete documents, and this works well for [standard updates materializations](/concepts/materialization/#how-continuous-materialization-works). However, [delta updates materializations](/concepts/materialization/#delta-updates) do not fully reduce documents, so partial documents from calculated property refreshes are materialized as-is with all non-calculated properties as `null`.
