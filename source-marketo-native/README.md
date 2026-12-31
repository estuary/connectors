# `source-marketo-native`

`source-marketo-native` is a capture connector built with the `estuary-cdk` for capturing data from Marketo. This README documents non-standard API behavior and connector design decisions. See the [connector documentation](../docs/reference/Connectors/capture-connectors/marketo-native.md) for setup and configuration.

| Binding | Read from | Key | Default interval |
|---------|-----------|-----|------------------|
| `leads` | Bulk Lead Extract | `/id` | 6 hours |
| `activities`, one binding per activity type | Bulk Activity Extract | `/marketoGUID` | 6 hours |
| `programs`, `campaigns`, `lists` | The Asset API's list endpoints | `/id` | 1 hour |
| `activity_types` | The activity type list, as a full snapshot | `/_meta/row_id` | 1 day |

## Notable API Features and Behaviors

Everything in this section comes from Adobe's documentation, which each part links to. `bruno/` holds the requests that check it against a Marketo account.

### Errors in Successful Responses

Marketo reports most errors with HTTP 200. The body says `"success": false` and lists the errors, and it has no `result`:

```json
{
    "requestId": "e42b#14272d07d78",
    "success": false,
    "errors": [
        {
            "code": "601",
            "message": "Unauthorized"
        }
    ]
}
```

Reference: https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/error-codes

### Access Tokens

The Identity endpoint takes the client ID and client secret as query parameters. It doesn't issue a new token for each request: "If you call the Identity endpoint before the token expires, the response returns the same token and its remaining lifespan." So a token can have only seconds left when the connector receives it. Marketo rejects an expired token with error 602 and an invalid one with error 601.

Reference: https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/authentication

### Account-Wide Limits

Every integration that calls the same Marketo account shares these limits:

- 50,000 API calls per day for most subscriptions, reset at 12:00 AM CST. A call over the quota gets error 607.
- 100 API calls per 20 seconds (error 606), and 10 API calls at once (error 615).
- 2 export jobs running at once, and 10 in the queue including the running ones.
- 500 MB of exported data per day. Over that, creating or enqueueing an export job fails with error 1029 until the quota resets.

References: https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/marketo-integration-best-practices and https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-extract

### Bulk Extract

Leads and activities are read through Bulk Extract, which exports records as a CSV file. The connector creates an export job with a filter, enqueues it, requests its status until Marketo has finished it, and downloads the file.

- A job's date range can span at most 31 days.
- A job's status changes at most once every 60 seconds. Adobe says that requesting it every 5 minutes is enough for most uses.
- A field with no data is written as the text `null`.
- An activity job can only filter on `createdAt`, and it can't export the "Delete Lead" activity type.
- A lead job can filter on `createdAt` or `updatedAt`. Some subscriptions don't have the `updatedAt` filter, and a job that uses it there fails with error 1035 until Marketo Support turns the filter on.

References: https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-extract, https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-activity-extract, and https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/bulk-extract/bulk-lead-extract

### Activities Saved After They Happen

Marketo can save an activity some time after it happens. Adobe's example is "Send Email" activities, which "aren't committed to the Marketo database until the message has successfully been sent from our mail servers". Such an activity can show up later with an `activityDate` from before a request that didn't return it.

Reference: https://experienceleague.adobe.com/en/docs/experience-cloud-kcs/kbarticles/ka-28493

### Asset API

Programs, smart campaigns, and static lists come from the Asset API's list endpoints.

- Pages are requested with `offset` and `maxReturn`, which is at most 200. A response has no total and no next-page field.
- Adobe's examples write timestamps as `2015-11-18T15:25:35Z+0000`, which isn't RFC 3339.
- `earliestUpdatedAt` limits a list to the records updated since a time.

Marketo also lists campaigns and static lists through its Lead Database API. Those two endpoints have no date filter, and Adobe marks the campaign one as superseded by the Asset API's.

Reference: https://experienceleague.adobe.com/en/docs/marketo-developer/marketo/rest/assets/assets

---

## Design Decisions

### One Request Function

Every JSON request goes through `request` in `api/client.py`. It raises a `MarketoError` with Marketo's error code and message unless the response says `"success": true`, so an error can't be read as an empty result.

It retries two kinds of error. For 601 and 602 it gets a new access token and sends the request again, up to `MAX_TOKEN_RENEWALS` times. For 606 and 615 it waits and sends the request again. The wait starts at 20 seconds and doubles up to 5 minutes. Every other error raises. That includes 607 and 1029, so the capture fails until Marketo resets the quota.

File downloads go through `request_file`, which handles an error the same way. Adobe documents HTTP 404 for a file request that fails, but two threads on Adobe's community forum show HTTP 200 with the JSON error body where the file would be. `bruno/Bulk Activity Extract/file.yml` links both. A file starts with a column name and an error body starts with `{`, so `request_file` reads a body that starts with `{` as an error response.

### Activity Bindings and Discovery

Discovery requests Marketo's activity type list. It returns one binding per activity type, along with `leads`, `campaigns`, `lists`, `programs`, and `activity_types`.

- A binding's resource path is `["activities", "<type id>"]`. Flow matches a capture's existing bindings to a discovery response by resource path, so a type that's renamed in Marketo keeps its binding and its collection.
- A binding's recommended collection name comes from the type's name, like `activities_fill_out_form`. When two types would get the same name, each name gets its type's id added to the end. A type whose name has no ASCII letters or digits is named by its id alone, like `activities_12`.
- The "Delete Lead" type gets no binding because Bulk Extract can't export it.
- Discovery fails when the activity type list is an error response, has no `result`, or is empty. Flow removes a binding that's missing from a discovery response, so reading a failed request as an empty list would remove every activity binding from a capture.

Validate and open don't request the activity type list. They build each activity resource from the binding's own `activityTypeId`.

The `activity_types` binding snapshots the same list once a day. Adobe says the list changes rarely and can be cached for a day or more.

### Export Jobs

`leads` and every activity binding run one export job per poll. Every job counts toward Marketo's daily export quota, so their default interval is 6 hours.

- The connector runs at most two export jobs at once, which is Marketo's limit. A binding waits for one of the two slots before it creates a job, and keeps the slot until it has read the job's file. A binding that gets a slot while the task is stopping doesn't start a job.
- The first status request is sent 60 seconds after a job is enqueued. The wait doubles after each request, up to 5 minutes.
- A job's range spans at most 30 days, a day inside Marketo's 31-day limit.
- No range ends later than one hour before the present (`SETTLE_LAG`), because Marketo can save an activity after it happens. Lead exports use the same lag.
- When a job reports no records, the connector doesn't request its file.
- Export job ids aren't saved in the capture's state. A task that restarts during a job exports that range again.

A poll runs once the range since its cursor is at least half of the binding's interval long. The CDK calls a binding again right away while its cursor is more than one interval old, and these cursors are always at least an hour old. Without a minimum range, a binding whose interval is under an hour would run one export job after another.

### Cursors

Activity exports can only filter on `createdAt`, so an activity binding's cursor is a creation time. Each poll exports the range from the cursor to one hour before the present, and the range's end becomes the next cursor. The backfill reads 30-day ranges from `start_date` the same way.

`leads` backfills by `createdAt` and polls by `updatedAt`. A lead's `createdAt` never changes, so a lead can't move from one of the backfill's ranges to another while the backfill runs.

The cursor moves to the end of a range even when the range had no rows. If it only moved to a row's timestamp, a 30-day range with no rows could never be passed.

A range starts at the same second the previous one ended. Adobe's docs don't say for every filter whether a range includes its bounds, so the ranges share one second to keep a row from falling between them. A row in that second can be emitted twice, and both copies have the same key.

### `programs`, `campaigns`, and `lists`

These three bindings share one implementation over the Asset API's list endpoints. They read the Asset API's lists because those can be filtered by `updatedAt`.

The backfill reads a whole list and keeps the records updated before the binding's cutoff. It doesn't use `start_date`. A poll sends `earliestUpdatedAt` set to its cursor, keeps the records updated after the cursor, and moves the cursor to the latest `updatedAt` it emitted. It doesn't send `latestUpdatedAt`. With an upper bound, a record updated during the read would leave the filtered list and shift every record after it up by one, so the next page would skip a record.

A list is read until a page comes back with no records, because the responses don't say how many records there are.

### Document Shapes

A CSV file has no types, so the connector converts some cells of an export file. It changes nothing else about a row.

- **Activities:** the `attributes` cell holds a JSON object as text, and it's emitted as an object. `leadId`, `activityTypeId`, `campaignId`, and `primaryAttributeValueId` are emitted as integers.
- **Leads:** each job exports every field that Marketo's Describe Lead endpoint lists. A cell is converted by its field's `dataType`: `integer`, `score`, and `percent` to an integer, `float` and `currency` to a number, and `boolean` to a boolean. Other cells stay text.
- **Both:** the text `null` becomes a JSON null.
- **Assets:** a record is emitted as Marketo sent it, except that `createdAt` and `updatedAt` are rewritten to RFC 3339.

Each binding's discovered schema declares only its key, and schema inference supplies the rest.

### Client Secret in the Token URL

The token request's URL holds the client secret. The CDK's HTTP errors and aiohttp's connection timeout messages both quote a request's URL, so the connector removes the query string from both.

## Tests

Discovery requests the activity type list, so the connector has no discovery snapshot. The tests in `tests/` run the connector against a local server (`tests/harness.py`) that answers with responses built from the examples in Adobe's documentation. `config.yaml` holds placeholder credentials, which is enough for the spec snapshot.
