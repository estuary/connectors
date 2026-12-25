---
description: Upsert Salesforce records by External ID or update existing records by External ID or Salesforce Id. Link child records to existing parents.
---

# Salesforce

The Salesforce connector writes collection documents to existing Salesforce Core objects, such as Account or a custom object.
By default, it matches each document to a record by External ID.
It updates a matching record or inserts a new one if no match exists.
Salesforce calls this operation an **upsert**.
To prevent inserts, enable `update_only` on the binding. You can then match records by External ID or Salesforce `Id`.

## Features

- The connector sends partial updates through the Salesforce REST API v62.0 in batches of up to 200 records.
- Each binding connects one collection to one object. Use one binding per object and one shard per task.
- Removing a binding leaves its records in place. A backfill updates existing records.
  Backfill every binding when you move to another Salesforce org or refresh a sandbox.
- The connector never removes records from Salesforce. You can have it [mark deleted records](#deletions) with a checkbox.

The connector uses the sObject Collections API. It doesn't use the Bulk API or create objects or fields.

## Prerequisites

1. Check that your Salesforce org has REST API access and supports version 62.0.
   Professional Edition requires the Web Services API entitlement. Check that your administrator has enabled API access.
2. Enable the OAuth client credentials flow on an [External Client App](../capture-connectors/salesforce-native.md#create-an-external-client-app) or an existing Connected App.
3. Give the app API access and assign an integration user. For materialization, this user also needs write permission.
4. Grant that user **API Enabled** and **View Setup and Configuration** to read API limits.
5. Grant update access to each object and write access to each selected field. Upserts also require create access.
6. To mark deleted records, create a checkbox field on the object and let the user edit it. See [Deletions](#deletions).
7. Check that the user can see and edit every record you want to change. See [Record access](#record-access).

Use your org's My Domain hostname, such as `example.my.salesforce.com`.
For a sandbox, use its actual hostname, such as `example--dev.sandbox.my.salesforce.com`.
The connector uses HTTPS and accepts hostnames ending in `.my.salesforce.com`.

### Record access

Object permissions don't give the user access to every record.
If an object's organization-wide default is **Private** or **Public Read Only**, the user can only edit records it owns or that are shared with it.

To cover every record, grant **View All Records** and **Modify All Records** on each object you materialize to.
To limit access instead, use sharing rules and check that they include every record in your collection.

If the user can't see a record:

| Operation | Result |
|---|---|
| Upsert | Salesforce rejects the row with `DUPLICATE_VALUE`. This stops the task unless `rejected_records` is `skip`. |
| Update only, by External ID | The connector counts the update as unmatched and continues. |
| Update only, by `Id` | Salesforce returns `INSUFFICIENT_ACCESS_OR_READONLY` and the task stops. |
| Deletion by External ID | The connector counts the deletion as unmatched and continues. |
| Deletion by `Id` | Salesforce returns `INSUFFICIENT_ACCESS_OR_READONLY` and the task stops. |

After a transaction's writes succeed, the connector logs one `unmatched` count per affected object, each on its own line.
It counts updates and deletes that found no visible record. Salesforce doesn't say whether a record is hidden or missing.
If you see more than you expect, check the user's record access.

### Set up an External ID

Choose a writable **Text**, **Email** or **Number** field with both **External ID** and **Unique** enabled in Salesforce.
Use its API name, such as `External_Key__c`.
Keep the collection key stable across publications. To change the External ID field, create a new materialization.

| Salesforce field | Collection key |
| --- | --- |
| Text | A nonempty string. Salesforce uses the field's case sensitivity setting. |
| Email | An email address as a string. Salesforce ignores case and stores the address in lowercase. |
| Number | An integer from `-9007199254740991` to `9007199254740991`, inclusive. Set decimal places to zero in Salesforce. |

For larger IDs, use a Text External ID and send strings to avoid rounding to another record's key.
Fractional or out-of-range Number keys stop the transaction even with `rejected_records: skip`.
So does a number that arrives in two forms in one transaction, such as `1` and `1.0`. Estuary sorts these apart, so an older change could overwrite a newer one.

Populate the field on existing records with the matching collection keys before your first run.
Otherwise an upsert can create a second record.

:::warning
The connector sends your original string keys on writes. It skips all key checks for ignored deletes.

Salesforce removes most whitespace at the ends of Text keys and turns line feeds into spaces.
It keeps no-break spaces (U+00A0, U+202F, U+2007) and U+0085, so these characters make a different key.

For Email keys, use ASCII characters and the `xn--` form of international domain names.
The connector rejects Email keys with non-ASCII characters or surrounding whitespace as `INVALID_EMAIL_ADDRESS` before sending them.

The connector checks for key collisions only within one binding and transaction, even across batches.
It checks only surrounding whitespace, line feeds and letter case. It ignores case for Email and case-insensitive Text keys.
If distinct keys match under these rules, the connector stops the transaction even in skip mode. This includes a key that changes only in letter case.
To recover, write one consistent form of the key to a derived collection and use it in a new materialization.

Salesforce can also match superscript `²` with `2`, full-width letters with ordinary letters, or keys that differ by invisible zero-width characters.
The connector misses these matches. A later write can overwrite the earlier record, and a deletion using the other spelling can find nothing.
Use plain letters and digits for Text keys.
:::

### Update existing records only

With `update_only: true`, the connector never creates records. Matching by External ID works without **Create** access to the object.
The connector skips unmatched updates even with `rejected_records: fail`.
Select only fields that Salesforce lets you update. You can omit fields required only for inserts.

If your collection key contains Salesforce record IDs, set `external_id_field: Id` and `update_only: true`.
Use one form of each record's `Id` throughout the collection, either 15 or 18 alphanumeric characters. Keep the original capitalization.
The task stops if one transaction has both forms of an `Id`, because Estuary sorts them apart.
Updates to unknown or deleted IDs count as unmatched. Salesforce can reject an ID for another object.

## Limitations

- The connector supports Salesforce Core objects. It does not write to Marketing Cloud Engagement, Commerce Cloud, or Data Cloud APIs.
- The connector accepts only OAuth client credentials. It does not support browser sign-in, refresh tokens, static access tokens, username and password authentication, or JWT bearer grants.
- The connector has not been tested with Person Accounts.
- The connector does not support custom certificates, SSH tunnels, or private-only endpoints.
- Use one writer per object. Concurrent writers can overwrite each other's changes.
- Writing back to an object you also capture can create a loop because the capture reads the changes again.
  Use a stateful derivation that emits a document only when the input fields it reads have changed.
- If a record references another record of the same object by External ID, the other record must already exist. The connector writes records in key order, not parents first.
  Load the records without that field first, then add the field and backfill.
- For case-insensitive Text keys, the connector treats `ß` and `SS` as equal. Salesforce may compare unusual letters differently.

## Collection Requirements

- Select the root document and one required, non-null key outside `/_meta`.
  Use `integer` for Number and `string` for Text, Email or Salesforce `Id`.
- Empty or whitespace-only string keys stop the transaction by default. With `rejected_records: skip`, the connector skips those records.
- For upserts, select every field Salesforce requires on insert unless Salesforce supplies a default.
  Include those values in documents that can create records.
- Match each selected projection to the exact Salesforce field API name, including capitalization and suffixes like `__c`.
  For example, define the projection `Name: /company_name` to write `company_name` to `Account.Name`, even when `/company_name` is also your key.
- Estuary can select matching fields for you. Review the selected fields before you publish, or set `recommended: false` and list the fields.
- Exclude formulas, read-only fields and compound fields. Use individual address fields such as `BillingCity`.
- After you add a field to a binding, the connector writes it only for records that change later. Backfill the binding to include unchanged records.

For partial updates, set `associative: false` at the **root** of your collection schema, unless it already has a `reduce` annotation there.
Collections from most Estuary captures have one, sometimes under `then` or `else`. If you add this sample to those, the task fails with `conflicting strategies at this location`.
Batch captures of SQL databases and warehouses don't have one, so the sample works there.
Otherwise, Estuary can combine different documents with the same key before the connector sees them.
For example, if two updates in one transaction set different fields, the first update can be lost.

```yaml
collections:
  acmeCo/accounts:
    key: [/key]
    schema:
      type: object
      reduce: {strategy: lastWriteWins, associative: false}
      required: [key]
      properties:
        key: {type: string}
        Name: {type: string}
        Phone: {type: string}
```

The connector reads the root document to find selected fields and deletion events.
It sends only the key and selected business fields to Salesforce.

| Salesforce field | Value to supply |
| --- | --- |
| Text, email, phone, URL | A string within the field's length limit. |
| Checkbox | A JSON boolean. |
| Number, percent, currency | A JSON number. For values that need more than double precision, send a string and map it to a Text field. |
| Picklist | The API value. For a restricted picklist, use an active value. |
| Multi-select picklist | A string of API values separated by semicolons. |
| Date | A calendar date such as `2026-12-21`. |
| Date/Time | An RFC 3339 timestamp with a time zone. The connector converts it to UTC. |
| Time | A UTC time such as `14:30:00.000Z`. |
| Lookup or master-detail relationship | A Salesforce record ID or the parent's External ID. |

For Date/Time and Time, the connector accepts any number of fractional digits and cuts off digits beyond milliseconds.
Salesforce can return Date/Time values in whole seconds, while Time keeps milliseconds.

Salesforce stores numbers in double precision. The connector rejects ordinary numeric values that change when it converts them to double precision and back, such as `9007199254740993`.
Standard whole-number fields, such as `NumberOfEmployees`, can't hold values below `-2147483648` or above `2147483647`. The connector [rejects](#rejected-records-and-replay) records with such values, because Salesforce can store a different number without an error.
Some fields allow less. For example, `NumberOfEmployees` holds at most eight digits, and Salesforce rejects longer numbers.
The connector can't detect earlier rounding. To preserve exact values, send strings and map them to Text fields.
Salesforce checks text length, picklist values and numeric range for each row.
Salesforce can store fractional values in a Number field with zero decimal places.

If you select `CurrencyIsoCode`, map and select every writable currency field on the object.
Supply all those amounts whenever you send the currency code.
With `null_values: keep`, the connector rejects a document with a currency code and a null amount. Send a number, or set `null_values: clear`.
If your collection has a `CurrencyIsoCode` field that the connector can't write, the task stops instead of storing amounts in another currency.
This also happens in orgs with a single currency, which don't have that field, and excluding `CurrencyIsoCode` doesn't help.
To continue, restore access to the field, map the missing amounts, exclude the amounts or remove the currency code from the collection.
Changing `CurrencyIsoCode` may convert amounts in currency fields the integration user can't see.

### Link child records to parents

List parent bindings before child bindings. In each transaction, the connector writes in binding order.

This order applies only within one transaction. If a child arrives in an earlier transaction than its parent, Salesforce rejects it.
Set a higher `priority` on parent bindings and let the parents load before you add the child bindings.
If the task has already stopped with `PARENT_NOT_FOUND`, create the parent in Salesforce with its External ID. The connector then matches it.

Select one way to identify each parent.

- For a Salesforce record ID, map the reference field directly, for example `AccountId`.
- For a parent External ID, name the projection `<relationshipName>.<External ID field>`.
  For example, `Account.External_Key__c: /account_key` sends `{"Account":{"External_Key__c":"A1"}}` when `account_key` is `A1`.
  A custom relationship can use a name such as `Parent__r.External_Key__c`.

Either mapping satisfies a required reference. Selecting both causes an error.
An External ID lookup requires a writable reference to a single object type.
For parent lookups, a Number External ID can have decimal places. Salesforce matches the exact value.
If the connector detects a loss of precision in a parent key, it stops the transaction even with `rejected_records: skip`.
For polymorphic references, which can point to multiple object types, supply the Salesforce record ID.
Salesforce rejects the row if it can't find the parent.

Some fields, such as `OpportunityLineItem.OpportunityId`, let you set the parent only when you create the child.
On later upserts, omit the field or send the original value.
If you change the parent, Salesforce rejects that row. Other rows in the batch can still succeed.
By default, the task stops. To get it going again, set `rejected_records: skip`. The connector then leaves the record under its old parent.
A new child can also be rejected if one transaction writes it twice with different parents and the two writes don't fit in one request.

## Configuration

Follow the [connector setup guide](/concepts/connectors.md#using-connectors) to configure your materialization in the Estuary web app or a Data Flow specification.

If a mapped field is deleted, changes to an incompatible type or can no longer be written, your next publication names the field.
If you listed the field in your specification, the publication fails and the running version continues. If Estuary selected the field for you, the task stops.
Restore access to the field, or remove it from the selected fields and add it to `fields.exclude`.

### Partial updates and nulls

All bindings use **delta updates**. The connector sends changes without first loading the Salesforce record.
For example, suppose a record already has a phone number and you select `Phone`.

| Incoming document | `null_values: keep` (default) | `null_values: clear` |
| --- | --- | --- |
| `{"key":"A1","Name":"Sea Glass"}` | Keep the phone number. | Keep the phone number. |
| `{"key":"A1","Phone":null}` | Keep the phone number. | Clear the phone number if the field allows nulls. |
| `{"key":"A1","Phone":"555-0107"}` | Set the new number. | Set the new number. |

Clearing a field that disallows nulls causes a rejection. A checkbox cannot be null. Set it to `true` or `false`, or omit it.
The connector sends `false`, `0` and text unchanged.
Salesforce can clear a nullable text field if you send an empty string or only spaces, even with `null_values: keep`.
Omit the field to preserve its value.

### Deletions

**The connector never removes records from Salesforce.** It can mark them as deleted instead.

A document such as `{"key":"A1","_meta":{"op":"d"}}` is a deletion. The binding's `delete_mode` decides what happens to the matching record:

- `ignore` (default) leaves the record as it is. The connector skips the entire document, including all key checks.
- `flag` checks a Salesforce checkbox that you name in `deleted_field`.

**The connector recognizes a deletion only by `/_meta/op` equal to `d`**, in both modes. Estuary's SQL CDC (change data capture), MongoDB change stream, DynamoDB and Snowflake captures set it. Other captures may not:

- Google Firestore uses `/_meta/delete` instead, so you need a derivation that sets `/_meta/op`.
- Batch captures don't report deleted rows for collections with a key outside `/_meta`, so `flag` never marks a record there. Use a CDC capture if Estuary has one for your database.
- Many SaaS captures don't report deletions this way. For example, the Salesforce capture uses `IsDeleted`. Check your capture's documentation, or use a derivation that sets `/_meta/op`.

The connector doesn't see deletions marked only by a `delete: true` reduction annotation in your schema.
With `ignore`, such a document is written like any other. `flag` can't be used on a collection without `/_meta/op`, and publishing fails with an error.

:::warning
Records marked as deleted stay in Salesforce. They still appear in reports, list views and searches, and still count in totals.
Add a filter on the checkbox wherever you want to leave them out.
:::

To use `flag`:

1. Create a checkbox field on the object, such as `Source_Deleted__c`. Leave it unchecked by default.
2. Let the integration user see and edit it.
3. Set `delete_mode: flag` and `deleted_field: Source_Deleted__c`.

Use a checkbox that nothing else changes, because the connector sets it on every write. You can't map a collection field to it.
If the binding already writes a collection field to that checkbox, publishing fails.
Choose another checkbox. To use this one:

1. Set `delete_mode` to `ignore`, remove `deleted_field` and exclude the field.
2. Publish with the task and binding enabled.
3. Set `flag` and `deleted_field`, and publish again.

The connector ignores deletions that arrive in between, so backfill the binding afterwards to mark them.
The task doesn't start if the field is missing, isn't a checkbox or can't be edited.

With `flag`:

- A deletion only checks the checkbox. It doesn't change other fields or child records, and it never creates a record.
  If no record matches, the deletion counts as unmatched.
- Every other write clears the checkbox. It is otherwise a normal partial update, so fields that the document leaves out keep their old values.
- The last change to a key wins, even if one transaction holds several or the task restarts.
  Estuary can combine an update with the deletion that follows it. The record is then marked, but can lack the values from that last update.
  While the connector is still sending a transaction, the checkbox can briefly show an earlier state.

:::warning
**A first load or backfill can create records for rows that were already deleted.**
Your collection can still hold an earlier version of a deleted row. The connector writes that version first, which creates the record.
Salesforce automation for new records runs, such as flows, triggers and emails.

- With `flag`, the record is then marked as deleted.
- With `ignore`, it stays as a normal record.

If all the records you need are already in Salesforce, `update_only: true` avoids this. Otherwise, consider turning off that automation during the first load.
:::

Before you turn on `flag`:

- A marked record keeps its **Unique** values. If another record needs one of them, Salesforce rejects that record with `DUPLICATE_VALUE`.
- Child records of a marked parent aren't marked, unless their own documents are deleted.
- The connector marks only deletions that arrive after you set `flag`. To mark earlier ones, backfill the binding.
- If you go back to `ignore`, marked records stay marked, even if they are written again.
- If a person deletes a record in Salesforce, a later write creates a new one. A later deletion counts as unmatched.
- Salesforce can refuse the change to the checkbox, for example because of a validation rule. This is a [rejected record](#rejected-records-and-replay) like any other.
- With `rejected_records: skip`, a skipped write doesn't clear the checkbox.
  If its transaction also deletes the key, the connector may not have checked the checkbox either.

Repeated deletions of one key can each count as unmatched. A later successful write does not lower the count.
The connector never infers deletions from missing documents after a backfill.

### Unique values that move

One transaction can move a **Unique** value from one record to another. If the new owner is written first, Salesforce rejects it with `DUPLICATE_VALUE`.
By default, the task stops. Clearing the value on the old record in Salesforce lets the task continue,
unless the same transaction writes that value to the old record again. In that case, every retry stops at the same place.

With `rejected_records: skip`, the connector tries the new owner once more after the binding's other documents. It skips the new owner if the old record still has the value, for example because:

- the old record was marked as deleted but kept the value
- two records swap values, or three or more pass values along

A skipped record isn't sent again. To write it, clear the value on the old record, then update the row in your source.
If this happens often, turn off **Unique** on the field or exclude the field.

### Rejected records and replay

By default, a rejected record stops the task. Disable the task until you fix the record.
For example, `Account.Signal__c INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST at document 7` names the field and the document's position in the transaction.
The error doesn't include the record's key. Use the field and reason to find the record in your source.
If Salesforce omits the field name, check the object and the suggested action.
For a merged record, the error identifies the key with a short code instead of a document position.

Salesforce keeps any changes it already applied in that transaction. If Salesforce confirmed any changes, the error reports how many.
Each restart resends the whole transaction, uses more API requests and can run triggers and flows again.

Sending a corrected record does not restart a stopped task. Fix the cause in Salesforce so it accepts the same record on retry.
Alternatively, set `rejected_records: skip` so the connector skips the rejected record and writes the later correction.

The connector makes up to five attempts per batch for temporary errors, including `UNABLE_TO_LOCK_ROW` and expired sessions.
If a write exceeds 60 seconds, lower `advanced.batch_size` and retry.

Use `rejected_records: skip` only if you accept losing changes.

- In one transaction, the connector can combine several updates to the same record into one request.
  If Salesforce rejects one value, the connector skips all those updates.
- The connector skips changes to records that an approval process locks (`ENTITY_IS_LOCKED`).
  After approval, it sends only the next change to the record without retrying the skipped change.

For each affected binding, the task log shows the transaction's skipped count and up to five distinct reasons with examples.
The binding warning shows the first reason for the rest of the session.
The connector skips only known record errors, such as invalid email addresses (`INVALID_EMAIL_ADDRESS`), validation failures, missing required fields and duplicate rule violations.
Other examples include invalid field values (`FIELD_INTEGRITY_EXCEPTION`), updates to converted leads (`CANNOT_UPDATE_CONVERTED_LEAD`) and inactive owners or users (`INACTIVE_OWNER_OR_USER`).
The connector also rejects records larger than `advanced.max_batch_bytes`.

For `INVALID_FIELD_FOR_INSERT_UPDATE`, Salesforce must name at least one field and every named field must be a selected create-only field.
Otherwise, the transaction fails even in skip mode.
If Salesforce rejects the entire request, the connector retries temporary errors. Otherwise, the transaction fails even in skip mode.
Authentication, quota, unexpected and most permission failures still block progress.
In skip mode, the connector can skip a row when the user lacks access to a record it references.

#### Duplicate rules

Salesforce duplicate rules can block a likely duplicate or only warn about it.
The connector can't confirm a warning, so Salesforce rejects the record in both cases with `DUPLICATES_DETECTED`.
This stops the task unless `rejected_records` is `skip`.
Depending on its settings, a rule checks new records, updates or both.
Salesforce doesn't compare records sent in the same batch, so two new duplicates sent together can both be saved.

To let these records through, use one of these options:

- If the record already exists in Salesforce, set its External ID to the document's key. The connector then updates it instead of creating a duplicate.
- Ask your Salesforce administrator to add a condition to the duplicate rule that excludes the integration user.
- If the rule only warns, ask your administrator to clear its **Alert** option and keep **Report**.

With `rejected_records: skip`, the task continues but the rejected record is not written to Salesforce.

### API limits

Other applications share your org's rolling 24-hour API allocation.
Set `advanced.api_request_reserve` below your org's daily API request limit.
The connector warns at 80% usage.
If the remaining requests reach your reserve or Salesforce reports exhaustion, validation, configuration changes and task startup fail immediately.
Wait for quota to recover or lower your reserve before trying again.
With a reserve of `0`, the connector ignores the count and pauses only after Salesforce refuses a request.
A running transaction pauses before its next request. The connector checks again after 15 minutes, then 30 minutes, then hourly until remaining requests exceed your reserve.
A paused task keeps its old settings. To apply a lower reserve right away, disable the task and enable it again.
If the connector can't parse a usage report, it warns once and checks your org's limits before sending more data.
If the response header and body disagree, the connector uses the lower remaining count.
Usage reports can lag. Leave room for other applications.

### Properties

#### Endpoint

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/my_domain`** | My Domain | Your My Domain hostname without a scheme, port or path. | string | Required unless you set `advanced.endpoint` |
| **`/credentials`** | Authentication | Your Salesforce app's [credentials](#credentials). | object | Required |
| `/advanced/endpoint` | Endpoint | Override both the login and API URLs. This server receives your credentials and data. Use HTTP only with a trusted local test server and test credentials. | string | Optional |
| `/advanced/api_version` | API Version | Salesforce REST API version. | string | Fixed at `62.0` |
| `/advanced/batch_size` | Batch Size | Maximum records per batch, from 1 to 200. | integer | `200` |
| `/advanced/max_batch_bytes` | Maximum Batch Bytes | Maximum encoded PATCH request size in bytes. A single record must fit within this limit. | integer | `1048576` |
| `/advanced/requests_per_second` | Requests Per Second | Request rate across all bindings. Must be positive. | number | `5` |
| `/advanced/api_request_reserve` | API Request Reserve | Daily requests to reserve for other applications. | integer | `1000` |
| `/advanced/feature_flags` | Feature Flags | Change only at the direction of Estuary support. | string | Optional |

#### Credentials

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/credentials/auth_type`** | Authentication Type | Authentication method. | string | Required, `client_credentials` |
| **`/credentials/client_id`** | Client ID | Your app's consumer key. | secret string | Required |
| **`/credentials/client_secret`** | Client Secret | Your app's consumer secret. | secret string | Required |

#### Bindings

| Property | Title | Description | Type | Required/Default |
| --- | --- | --- | --- | --- |
| **`/object`** | Object | API name of the existing Salesforce object. | string | Required |
| **`/external_id_field`** | External ID Field | API name of your unique Text, Email or Number External ID, or `Id` with `update_only: true`. Number requires zero decimal places. | string | Required |
| `/update_only` | Update Only | Update existing records and skip updates with no visible match. | boolean | `false` |
| `/null_values` | Null Values | `keep` or `clear` existing values for explicit nulls. | string | `keep` |
| `/delete_mode` | Deletes | `ignore` deletions or `flag` the matching records as deleted. | string | `ignore` |
| `/deleted_field` | Deleted Field | API name of the checkbox that marks deleted records. | string | Required with `delete_mode: flag` |
| `/rejected_records` | Rejected Records | `fail` the transaction or `skip` known permanent record errors. | string | `fail` |
| `/delta_updates` | Delta Updates | Apply partial updates. | boolean | Fixed at `true` |

### Sample

The first binding upserts records from the `acmeCo/accounts` collection above by External ID.
The second updates existing contacts by Salesforce `Id` and links them to existing accounts by External ID.

```yaml
collections:
  acmeCo/contacts:
    key: [/contact_id]
    schema:
      type: object
      reduce: {strategy: lastWriteWins, associative: false}
      required: [contact_id]
      properties:
        contact_id: {type: string}
        account_key: {type: string}
        Phone: {type: string}
    projections:
      Account.External_Key__c: /account_key

materializations:
  acmeCo/salesforce:
    endpoint:
      connector:
        image: ghcr.io/estuary/materialize-salesforce:v1
        config:
          my_domain: example.my.salesforce.com
          credentials:
            auth_type: client_credentials
            client_id: ${CLIENT_ID}
            client_secret: ${CLIENT_SECRET}
    bindings:
      - source: acmeCo/accounts
        resource:
          object: Account
          external_id_field: External_Key__c
        fields:
          recommended: false
          include:
            Name: {}
            Phone: {}
      - source: acmeCo/contacts
        resource:
          object: Contact
          external_id_field: Id
          update_only: true
        fields:
          recommended: false
          include:
            Account.External_Key__c: {}
            Phone: {}
```
