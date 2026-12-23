# Salesforce

This connector writes collections to existing Salesforce objects. This document
covers how it works and where to start reading. For setup and configuration, see
the [docs page](../docs/reference/Connectors/materialization-connectors/salesforce.md).

## Transaction Pattern

The connector uses the "Recovery Log with Non-Transactional Destination" pattern.
Delivery is at least once. It always uses delta updates, so `Load` never reads from
Salesforce, and each write is a partial update.

## How a Write Works

Put parent bindings before child bindings. Flow sends documents in binding order,
then key order. The connector uses that order to create parents before children.

1. A document is a delete only if `/_meta/op` is `d`. Flow never sets `Delete` for delta
   updates. `Store` ignores deletes by default, before checking the key or counting
   rejections. `readRow` checks the key on other documents and converts the
   selected fields.
2. Upserts wait in batches of up to 200 records. Several updates to one key
   merge if they fit. The connector sends the last batch of each binding
   before processing the next binding.
   Writes to any object except Account turn off assignment rules, which could
   otherwise change the owner of a Lead or Case. For Account, that would also stop
   territory rules.
3. With `delete_mode: flag`, a delete becomes an update that only checks
   `deleted_field`. These rows wait in a batch of their own, sent with
   `updateOnly=true` so that they never create a record. The upserts that came
   before always go out first.
4. Every upsert clears `deleted_field`. It also drops a waiting delete of the same
   key, so the last change wins.
5. `write` retries rows with temporary errors such as `UNABLE_TO_LOCK_ROW`.
   A lock inside a trigger or flow counts too. For a trigger, Salesforce gives another
   error code, and only the message names the lock. One of the messages is translated.
   If the request itself fails temporarily, it retries the whole batch.
   A batch gets at most five attempts.
6. A rejection such as an approval lock (`ENTITY_IS_LOCKED`) stops the
   transaction unless `rejected_records` is `skip` and the error is skippable.
   Skipping a merged row drops all its updates. A duplicate value can get a
   second attempt first. See [Unique values that move](#unique-values-that-move).
7. After all writes succeed, `Store` logs skipped records and reports unmatched
   counts once per affected object. Only then can Flow commit.

The connector has no code that removes a Salesforce record.

Update-only writes and deletes that find no record are counted as `unmatched`, and
the task continues. When matching by External ID, this includes records the
integration user can't see, because Salesforce gives the same answer for both. When
matching by `Id`, a hidden record stops the task.

### Unique values that move

A record can give its unique value to another record in the same transaction. If both
exist and are in one request, a real org accepts this, even if they swap values. It
refuses the new owner with `DUPLICATE_VALUE` if:

- the new owner is a new record, even if the old owner comes first in the request
- the new owner is in an earlier request than the old one
- any other row in the request clashes. Swaps and some moves in it then fail too

A duplicate rule can refuse a record with `DUPLICATES_DETECTED`, and the connector treats
both codes alike:

- By default, the task stops. Waiting for the other record would make every restart
  write the whole transaction before a real duplicate stops it again.
- With `rejected_records: skip`, `held.go` keeps the row and sends it once more
  when the binding's documents end. A second refusal skips the row.

Later writes and deletes of the same key wait behind the held row. Held rows take at
most 16 MiB per transaction. Beyond that, a duplicate is skipped right away, and a
later write to a held key can trigger the second attempt early.

### Text keys

Upserts send the original key. For collision checks, the
connector trims both ends as Salesforce does with Java's `Character.isWhitespace`,
then replaces embedded line feeds with spaces. This trims U+001C through U+001F
and keeps U+0085, U+00A0, U+2007 and U+202F.

Ignored deletes bypass all key checks. For other documents, a mismatch between
the document and Flow's packed key always stops the transaction. A matching
string key that's blank under either Salesforce's rule or Go's `strings.TrimSpace`
is rejected before sending. With `rejected_records: skip`, the transaction
continues. Within one binding and transaction, distinct keys that match under
the connector's whitespace, line feed and case rules stop the transaction.
Salesforce can also match spellings the connector misses, such as `²` and `2`.

Flow sorts documents by the packed key. Two forms of one key pack differently, such
as the numbers 1 and 1.0, or an `Id` with 15 and 18 characters. An older change could
then arrive after a newer one. If one transaction has both forms, the connector stops. To check this, it needs about 40 bytes of memory per key
until the binding's documents end.

## After a Crash

Salesforce writes take effect before Flow commits. Each restart sends the whole
uncommitted transaction again. If `Store` fails after Salesforce confirms any
writes, the error reports how many changes it applied, including successes in a
partly rejected batch. A lost response can leave more writes applied than the
connector can confirm.

- **Upserts** match the existing record by its unique External ID, so a replay does
  not create a second one.
- **Deletes** check the same checkbox again. Until the replay reaches a delete, an
  earlier write to that key can clear the checkbox for a moment.
- **Salesforce automation**, such as flows, can run again for replayed records.
- **A rejected record** is replayed with its transaction, so the task fails again until
  Salesforce accepts it. Setting `rejected_records` to `skip` also works if the
  error is one the connector can skip.
- **Price book entries sent with their currency code** can't be sent again. Salesforce
  refuses updates that contain the code, so a replay stops at the entries that
  already exist, even in skip mode. The docs page says how to continue.

`TestIntegrationRecovery` simulates a write that is applied but loses its response.

## Where to Start Reading

1. `driver.go`: `Validate`, `Apply` and `NewTransactor`, and the setup they share.
2. `transactor.go`: start at `Store`, then `storeRows`, `readRow` and `enqueue`.
3. `collections.go`: `write`, and how each row's result is handled.
4. `held.go`: rows waiting for another record to free their unique value.
5. `validator.go`: which objects, keys and fields are allowed.
6. `type_mapping.go`: value conversion and number precision checks.
7. `client.go` and `retry.go`: sign-in, API limits, retries and known error codes.

`Validate`, `Apply` and `NewTransactor` are written out here, as in
`materialize-hubspot`. Constraints depend on the bound object, and the shared
`NewConstraint` does not receive the binding.

## Tests

No test needs a Salesforce account. Unit tests use simulated responses:

```
go test -short ./materialize-salesforce/...
```

The full suite also runs the connector against `testdata/salesforce.py`, a local
stand-in for the Salesforce API. It needs Docker and `flowctl`:

```
docker network create flow-test
go test ./materialize-salesforce/...
```

The stand-in covers only what the tests use. Check any new assumption about
Salesforce against a real org.
