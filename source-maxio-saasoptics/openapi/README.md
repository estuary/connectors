# Maxio Core API, as observed

`openapi.yaml` describes the parts of the Maxio Core REST API this connector relies on: the
endpoints it reads, their filters, sorting, paging and response fields, and a set of endpoints it
doesn't read yet but could.

**It is not Maxio's document.** Maxio publishes the API's OpenAPI document only inside the app, to
account admins, and we had no account of our own. We wrote this file from Maxio's public
documentation and from read-only requests (GET and OPTIONS) against a single account, keeping
only field names, types and yes/no results, never response bodies.

## How far to trust it

We inferred what we could and validated as much of it as a single account allows. Each claim
carries an `x-evidence` marker saying which it is:

| Marker | Meaning |
|---|---|
| `VERIFIED (date, run)` | Seen in a request on that date. |
| `DOCUMENTED (date: link)` | Stated in Maxio's public documentation. |
| `LIMITATION` | A verified behavior the connector has to work around. |
| `PENDING` | Inferred or reported elsewhere, not yet confirmed. |
| `UNOBSERVABLE` | Couldn't be determined from the requests we could make. |

Keep in mind that:

- Everything verified was verified on one account. Other accounts can differ, for example in
  custom fields, enabled features and server.
- Field types are what a sample of records held. A field that was always null has no type.
- Rate limits are unknown.

## Using and updating it

Any OpenAPI 3.1 viewer opens the file. It is reference material only: nothing in the connector
or its tests loads it.

When new evidence arrives, edit the file by hand and give each changed claim its marker and date.
If Maxio's own OpenAPI document becomes available, prefer it and treat this file as a record of
observed behavior.
