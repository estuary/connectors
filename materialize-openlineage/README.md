# materialize-openlineage

Publishes [OpenLineage](https://openlineage.io/) events describing an Estuary pipeline — source tables
to collections to destination tables, with column-level detail — to a lineage catalog, and keeps that
catalog in step as the pipeline changes. Snowflake external lineage is the one destination implemented;
see [Adding a destination](#adding-a-destination).

A task has no bindings and keeps no connector state. Its endpoint config names catalog prefixes, and
the destination is its own record of what the task has published.

The user-facing reference, covering configuration, prerequisites and limits, is
[docs/reference/Connectors/materialization-connectors/openlineage.md](../docs/reference/Connectors/materialization-connectors/openlineage.md).
This file covers building, deploying and developing the connector.

## Layout

| File | Holds |
| --- | --- |
| `driver.go` | Spec, Validate, Apply and transactor construction |
| `config.go` | Endpoint config, including the prefixes and the `destination` union |
| `controlplane.go` | The two GraphQL queries against the control plane |
| `catalog.go` | Built specs and models, and the lineage graph resolved from them |
| `naming.go` | OpenLineage dataset names for every endpoint |
| `events.go` | OpenLineage events, the edges they assert and the digest of those |
| `engine.go` | The engine: polling the catalog, deciding when to read the destination, and reconciling the two |
| `status.go` | What the task says for itself: its status after each poll, and the wording rules for it and for log lines |
| `transactor.go` | The materialization protocol, which runs the engine and reports its failure |
| `destination.go` | The `destination` interface, its registry, and bounded delivery |
| `snowflake.go` | The Snowflake destination: config, JWT auth, run IDs, publishing and deleting |
| `snowflake_read.go` | Reading lineage back from Snowflake through its SQL API |
| `snowflake_naming.go` | How Snowflake wants events shaped, and identifiers spelled |

## Running it

`./build-local.sh materialize-openlineage` builds `ghcr.io/estuary/materialize-openlineage:local`. The
builder stage runs `go test -tags nozstd -short`, so a failing unit test fails the build.

```yaml
materializations:
  acmeCo/prod/lineage:
    endpoint:
      connector:
        image: <registry>/materialize-openlineage:<tag>
        config:
          control_plane:
            api_key: <service-account-api-key>
          prefixes:
            - prefix: acmeCo/prod/
          destination:
            type: snowflake
            host: orgname-accountname.snowflakecomputing.com
            account: orgname-accountname
            warehouse: LINEAGE_WH
            credentials:
              auth_type: jwt
              user: LINEAGE_SVC
              private_key: <pem>
    bindings: []
```

The task's catalog name is what marks lineage in Snowflake as its own. See [Ownership](#ownership)
before renaming a task or running two against one account.

It makes outbound HTTPS calls to two hosts, and opens no inbound port:

| Destination | Default | Config |
| --- | --- | --- |
| Estuary control-plane GraphQL | `https://api.estuary.dev/api/graphql` | `control_plane.endpoint` |
| Snowflake account: the external-lineage endpoint and the SQL API | none | `destination.host` |

The [docs page](../docs/reference/Connectors/materialization-connectors/openlineage.md) has the
grants, the warehouse, and how to retire a task or remove its lineage by hand. What it leaves out:

- The lineage endpoint takes no role, and the connector names none to the SQL API either, so every
  grant goes to the Snowflake user's **default** role.
- The sandbox role reads lineage without a `VIEW LINEAGE` grant of its own. `PUBLIC` holds it in that
  account, as Snowflake grants it by default. Whether `GET_LINEAGE` works for a role without it has
  not been tried.
- A service-account API key's validity window restarts every time it is used (`refresh_tokens` in
  the control plane, as rewritten by `supabase/migrations/20260608120000_scoped_ci_tokens.sql` in
  estuary/flow), so a running task keeps its own key alive.
- A DELETE sent by hand must carry `sourceDatasetType` with its source. Without it Snowflake ignores
  the source, answers 200, and removes every edge into the target, including other tools'.
- `GET_LINEAGE` from an external node takes named arguments. The positional form, with a NULL version,
  fails with "Invalid argument types".
- The GraphQL query shapes in `controlplane.go` are pinned by hand to what `api.estuary.dev` served on
  2026-12-01. A plane with a control plane of its own sets `control_plane.endpoint`.

## Adding a destination

A destination is a lineage catalog that events are published to, and that can say what a task has
published to it. The connector keeps no state, so a catalog that cannot answer that cannot be a
destination. Adding one takes:

1. A config struct implementing `destinationSpec` (`Validate` and `open`), with `GetFieldDocString`
   for its schema descriptions. `open` is given the task's catalog name, which is the identity its
   lineage is published under.
2. An entry in `destinationKinds`, which names its `type` discriminator, title and description. The
   `destination` config union and its JSON schema are generated from that list, and decoding is strict
   per type.
3. An implementation of `destination`. It must support:
   - **Rendering**. `render` turns a `catalogGraph` into a `rendering`: the events the catalog should
     hold, one per target dataset, and a note for whoever runs the task about lineage it left out.
     This is where a destination decides how lineage is expressed to it. `flattenedEvents` builds one
     event per materialized table with every ancestor as a direct input, and takes an `eventShape`
     for the event type and for how datasets and columns are spelled. A catalog that walks a graph
     across external nodes would build one event per hop from the same graph instead.
   - **Stamping**. `render` gives every event a `stamp`: a value the catalog stores with the lineage
     and returns with it, which changes when what the event asserts changes. It is sent as the
     event's run ID. `lineageEvent.digest` is the fingerprint to build it from. `render` also sets
     `trial`, a second stamp that no event the catalog asserts ever has, which an event is sent under
     before what it replaces is deleted.
   - **Listing what the task has published**. `published` returns every target the task has published
     into and not since cleared, with the stamp of the event last accepted for each. It has to come
     from the catalog's own records, find targets the Estuary catalog no longer mentions, and leave
     out everything another task or tool published.
   - **Listing what is held into a target**. `held` returns every edge into each of up to ten targets,
     saying which the task published (`owned`) and which one keeps the target listed by `published`
     (`anchor`, removed last).
   - **Saying what to leave alone**. A rendering's `keep` lists targets whose lineage stays in place
     if the task has published into them, though no event is rendered for them, each with a reason.
     It is for when the destination suspects the catalog still means them.
   - **Publishing and removing**. `send` publishes one event and `remove` deletes one edge and no
     other.
   - **Comparing names**. `key` gives a dataset the same key however it is spelled, since what a
     catalog returns is rarely spelled as it was sent.
   - **Spelling names**. `show` spells a dataset's name the way the catalog's own UI shows it. Every
     status and log line names a target that way, whether the name came from an event or was read
     back.
   - **Checking**. `check` verifies the configuration without changing anything, for Validate.

   Every call classifies what the catalog answered as an `accountError`, a `rejectedError`, a
   `throttledError`, `errNothingToRemove`, or (anything else) a transient failure. The engine acts on
   the class, so the mapping from status codes to classes belongs to the destination.

Put all of it in `<destination>.go` files, as Snowflake's are. Polling, deciding when to read,
reconciling, retries and failure handling are shared, and work in terms of events, stamps and edges.

The engine assumes what is true of Snowflake: a catalog keeps an edge until it is deleted, and an
edge's column lineage goes when the edge does. A catalog in which each event replaces the one before
has nothing to delete edge by edge; its `held` would report no owned edges for a target that is still
wanted, and clearing a target would be the removal of its anchor.

What Snowflake chose for itself, in the `snowflake*.go` files:

- **Every event is a `COMPLETE`**, since it rejects everything else.
- **Ancestors are flattened onto the materialized table.** See [Flattening](#flattening-transitive-edges).
- **Table and column names are spelled as Snowflake identifiers**, quoted exactly where
  materialize-snowflake quoted them.
- **Events it would store but never display are withheld.**
- **Ownership is the run ID, and the listing is an extra input node.** See [Ownership](#ownership).
- **Reads go through the SQL API.** See [Reading back](#reading-back).
- **A 400 with code 394919 means one unresolvable object, a 404 means the wrong host.** Neither is
  true of HTTP in general.

## Design notes

### No bindings, no state

A materialization can save connector state only inside a transaction, and a transaction needs a
document. A lineage task has no documents of its own, so an earlier design bound an arbitrary "clock"
collection to get transactions, and kept claims in state. That made lineage wait on someone else's
data, and customers would have had to wire up a collection for no reason they could see.

So the task has no bindings. The runtime opens it, sends the one `Acknowledge` that follows `Open`,
and then waits for documents that never come. The connector starts its engine on that `Acknowledge`
and returns no state from it. Everything the engine needs to know about earlier runs it asks the
destination.

Validate and `Open` both refuse a task that has a binding, with a message that says to remove it. A
binding would be read and discarded, and would only suggest that the choice of collection mattered.

The resource schema still has one field, `collection`, annotated `x-collection-name`. The control
plane's connector-tag job marks a materialization connector's spec as failed when its resource schema
has no such location (`crates/agent/src/connector_tags.rs` in estuary/flow), so a schema with no
fields could not be registered. The web app fills that field when a collection is added, which
produces a binding for Validate to refuse.

Verified on the solutions private data plane (runtime v2) on 2026-11-30: a spec with `bindings: []`
publishes, and the runtime opens the connector, runs one recovery commit and leaves the connector
process up. On 2026-12-01 the connector ran that way on the same plane through four test runs, a
throwaway task with `bindings: []` ran on the legacy runtime, and a task given a bad host exited with
status 1, was marked failed, and was restarted by the data plane.

### Ownership

Snowflake keeps one edge per source and target. When an event asserts an edge again, the run ID
stored with it is replaced; an event that leaves an edge out leaves it in place. The run ID is all
Snowflake keeps about who published an edge: `GET_LINEAGE` returns it as `PROCESS:query_id`, exactly
as sent, and returns no job name or producer.

So the run ID carries the task. It is a version 8 UUID, the version whose contents are the sender's:

- Bytes 0-7 are the start of a SHA-256 of the task's catalog name. An edge whose run ID starts with
  them is this task's. A version 4 or 7 UUID from another producer cannot match, since the version
  digit differs.
- Bytes 8-15 are the start of the event's digest: a SHA-256 over its target, its edges and the
  columns each carries.

And every event has one extra input, the task's own node: namespace `estuary/published-by`, named
after the task. Snowflake has no way to list the edges under a namespace (the REST read endpoint
requires a name, and the sandbox role sees no lineage views in `ACCOUNT_USAGE`), but
`GET_LINEAGE(... 'EXTERNAL', 'DOWNSTREAM' ...)` from one node lists everything it feeds. The edge from
the task's node into a table belongs to no other producer, so its run ID is that of the last event of
this task's that Snowflake accepted for the table. One query therefore returns every table the task
has published into, including ones the catalog has since dropped, and says for each whether what was
last accepted is what the catalog asserts now.

The node is visible in Snowsight as one more upstream of each table, and costs one edge per table
against the account's cap.

Two tasks publishing to one account have different names, so different nodes and different run-ID
prefixes, and neither is shown or deletes the other's lineage.

**The limit is the identical edge.** Snowflake holds one edge for a source and a target, whoever
asserts it, under the run ID of whoever asserted it last. So:

- If another tool publishes the very edge this task does, the edge is the other tool's while its run
  ID is on it, and the task leaves it alone. The task's next event for that table puts the task's run
  ID back, and from then the task deletes the edge when the catalog drops it. That includes an edge
  the other tool published first. Names collide only when both tools name a dataset the same way,
  which the OpenLineage naming spec is there to make happen for stores such as Postgres.
- If two lineage tasks have overlapping prefixes, they assert some of the same edges, and each such
  edge is whichever task sent it last's. Neither sends again on seeing the other's run ID, since each
  compares only the run ID on its own node's edge. When the task that owns a shared edge stops
  asserting it, it deletes it, and the other task does not notice until its own event for that table
  changes. The same goes for an edge anyone deletes by hand.
- If another producer holds a table's collection edge when a field is dropped, or column lineage is
  switched off, the dropped column's edge stays. The task does not delete an edge it does not own, so
  it sends its event over the edge as it is. That puts the task's run ID on the edge, and Snowflake
  keeps the columns an event leaves out. The task now owns a column edge the catalog no longer
  asserts, and reads the table as up to date. The column edge goes when the table's lineage next
  changes, since the task then deletes the edge, which is its own by now, and sends it again. This
  was seen twice in Run 6, after an older lineage task with an overlapping prefix had restarted and
  asserted the same edges again: `country` on `CUSTOMERS` and `status` on `ORDERS` each stayed for
  about ten minutes, until the test put the field back.

Reading every table's edges on a schedule would close the second gap at about a warehouse-second per
table, and was left out. The third has a smaller fix. Both are under
[Open questions](#open-questions).

### Reconciling

Each poll renders the events the catalog asserts, one per target, each with its run ID. A reconcile
then:

1. Reads what the task's node feeds (`published`).
2. Sorts targets into three kinds. One the catalog asserts and Snowflake does not list is **new**. One
   listed under a different run ID has **changed**. One listed that the catalog no longer asserts is
   **stale**.
3. Reads every edge into the changed and stale targets (`held`), ten targets to a statement.
4. For a changed target with something to delete, sends the event under its trial run ID. If
   Snowflake accepts it, deletes each edge of the task's that the event no longer asserts, and the
   edge from each bound collection.
5. Sends the event of each new and each changed target, under its own run ID.
6. For a stale target, deletes each edge of the task's, and the edge from the task's node last.

Only an edge whose run ID is the task's is ever deleted. An edge another producer has asserted since
is that producer's, even if this task asserted it first.

The order makes an interrupted reconcile safe to run again. A changed target's event is sent under
its own run ID only once its deletes have gone through, so a target with a delete outstanding still
reads as changed. A stale target keeps the edge it is listed by until the rest are gone.

The trial send is there so that nothing is deleted for an event Snowflake would turn down. A catalog
change can add an input the role cannot resolve, which fails the whole event. Sent first under a run
ID that is the task's but is no event's own, the event either fails, and the table keeps the lineage
it had, or is accepted, and the table still reads as changed until the deletes and the second send
are done.

**Why the collection's edge is deleted and sent again.** Snowflake has no column-level delete: a
DELETE names a source and a target, and takes the column edges between them with it. A changed event
may assert fewer columns than the one it replaces (a deselected field, or column lineage switched
off), and the columns the old one carried are not something one table-level read returns. Reading
them back would take a query per column. So the edge from each bound collection, which is the only
kind that carries columns, is deleted before the event is sent under its own run ID, and for a moment
the table shows no upstream collection. If that send then fails, the next poll finds the edge missing
and sends again. An edge from a bound collection that another producer holds is left as it is, with
whatever columns it has, and the event then takes it over with those columns on it: the third limit
under [Ownership](#ownership).

Bindings that write the same table share one event. Snowflake holds one run ID on the task's edge
into a table, so two events for one table would each read as a change to the other on every poll.
That happens when a table moves from a disabled task to a new one.

### Removed and disabled bindings

A built spec lists the bindings a task runs in `bindings`, and every other binding it has had in
`inactiveBindings`: disabled ones, every binding of a disabled task, and removed ones, which the
control plane carries forward from build to build (`inactive_bindings` in
`crates/validation/src/materialization.rs` of estuary/flow). The built spec does not say which is
which.

The model does. A disabled binding is still in `model.bindings`, and a removed one is gone. So the
detail query fetches `model` beside `builtSpec`, and `parseCatalogSpec` keeps an inactive binding
only if a model binding declares it, matching `resource._meta.path` against the built binding's
resource path (or the resource config itself, for a model the control plane has not stamped with a
path).

A spec that has inactive bindings and comes back with no model fails the poll, which then reconciles
nothing: read as "all removed", it would delete the lineage of every disabled binding.

A disabled binding keeps its lineage: a paused materialization's table still holds what was written
to it, and a paused capture still explains where its collection's data came from. A removed binding
loses it. The same rule covers a capture binding that is pointed at another source table, whose old
resource is carried forward the same way.

### Deleted specs

Deleting a spec clears its row in the control plane and leaves the row in place until its controller
removes it (`spec_type` is written null in `crates/agent`, and the prefix listing in
`live_spec_refs.rs` does not filter on it). In between, the prefix listing returns the name with the
key's capability and a null `liveSpec`. `discover` leaves such a spec out, as it will be once the row
is gone. A name under the prefix with no capability and no spec is still one the key cannot read, and
fails the poll. This is read from the Flow source; no deleted spec was under a prefix in the live
runs.

### When the destination is read

Reading lineage back needs a warehouse, and each read resumes one that has suspended, which Snowflake
bills for at least a minute. So a poll reads the control plane, and reads Snowflake only when:

- the task has just started;
- the events the catalog asserts, or a binding's backfill counter, differ from the last reconcile;
- the last reconcile left something to retry, which makes it every poll while a table is failing;
- fifteen minutes have passed since a change (`recheckDelay`);
- six hours have passed since the last read (`verifyInterval`).

When none of those holds, a poll makes no call to Snowflake at all.

What the engine remembers to decide this lives only in the process, and none of it decides what is
published or deleted. A restart forgets it, reads Snowflake once, and finds the same answer.

The last two reads catch what changes in Snowflake without the catalog saying so. A re-created table
has lost its lineage, including the edge from the task's node, so it is no longer listed and its event
is sent as new. materialize-snowflake re-creates a table some time after the build that backfills it
goes live, which is what the fifteen-minute read is for. The six-hour read covers a table re-created
by hand.

What goes into a digest is only what Snowflake stores: the target, the edges and their columns. A
controller's touch publication, an inferred type and a field description change nothing in it, so
none of them causes a read or a send.

### Reading back

The lineage REST API has a read endpoint, `POST /api/v2/lineage/external-lineage:get`. On 2026-11-30
it answered HTTP 500 (code 300002) for a table, and 400 for a namespace without a name. So lineage is
read with `SNOWFLAKE.CORE.GET_LINEAGE`, through the SQL API (`POST /api/v2/statements`).

The SQL API takes the same key-pair JWT as the lineage endpoint, on the same host, and runs as the
user's default role when no role is named, so both paths have one set of credentials and grants and
the connector needs no database driver. `snowflake_read.go` handles a statement that outlasts the
request (HTTP 202 and a handle to fetch) and a result returned in partitions.

What was seen from the sandbox on 2026-12-01:

- `GET_LINEAGE` takes bind variables for its arguments, and several calls can be joined with
  `UNION ALL` in one statement. A lateral join over a list of names fails ("Error in secure object").
  Calls in one statement run one after another, at about a second each.
- For an external node nothing has been published from, it fails with "External node not found"
  (HTTP 422, code 000005), which for the task's own node means it has published nothing. That check
  comes before the warehouse check.
- For a table that does not exist it fails with code 002003, which fails the whole statement.
  `engine.read` retries each target separately, and `held` omits the missing table from its result.
  The read of the task's own node names no table, so code 002003 there is an error. Only
  "External node not found" means nothing is published.
- A statement refused for privileges (SQL state 42501, not observed) is the role's refusal when it
  reads the task's own node, and fails the task. When it reads tables it may be about those tables, so
  it fails only them.
- A dropped table is no longer listed downstream of the task's node.
- Without a warehouse it fails with code 391920. A warehouse named in the request that does not exist
  leaves the session with none, silently.
- An event is readable about two seconds after its POST is answered, and a deleted edge is gone
  within a second.
- A fully quoted name, `"DB"."SCHEMA"."TABLE"`, is accepted by `GET_LINEAGE`, by the POST and by the
  DELETE. Names read back are stored names, so they are sent quoted.
- An external dataset as the target (a table of the account captured and written elsewhere) is listed
  and read the same way, with `OBJECT_DOMAIN => 'EXTERNAL'` and its namespace.
- An input under `snowflake://<another account>` is resolved in this account all the same: the event
  was rejected (394919) when no table of that name existed here, and the edge was attached to this
  account's table when one did. Under any other scheme it is stored as an external node.

### Run identity is per table

Each table is its own event with its own `runId`. Snowflake keys a lineage process on the `runId`
alone, so a `runId` shared across tables merges them into one process whose N inputs and N outputs
Snowflake cross-multiplies into N*N edges. Per-table runs keep it at N.

The job name is `<task name>:<destination resource>` to match, with the task names joined by `+`
where several write one table. Snowflake ignores job names, but a consumer that keeps one current
shape per job needs them distinct.

### Run lifecycle: every observation is COMPLETE

Snowflake rejects `START` with an HTTP 400 and wants one terminal event per run, so each observation
is published as a `COMPLETE` whose `eventTime` is the observation, which keeps it inside consumers'
default time windows. The activation (the spec's `updatedAt`) is kept in `nominalStartTime`, with the
observation as `nominalEndTime`.

### Failure handling

The task has no transactions to fail in, and the runtime's loop is blocked reading a message that
will not come. So when the engine stops with an error, the connector ends the process with it, through
`cerrors.HandleFinalError`, the handler the shared main function ends with. The runtime restarts the
task with its usual backoff. A
restarted task remembers nothing, reads Snowflake, and carries on from what it finds, so a task that
keeps failing still publishes everything that can be published each time it runs.

What Snowflake answers decides what happens, and each answer below was taken from the sandbox account
unless marked.

| Answer | Read as | Effect |
| --- | --- | --- |
| 401; 403; a body naming insufficient privileges (the last two not observed) | The credentials or their account-level grants are refused | The task fails at once, and on every restart until it is fixed |
| 404 or 405 from the lineage endpoint | A wrong host, or an account without lineage. The error keeps the title of the page that came back and none of its HTML | Same |
| SQL API code 391920 | No warehouse | Same |
| 400, code 394919 | One object the event names does not exist, or the role cannot see it | That table is retried each poll; the rest are unaffected. See below |
| Any other 400 | Snowflake will not take this event as it stands | Same |
| 429, or 503 with `Retry-After` | Throttled | Every worker waits, up to a minute, then retries |
| 408, 5xx, network errors | Transient | Retried three times with backoff, then left for the next poll |

A problem that may pass on its own fails the task once it has lasted three polls in a row
(`failureTolerance`) and ten minutes (`failureGrace`): the control plane or Snowflake not answering,
or one table's lineage not going through. The time floor keeps a one-minute poll interval from failing
a task for a table that took three minutes to create. The count is kept in memory, so a task that
fails for one starts counting again when it restarts.

Snowflake gives a missing table and a table the role was never granted the same code and the same
words. A table is created a little after the build that adds it goes live, so one such answer is
normal. If an **active** binding's table is still unresolved after that, the task fails,
quoting Snowflake's message, which names the role and the object, and saying that the rest of the
catalog is published. A **disabled** binding still gets an event, since its table still holds what was
written to it, but that table may have been dropped, so an unresolved one is logged at debug and
tried again only when Snowflake is next read.

Stale lineage that cannot be deleted because the role can no longer see its table is logged as a
warning and tried again when Snowflake is next read. It does not fail the task: the catalog that is
left is published, and the fix may be that the table is dropped.

A control-plane refusal (a key it rejects, a prefix or a spec the key cannot read) fails the task at
once. A poll that could not read every prefix reconciles nothing: lineage that was merely not read
would look like lineage the catalog had dropped.

### Status

The control plane shows the newest status a task has logged, as a log line with `eventType:
connectorStatus`, and only if it is newer than the task's last activation
(`ConnectorStatus::is_current` in `crates/models/src/status/connector.rs` of estuary/flow). Otherwise
it shows "waiting on connector status" as a warning. Two things follow for a task with no bindings.

**The task reports often enough to be current.** It opens within seconds of a publication, often
before the controller has stamped the activation: on the solutions plane on 2026-12-01 a status
logged as the task opened was stamped eight seconds before the activation, and the task sat at the
warning from then on. So the engine reports as it starts, after every poll, whether or not anything
changed, and once more a minute after the task starts.

**The task's status has to outlast the shared loop's.** `go/materialize/status.go` reports the
progress of transactions as statuses of its own: `Starting up: connecting to the destination` at Open,
the recovery commit or a wait for a scheduled sync at the next one-second tick, and any other stage
once a transaction has been in it for a minute. A task with no bindings is waiting for data from its first
Acknowledge on, so a minute later the loop reports `Waiting, no new collection data since <time>`. It
reports that once, since the text never changes. On a data plane (Run 5, 2026-12-01) that replaced the
task's status until its next poll, nine minutes later at the default interval, and it replaced a
`Publishing nothing.` status the same way.

The engine has no say in what the loop reports, so it answers it. A hook on the logger (`statusWatch`
in `engine.go`) sees every status line the engine did not write, and two seconds later the engine
reports its own again. The two seconds give the two lines different timestamps, in that order. The
answer runs apart from the polling, so a long poll does not delay it, and the engine has a status
from the moment it starts, so there is always one to give. Nothing in it depends on when the loop
reports or how often. `TestTheSharedLoopsStatusDoesNotReplaceTheTasks` runs the shared loop's real
tracker and checks the order. `TestTheConnectorProcessKeepsItsStatus` waits out the real minute in a
child process, and `-short` skips it. The shared-package change that would make the hook unnecessary
is under [Open questions](#open-questions).

The status is the task's line in the dashboard, and every log line shows in its logs, read by people
who have not read this code. `status.go` holds the wording and its rules. A message names what it is
about (the prefixes, the table, the account and host, the privilege), says what happens next, and
says what to change when there is something to change. It carries its cause in its text, since the
dashboard shows the message before the fields. It uses no word from inside the design, and never
sends the reader to the logs. Info is normal progress, Warn is a problem that is being retried or
needs attention without failing the task, and Error is only what fails the task.

The states a status covers, each pinned by `TestTheStatusSaysWhatIsPublishedAndWhatIsNot`, and the
first by `TestTheTaskKeepsReportingItsStatus`:

| State | Status |
| --- | --- |
| Starting, until the first poll has finished | ``Starting: reading the catalog under `acmeCo/prod/` and the lineage this task has published to Snowflake (host).`` |
| Up to date | ``Lineage for 6 tables under `acmeCo/prod/` is published to Snowflake (host).`` |
| More than one poll's work | `Lineage for 300 of 2000 tables … 1700 tables did not fit in this poll's time and will be published on the next.` |
| A table being retried | ``Lineage for 5 of 6 tables … Table `flow.public.late` could not be published and will be retried on the next poll: `` then what Snowflake said, which names the role and the table |
| A disabled binding's table is gone | ``Skipped 1 table whose binding is disabled and which Snowflake (host) cannot find: `…`.`` |
| Nothing to publish | `Publishing nothing.` then why: a prefix with nothing under it, one with no materializations, or no materialization writing to this destination |
| The destination's host names another account | `Publishing nothing.` then how many tables are materialized to which account, the account and host this task was given, the host to set, and how many tables' lineage was left untouched |
| No prefixes | `No catalog prefixes are configured, so this task publishes no lineage.` and what to add |
| Waiting on the control plane | `Waiting on the Estuary control plane: the catalog could not be read on the last 2 polls (…).` |
| Waiting on Snowflake | `Waiting on Snowflake (host).` then what it did not do |
| Failing | `Not publishing lineage, and the task is failing:` then the error, which says what to check |

The status is worked out again on every poll, including one with nothing to do, so that it stops
saying the control plane is being waited on once it has answered.

### Bounded delivery

Reads, events and deletes are sent four at a time. A reconcile has four minutes, after which what is
left waits for the next poll. Every call is cut off at that point, so a statement Snowflake never
finishes, which the SQL API reports as still running for as long as it is asked, cannot hold a poll
open. Each retry is logged as a warning that names the destination and the cause. Three calls in a
row that exhaust their retries, with none answered in between, mean the destination is down: the reconcile is abandoned and counted, and the next poll tries
again. With the destination down a poll ends after a handful of calls, whatever the size of the
catalog.

### Flattening transitive edges

Snowsight walks one external hop *out from* a Snowflake object and does not traverse *through* an
external node, so `source -> collection` would never render. Every transitive ancestor of a bound
collection (capture sources and derivation inputs) therefore becomes a direct input of the
materialized table, and captures and derivations emit no events of their own.

Column detail stays attributed to the collection, so each ancestor costs one table-level edge. On a
real tenant that added 2% of the 20,000-edge account cap.

After flattening, events Snowflake will not display are withheld. That is any event naming no table in
the configured account, such as a materialization to Postgres. And it is any event writing to another
Snowflake account: Snowflake resolves a dataset by `DB.SCHEMA.TABLE` alone and ignores the account in
its namespace, so another account's table would attach to a same-named table in this one. An event
whose output is elsewhere but which reads from a table in the configured account is kept, since that
table's Lineage tab shows it.

An input that is a table of another Snowflake account is sent under `snowflake-account://<account>`,
for the reason in the last bullet of [Reading back](#reading-back): as a `snowflake://` dataset it
would be looked for here.

Accounts are matched by full name: the destination's host and its account identifier, against the
host of each materialize-snowflake spec.

One account has several names: a locator with its region, an organization and account name, a
private-link host. The connector cannot tell that two of them are one account. A destination whose
host names the account differently from its materializations therefore renders no events, and says so
in a warning. On a task that had been publishing, that would also read as the catalog having dropped
every table.

So when a render produces no events at all while withholding tables materialized to another Snowflake
account, it lists those tables in `keep`, and the engine deletes nothing the task has published for
them: it logs the accounts and the host to set, once, and the status counts the tables left in place.
The rule is that narrow on purpose. When any materialization does match the destination, one that
names another account is taken at its word, so a table of the same name in a dev and a prod account
holds nothing back. What it costs: a catalog whose every Snowflake materialization has really moved
to another account leaves its old lineage behind, to be removed by hand.

A locator is unique only within its region, so
`xy12345.us-east-2.aws` and `xy12345.eu-west-1.aws` are different accounts.

Ancestry is resolved over every capture and collection under the prefix.

### Dataset naming

A lineage node joins up with the rest of a catalog only if its name matches what the catalog already
calls the object, so `endpointDataset` fully qualifies each name from the endpoint config plus the
binding. Stores the [OpenLineage naming spec](https://openlineage.io/docs/spec/naming) covers are
named as it gives:

| Store | Namespace | Name |
| --- | --- | --- |
| Postgres | `postgres://host:port` | `database.schema.table` |
| MySQL | `mysql://host:port` | `database.table` |
| SQL Server | `mssql://host:port` | `database.schema.table` |
| BigQuery | `bigquery` | `project.dataset.table` |
| Snowflake | `snowflake://<host without snowflakecomputing.com>` | `database.schema.table` |

Everything else, which is most SaaS connectors plus stores the spec leaves out such as MongoDB and
MotherDuck, is named `estuary-endpoint://<connector>` with the resource path, which stays addressable
while being visibly non-canonical.

Resource paths are qualified by position. For Snowflake that follows how materialize-snowflake builds
its path: one segment is a table in the endpoint's schema, two are a schema and a table. Elsewhere a
one-segment path is a table whose schema (or, for MySQL, database) comes from the binding or the
endpoint config.

For the Snowflake destination, a Snowflake table's name quotes exactly the segments
materialize-snowflake quoted when it created the table, and the same goes for its columns in the
schema and column-lineage facets. Snowflake accepts an event whose column names it cannot resolve and
stores no lineage for them, so a nested field such as `address/city` has to be sent as
`"address/city"`. The input side of column lineage keeps the collection's own field name.

Periods in a Snowflake account identifier become hyphens in the JWT, or Snowflake rejects it with a
bare 401.

### Validate

Validate runs on every publication of the task, including the ones a controller makes on its own, and
a failure fails that publication. So it fails only for what cannot pass on a later attempt: a
malformed config, a binding, overlapping prefixes, an API key the control plane refuses, a prefix the
key cannot read, Snowflake credentials Snowflake refuses (a 401 or 403), a session with no warehouse,
and a role Snowflake says may not read lineage. A prefix with nothing under it, a prefix with no
materialization, no prefixes at all, either service timing out or failing, and a 404 from the
Snowflake host are logged as warnings. A wrong host that answers 404 therefore passes Validate and
fails the task when it starts.

Validate reports all prefix access denials it finds within the shared 30-second control-plane
timeout. It stops immediately if the control plane rejects the API key itself.

The Snowflake check makes three calls, none of which changes anything:

- One empty event to the lineage endpoint. Snowflake refuses it as invalid, which it only does once
  the credentials have passed.
- `SELECT CURRENT_WAREHOUSE()`, which needs no warehouse to answer and is null when the session has
  none. The read below reaches for the warehouse only once the task has published something, so a
  task being set up would otherwise pass without one.
- The read of what the task has published, which tries the path the task will use, and resumes the
  warehouse if the task has published before. For a task that has published nothing, Snowflake
  answers that its node does not exist, and whether it would have refused the role first is not
  known. So for a new task this proves the SQL API and the credentials, and may not prove
  `VIEW LINEAGE`.

`DELETE LINEAGE` is not checked, because no DELETE is certain to be harmless; a role without it fails
the task when the first stale edge comes up for deletion.

## Development

Unit tests are hermetic:

```bash
go test -short ./materialize-openlineage/
```

To refresh `.snapshots/` after a config schema or event change:

```bash
UPDATE_SNAPSHOTS=true go test -short ./materialize-openlineage/
```

The reconcile tests in `engine_test.go` run the engine through the real Snowflake destination against
`fakeAccount` (`snowflake_fake_test.go`), an in-memory account that serves the lineage endpoint and the
SQL API over one store of edges, and behaves as the sandbox was seen to: one edge per pair, a run ID
replaced on re-assertion, an omitted edge kept, and a DELETE without `sourceDatasetType` wiping the
target. `driver_test.go` runs Validate, and the connector under the shared transaction loop with no
bindings. `process_test.go` runs the connector as the runtime does, as a child process spoken to over
stdin and stdout under `boilerplate.RunMain`: Spec, Validate, Apply, Open and the one Acknowledge of a
task with no bindings, a binding being refused, an idle task exiting with an error, and, without
`-short`, the task's status following the shared loop's a minute after the start.

`TestIntegrationSnowflake` drives the engine against a real account through the real destination, with
the catalog served by a fake control plane, so it needs no Flow tenant. The engine reads back through
the SQL API as a task does, and the test checks what is stored through a driver connection of its own,
because Snowflake answers 2xx to events it never resolves. It:

- publishes a postgres → collection → Snowflake chain into a table whose columns include every kind
  of name materialize-snowflake quotes, beside an edge from another producer, and snapshots the event
  sent and every edge stored;
- checks what the task reads back: its table under the run ID it sent, every edge but the other
  producer's as its own, and nothing shown to a task of another name;
- restarts the task from nothing and checks that it sends nothing;
- moves the capture to another source table, switches column-level lineage off, and removes the
  binding the way the control plane does, checking each time that the stale edges are gone, that the
  other producer's are not, and that the table then reads as up to date.

It runs in CI without `-short`, and by default decrypts `testdata/config.yaml` with sops. The role
that config's user defaults to holds only what the test needs:

```sql
GRANT INGEST LINEAGE ON ACCOUNT TO ROLE LINEAGE_CI_ROLE;
GRANT DELETE LINEAGE ON ACCOUNT TO ROLE LINEAGE_CI_ROLE;
GRANT USAGE ON WAREHOUSE CI_WH TO ROLE LINEAGE_CI_ROLE;
GRANT USAGE ON DATABASE CI_DB TO ROLE LINEAGE_CI_ROLE;
GRANT USAGE, CREATE TABLE ON SCHEMA CI_DB.LINEAGE TO ROLE LINEAGE_CI_ROLE;
```

Any other account must be Enterprise Edition or higher, and its user needs the same privileges on its
*default* role. To use one, point `OPENLINEAGE_SNOWFLAKE_CONFIG` at its config. A plain JSON file is
read as-is (anything else goes through sops), and `private_key_file` can name a key on disk in place
of `credentials.private_key`:

```json
{
  "host": "myorg-myaccount.snowflakecomputing.com",
  "account": "myorg-myaccount",
  "database": "MY_DB",
  "schema": "OPENLINEAGE_IT",
  "warehouse": "MY_WH",
  "credentials": {"auth_type": "jwt", "user": "MY_USER"},
  "private_key_file": "/path/to/rsa_key.p8"
}
```

```bash
OPENLINEAGE_SNOWFLAKE_CONFIG=path/to/config.json \
UPDATE_SNAPSHOTS=true go test ./materialize-openlineage/ -run TestIntegrationSnowflake -v
```

Each run creates its own table, `openlineage_it_<unix nanos>`, and publishes as a task of its own,
`estuary-test/openlineage-it/lineage-<unix nanos>`, so that it reads back only what it published.
Snowflake keeps lineage for a year, so on a reused table `GET_LINEAGE` would also return edges from
earlier runs and a dropped edge would go unnoticed. The test's cleanup deletes every edge into the
table and then drops it, in that order, even when the test fails: a dropped table's edges can no
longer be deleted. Only a killed run leaves edges behind; to remove them, `UNDROP` the table, delete
its lineage by target, then drop it again.

CI runs every materialization's `TestIntegration` tests a second time to exercise runtime v1. This
test drives no runtime, so it skips itself in that pass (`testutil.SkipRuntimeV1`).

`TestLiveEndToEnd` and `TestLiveFlattenedCost` run against a live tenant's catalog, publishing to the
same account (`OPENLINEAGE_SNOWFLAKE_CONFIG` applies here too). They skip unless a Flow token and prefix
are set:

```bash
FLOW_TOKEN=$(python3 -c "import json;print(json.load(open('$HOME/Library/Application Support/flowctl/default.json'))['user_access_token'])") \
LINEAGE_PREFIX=acmeCo/ \
go test ./materialize-openlineage/ -run 'TestLive' -v
```

Point `LINEAGE_PREFIX` at a tenant you own, never at a customer's.

## Open questions

- **A task that publishes nothing shows as OK.** A connector status has a message and no severity, so
  a destination whose host names another account shows green in the dashboard, with the problem only
  in the status text and a warning in the logs.
- **The shared loop reports transaction progress for a task that has no transactions.** The engine
  reports its own status again two seconds after each of the loop's (see [Status](#status)), so the
  loop's `Waiting, no new collection data` can show for about that long, a minute after a start. A
  way for a connector to tell `go/materialize` that it reports its own status, or the loop reporting
  no progress for a task with no bindings, would remove the log hook.
- **The web app's warning.** Saving a materialization with no collections shows "No collections",
  saying it will output no data. The docs explain it, and the wording should make an exception for
  this connector.
- **A dropped field's column edge on a collection edge another producer held.** See the limits under
  [Ownership](#ownership). A changed table's event is already sent once under a trial run ID before
  anything is deleted, and that send makes the collection's edge the task's. Deleting that edge after
  the trial send whoever held it before, as is done now only when the task held it, would remove the
  stale column in the same poll with no extra read. It is left out because it deletes an edge that
  was another producer's a moment earlier, which the rule "only the task's own edges are deleted"
  has so far not allowed.
- **Edges that go missing under an unchanged table.** The task compares the run ID on its own node's
  edge, so it does not see one of its other edges being deleted by someone else: another tool, or a
  second lineage task with an overlapping prefix. Reading every table's edges every so often would,
  at about a second of warehouse per table.
- **What Snowflake answers without `INGEST LINEAGE`, `DELETE LINEAGE` or `VIEW LINEAGE`.** The sandbox
  role holds all three, so none of those answers has been seen. The connector treats a 401, a 403, SQL
  state 42501, or a body mentioning insufficient privileges as account-level and names the privilege.
  If Snowflake says it some other way, a missing `INGEST LINEAGE` would read as one rejected event per
  table and a missing `DELETE LINEAGE` as failed deletes; either fails the task after three polls, with
  Snowflake's own message. If it answered a DELETE with the unresolved code, stale edges would be
  retried every six hours with a warning.
- **How the task's node lists a table the role cannot see.** Not tried, since it takes revoking a
  grant. A row that names no table is logged and skipped.
- **What Snowflake answers at the 20,000-edge cap.** Not seen either. It would be read as a rejected
  event.
- **Whether re-sending an edge counts against the cap.** `GET_LINEAGE` shows one edge per source and
  target however often it is sent; quota accounting is not visible.
- **One-year retention.** A table's edges are all sent by one event, so they should expire together,
  drop the table from the task's listing and be sent again at the next read. Not observed.
- **Canonical naming for unmapped connectors.** Most connectors have no OpenLineage namespace and
  fall back to `estuary-endpoint://`, so those nodes will not join objects a catalog already knows
  under another name. Two endpoints of the same connector also share a namespace.
- **The control-plane GraphQL API is undocumented and mid-migration**
  ([estuary/flow#2877](https://github.com/estuary/flow/issues/2877)). Query shapes in `controlplane.go`
  are pinned by hand to what was verified on 2026-12-01 (`model` beside `builtSpec`), with no contract
  test against the live API, so a schema change breaks polling at runtime.
