package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// captureWarnings returns a function that reports the warnings logged since
// it was last called. The hook is removed when the test ends.
func captureWarnings(t *testing.T) func() []string {
	t.Helper()
	saved := logrus.StandardLogger().ReplaceHooks(make(logrus.LevelHooks))
	hook := logtest.NewLocal(logrus.StandardLogger())
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(saved) })
	return func() []string {
		var out []string
		for _, entry := range hook.AllEntries() {
			if entry.Level == logrus.WarnLevel {
				out = append(out, entry.Message)
			}
		}
		hook.Reset()
		return out
	}
}

// harness drives an engine by hand against a fake control plane and a fake
// Snowflake account, through the real Snowflake destination. The test decides
// when it polls and what time it is. The engine's own loop is never started.
type harness struct {
	t       *testing.T
	catalog *fakeControlPlane
	account *fakeAccount
	e       *engine
	now     time.Time
}

const (
	testPrefix = "acmeCo/prod/"
	// otherTask is a second lineage task publishing to the same account.
	otherTask = "acmeCo/ops/other-lineage"
	// ordersTable is where ordersCatalog's materialization writes.
	ordersTable = "FLOW.PUBLIC.ORDERS"
	// airflow is another tool's edge into a table, and its run ID.
	airflow    = "airflow dag.load_orders"
	airflowRun = "0193a1c4-2b7d-7e55-9f10-6a4c8d2e1b33"
)

// newHarness opens a task on an account, as a start or a restart does. With
// no scopes given it publishes testPrefix, with column lineage.
func newHarness(t *testing.T, catalog *fakeControlPlane, account *fakeAccount, task string, scopes ...scope) *harness {
	t.Helper()
	return newHarnessFor(t, catalog, account, newTestSink(t, task), scopes...)
}

// newHarnessFor opens a task whose destination is configured some other way.
func newHarnessFor(t *testing.T, catalog *fakeControlPlane, account *fakeAccount, sink *snowflakeSink, scopes ...scope) *harness {
	t.Helper()
	if scopes == nil {
		scopes = []scope{{prefix: testPrefix, columnLevel: true}}
	}
	h := &harness{t: t, catalog: catalog, account: account, now: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
	h.e = newEngine(catalog.client(t), sink, scopes, time.Minute)
	h.e.limits = fastLimits()
	// The tests poll every minute, and count polls.
	h.e.timing.failureGrace = 0
	h.e.now = func() time.Time { return h.now }
	return h
}

// poll runs one cycle, a poll interval after the last.
func (h *harness) poll() error {
	h.t.Helper()
	h.now = h.now.Add(h.e.pollInterval)
	return h.e.cycle(context.Background())
}

// sync polls once and expects the task not to fail.
func (h *harness) sync() {
	h.t.Helper()
	require.NoError(h.t, h.poll())
}

// lineage lists the edges into a table, naming who sent each.
func (h *harness) lineage(table string) []string {
	owners := strings.NewReplacer(
		newTestSink(h.t, testTask).ownerRun, "lineage",
		newTestSink(h.t, otherTask).ownerRun, "other-lineage",
		airflowRun[:snowflakeOwnerRunLength], "airflow",
	)
	var out []string
	for _, line := range h.account.lineage(table) {
		out = append(out, owners.Replace(line))
	}
	return out
}

func pgCapture(table string) map[string]any {
	return map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/source-postgres:v3",
			"config": map[string]any{"address": "pg.example.com:5432", "database": "shop"},
		},
		"bindings": []any{map[string]any{
			"resourcePath": []string{"public", table},
			"collection":   map[string]any{"name": "acmeCo/prod/orders"},
		}},
	}
}

// ordersCatalog is postgres -> orders -> one Snowflake table.
func ordersCatalog() *fakeControlPlane {
	fake := newFakeControlPlane()
	fake.set("acmeCo/prod/source", "capture", "b1", pgCapture("orders"))
	fake.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0)))
	return fake
}

// What ordersCatalog puts into its table, as the account holds it.
const (
	ordersCollection = `estuary acmeCo/prod/orders ["address/city" "order" flow_published_at id] by lineage`
	ordersSource     = "postgres://pg.example.com:5432 shop.public.orders by lineage"
	ordersAnchor     = "estuary/published-by " + testTask + " by lineage"
	readPublished    = "READ published by " + testTask
)

// published is an account holding ordersCatalog's lineage, sent by testTask,
// beside an edge another tool published into the same table.
func published(t *testing.T, catalog *fakeControlPlane, tables ...string) *fakeAccount {
	t.Helper()
	account := newFakeAccount(t, append(tables, ordersTable)...)
	account.publish(airflowRun, airflow, ordersTable)
	newHarness(t, catalog, account, testTask).sync()
	require.Equal(t, []string{"SEND " + ordersTable}, account.take())
	return account
}

func TestPublishesWhatIsMissingAndThenLeavesTheDestinationAlone(t *testing.T) {
	catalog := ordersCatalog()
	account := newFakeAccount(t, ordersTable)
	h := newHarness(t, catalog, account, testTask)

	// The first poll asks what the task has published, which is nothing.
	h.sync()
	require.Equal(t, []string{readPublished, "SEND " + ordersTable}, account.take(true))
	require.Equal(t, []string{ordersCollection, ordersAnchor, ordersSource}, h.lineage(ordersTable))
	require.EqualValues(t, 1, catalog.detailCalls())

	// While the catalog asserts the same thing, a poll costs the destination
	// nothing: no read, so no warehouse.
	h.sync()
	h.sync()
	require.Empty(t, account.take(true))
	require.EqualValues(t, 1, catalog.detailCalls(), "fetched a built spec that had not been rebuilt")

	// A controller's touch publication changes the build and asserts nothing new.
	catalog.touch("acmeCo/prod/to-sf")
	h.sync()
	require.Empty(t, account.take(true))
	require.EqualValues(t, 2, catalog.detailCalls())

	// A while after a change, and every few hours, it looks again, and finds
	// what it left.
	h.now = h.now.Add(h.e.timing.recheckDelay)
	h.sync()
	require.Equal(t, []string{readPublished}, account.take(true))
	h.sync()
	require.Empty(t, account.take(true))
	h.now = h.now.Add(h.e.timing.verifyInterval)
	h.sync()
	require.Equal(t, []string{readPublished}, account.take(true))
}

// Nothing is kept between runs. A restart, a lost process and a task created
// again under the same name all find what was published in Snowflake.
func TestARestartFindsWhatWasPublished(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)

	restarted := newHarness(t, catalog, account, testTask)
	restarted.sync()
	require.Equal(t, []string{readPublished}, account.take(true), "a restart with nothing changed sends nothing")

	// One that comes back to a changed catalog acts on what Snowflake holds.
	catalog.set("acmeCo/prod/source", "capture", "b2", pgCapture("orders_v2"))
	again := newHarness(t, catalog, account, testTask)
	again.sync()
	require.Equal(t, []string{
		"SEND " + ordersTable,
		"REMOVE estuary acmeCo/prod/orders -> " + ordersTable,
		"REMOVE postgres://pg.example.com:5432 shop.public.orders -> " + ordersTable,
		"SEND " + ordersTable,
	}, account.take(), "the event under its trial run ID, what it replaces, then the event")
	require.Equal(t, []string{
		airflow + " by airflow",
		ordersCollection, ordersAnchor,
		"postgres://pg.example.com:5432 shop.public.orders_v2 by lineage",
	}, again.lineage(ordersTable))
}

// Every way the catalog can stop asserting lineage this task published. In
// each, what the task published goes, and another tool's edge into the same
// table stays.
func TestLineageTheCatalogNoLongerAssertsIsDeleted(t *testing.T) {
	removeCollection := "REMOVE estuary acmeCo/prod/orders -> " + ordersTable
	removeSource := "REMOVE postgres://pg.example.com:5432 shop.public.orders -> " + ordersTable
	removeAnchor := "REMOVE estuary/published-by " + testTask + " -> " + ordersTable
	foreign := airflow + " by airflow"

	for _, tc := range []struct {
		name string
		// change alters the catalog, and may return different prefixes for the
		// task to be restarted with.
		change      func(*fakeControlPlane) []scope
		wantCalls   []string
		wantLineage []string
	}{{
		// The control plane keeps a removed binding among the built spec's
		// inactive ones. Only the model has dropped it.
		name: "a binding is removed",
		change: func(c *fakeControlPlane) []scope {
			spec := snowflakeMaterialization()
			spec["inactiveBindings"] = []any{ordersBinding("orders", 0)}
			c.set("acmeCo/prod/to-sf", "materialization", "b2", spec)
			c.setModel("acmeCo/prod/to-sf", map[string]any{"bindings": []any{}})
			return nil
		},
		wantCalls:   []string{removeCollection, removeSource, removeAnchor},
		wantLineage: []string{foreign},
	}, {
		// The model still lists a disabled binding, and its table still holds
		// what was written to it.
		name: "a binding is disabled",
		change: func(c *fakeControlPlane) []scope {
			spec := snowflakeMaterialization()
			spec["inactiveBindings"] = []any{ordersBinding("orders", 0)}
			c.set("acmeCo/prod/to-sf", "materialization", "b2", spec)
			return nil
		},
		wantLineage: []string{foreign, ordersCollection, ordersAnchor, ordersSource},
	}, {
		// The capture reads another table. Its old binding is carried forward
		// too. The collection's edge is deleted and sent again, because the
		// columns it had cannot be read back and Snowflake keeps any that a
		// later event leaves out.
		name: "a source changes",
		change: func(c *fakeControlPlane) []scope {
			spec := pgCapture("orders_v2")
			spec["inactiveBindings"] = pgCapture("orders")["bindings"]
			c.set("acmeCo/prod/source", "capture", "b2", spec)
			c.setModel("acmeCo/prod/source", modelOf(pgCapture("orders_v2")))
			return nil
		},
		wantCalls: []string{"SEND " + ordersTable, removeCollection, removeSource, "SEND " + ordersTable},
		wantLineage: []string{foreign, ordersCollection, ordersAnchor,
			"postgres://pg.example.com:5432 shop.public.orders_v2 by lineage"},
	}, {
		name: "a field is dropped",
		change: func(c *fakeControlPlane) []scope {
			binding := ordersBinding("orders", 0)
			binding["fieldSelection"] = map[string]any{"keys": []string{"id"}, "values": []string{"order"}}
			c.set("acmeCo/prod/to-sf", "materialization", "b2", snowflakeMaterialization(binding))
			return nil
		},
		wantCalls:   []string{"SEND " + ordersTable, removeCollection, "SEND " + ordersTable},
		wantLineage: []string{foreign, `estuary acmeCo/prod/orders ["order" id] by lineage`, ordersAnchor, ordersSource},
	}, {
		name:        "the materialization is deleted",
		change:      func(c *fakeControlPlane) []scope { c.remove("acmeCo/prod/to-sf"); return nil },
		wantCalls:   []string{removeCollection, removeSource, removeAnchor},
		wantLineage: []string{foreign},
	}, {
		name:        "its prefix is removed from the config",
		change:      func(c *fakeControlPlane) []scope { return []scope{{prefix: "acmeCo/dev/", columnLevel: true}} },
		wantCalls:   []string{removeCollection, removeSource, removeAnchor},
		wantLineage: []string{foreign},
	}, {
		// How a task is retired before it is deleted.
		name:        "every prefix is removed from the config",
		change:      func(c *fakeControlPlane) []scope { return []scope{} },
		wantCalls:   []string{removeCollection, removeSource, removeAnchor},
		wantLineage: []string{foreign},
	}, {
		name:        "column lineage is switched off",
		change:      func(c *fakeControlPlane) []scope { return []scope{{prefix: testPrefix}} },
		wantCalls:   []string{"SEND " + ordersTable, removeCollection, "SEND " + ordersTable},
		wantLineage: []string{foreign, "estuary acmeCo/prod/orders by lineage", ordersAnchor, ordersSource},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := ordersCatalog()
			account := published(t, catalog)

			// Publishing the task with other prefixes restarts it.
			h := newHarness(t, catalog, account, testTask, tc.change(catalog)...)
			h.sync()
			require.Equal(t, tc.wantCalls, account.take())
			require.Equal(t, tc.wantLineage, h.lineage(ordersTable))

			// And that is the end of it.
			h.sync()
			h.now = h.now.Add(h.e.timing.verifyInterval)
			h.sync()
			require.Empty(t, account.take())
		})
	}
}

// Two lineage tasks publishing to one account each find and delete only their
// own lineage, whatever the other does.
func TestTwoTasksShareAnAccount(t *testing.T) {
	const devTable = "FLOW.PUBLIC.ORDERS_DEV"
	catalog := ordersCatalog()
	catalog.set("acmeCo/dev/to-sf", "materialization", "b1", snowflakeMaterialization(ordersBinding("orders_dev", 0)))
	account := published(t, catalog, devTable)

	dev := []scope{{prefix: "acmeCo/dev/", columnLevel: true}}
	other := newHarness(t, catalog, account, otherTask, dev...)
	other.sync()
	require.Equal(t, []string{"READ published by " + otherTask, "SEND " + devTable}, account.take(true),
		"the second task was shown the first one's table")
	require.Equal(t, []string{
		`estuary acmeCo/prod/orders ["address/city" "order" flow_published_at id] by other-lineage`,
		"estuary/published-by " + otherTask + " by other-lineage",
	}, other.lineage(devTable))

	// Each restarts to find its own and nothing to do.
	first := newHarness(t, catalog, account, testTask)
	first.sync()
	newHarness(t, catalog, account, otherTask, dev...).sync()
	require.Empty(t, account.take())

	// The second task is retired. The first one's lineage is as it was.
	newHarness(t, catalog, account, otherTask, []scope{}...).sync()
	require.Equal(t, []string{
		"REMOVE estuary acmeCo/prod/orders -> " + devTable,
		"REMOVE estuary/published-by " + otherTask + " -> " + devTable,
	}, account.take())
	require.Empty(t, first.lineage(devTable))
	require.Equal(t, []string{airflow + " by airflow", ordersCollection, ordersAnchor, ordersSource}, first.lineage(ordersTable))
}

// Two tasks whose prefixes overlap publish the same edges into the same
// table. Snowflake keeps one edge per pair, so each edge is whoever sent it
// last's. Neither sends again on finding the other's run ID, and one that
// stops deletes only what is still its own.
func TestOverlappingTasksDoNotFightOverAnEdge(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)

	other := newHarness(t, catalog, account, otherTask)
	other.sync()
	require.Equal(t, []string{"SEND " + ordersTable}, account.take())
	shared := []string{
		airflow + " by airflow",
		`estuary acmeCo/prod/orders ["address/city" "order" flow_published_at id] by other-lineage`,
		ordersAnchor,
		"estuary/published-by " + otherTask + " by other-lineage",
		"postgres://pg.example.com:5432 shop.public.orders by other-lineage",
	}
	require.Equal(t, shared, other.lineage(ordersTable))

	// The first task finds its own node's edge as it left it, and sends nothing.
	first := newHarness(t, catalog, account, testTask)
	first.sync()
	other.now = other.now.Add(other.e.timing.verifyInterval)
	other.sync()
	require.Empty(t, account.take())

	// The first task is retired. The shared edges are the other's now.
	newHarness(t, catalog, account, testTask, []scope{}...).sync()
	require.Equal(t, []string{"REMOVE estuary/published-by " + testTask + " -> " + ordersTable}, account.take())
	require.Equal(t, append(shared[:2:2], shared[3:]...), other.lineage(ordersTable))

	// The limit of that: when the task that sent the shared edges last is the
	// one to stop, it deletes them, and the one still publishing does not send
	// them again until its own event for the table changes.
	account = published(t, catalog)
	newHarness(t, catalog, account, otherTask).sync()
	account.take()
	newHarness(t, catalog, account, otherTask, []scope{}...).sync()
	require.Len(t, account.take(), 3, "the two shared edges and the other task's node")
	first = newHarness(t, catalog, account, testTask)
	first.sync()
	first.now = first.now.Add(first.e.timing.verifyInterval)
	first.sync()
	require.Empty(t, account.take())
	require.Equal(t, []string{airflow + " by airflow", ordersAnchor}, first.lineage(ordersTable))
}

// Snowflake keeps one edge per source and target, so an edge this task and
// another tool both publish is one edge, and is whoever sent it last's. The
// task deletes it only while it is the task's.
func TestAnIdenticalEdgeBelongsToWhoeverSentItLast(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)

	// Another tool publishes the collection's edge after the task did. The
	// field change would have the task delete that edge and send it again.
	account.publish(airflowRun, "estuary acmeCo/prod/orders", ordersTable)
	binding := ordersBinding("orders", 0)
	binding["fieldSelection"] = map[string]any{"keys": []string{"id"}}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b2", snowflakeMaterialization(binding))
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	require.Equal(t, []string{"SEND " + ordersTable}, account.take(), "deleted an edge that was the other tool's")

	// Sending the event made the edge the task's again. If the other tool has
	// the last word when the catalog drops the table, the edge stays.
	account.publish(airflowRun, "estuary acmeCo/prod/orders", ordersTable)
	catalog.remove("acmeCo/prod/to-sf")
	h.sync()
	require.Equal(t, []string{
		"REMOVE postgres://pg.example.com:5432 shop.public.orders -> " + ordersTable,
		"REMOVE estuary/published-by " + testTask + " -> " + ordersTable,
	}, account.take())
	// It keeps the columns it had before the field was deselected, too: they
	// could only have gone with the edge.
	require.Equal(t, []string{
		airflow + " by airflow",
		`estuary acmeCo/prod/orders ["address/city" "order" flow_published_at id] by airflow`,
	}, h.lineage(ordersTable))

	// And the limit: an edge the other tool published first is taken over by
	// the task's event, and goes when the catalog drops it.
	catalog = ordersCatalog()
	account = newFakeAccount(t, ordersTable)
	account.publish(airflowRun, "postgres://pg.example.com:5432 shop.public.orders", ordersTable)
	h = newHarness(t, catalog, account, testTask)
	h.sync()
	require.Contains(t, h.lineage(ordersTable), ordersSource)
	catalog.remove("acmeCo/prod/to-sf")
	h.sync()
	require.Empty(t, h.lineage(ordersTable), "documented: the two cannot be told apart once the task has sent the edge")
}

// A table that is dropped and re-created loses its lineage, and the catalog
// says nothing has changed.
func TestARecreatedTableGetsItsLineageBack(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	account.take(true)

	// A backfill is the catalog's hint. The table is re-created some time
	// after the build that asks for it goes live.
	catalog.set("acmeCo/prod/to-sf", "materialization", "b2", snowflakeMaterialization(ordersBinding("orders", 1)))
	h.sync()
	require.Equal(t, []string{readPublished}, account.take(true), "looked, and found the old table still there")
	account.drop(ordersTable)
	account.create(ordersTable)
	h.sync()
	require.Empty(t, account.take(true))
	h.now = h.now.Add(h.e.timing.recheckDelay)
	h.sync()
	require.Equal(t, []string{readPublished, "SEND " + ordersTable}, account.take(true))
	require.Len(t, h.lineage(ordersTable), 3)

	// One re-created by hand is found at the next verification.
	h.now = h.now.Add(h.e.timing.recheckDelay)
	h.sync()
	account.take(true)
	account.drop(ordersTable)
	account.create(ordersTable)
	h.sync()
	require.Empty(t, account.take(true))
	h.now = h.now.Add(h.e.timing.verifyInterval)
	h.sync()
	require.Equal(t, []string{readPublished, "SEND " + ordersTable}, account.take(true))
}

// Snowflake says the same thing for a table that does not exist yet and for
// one the role was never granted. One such answer is normal. If it lasts, the
// task fails with Snowflake's message, having published everything else.
func TestATableThatCannotBeResolvedFailsTheTaskIfItLasts(t *testing.T) {
	catalog := ordersCatalog()
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1",
		snowflakeMaterialization(ordersBinding("orders", 0), ordersBinding("late", 0)))
	account := newFakeAccount(t, ordersTable)
	h := newHarness(t, catalog, account, testTask)
	logged := captureWarnings(t)

	h.sync()
	require.Equal(t, []string{"SEND " + ordersTable}, account.take(), "one table's problem held up another")
	require.Contains(t, strings.Join(logged(), "\n"), "Could not publish lineage for table FLOW.PUBLIC.LATE, written by acmeCo/prod/to-sf: Snowflake cannot find a table this lineage names")
	h.sync()

	err := h.poll()
	require.ErrorContains(t, err, "lineage for 1 table could not be published or removed on 3 polls in a row. No other table is held up by it. The first: table FLOW.PUBLIC.LATE, written by acmeCo/prod/to-sf")
	require.ErrorContains(t, err, "table FLOW.PUBLIC.LATE, written by acmeCo/prod/to-sf")
	require.ErrorContains(t, err, "Your primary role LINEAGE_ROLE must have at least one privilege granted on TABLE FLOW.PUBLIC.LATE")
	require.Empty(t, account.take())

	// The task restarts, and the table has been created or granted meanwhile.
	account.create("FLOW.PUBLIC.LATE")
	restarted := newHarness(t, catalog, account, testTask)
	restarted.sync()
	require.Equal(t, []string{"SEND FLOW.PUBLIC.LATE"}, account.take())
	restarted.sync()
	require.Empty(t, account.take(true))
}

// A disabled binding keeps its lineage while its table exists. The table may
// have been dropped, which is not worth failing for, or reading the
// destination every poll for.
func TestAGoneTableOfADisabledBindingNeverFailsTheTask(t *testing.T) {
	catalog := ordersCatalog()
	spec := snowflakeMaterialization(ordersBinding("orders", 0))
	spec["inactiveBindings"] = []any{ordersBinding("gone", 0)}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", spec)
	account := newFakeAccount(t, ordersTable)
	h := newHarness(t, catalog, account, testTask)
	logged := captureWarnings(t)

	for i := 0; i < 5; i++ {
		h.sync()
	}
	require.Equal(t, []string{readPublished, "SEND " + ordersTable}, account.take(true))
	require.Empty(t, logged())
}

// Refused credentials cannot pass on a later attempt, so the task fails with
// what to fix on the poll that finds out.
func TestRefusedCredentialsFailTheTaskAtOnce(t *testing.T) {
	catalog := ordersCatalog()
	account := newFakeAccount(t, ordersTable)
	h := newHarness(t, catalog, account, testTask)

	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		return snowflakeError(401, "390144", "JWT token is invalid.")
	}
	err := h.poll()
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "check the account identifier and user")

	// Reading works and publishing is refused: the role lacks INGEST LINEAGE.
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "send" {
			return snowflakeError(403, "", "Insufficient privileges to operate on account")
		}
		return nil
	}
	err = h.poll()
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "INGEST LINEAGE")

	// A role that may not delete fails when the first stale edge comes up.
	account.intercept = nil
	h.sync()
	catalog.remove("acmeCo/prod/to-sf")
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "remove" {
			return snowflakeError(403, "", "Insufficient privileges to operate on account")
		}
		return nil
	}
	err = h.poll()
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "DELETE LINEAGE")
	require.Len(t, h.lineage(ordersTable), 3)

	// With no warehouse, what was published cannot be read back.
	account.intercept, account.warehouse = nil, ""
	err = newHarness(t, catalog, account, testTask).poll()
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "default warehouse")
}

// A destination that is down ends a poll after a handful of calls, whatever
// the size of the catalog, and fails the task once it has stayed down.
func TestAnOutageIsBoundedAndFailsTheTaskIfItLasts(t *testing.T) {
	catalog := newFakeControlPlane()
	var bindings []map[string]any
	var tables []string
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"} {
		bindings = append(bindings, ordersBinding(name, 0))
		tables = append(tables, "FLOW.PUBLIC."+strings.ToUpper(name))
	}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(bindings...))
	account := newFakeAccount(t, tables...)
	h := newHarness(t, catalog, account, testTask)
	logged := captureWarnings(t)

	var sends int
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind != "send" {
			return nil
		}
		sends++
		return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) }
	}
	h.sync()
	require.LessOrEqual(t, sends, (h.e.limits.outageAfter+h.e.limits.concurrency)*h.e.limits.attempts,
		"kept calling a destination that was not answering")
	require.Contains(t, strings.Join(logged(), "\n"), testDest+" stopped answering part-way through a poll. The lineage there is left as it is, and the next poll tries again.")
	h.sync()
	err := h.poll()
	require.ErrorContains(t, err, "on 3 polls in a row")
	require.ErrorContains(t, err, "stopped answering")

	// It comes back, and the next poll publishes all of it.
	account.intercept = nil
	restarted := newHarness(t, catalog, account, testTask)
	restarted.sync()
	require.Len(t, account.take(), len(tables))

	// The read failing is counted the same way.
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	}
	down := newHarness(t, catalog, account, testTask)
	down.sync()
	down.sync()
	require.ErrorContains(t, down.poll(), "Could not read from "+testDest+" which tables this task has published lineage for: HTTP 503 with an empty response, on 3 polls in a row, so lineage is not being kept up to date")
}

// Without the whole catalog, lineage that was merely not read would look like
// lineage the catalog had dropped. So a poll that cannot read every prefix
// touches nothing.
func TestAnUnreadableCatalogDeletesNothing(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	account.take(true)
	logged := captureWarnings(t)

	catalog.remove("acmeCo/prod/to-sf")
	catalog.fail = func(w http.ResponseWriter, r *http.Request) { http.Error(w, "bad gateway", http.StatusBadGateway) }
	h.sync()
	h.sync()
	require.Empty(t, account.take(true))
	require.Contains(t, strings.Join(logged(), "\n"), "Could not read the catalog from the Estuary control plane: reading the catalog under \"acmeCo/prod/\": control-plane returned HTTP 502: bad gateway. Lineage in "+testDest+" is left as it is, and the next poll tries again. It has failed on 2 polls in a row.")
	require.ErrorContains(t, h.poll(), "the Estuary control plane could not be read on 3 polls in a row, so lineage is not being kept up to date")

	// One good poll in between and the count starts again.
	catalog.fail = nil
	h.sync()
	require.Len(t, account.take(), 3)

	// A key that has lost its access will not get it back by waiting.
	catalog.fail = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"PermissionDenied: svc is not authorized to access prefix or name 'acmeCo/prod/' with required capability read"}]}`))
	}
	err := h.poll()
	require.ErrorAs(t, err, &deniedError{})
	require.ErrorContains(t, err, `reading the catalog under "acmeCo/prod/"`)
	require.ErrorContains(t, err, "grant the API key's service account 'read'")
}

// An event is sent only once everything it replaces has been deleted. Sent
// sooner, the table would read as up to date, and an edge whose delete failed
// would never be tried again.
func TestAFailedDeleteHoldsItsEventBack(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()

	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "remove" && strings.HasPrefix(r.URL.Query().Get("sourceNamespace"), "postgres") {
			return snowflakeError(400, "390142", "Incoming request does not contain a valid payload.")
		}
		return nil
	}
	catalog.set("acmeCo/prod/source", "capture", "b2", pgCapture("orders_v2"))
	h.sync()
	require.Equal(t, []string{"SEND " + ordersTable, "REMOVE estuary acmeCo/prod/orders -> " + ordersTable}, account.take())

	// The collection's edge is gone until the event can be sent, which is the
	// next poll.
	account.intercept = nil
	h.sync()
	require.Equal(t, []string{
		"SEND " + ordersTable,
		"REMOVE postgres://pg.example.com:5432 shop.public.orders -> " + ordersTable,
		"SEND " + ordersTable,
	}, account.take())
	require.Len(t, h.lineage(ordersTable), 4)
	h.sync()
	require.Empty(t, account.take(true), "the table did not read as up to date")

	// A stale table keeps the edge it is listed by until the rest are gone.
	catalog.remove("acmeCo/prod/to-sf")
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "remove" && strings.HasPrefix(r.URL.Query().Get("sourceNamespace"), "postgres") {
			return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) }
		}
		return nil
	}
	h.sync()
	require.Equal(t, []string{"REMOVE estuary acmeCo/prod/orders -> " + ordersTable}, account.take())
	account.intercept = nil
	newHarness(t, catalog, account, testTask).sync()
	require.Equal(t, []string{
		"REMOVE postgres://pg.example.com:5432 shop.public.orders_v2 -> " + ordersTable,
		"REMOVE estuary/published-by " + testTask + " -> " + ordersTable,
	}, account.take())
}

// Stale lineage into a table the role can no longer see cannot be deleted, and
// is not a reason to fail a task whose catalog is otherwise published.
func TestStaleLineageThatCannotBeReachedIsLeftWithAWarning(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	account.take(true)
	logged := captureWarnings(t)

	catalog.remove("acmeCo/prod/to-sf")
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "remove" {
			return snowflakeError(400, snowflakeUnresolved, "Snowflake entity could not be resolved: {0}")
		}
		return nil
	}
	for i := 0; i < 4; i++ {
		h.sync()
	}
	require.Contains(t, strings.Join(logged(), "\n"), "Could not remove lineage for table FLOW.PUBLIC.ORDERS, which no materialization under `acmeCo/prod/` writes any more: "+testDest+" can no longer find the table, or its role can no longer see it")
	require.Equal(t, []string{readPublished, "READ held into " + ordersTable}, account.take(true),
		"tried again before the destination was next due a read")
}

// A prefix that publishes nothing says why, once.
func TestAPrefixThatPublishesNothingIsExplained(t *testing.T) {
	catalog := newFakeControlPlane()
	catalog.set("acmeCo/prod/to-pg", "materialization", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/materialize-postgres:v1",
			"config": map[string]any{"address": "db:5432", "database": "flow", "schema": "public"},
		},
		"bindings": []any{ordersBinding("orders", 0)},
	})
	account := newFakeAccount(t)
	h := newHarness(t, catalog, account, testTask, scope{prefix: testPrefix, columnLevel: true}, scope{prefix: "acmeCo/typo/"})
	logged := captureWarnings(t)

	h.sync()
	require.ElementsMatch(t, []string{
		"There are no captures, collections or materializations under prefix `acmeCo/typo/`, so nothing is published for it. Check the prefix for a typo.",
		"None of the materializations under `acmeCo/prod/` and `acmeCo/typo/` write to " + testDest + ", so there is no lineage to publish.",
	}, logged())
	h.sync()
	require.Empty(t, logged())
	require.Empty(t, account.take())
}

// Lineage follows a collection into another prefix the task publishes.
func TestAncestryCrossesTheConfiguredPrefixes(t *testing.T) {
	catalog := newFakeControlPlane()
	capture := pgCapture("orders")
	capture["bindings"].([]any)[0].(map[string]any)["collection"] = map[string]any{"name": "acmeCo/raw/orders"}
	catalog.set("acmeCo/raw/source", "capture", "b1", capture)
	binding := ordersBinding("orders", 0)
	binding["collection"].(map[string]any)["name"] = "acmeCo/raw/orders"
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(binding))
	account := newFakeAccount(t, ordersTable)

	h := newHarness(t, catalog, account, testTask, scope{prefix: testPrefix}, scope{prefix: "acmeCo/raw/", columnLevel: true})
	h.sync()
	require.Equal(t, []string{
		"estuary acmeCo/raw/orders by lineage", ordersAnchor, ordersSource,
	}, h.lineage(ordersTable), "column lineage follows the materialization's prefix")
}

// A table of the account that is captured and written somewhere else has
// lineage too, shown from the table. Its target is outside Snowflake, and is
// found, read and cleared the same way.
func TestLineageOutOfTheAccountIsReconciledToo(t *testing.T) {
	const out = "postgres://db:5432 flow.public.orders"
	catalog := newFakeControlPlane()
	catalog.set("acmeCo/prod/source", "capture", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/source-snowflake:v1",
			"config": map[string]any{"host": "ab12345.snowflakecomputing.com", "database": "flow"},
		},
		"bindings": []any{map[string]any{
			"resourcePath": []string{"public", "orders"},
			"collection":   map[string]any{"name": "acmeCo/prod/orders"},
		}},
	})
	catalog.set("acmeCo/prod/to-pg", "materialization", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/materialize-postgres:v1",
			"config": map[string]any{"address": "db:5432", "database": "flow", "schema": "public"},
		},
		"bindings": []any{ordersBinding("orders", 0)},
	})
	account := newFakeAccount(t, ordersTable)

	h := newHarness(t, catalog, account, testTask)
	h.sync()
	require.Equal(t, []string{"SEND " + out}, account.take())
	require.Equal(t, []string{
		ordersTable + " by lineage",
		"estuary acmeCo/prod/orders [address/city flow_published_at id order] by lineage",
		ordersAnchor,
	}, h.lineage(out))

	restarted := newHarness(t, catalog, account, testTask)
	restarted.sync()
	require.Equal(t, []string{readPublished}, account.take(true))

	catalog.remove("acmeCo/prod/to-pg")
	restarted.sync()
	require.Equal(t, []string{
		"REMOVE " + ordersTable + " -> " + out,
		"REMOVE estuary acmeCo/prod/orders -> " + out,
		"REMOVE estuary/published-by " + testTask + " -> " + out,
	}, account.take())
	require.Empty(t, h.lineage(out))
}

// Nothing is deleted from a table for an event Snowflake would turn down. The
// event is sent under a trial run ID first, and a table whose event is
// rejected keeps the lineage it had.
func TestARejectedEventDeletesNothing(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	before := h.lineage(ordersTable)

	// The collection gains a second source: a table of this account that the
	// role cannot see, which fails the whole event.
	catalog.set("acmeCo/prod/unseen", "capture", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/source-snowflake:v1",
			"config": map[string]any{"host": "ab12345.snowflakecomputing.com", "database": "raw"},
		},
		"bindings": []any{map[string]any{
			"resourcePath": []string{"public", "orders"},
			"collection":   map[string]any{"name": "acmeCo/prod/orders"},
		}},
	})
	h.sync()
	h.sync()
	require.ErrorContains(t, h.poll(), "RAW.PUBLIC.ORDERS")
	require.Empty(t, account.take(), "took lineage apart for an event that was never accepted")
	require.Equal(t, before, h.lineage(ordersTable))

	// Once the role can see it, the task carries on from what Snowflake holds.
	account.create("RAW.PUBLIC.ORDERS")
	restarted := newHarness(t, catalog, account, testTask)
	restarted.sync()
	require.Equal(t, []string{"SEND " + ordersTable, "REMOVE estuary acmeCo/prod/orders -> " + ordersTable, "SEND " + ordersTable}, account.take())
	require.Len(t, restarted.lineage(ordersTable), 5)
	restarted.sync()
	require.Empty(t, account.take(true))
}

// A table of another Snowflake account cannot be named as a Snowflake dataset:
// Snowflake would look for it in this account, and reject the event or attach
// the edge to a table of the same name. It is published as an external node.
func TestAnInputInAnotherSnowflakeAccountIsAnExternalNode(t *testing.T) {
	catalog := newFakeControlPlane()
	catalog.set("acmeCo/prod/source", "capture", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/source-snowflake:v1",
			"config": map[string]any{"host": "other-account.snowflakecomputing.com", "database": "flow"},
		},
		"bindings": []any{map[string]any{
			"resourcePath": []string{"public", "orders"},
			"collection":   map[string]any{"name": "acmeCo/prod/orders"},
		}},
	})
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0)))
	account := newFakeAccount(t, ordersTable)

	h := newHarness(t, catalog, account, testTask)
	h.sync()
	require.Equal(t, []string{ordersCollection, ordersAnchor, "snowflake-account://other-account flow.public.orders by lineage"}, h.lineage(ordersTable))
	newHarness(t, catalog, account, testTask).sync()
	require.Equal(t, []string{"SEND " + ordersTable}, account.take())
}

// More tables than fit one read, and more work than fits one poll's time.
func TestALargeCatalogIsReadInBatchesAndFinishedOverSeveralPolls(t *testing.T) {
	catalog := newFakeControlPlane()
	var bindings []map[string]any
	var tables []string
	for i := 0; i < 23; i++ {
		bindings = append(bindings, ordersBinding(fmt.Sprintf("t%02d", i), 0))
		tables = append(tables, fmt.Sprintf("FLOW.PUBLIC.T%02d", i))
	}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(bindings...))
	account := newFakeAccount(t, tables...)

	// Each send takes a while, and a poll has time for only some of them. The
	// rest are left for the next poll, and are nobody's failure.
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "send" {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	h := newHarness(t, catalog, account, testTask)
	h.e.limits.concurrency, h.e.limits.budget = 1, 150*time.Millisecond
	logged := captureWarnings(t)
	var polls, sent int
	for ; sent < len(tables); polls++ {
		require.Less(t, polls, 20, "the catalog was never finished")
		h.sync()
		sent += len(account.take())
	}
	require.Greater(t, polls, 1, "the budget did not bound the poll")
	require.Equal(t, len(tables), sent, "a table was sent twice")
	require.Empty(t, logged())
	require.Empty(t, h.e.failing)

	// Every table goes stale at once. Their lineage is read ten tables to a
	// statement.
	account.intercept = nil
	h = newHarness(t, catalog, account, testTask, []scope{}...)
	h.sync()
	var reads, removes int
	for _, call := range account.take(true) {
		if strings.HasPrefix(call, "READ held") {
			reads++
			require.LessOrEqual(t, strings.Count(call, "FLOW.PUBLIC."), readBatch)
		} else if strings.HasPrefix(call, "REMOVE") {
			removes++
		}
	}
	require.Equal(t, 3, reads)
	require.Equal(t, 2*len(tables), removes)
	for _, table := range tables {
		require.Empty(t, h.lineage(table))
	}
}

// A statement Snowflake never finishes cannot hold a poll past its time.
func TestAStatementThatNeverFinishesDoesNotHangAPoll(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind != "query" {
			return nil
		}
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"code":"333334","message":"Asynchronous execution in progress.","statementHandle":"handle-1"}`)
		}
	}
	h := newHarness(t, catalog, account, testTask)
	h.e.limits.budget = 200 * time.Millisecond
	logged := captureWarnings(t)

	started := time.Now()
	h.sync()
	require.Less(t, time.Since(started), 5*time.Second)
	require.Contains(t, strings.Join(logged(), "\n"), testDest+" did not say which tables this task has published lineage for in the time a poll is given. The lineage there is left as it is")
	h.sync()
	require.ErrorContains(t, h.poll(), testDest+" did not say which tables this task has published lineage for in the time a poll is given, on 3 polls in a row")
}

// However short the poll interval, a failure has to last a while before the
// task fails for it: a table can take minutes to be created.
func TestAShortPollIntervalDoesNotShortenTheGrace(t *testing.T) {
	catalog := ordersCatalog()
	account := newFakeAccount(t)
	h := newHarness(t, catalog, account, testTask)
	h.e.timing.failureGrace = defaultTimings.failureGrace

	for i := 0; i < 10; i++ {
		h.sync()
	}
	require.ErrorContains(t, h.poll(), "could not be published or removed on 11 polls in a row")
}

// captureStatuses returns a function that reports the statuses the connector
// has given the control plane since it was last called.
func captureStatuses(t *testing.T) func() []string {
	t.Helper()
	saved := logrus.StandardLogger().ReplaceHooks(make(logrus.LevelHooks))
	seen := &statusLog{}
	logrus.AddHook(seen)
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(saved) })
	return func() []string {
		seen.mu.Lock()
		defer seen.mu.Unlock()
		out := seen.statuses
		seen.statuses = nil
		return out
	}
}

// statusLog is a log hook that keeps every status reported, whoever by.
type statusLog struct {
	mu       sync.Mutex
	statuses []string
}

func (l *statusLog) Levels() []logrus.Level { return logrus.AllLevels }

func (l *statusLog) Fire(entry *logrus.Entry) error {
	if entry.Data["eventType"] == "connectorStatus" {
		l.mu.Lock()
		l.statuses = append(l.statuses, entry.Message)
		l.mu.Unlock()
	}
	return nil
}

// The control plane shows a task's status only if it is newer than the task's
// activation, which it stamps some seconds after the task has started. A task
// that reported only as it started would sit at "waiting on connector status".
func TestTheTaskKeepsReportingItsStatus(t *testing.T) {
	catalog := ordersCatalog()
	account := newFakeAccount(t, ordersTable)
	statuses := captureStatuses(t)
	live := newHarness(t, catalog, account, testTask)
	live.e.now = time.Now
	// The loop reports as it starts, after its first poll, once more a little
	// later for the activation to have been stamped by then, and after every
	// poll from then on, changed or not.
	live.e.pollInterval, live.e.timing.statusRepeat = 150*time.Millisecond, 20*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- live.e.run(ctx) }()
	time.Sleep(400 * time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	got := statuses()
	require.GreaterOrEqual(t, len(got), 4)
	require.Equal(t, testStarting, got[0])
	for _, status := range got[1:] {
		require.Equal(t, testPublished, status)
	}

	// The status a task fails with says so, and why.
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		return snowflakeError(401, "390144", "JWT token is invalid.")
	}
	failing := newHarness(t, catalog, account, testTask)
	failing.e.now = time.Now
	require.Error(t, failing.e.run(context.Background()))
	got = statuses()
	require.Len(t, got, 2)
	require.Equal(t, testStarting, got[0])
	require.Equal(t, "Not publishing lineage, and the task is failing: Snowflake refused the credentials: check the account identifier and user, "+
		"and that the user's public key is registered: HTTP 401, Snowflake error 390144: JWT token is invalid", got[1])
}

// The shared transaction loop reports statuses of its own, and the control
// plane shows whichever status is newest. With no bindings the loop's says
// that the task is waiting for collection data, a minute after it starts, and
// it would show until the task's next poll. So whenever anything else reports
// a status, the task reports its own again a moment later.
func TestTheTasksStatusIsTheLastWord(t *testing.T) {
	const waiting = "Waiting, no new collection data since 2026-12-01 18:41:40 UTC"
	catalog := ordersCatalog()
	account := newFakeAccount(t, ordersTable)
	// The first poll is held up in Snowflake.
	held := make(chan struct{})
	account.intercept = func(string, *http.Request) http.HandlerFunc {
		<-held
		return nil
	}
	statuses := captureStatuses(t)
	live := newHarness(t, catalog, account, testTask)
	live.e.now = time.Now
	// Nothing but the first poll and another status prompts a report.
	live.e.pollInterval, live.e.timing.statusRepeat, live.e.timing.statusHold = time.Hour, time.Hour, 20*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- live.e.run(ctx) }()

	// next waits for n statuses and then a while longer, and returns all that
	// were reported.
	next := func(n int) []string {
		t.Helper()
		var got []string
		require.Eventually(t, func() bool {
			got = append(got, statuses()...)
			return len(got) >= n
		}, 10*time.Second, 5*time.Millisecond)
		time.Sleep(10 * live.e.timing.statusHold)
		return append(got, statuses()...)
	}
	// other reports a status the way the shared loop does.
	other := func(level logrus.Level, status string) {
		logrus.WithField("eventType", "connectorStatus").Log(level, status)
	}

	// A poll in progress does not delay the answer, and the answer is not
	// itself answered.
	require.Equal(t, []string{testStarting}, next(1))
	other(logrus.InfoLevel, waiting)
	require.Equal(t, []string{waiting, testStarting}, next(2))

	close(held)
	require.Equal(t, []string{testPublished}, next(1))
	other(logrus.InfoLevel, waiting)
	require.Equal(t, []string{waiting, testPublished}, next(2))

	// The shared loop reports a warning at another level.
	other(logrus.WarnLevel, "a warning from a binding")
	require.Equal(t, []string{"a warning from a binding", testPublished}, next(2))

	// Once the task has stopped, it says nothing more.
	cancel()
	require.NoError(t, <-done)
	other(logrus.InfoLevel, waiting)
	time.Sleep(10 * live.e.timing.statusHold)
	require.Equal(t, []string{waiting}, statuses())
}

// testDest is how the test destination is named to whoever runs the task.
const testDest = "Snowflake (ab12345.snowflakecomputing.com)"

// The statuses of a task that is starting, and of one whose only table is
// published.
const (
	testStarting  = "Starting: reading the catalog under `acmeCo/prod/` and the lineage this task has published to " + testDest + "."
	testPublished = "Lineage for 1 table under `acmeCo/prod/` is published to " + testDest + "."
)

// Every state a task can be in has a status that names what it is about: the
// prefixes, how many tables, which ones are in trouble and why, and what to
// change. Nothing in one sends the reader somewhere else to find out.
func TestTheStatusSaysWhatIsPublishedAndWhatIsNot(t *testing.T) {
	const cannotFind = "Snowflake cannot find a table this lineage names, or the user's default role has no privilege on it: HTTP 400, Snowflake error 394919: " +
		"Snowflake entity could not be resolved: '%s' - SQL compilation error: Table '%s' does not exist or not authorized. " +
		"Your primary role LINEAGE_ROLE must have at least one privilege granted on TABLE %s"

	catalog := ordersCatalog()
	spec := snowflakeMaterialization(ordersBinding("orders", 0), ordersBinding("late", 0))
	spec["inactiveBindings"] = []any{ordersBinding("gone", 0)}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", spec)
	account := newFakeAccount(t, ordersTable)
	h := newHarness(t, catalog, account, testTask)

	// One table published, one retried with what Snowflake said about it, and
	// a disabled binding's table that is not there.
	h.sync()
	require.Equal(t, "Lineage for 1 of 3 tables under `acmeCo/prod/` is published to "+testDest+". "+
		"Table `FLOW.PUBLIC.LATE` could not be published and will be retried on the next poll: "+
		fmt.Sprintf(cannotFind, "flow.public.late", "FLOW.PUBLIC.LATE", "FLOW.PUBLIC.LATE")+". "+
		"Skipped 1 table whose binding is disabled and which "+testDest+" cannot find: `FLOW.PUBLIC.GONE`.", h.e.status)

	// Healthy.
	account.create("FLOW.PUBLIC.LATE")
	account.create("FLOW.PUBLIC.GONE")
	h.sync()
	h.now = h.now.Add(h.e.timing.verifyInterval)
	h.sync()
	require.Equal(t, "Lineage for 3 tables under `acmeCo/prod/` is published to "+testDest+".", h.e.status)

	// Waiting on the control plane, then on Snowflake.
	catalog.fail = func(w http.ResponseWriter, r *http.Request) { http.Error(w, "bad gateway", http.StatusBadGateway) }
	h.sync()
	h.sync()
	require.Equal(t, "Waiting on the Estuary control plane: the catalog could not be read on the last 2 polls "+
		"(reading the catalog under \"acmeCo/prod/\": control-plane returned HTTP 502: bad gateway). Lineage in "+testDest+" is unchanged until it can be.", h.e.status)
	// Once the control plane answers, the status says what is published again,
	// though there was nothing to do and Snowflake was not read.
	catalog.fail = nil
	account.take(true)
	h.sync()
	require.Equal(t, "Lineage for 3 tables under `acmeCo/prod/` is published to "+testDest+".", h.e.status)
	require.Empty(t, account.take(true))

	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) }
	}
	h.now = h.now.Add(h.e.timing.verifyInterval)
	h.sync()
	require.Equal(t, "Waiting on "+testDest+". Could not read from "+testDest+" which tables this task has published lineage for: HTTP 502 with an empty response. "+
		"The lineage there is left as it is, and the next poll tries again.", h.e.status)
	account.intercept = nil
	h.sync()
	require.Equal(t, "Lineage for 3 tables under `acmeCo/prod/` is published to "+testDest+".", h.e.status)

	// Several tables failing: the first few are named, and the rest counted.
	many := newFakeControlPlane()
	var bindings []map[string]any
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		bindings = append(bindings, ordersBinding(name, 0))
	}
	many.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(bindings...))
	some := newHarness(t, many, newFakeAccount(t, "FLOW.PUBLIC.E"), testTask, scope{prefix: testPrefix}, scope{prefix: "acmeCo/dev/"})
	some.sync()
	require.Equal(t, "Lineage for 1 of 5 tables under `acmeCo/prod/` and `acmeCo/dev/` is published to "+testDest+". "+
		"4 tables could not be published and will be retried on the next poll: `FLOW.PUBLIC.A`, `FLOW.PUBLIC.B`, `FLOW.PUBLIC.C` and 1 more. The first failed with: "+
		fmt.Sprintf(cannotFind, "flow.public.a", "FLOW.PUBLIC.A", "FLOW.PUBLIC.A")+". "+
		"There are no captures, collections or materializations under prefix `acmeCo/dev/`, so nothing is published for it. Check the prefix for a typo.", some.e.status)

	// Nothing to publish, for each reason there can be.
	none := newHarness(t, catalog, account, testTask, scope{prefix: "acmeCo/typo/"})
	none.sync()
	require.Equal(t, "Publishing nothing. There are no captures, collections or materializations under prefix `acmeCo/typo/`, so nothing is published for it. Check the prefix for a typo.", none.e.status)

	elsewhere := newFakeControlPlane()
	elsewhere.set("acmeCo/prod/source", "capture", "b1", pgCapture("orders"))
	none = newHarness(t, elsewhere, account, testTask)
	none.sync()
	require.Equal(t, "Publishing nothing. Prefix `acmeCo/prod/` has no materializations, so nothing is published for it. Lineage is published for the tables that materializations write.", none.e.status)

	elsewhere.set("acmeCo/prod/to-pg", "materialization", "b1", map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/materialize-postgres:v1",
			"config": map[string]any{"address": "db:5432", "database": "flow", "schema": "public"},
		},
		"bindings": []any{ordersBinding("orders", 0)},
	})
	none.sync()
	require.Equal(t, "Publishing nothing. None of the materializations under `acmeCo/prod/` write to "+testDest+", so there is no lineage to publish.", none.e.status)

	retired := newHarness(t, catalog, account, testTask, []scope{}...)
	retired.sync()
	require.Equal(t, "No catalog prefixes are configured, so this task publishes no lineage. Add a prefix to its endpoint config to publish the lineage of the tables materialized under it.", retired.e.status)

	// More to publish than one poll has time for.
	slow := newFakeAccount(t, "FLOW.PUBLIC.A", "FLOW.PUBLIC.B", "FLOW.PUBLIC.C", "FLOW.PUBLIC.D", "FLOW.PUBLIC.E")
	slow.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "send" {
			time.Sleep(60 * time.Millisecond)
		}
		return nil
	}
	busy := newHarness(t, many, slow, testTask)
	busy.e.limits.concurrency, busy.e.limits.budget = 1, 100*time.Millisecond
	busy.sync()
	var published, waiting int
	_, err := fmt.Sscanf(busy.e.status, "Lineage for %d of 5 tables under `acmeCo/prod/` is published to "+testDest+". %d", &published, &waiting)
	require.NoError(t, err, busy.e.status)
	require.Equal(t, 5, published+waiting, busy.e.status)
	require.Positive(t, waiting)
	require.Contains(t, busy.e.status, " did not fit in this poll's time and will be published on the next.")
}

// One Snowflake account goes by several names. If the destination's host is
// changed to another name for the same account, no materialization matches it
// any more, and every table would read as dropped from the catalog. The
// lineage is left where it is, and the task says why.
func TestAHostThatNamesTheAccountDifferentlyDeletesNothing(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	before := account.lineage(ordersTable)

	cfg := snowflakeConfigForTest()
	cfg.Host, cfg.Account = "acme-prod.snowflakecomputing.com", "acme-prod"
	renamed, err := newSnowflakeSink(cfg, testTask)
	require.NoError(t, err)
	h := newHarnessFor(t, catalog, account, renamed)
	logged := captureWarnings(t)

	h.sync()
	h.now = h.now.Add(h.e.timing.verifyInterval)
	h.sync()
	require.Empty(t, account.take(), "deleted lineage for tables the catalog still writes")
	require.Equal(t, before, account.lineage(ordersTable))
	// The log says it once for the task and once for the tables it left alone,
	// however many there are, each time naming the account the materializations
	// use, the account and host this task was given, and the host to set.
	const mismatch = "1 table is materialized to Snowflake account `ab12345`, and this task's destination is account `acme-prod` (host `acme-prod.snowflakecomputing.com`), so its lineage is not published. " +
		"If that is the same account under another name, set the destination's host to `ab12345.snowflakecomputing.com`, the host those Snowflake materializations use."
	require.Equal(t, []string{
		mismatch,
		"Left the lineage already published for 1 table untouched (`FLOW.PUBLIC.ORDERS`): your catalog still materializes a table of that name, to Snowflake account `ab12345`, " +
			"and this task's destination is account `acme-prod` (host `acme-prod.snowflakecomputing.com`). " +
			"If that is the same account under another name, set the destination's host to `ab12345.snowflakecomputing.com`, the host those Snowflake materializations use. " +
			"If the table has moved to another account, remove its old lineage by hand.",
	}, logged()[:2])
	// And so does the status, with nothing left to look up.
	require.Equal(t, "Publishing nothing. "+mismatch+" Lineage already published for 1 table was left untouched.", h.e.status)

	// With the host put right, it is all still there.
	fixed := newHarness(t, catalog, account, testTask)
	fixed.sync()
	require.Empty(t, account.take())

	// A table the catalog has really dropped goes, whatever the host.
	catalog.remove("acmeCo/prod/to-sf")
	h = newHarnessFor(t, catalog, account, renamed)
	h.sync()
	require.Len(t, account.take(), 3)
}

// What the task did is logged a table at a time, by the name Snowflake shows
// for it, whichever way the catalog spells it. A table whose lineage changes
// is reported as updated: the edge deleted to take a dropped column with it is
// sent again, and is no loss of lineage. The node a task lists its own tables
// by is nobody's upstream source, and its removal is reported as the end of
// clearing a table, which says nothing of what anyone else published there.
func TestProgressIsLoggedByTable(t *testing.T) {
	catalog := ordersCatalog()
	account := newFakeAccount(t, ordersTable)
	saved := logrus.StandardLogger().ReplaceHooks(make(logrus.LevelHooks))
	hook := logtest.NewLocal(logrus.StandardLogger())
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(saved) })
	info := func() []string {
		var out []string
		for _, entry := range hook.AllEntries() {
			if entry.Level == logrus.InfoLevel {
				out = append(out, entry.Message)
			}
		}
		hook.Reset()
		return out
	}

	h := newHarness(t, catalog, account, testTask)
	h.sync()
	require.Equal(t, []string{
		"Published lineage for table FLOW.PUBLIC.ORDERS, written by acmeCo/prod/to-sf.",
		"Updated lineage in " + testDest + ": published lineage for 1 table.",
	}, info())

	// A field is dropped.
	binding := ordersBinding("orders", 0)
	binding["fieldSelection"] = map[string]any{"keys": []string{"id"}, "values": []string{"order"}}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b2", snowflakeMaterialization(binding))
	h.sync()
	require.Equal(t, []string{
		"Updated lineage for table FLOW.PUBLIC.ORDERS, written by acmeCo/prod/to-sf, to match your catalog.",
		"Updated lineage in " + testDest + ": updated lineage for 1 table.",
	}, info())

	// The capture reads another table, so one source's edge goes for good.
	source := pgCapture("orders_v2")
	catalog.set("acmeCo/prod/source", "capture", "b2", source)
	catalog.setModel("acmeCo/prod/source", modelOf(source))
	h.sync()
	require.Equal(t, []string{
		"Updated lineage for table FLOW.PUBLIC.ORDERS, written by acmeCo/prod/to-sf, to match your catalog.",
		"Updated lineage in " + testDest + ": updated lineage for 1 table; removed 1 lineage edge.",
	}, info())

	catalog.remove("acmeCo/prod/to-sf")
	h.sync()
	require.ElementsMatch(t, []string{
		"Removed the lineage edge from acmeCo/prod/orders (estuary) to table FLOW.PUBLIC.ORDERS: no materialization under `acmeCo/prod/` writes that table any more.",
		"Removed the lineage edge from shop.public.orders_v2 (postgres://pg.example.com:5432) to table FLOW.PUBLIC.ORDERS: no materialization under `acmeCo/prod/` writes that table any more.",
		"Finished removing what this task published into table FLOW.PUBLIC.ORDERS. Anything another tool or task published into that table is left as it is.",
		"Updated lineage in " + testDest + ": removed 2 lineage edges.",
	}, info())
}

// Deleting a capture, a collection or a materialization leaves its name listed
// under the prefix for a while, with no spec behind it. That is a spec that is
// gone, and its lineage goes with it.
func TestADeletedSpecIsGoneAndIsNotAnError(t *testing.T) {
	catalog := ordersCatalog()
	account := published(t, catalog)
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	logged := captureWarnings(t)

	catalog.delete("acmeCo/prod/source")
	h.sync()
	require.Equal(t, []string{
		"SEND " + ordersTable,
		"REMOVE estuary acmeCo/prod/orders -> " + ordersTable,
		"REMOVE postgres://pg.example.com:5432 shop.public.orders -> " + ordersTable,
		"SEND " + ordersTable,
	}, account.take())
	require.Empty(t, logged())

	catalog.delete("acmeCo/prod/to-sf")
	h.sync()
	require.Equal(t, []string{
		"REMOVE estuary acmeCo/prod/orders -> " + ordersTable,
		"REMOVE estuary/published-by " + testTask + " -> " + ordersTable,
	}, account.take())
	require.Equal(t, "Publishing nothing. There are no captures, collections or materializations under prefix `acmeCo/prod/`, so nothing is published for it. Check the prefix for a typo.", h.e.status)
}

// The same table name in two Snowflake accounts, as with a dev and a prod
// account. While the task publishes anything for its own account, a table of
// that name written to another account is another table, and lineage this
// task published for its own goes when its binding does.
func TestATableOfTheSameNameInAnotherAccountHoldsNothingBack(t *testing.T) {
	catalog := ordersCatalog()
	dev := snowflakeMaterialization(ordersBinding("orders", 0), ordersBinding("events", 0))
	dev["config"].(map[string]any)["config"].(map[string]any)["host"] = "acme-dev.snowflakecomputing.com"
	catalog.set("acmeCo/prod/to-dev", "materialization", "b1", dev)
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1",
		snowflakeMaterialization(ordersBinding("orders", 0), ordersBinding("events", 0)))
	account := newFakeAccount(t, ordersTable, "FLOW.PUBLIC.EVENTS")
	h := newHarness(t, catalog, account, testTask)
	h.sync()
	account.take()

	// Prod stops writing `events`. Dev still writes a table of that name.
	catalog.set("acmeCo/prod/to-sf", "materialization", "b2", snowflakeMaterialization(ordersBinding("orders", 0)))
	h.sync()
	require.Len(t, account.take(), 3, "held back lineage for a table of the same name in another account")
	require.Empty(t, h.lineage("FLOW.PUBLIC.EVENTS"))
	require.Contains(t, h.e.status, "Lineage for 1 table under `acmeCo/prod/` is published to "+testDest+".")
	require.Contains(t, h.e.status, "2 tables are materialized to Snowflake account `acme-dev`")
	require.NotContains(t, h.e.status, "left untouched")
}

// One table Snowflake will not let the role read is that table's problem. The
// tables read in the same statement are read again without it.
func TestOneTableThatCannotBeReadDoesNotHoldUpItsBatch(t *testing.T) {
	catalog := newFakeControlPlane()
	var bindings []map[string]any
	var names []string
	for _, name := range []string{"a", "b", "c", "d"} {
		bindings = append(bindings, ordersBinding(name, 0))
		names = append(names, "FLOW.PUBLIC."+strings.ToUpper(name))
	}
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1", snowflakeMaterialization(bindings...))
	account := newFakeAccount(t, names...)
	newHarness(t, catalog, account, testTask).sync()
	account.take()

	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if kind == "query" && bytes.Contains(body, []byte("'UPSTREAM'")) && bytes.Contains(body, []byte("FLOW.PUBLIC.B")) {
			return snowflakeState(422, "003001", "42501", "SQL access control error: Insufficient privileges to operate on table 'B'")
		}
		return nil
	}
	h := newHarness(t, catalog, account, testTask, []scope{}...)
	h.sync()
	for _, table := range names {
		if table == "FLOW.PUBLIC.B" {
			require.Len(t, h.lineage(table), 2, "touched a table it could not read")
		} else {
			require.Empty(t, h.lineage(table), "%s was held up by another table's problem", table)
		}
	}
}

// A missing table rejects the batch. A privilege failure on another table
// during the individual reads must not send the whole batch around again.
func TestRejectedBatchIsSplitOnlyOnce(t *testing.T) {
	catalog := newFakeControlPlane()
	catalog.set("acmeCo/prod/to-sf", "materialization", "b1",
		snowflakeMaterialization(ordersBinding("a", 0), ordersBinding("b", 0), ordersBinding("c", 0)))
	account := newFakeAccount(t, "FLOW.PUBLIC.A", "FLOW.PUBLIC.B", "FLOW.PUBLIC.C")
	newHarness(t, catalog, account, testTask).sync()

	var reads int
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind != "query" {
			return nil
		}
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if !bytes.Contains(body, []byte("'UPSTREAM'")) {
			return nil
		}
		reads++
		if bytes.Contains(body, []byte("FLOW.PUBLIC.B")) {
			return snowflakeError(422, snowflakeNoSuchObject, "Table 'B' does not exist or not authorized.")
		}
		if bytes.Contains(body, []byte("FLOW.PUBLIC.C")) {
			return snowflakeState(422, "003001", "42501", "Insufficient privileges to operate on table 'C'")
		}
		return nil
	}
	h := newHarness(t, catalog, account, testTask, []scope{}...)
	h.sync()
	require.Equal(t, 4, reads, "one batch and one read per table")
	require.Empty(t, h.lineage("FLOW.PUBLIC.A"))
	require.Len(t, h.lineage("FLOW.PUBLIC.B"), 2)
	require.Len(t, h.lineage("FLOW.PUBLIC.C"), 2)
}
