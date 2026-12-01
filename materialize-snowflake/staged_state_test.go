package connector

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

// recordingSnowflake is a database/sql driver that records every statement
// it is asked to run and answers MERGE INTO and COPY INTO with the result
// rows Snowflake returns for them.
type recordingSnowflake struct{}

type recordingSnowflakeConn struct{}

// recorded holds each statement run and its bound arguments, by position.
var recorded struct {
	mu         sync.Mutex
	statements []string
	args       [][]any
}

func (recordingSnowflake) Open(string) (driver.Conn, error) { return recordingSnowflakeConn{}, nil }

func (recordingSnowflakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("prepare is not implemented")
}
func (recordingSnowflakeConn) Close() error { return nil }
func (recordingSnowflakeConn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("begin is not implemented")
}

func (c recordingSnowflakeConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if _, err := c.QueryContext(ctx, query, args); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}

func (recordingSnowflakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	recorded.statements = append(recorded.statements, query)
	var values []any
	for _, a := range args {
		values = append(values, a.Value)
	}
	recorded.args = append(recorded.args, values)

	switch {
	case strings.HasPrefix(query, "\nMERGE INTO"):
		return &resultRows{
			cols: []string{"number of rows inserted", "number of rows updated", "number of rows deleted"},
			rows: [][]driver.Value{{"1", "0", "0"}},
		}, nil
	case strings.HasPrefix(query, "\nCOPY INTO"):
		return &resultRows{cols: []string{"rows_loaded"}, rows: [][]driver.Value{{"1"}}}, nil
	default:
		return &resultRows{}, nil
	}
}

type resultRows struct {
	cols []string
	rows [][]driver.Value
	next int
}

func (r *resultRows) Columns() []string { return r.cols }
func (r *resultRows) Close() error      { return nil }
func (r *resultRows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}

var registerRecordingSnowflake = sync.OnceFunc(func() {
	stdsql.Register("recordingsnowflake", recordingSnowflake{})
})

// recordedStatements returns the statements run since the recorder was reset.
func recordedStatements() []string {
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	return append([]string(nil), recorded.statements...)
}

// recordedQueries returns the recorded statements other than REMOVE.
func recordedQueries() []string {
	return slices.DeleteFunc(recordedStatements(), func(s string) bool { return strings.HasPrefix(s, "REMOVE ") })
}

// stagedTable resolves a standard-updates table with an integer key and one
// string value, under the given state key.
func stagedTable(t *testing.T, stateKey string) sql.Table {
	t.Helper()
	var name = strings.Split(stateKey, ".")[0]
	table, err := sql.ResolveTable(sql.TableShape{
		Path: sql.TablePath{name},
		Keys: []sql.Projection{{Projection: pf.Projection{
			Field:        "id",
			Ptr:          "/id",
			IsPrimaryKey: true,
			Inference:    pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST},
		}}},
		Values: []sql.Projection{{Projection: pf.Projection{
			Field:     "value",
			Ptr:       "/value",
			Inference: pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST},
		}}},
	}, testDialect)
	require.NoError(t, err)
	table.StateKey = stateKey
	return table
}

// stagedTransactor builds a transactor for the shard covering rangeKey, with
// a standard-updates binding per state key and a recording database.
func stagedTransactor(t *testing.T, rangeKey string, stateKeys ...string) *transactor {
	t.Helper()
	registerRecordingSnowflake()
	recorded.mu.Lock()
	recorded.statements, recorded.args = nil, nil
	recorded.mu.Unlock()

	var keyRange streamV2Range
	require.NoError(t, keyRange.UnmarshalText([]byte(rangeKey)))

	db, err := stdsql.Open("recordingsnowflake", "")
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)

	var d = &transactor{
		primary:   keyRange.keyBegin == 0,
		rangeKey:  rangeKey,
		_range:    &pf.RangeSpec{KeyBegin: keyRange.keyBegin, KeyEnd: keyRange.keyEnd},
		be:        m.NewBindingEvents(),
		db:        db,
		templates: testTemplates,
		version:   "v1",
		stateKeys: make(map[string]bool),
		// Recovery is done, so that Acknowledge runs only the entries' queries.
		didRecovery: true,
	}
	d.store.conn = conn
	d.profiler = boilerplate.NewQueryProfiler(nil, time.Hour, nil, nil, nil)
	t.Cleanup(d.profiler.Stop)
	d.commitProfile = d.profiler.NewProfile()
	for _, sk := range stateKeys {
		d.bindings = append(d.bindings, &binding{target: stagedTable(t, sk)})
		d.stateKeys[sk] = true
	}
	return d
}

// reduce applies a state update to a JSON state document the way the runtime
// consolidates connector state, returning the resulting document.
func reduce(t *testing.T, doc string, patch json.RawMessage) string {
	t.Helper()
	var before, after any
	require.NoError(t, json.Unmarshal([]byte(doc), &before))
	require.NoError(t, json.Unmarshal(patch, &after))
	out, err := json.Marshal(boilerplate.ApplyMergePatch(before, after))
	require.NoError(t, err)
	return string(out)
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

// mergeEntry is the staged entry of a MERGE INTO over one shard's directory.
func mergeEntry(table, dir, version string, lower, upper string) *stateStagedFile {
	return &stateStagedFile{
		Table:     table,
		Query:     "\nMERGE INTO " + table + " USING " + dir,
		StagedDir: dir,
		Version:   version,
		Bounds:    []mergeBoundLiterals{{Lower: lower, Upper: upper}},
		Rows:      1,
	}
}

// copyEntry is the staged entry of a COPY INTO from one shard's directory.
func copyEntry(table, dir string) *stateStagedFile {
	return &stateStagedFile{
		Table:     table,
		Query:     "\nCOPY INTO " + table + " FROM " + dir,
		StagedDir: dir,
		Version:   "v1",
		Rows:      1,
	}
}

// stagedPatch is a state merge patch of staged-file entries.
func stagedPatch(t *testing.T, entries shardedEntries[stateStagedFile]) json.RawMessage {
	t.Helper()
	return mustJSON(t, connectorState{StagedFile: entries})
}

const drainedStagedState = `{"a_table.v1":{"00000000-7fffffff":{},"80000000-ffffffff":{}}}`

func TestUnmarshalStagedState(t *testing.T) {
	var state = mustJSON(t, connectorState{
		StagedFile: shardedEntries[stateStagedFile]{
			"a_table.v1": {
				lowerRangeKey: mergeEntry("a_table", "@flow_v1/al", "v1", "1", "5"),
				upperRangeKey: mergeEntry("a_table", "@flow_v1/au", "v1", "10", "20"),
			},
		},
		Streaming: streamingSection{
			"b_table.v1": {fullRangeKey: {fullKeyRange: {ChannelName: "chan", Routed: 42}}},
		},
	})

	t.Run("primary recovers every shard's entries", func(t *testing.T) {
		var d = stagedTransactor(t, lowerRangeKey, "a_table.v1")
		require.NoError(t, d.UnmarshalState(state))

		require.Len(t, d.state.StagedFile["a_table.v1"], 2)
		require.Equal(t, "@flow_v1/al", d.state.StagedFile["a_table.v1"][lowerRangeKey].StagedDir)
		require.Equal(t, "@flow_v1/au", d.state.StagedFile["a_table.v1"][upperRangeKey].StagedDir)
		require.Equal(t, int64(42), d.state.Streaming.channels("b_table.v1")[fullKeyRange].Routed)
	})

	t.Run("non-primary recovers only its streaming state", func(t *testing.T) {
		var d = stagedTransactor(t, upperRangeKey, "a_table.v1")
		require.NoError(t, d.UnmarshalState(state))

		require.Empty(t, d.state.StagedFile)
		require.Equal(t, int64(42), d.state.Streaming.channels("b_table.v1")[fullKeyRange].Routed)
	})

	t.Run("drained entries are not recovered", func(t *testing.T) {
		var d = stagedTransactor(t, fullRangeKey, "a_table.v1")
		require.NoError(t, d.UnmarshalState(json.RawMessage(drainedStagedState)))
		require.Empty(t, d.state.StagedFile)

		state, err := d.Acknowledge(context.Background(), nil, nil)
		require.NoError(t, err)
		require.Nil(t, state)
		require.Empty(t, recordedStatements())
	})
}

func TestAcknowledgeRejectsUnknownPatchFields(t *testing.T) {
	var d = stagedTransactor(t, fullRangeKey, "a_table.v1")
	var _, err = d.Acknowledge(context.Background(),
		[]json.RawMessage{json.RawMessage(`{"a_table.v1": {"80000000-ffffffff": {"stagedFile@v1": {"Unknown": 1}}}}`)}, nil)
	require.Error(t, err)
}

func TestStageRecordsOwnEntry(t *testing.T) {
	var entry = mergeEntry("a_table", "@flow_v1/a", "v1", "1", "5")

	var primary = stagedTransactor(t, lowerRangeKey, "a_table.v1")
	// A peer's entry, as the primary holds after recovery.
	primary.state.StagedFile.put("a_table.v1", upperRangeKey, mergeEntry("a_table", "@flow_v1/au", "v1", "10", "20"))
	var patch connectorState
	primary.stage(&patch, "a_table.v1", entry)
	require.Equal(t, shardedEntries[stateStagedFile]{"a_table.v1": {lowerRangeKey: entry}}, patch.StagedFile)
	require.Same(t, entry, primary.state.StagedFile["a_table.v1"][lowerRangeKey])
	require.Len(t, primary.state.StagedFile["a_table.v1"], 2)

	var peer = stagedTransactor(t, upperRangeKey, "a_table.v1")
	patch = connectorState{}
	peer.stage(&patch, "a_table.v1", entry)
	require.Equal(t, shardedEntries[stateStagedFile]{"a_table.v1": {upperRangeKey: entry}}, patch.StagedFile)
	require.Empty(t, peer.state.StagedFile)
}

func TestAcknowledgeNonPrimaryExecutesNothing(t *testing.T) {
	var d = stagedTransactor(t, upperRangeKey, "a_table.v1")
	var patch = stagedPatch(t, shardedEntries[stateStagedFile]{
		"a_table.v1": {
			lowerRangeKey: mergeEntry("a_table", "@flow_v1/al", "v1", "1", "5"),
			upperRangeKey: mergeEntry("a_table", "@flow_v1/au", "v1", "10", "20"),
		},
	})

	update, err := d.Acknowledge(context.Background(), []json.RawMessage{patch}, nil)
	require.NoError(t, err)
	require.Nil(t, update)
	require.Empty(t, recordedStatements())
	require.Empty(t, d.state.StagedFile)
}

func TestAcknowledgeLeavesEntriesOfRemovedBindings(t *testing.T) {
	var d = stagedTransactor(t, fullRangeKey, "a_table.v1")
	d.state.StagedFile.put("gone_table.v1", fullRangeKey, mergeEntry("gone_table", "@flow_v1/g", "v1", "1", "5"))

	update, err := d.Acknowledge(context.Background(), nil, nil)
	require.NoError(t, err)
	require.Nil(t, update)
	require.Empty(t, recordedStatements())
	require.NotNil(t, d.state.StagedFile["gone_table.v1"][fullRangeKey])
}

// Every shard records a completed backfill's boundary, and the primary deletes
// the rows published before it once, after every shard's stores.
func TestAcknowledgeAppliesInferredDeletesOnceAfterEveryShardsStores(t *testing.T) {
	var early = time.Date(2026, 9, 29, 0, 0, 0, 0, time.UTC)
	var late = early.Add(time.Second)

	var d = stagedTransactor(t, lowerRangeKey, "a_table.v1")
	d.bindings[0].inferredDeletesSQL = "DELETE FROM a_table WHERE flow_published_at < ?;"
	var own = copyEntry("a_table", "@flow_v1/al")
	own.InferredDeletesBefore = &early
	var peer = &stateStagedFile{Table: "a_table", InferredDeletesBefore: &late}
	d.state.StagedFile.put("a_table.v1", lowerRangeKey, own)
	var patch = stagedPatch(t, shardedEntries[stateStagedFile]{
		"a_table.v1": {lowerRangeKey: own, upperRangeKey: peer},
	})

	update, err := d.Acknowledge(context.Background(), []json.RawMessage{patch}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{own.Query, d.bindings[0].inferredDeletesSQL, "REMOVE @flow_v1/al"}, recordedStatements())
	require.Equal(t, []any{late.UTC().Format(time.RFC3339Nano)}, recorded.args[1])
	require.JSONEq(t, drainedStagedState, reduce(t, string(patch), update.UpdatedJson))
}

func TestTwoShardsApplyEveryEntryOnce(t *testing.T) {
	const sk = "a_table.v1"
	var ctx = context.Background()
	var primary = stagedTransactor(t, lowerRangeKey, sk)
	var peer = stagedTransactor(t, upperRangeKey, sk)
	primary.bindings[0].inferredDeletesSQL = "DELETE FROM a_table WHERE flow_published_at < ?;"
	var boundary = time.Date(2026, 9, 29, 0, 0, 0, 0, time.UTC)

	var state = "{}"
	for txn := range 3 {
		var lowerDir, upperDir = fmt.Sprintf("@flow_v1/l%d", txn), fmt.Sprintf("@flow_v1/u%d", txn)
		var own = mergeEntry("a_table", lowerDir, "v1", "1", "5")
		var theirs = mergeEntry("a_table", upperDir, "v1", "10", "20")
		if txn == 1 {
			own.InferredDeletesBefore, theirs.InferredDeletesBefore = &boundary, &boundary
		}
		var primaryState, peerState connectorState
		primary.stage(&primaryState, sk, own)
		peer.stage(&peerState, sk, theirs)

		var primaryPatch, peerPatch = mustJSON(t, primaryState), mustJSON(t, peerState)
		state = reduce(t, reduce(t, state, primaryPatch), peerPatch)

		var before = len(recordedStatements())
		var patches = []json.RawMessage{primaryPatch, peerPatch}
		primaryUpdate, err := primary.Acknowledge(ctx, patches, nil)
		require.NoError(t, err)
		peerUpdate, err := peer.Acknowledge(ctx, patches, nil)
		require.NoError(t, err)
		require.Nil(t, peerUpdate)

		var merges, deletes, removes []string
		for _, s := range recordedStatements()[before:] {
			switch {
			case strings.HasPrefix(s, "\nMERGE INTO"):
				merges = append(merges, s)
			case s == primary.bindings[0].inferredDeletesSQL:
				deletes = append(deletes, s)
			case strings.HasPrefix(s, "REMOVE "):
				removes = append(removes, s)
			default:
				t.Fatalf("transaction %d ran an unexpected statement: %q", txn, s)
			}
		}
		require.Equal(t, []string{own.Query, theirs.Query}, merges, "transaction %d", txn)
		require.Len(t, deletes, map[bool]int{true: 1}[txn == 1], "transaction %d", txn)
		require.ElementsMatch(t, []string{"REMOVE " + lowerDir, "REMOVE " + upperDir}, removes)

		state = reduce(t, state, primaryUpdate.UpdatedJson)
		require.JSONEq(t, drainedStagedState, state, "transaction %d", txn)
		require.Empty(t, primary.state.StagedFile)
		require.Empty(t, peer.state.StagedFile)
	}
}

// Only the primary reads the shards' state patches.
func TestAcknowledgeRejectsResetPatch(t *testing.T) {
	var reset = []json.RawMessage{json.RawMessage("null")}

	_, err := stagedTransactor(t, lowerRangeKey, "a_table.v1").Acknowledge(context.Background(), reset, nil)
	require.ErrorContains(t, err, "unexpected state reset patch")
	require.Empty(t, recordedStatements())

	update, err := stagedTransactor(t, upperRangeKey, "a_table.v1").Acknowledge(context.Background(), reset, nil)
	require.NoError(t, err)
	require.Nil(t, update)
}
