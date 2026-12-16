package connector

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"regexp"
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

// An entry staged under an earlier spec runs its own query, because its
// columns may not match the binding's.
func TestAcknowledgeRunsEntriesOfEarlierSpecIndividually(t *testing.T) {
	var d = stagedTransactor(t, lowerRangeKey, "a_table.v1")
	var own = mergeEntry("a_table", "@flow_v1/al", "v1", "1", "5")
	var peer = mergeEntry("a_table", "@flow_v1/au", "v0", "10", "20")
	d.state.StagedFile.put("a_table.v1", lowerRangeKey, own)
	var patch = stagedPatch(t, shardedEntries[stateStagedFile]{
		"a_table.v1": {lowerRangeKey: own, upperRangeKey: peer},
	})

	update, err := d.Acknowledge(context.Background(), []json.RawMessage{patch}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{own.Query, peer.Query}, recordedQueries())
	require.JSONEq(t, drainedStagedState, reduce(t, string(patch), update.UpdatedJson))
}

func TestAcknowledgeCoalescesShardCopies(t *testing.T) {
	var d = stagedTransactor(t, lowerRangeKey, "a_table.v1")
	var own = copyEntry("a_table", "@flow_v1/al")
	var peer = mergeEntry("a_table", "@flow_v1/au", "v1", "10", "20")
	peer.CopyQuery, peer.CopyStagedDir = "\nCOPY INTO a_table FROM @flow_v1/ac", "@flow_v1/ac"
	d.state.StagedFile.put("a_table.v1", lowerRangeKey, own)
	var patch = stagedPatch(t, shardedEntries[stateStagedFile]{
		"a_table.v1": {lowerRangeKey: own, upperRangeKey: peer},
	})

	update, err := d.Acknowledge(context.Background(), []json.RawMessage{patch}, nil)
	require.NoError(t, err)

	var queries = recordedQueries()
	require.Len(t, queries, 2, "the peer's MERGE, then one COPY of every shard's new rows")
	require.Equal(t, peer.Query, queries[0])
	require.True(t, strings.HasPrefix(queries[1], "\nCOPY INTO a_table"), queries[1])
	require.Contains(t, queries[1], "FROM @flow_v1/a\n) PATTERN = '.*(l|c)/.*';")
	require.JSONEq(t, drainedStagedState, reduce(t, string(patch), update.UpdatedJson))
}

// Every MERGE INTO of a table runs before any COPY INTO of it, so that no
// MERGE scans the rows a COPY appends.
func TestAcknowledgeRunsMergesBeforeCopies(t *testing.T) {
	var staleCopy = copyEntry("a_table", "@flow_v1/b")
	staleCopy.Version = "v0"

	for _, tc := range []struct {
		name    string
		entries map[string]*stateStagedFile
		want    []string
	}{
		{
			name: "a lone COPY between coalesced MERGEs",
			entries: map[string]*stateStagedFile{
				"00000000-3fffffff": mergeEntry("a_table", "@flow_v1/a", "v1", "1", "5"),
				"40000000-7fffffff": copyEntry("a_table", "@flow_v1/b"),
				"80000000-ffffffff": mergeEntry("a_table", "@flow_v1/c", "v1", "10", "20"),
			},
			want: []string{"MERGE", "COPY"},
		},
		{
			name: "a COPY of an earlier spec before a MERGE",
			entries: map[string]*stateStagedFile{
				lowerRangeKey: staleCopy,
				upperRangeKey: mergeEntry("a_table", "@flow_v1/c", "v1", "10", "20"),
			},
			want: []string{"MERGE", "COPY"},
		},
		{
			name: "a lone COPY before a lone MERGE",
			entries: map[string]*stateStagedFile{
				lowerRangeKey: copyEntry("a_table", "@flow_v1/b"),
				upperRangeKey: mergeEntry("a_table", "@flow_v1/c", "v1", "10", "20"),
			},
			want: []string{"MERGE", "COPY"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var primary = slices.Min(slices.Collect(maps.Keys(tc.entries)))
			var d = stagedTransactor(t, primary, "a_table.v1")
			d.state.StagedFile.put("a_table.v1", primary, tc.entries[primary])
			var patch = stagedPatch(t, shardedEntries[stateStagedFile]{"a_table.v1": tc.entries})

			_, err := d.Acknowledge(context.Background(), []json.RawMessage{patch}, nil)
			require.NoError(t, err)

			var kinds []string
			for _, q := range recordedQueries() {
				kinds = append(kinds, strings.Fields(q)[0])
			}
			require.Equal(t, tc.want, kinds)
		})
	}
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

// A non-primary shard leaves the Snowpipe and legacy streaming entries of a
// task recorded before it was split, so that only the primary applies them.
func TestAcknowledgeNonPrimaryLeavesEntriesOfEveryWritePath(t *testing.T) {
	var d = stagedTransactor(t, upperRangeKey, "pipe.v1", "v1.v1")
	require.NoError(t, d.UnmarshalState(json.RawMessage(`{
		"pipe.v1": {"00000000-ffffffff": {"snowpipeClassic@v1": {"Table": "PIPED", "PipeName": "OLD_PIPE"}}},
		"v1.v1": {"00000000-ffffffff": {"streamingLegacy@v1": {"StreamBlobs": []}}}
	}`)))
	require.Empty(t, d.state.SnowpipeClassic)
	require.Empty(t, d.state.StreamingLegacy)

	update, err := d.Acknowledge(context.Background(), nil, nil)
	require.NoError(t, err)
	require.Nil(t, update)
	require.Empty(t, recordedStatements())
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
		require.Len(t, merges, 1, "transaction %d", txn)
		require.Contains(t, merges[0], "FROM @flow_v1/ (PATTERN => '"+stagedDirsPattern([]string{lowerDir, upperDir})+"')")
		require.Contains(t, merges[0], "LEAST(")
		require.Contains(t, merges[0], "GREATEST(")
		require.Len(t, deletes, map[bool]int{true: 1}[txn == 1], "transaction %d", txn)
		require.ElementsMatch(t, []string{"REMOVE " + lowerDir, "REMOVE " + upperDir}, removes)

		state = reduce(t, state, primaryUpdate.UpdatedJson)
		require.JSONEq(t, drainedStagedState, state, "transaction %d", txn)
		require.Empty(t, primary.state.StagedFile)
		require.Empty(t, peer.state.StagedFile)
	}
}

func TestCombineBounds(t *testing.T) {
	var keys = stagedTable(t, "a_table.v1").Keys
	var bounded = func(lower, upper string) *stateStagedFile {
		return &stateStagedFile{Bounds: []mergeBoundLiterals{{Lower: lower, Upper: upper}}}
	}

	var got = combineBounds(keys, []*stateStagedFile{bounded("1", "5"), bounded("10", "20"), bounded("1", "20")})
	require.Equal(t, "LEAST(1::INTEGER, 10::INTEGER)", got[0].LiteralLower)
	require.Equal(t, "GREATEST(5::INTEGER, 20::INTEGER)", got[0].LiteralUpper)

	got = combineBounds(keys, []*stateStagedFile{bounded("1", "5"), bounded("1", "20")})
	require.Equal(t, "1", got[0].LiteralLower)
	require.Equal(t, "GREATEST(5::INTEGER, 20::INTEGER)", got[0].LiteralUpper)

	got = combineBounds(keys, []*stateStagedFile{bounded("1", "5"), {Bounds: []mergeBoundLiterals{{}}}})
	require.Empty(t, got[0].LiteralLower)
	require.Empty(t, got[0].LiteralUpper)

	require.Nil(t, combineBounds(keys, []*stateStagedFile{bounded("1", "5"), bounded("10", "20")})[0].Ranges)

	var ranged = func(ranges ...[2]string) *stateStagedFile {
		return &stateStagedFile{Bounds: []mergeBoundLiterals{{Lower: ranges[0][0], Upper: ranges[len(ranges)-1][1], Ranges: ranges}}}
	}
	var rangesOf = func(items ...*stateStagedFile) [][2]string {
		var out [][2]string
		for _, r := range combineBounds(keys, items)[0].Ranges {
			out = append(out, [2]string{r.LiteralLower, r.LiteralUpper})
		}
		return out
	}

	// Ranges that overlap or repeat become one, and an item without ranges
	// adds its whole bound.
	var split = ranged([2]string{"'c'", "'e'"}, [2]string{"'m'", "'p'"})
	got = combineBounds(keys, []*stateStagedFile{bounded("'a'", "'b'"), split, split, ranged([2]string{"'d'", "'f'"}, [2]string{"'o'", "'o'"})})
	require.Equal(t, "LEAST('a'::INTEGER, 'c'::INTEGER, 'd'::INTEGER)", got[0].LiteralLower)
	require.Equal(t, "GREATEST('b'::INTEGER, 'p'::INTEGER, 'o'::INTEGER)", got[0].LiteralUpper)
	require.Equal(t, []sql.MergeRange{{LiteralLower: "'a'", LiteralUpper: "'b'"}, {LiteralLower: "'c'", LiteralUpper: "'f'"}, {LiteralLower: "'m'", LiteralUpper: "'p'"}}, got[0].Ranges)

	// Keys compare unquoted, so "it's" sorts before "it0", though its literal
	// sorts after.
	require.Equal(t, [][2]string{{"'a'", "'it''s'"}, {"'it0'", "'z'"}},
		rangesOf(ranged([2]string{"'a'", "'it''s'"}, [2]string{"'y'", "'z'"}), ranged([2]string{"'it0'", "'y'"})))

	// Ranges that cover everything between them leave no split.
	require.Nil(t, rangesOf(ranged([2]string{"'a'", "'c'"}, [2]string{"'x'", "'z'"}), bounded("'b'", "'y'")))

	// Past the most ranges of a bound, the narrowest gaps close.
	var many []*stateStagedFile
	for _, c := range "acegikmoqs" {
		many = append(many, ranged([2]string{"'" + string(c) + "'", "'" + string(c) + "'"}, [2]string{"'" + string(c) + "z'", "'" + string(c) + "z'"}))
	}
	var capped = rangesOf(many...)
	require.Len(t, capped, 8)
	require.Equal(t, "'a'", capped[0][0])
	require.Equal(t, "'sz'", capped[7][1])
}

func TestUnquoteLiteral(t *testing.T) {
	for _, s := range []string{"", "plain", "it's", `a\b`, `\'`, `'\`, `\\''`, `''\\`, "2026-11-20"} {
		var got, ok = unquoteLiteral(testDialect.Literal(s))
		require.True(t, ok, s)
		require.Equal(t, s, got)
	}
	for _, literal := range []string{"", "'", "5", "'a", "a'", "NULL"} {
		var _, ok = unquoteLiteral(literal)
		require.False(t, ok, literal)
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

func TestCombineBoundsOfStagedKeys(t *testing.T) {
	table, err := sql.ResolveTable(sql.TableShape{
		Path: sql.TablePath{"a_table"},
		Keys: []sql.Projection{
			{Projection: pf.Projection{Field: "name", Ptr: "/name", IsPrimaryKey: true,
				Inference: pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST}}},
			{Projection: pf.Projection{Field: "ts", Ptr: "/ts", IsPrimaryKey: true,
				Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{Format: "date-time"}, Exists: pf.Inference_MUST}}},
		},
	}, testDialect)
	require.NoError(t, err)

	// staged is the entry of a shard that stored the given keys.
	var staged = func(keys ...[]any) *stateStagedFile {
		var builder = sql.NewMergeBoundsBuilder(table.Keys, testDialect.Literal)
		for _, key := range keys {
			var converted []any
			for i, v := range key {
				c, err := table.Keys[i].Converter(v)
				require.NoError(t, err)
				converted = append(converted, c)
			}
			builder.NextKey(converted)
		}
		return &stateStagedFile{Bounds: boundsLiterals(builder.Build())}
	}

	var got = combineBounds(table.Keys, []*stateStagedFile{
		staged([]any{"a", "2026-01-01T00:00:00Z"}, []any{"c", "2026-01-02T00:00:00Z"}),
		staged([]any{"m", "2026-02-01T00:00:00Z"}, []any{"z", "2026-02-02T00:00:00Z"}),
	})
	require.Equal(t, []string{"LEAST('a'::TEXT, 'm'::TEXT)", "GREATEST('c'::TEXT, 'z'::TEXT)"},
		[]string{got[0].LiteralLower, got[0].LiteralUpper})
	require.Equal(t, []string{"LEAST('2025-12-31'::TEXT, '2026-01-31'::TEXT)", "GREATEST('2026-01-04'::TEXT, '2026-02-04'::TEXT)"},
		[]string{got[1].LiteralLower, got[1].LiteralUpper})
}

func TestStagedDirsPattern(t *testing.T) {
	var dirs = []string{"@flow_v1/a_table_0123-1111", "@flow_v1/a_table_0123-2222"}
	require.Equal(t, "@flow_v1/a_table_0123-", stagedDirsPath(dirs))
	require.Equal(t, ".*(1111|2222)/.*", stagedDirsPattern(dirs))

	// The pattern matches the same files whether it applies to a file's whole
	// path or to its path below stagedDirsPath.
	var pattern = regexp.MustCompile("^" + stagedDirsPattern(dirs) + "$")
	for path, want := range map[string]bool{
		"@flow_v1/a_table_0123-1111/f.json.gz": true,
		"1111/f.json.gz":                       true,
		"@flow_v1/a_table_0123-2222/f.json.gz": true,
		"2222/f.json.gz":                       true,
		"@flow_v1/a_table_0123-3333/f.json.gz": false,
		"3333/f.json.gz":                       false,
	} {
		require.Equal(t, want, pattern.MatchString(path), path)
	}
}

// A restarted primary recovers every shard's entries from the task's state
// and applies them, combined, in its recovery Acknowledge, which carries no
// state patches. It first waits for any earlier attempt's queries of every
// shard's range. A replay of entries whose clearing wasn't committed runs the
// same statements again.
func TestRecoveryAppliesEveryShardsEntries(t *testing.T) {
	const sk = "a_table.v1"
	const deleteSQL = "DELETE FROM a_table WHERE flow_published_at < ?;"
	var boundary = time.Date(2026, 9, 29, 0, 0, 0, 0, time.UTC)
	var entry = func(dir, copyDir, lower, upper string) *stateStagedFile {
		var e = mergeEntry("a_table", dir, "v1", lower, upper)
		e.CopyQuery, e.CopyStagedDir = "\nCOPY INTO a_table FROM "+copyDir, copyDir
		e.InferredDeletesBefore = &boundary
		return e
	}
	var state = string(mustJSON(t, connectorState{StagedFile: shardedEntries[stateStagedFile]{sk: {
		lowerRangeKey: entry("@flow_v1/X_A-1111", "@flow_v1/X_A-1112", "1", "5"),
		upperRangeKey: entry("@flow_v1/X_A-2221", "@flow_v1/X_A-2222", "10", "20"),
	}}}))
	var mergeDirs = []string{"@flow_v1/X_A-1111", "@flow_v1/X_A-2221"}
	var copyDirs = []string{"@flow_v1/X_A-1112", "@flow_v1/X_A-2222"}

	var acknowledge = func(rangeKey, state string, stateKeys []string) (*transactor, *pf.ConnectorState, []string) {
		var d = stagedTransactor(t, rangeKey, sk)
		d.didRecovery = false
		d.bindings[0].inferredDeletesSQL = deleteSQL
		require.NoError(t, d.UnmarshalState(json.RawMessage(state)))
		update, err := d.Acknowledge(context.Background(), nil, stateKeys)
		require.NoError(t, err)
		return d, update, recordedStatements()
	}

	d, update, statements := acknowledge(lowerRangeKey, state, nil)
	var queries = recordedQueries()
	require.Len(t, queries, 5, "two waits, one MERGE, one COPY, then the inferred deletes")
	for _, q := range queries[:2] {
		require.Contains(t, q, "QUERY_HISTORY_BY_USER")
	}
	require.ElementsMatch(t, [][]any{
		{storeQueryTag(d.materializationName, lowerRangeKey)},
		{storeQueryTag(d.materializationName, upperRangeKey)},
	}, recorded.args[:2])
	queries = queries[2:]
	require.Contains(t, queries[0], "FROM "+stagedDirsPath(mergeDirs)+" (PATTERN => '"+stagedDirsPattern(mergeDirs)+"')")
	require.Contains(t, queries[0], "LEAST(1::INTEGER, 10::INTEGER)")
	require.Contains(t, queries[0], "GREATEST(5::INTEGER, 20::INTEGER)")
	require.Contains(t, queries[1], "FROM "+stagedDirsPath(copyDirs)+"\n) PATTERN = '"+stagedDirsPattern(copyDirs)+"';")
	require.Equal(t, deleteSQL, queries[2])
	require.Equal(t, []any{boundary.UTC().Format(time.RFC3339Nano)}, recorded.args[4])
	require.ElementsMatch(t, []string{
		"REMOVE @flow_v1/X_A-1111", "REMOVE @flow_v1/X_A-1112", "REMOVE @flow_v1/X_A-2221", "REMOVE @flow_v1/X_A-2222",
	}, slices.DeleteFunc(slices.Clone(statements), func(s string) bool { return !strings.HasPrefix(s, "REMOVE ") }))
	require.Empty(t, d.state.StagedFile)
	var drained = reduce(t, state, update.UpdatedJson)
	require.JSONEq(t, drainedStagedState, drained)

	t.Run("a replay before the clear commits runs the same statements", func(t *testing.T) {
		_, replayed, again := acknowledge(lowerRangeKey, state, nil)
		require.ElementsMatch(t, statements[:2], again[:2])
		require.Equal(t, statements[2:5], again[2:5])
		require.ElementsMatch(t, statements[5:], again[5:])
		require.JSONEq(t, string(update.UpdatedJson), string(replayed.UpdatedJson))
	})

	t.Run("nothing runs once the clear commits", func(t *testing.T) {
		_, update, statements := acknowledge(lowerRangeKey, drained, nil)
		require.Nil(t, update)
		require.Empty(t, statements)
	})

	t.Run("a non-primary shard runs nothing", func(t *testing.T) {
		d, update, statements := acknowledge(upperRangeKey, state, nil)
		require.Nil(t, update)
		require.Empty(t, statements)
		require.Empty(t, d.state.StagedFile)
	})

	t.Run("the Apply drain applies the requested state keys", func(t *testing.T) {
		_, applied, again := acknowledge(fullRangeKey, state, []string{sk})
		require.ElementsMatch(t, statements[:2], again[:2])
		require.Equal(t, statements[2:5], again[2:5])
		require.JSONEq(t, drainedStagedState, reduce(t, state, applied.UpdatedJson))

		d, skipped, none := acknowledge(fullRangeKey, state, []string{"other.v1"})
		require.Nil(t, skipped)
		require.Empty(t, none)
		require.Len(t, d.state.StagedFile[sk], 2)
	})
}
