package sqlcapture

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	boilerplate "github.com/estuary/connectors/source-boilerplate"
	pc "github.com/estuary/flow/go/protocols/capture"
	"github.com/segmentio/encoding/json"
	"github.com/stretchr/testify/require"
)

// The capture in these tests has one binding, for the table test.a, whose rows have
// the keys 1 to n and are backfilled two at a time.
const (
	signalsTestStateKey = boilerplate.StateKey("test%2Fa")
	signalsTestChunk    = 2
)

var signalsTestStreamID = JoinStreamID("test", "a")

// recordingOutputStream is a capture output stream which records each message sent
// to it as a line of text.
type recordingOutputStream struct {
	mockOutputStream
	Messages []string
}

func (s *recordingOutputStream) Send(r *pc.Response) error {
	var msg string
	switch {
	case r.Captured != nil:
		msg = fmt.Sprintf("doc %d %s", r.Captured.Binding, r.Captured.DocJson)
	case r.Checkpoint != nil:
		msg = "checkpoint " + string(r.Checkpoint.State.UpdatedJson)
	case r.BackfillBegin != nil:
		msg = fmt.Sprintf("begin %d", r.BackfillBegin.Binding)
	case r.BackfillComplete != nil:
		msg = fmt.Sprintf("complete %d", r.BackfillComplete.Binding)
	default:
		msg = fmt.Sprintf("other %v", r)
	}
	s.Messages = append(s.Messages, msg)
	return nil
}

// signalsTest describes a capture of test.a to run until it's caught up.
type signalsTest struct {
	rows     int             // The table holds the rows 1 to rows.
	signals  BackfillSignals // What the database's BackfillSignals reports.
	resource Resource        // The binding's resource, whose namespace and stream are filled in.
	state    *TableState     // The binding's persisted state, or nil for a new binding.

	// shouldBackfill is what ShouldBackfill reports for the table, true when nil.
	shouldBackfill *bool
	// scan, when set, replaces the default ScanTableChunk behavior.
	scan func(state *TableState, callback func(event ChangeEvent) error) (bool, []byte, error)
	// events, when set, supplies the replication events of each StreamToFence call, by
	// the call's number from 1.
	events func(call int) []DatabaseEvent

	// stateKey, when set, replaces the binding's state key, as a backfill counter bump does.
	stateKey boilerplate.StateKey
	// unpredictableKeyOrdering and view describe the table in discovery.
	unpredictableKeyOrdering, view bool
	// signalsErr is the error the database's BackfillSignals returns.
	signalsErr error
}

// run runs the capture until it's caught up and returns the messages it sent and its
// final state. It also checks two invariants of every run: each backfill signal is
// alone in its checkpoint, and every checkpoint is awaiting an acknowledgement.
func (tc signalsTest) run(t *testing.T) ([]string, *PersistentState) {
	t.Helper()
	var prevShutdown = TestShutdownAfterCaughtUp
	TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { TestShutdownAfterCaughtUp = prevShutdown })

	var scan = tc.scan
	if scan == nil {
		scan = func(state *TableState, callback func(event ChangeEvent) error) (bool, []byte, error) {
			var next = 1
			if state.Scanned != nil {
				next = int(state.Scanned[0]) + 1
			}
			var last []byte
			for k := next; k <= tc.rows && k < next+signalsTestChunk; k++ {
				last = []byte{byte(k)}
				if err := callback(signalsTestRow(k)); err != nil {
					return false, nil, err
				}
			}
			return next+signalsTestChunk > tc.rows, last, nil
		}
	}

	var fenceCalls int
	var db = &mockDatabase{
		Signals:    tc.signals,
		SignalsErr: tc.signalsErr,
		DiscoverTableDetailsFunc: func(ctx context.Context, tables []TableID) (map[StreamID]*DiscoveryInfo, error) {
			return map[StreamID]*DiscoveryInfo{
				signalsTestStreamID: {Name: "a", Schema: "test", BaseTable: !tc.view, PrimaryKey: []string{"id"}, UnpredictableKeyOrdering: tc.unpredictableKeyOrdering},
			}, nil
		},
		ScanTableChunkFunc: func(ctx context.Context, info *DiscoveryInfo, state *TableState, backfillFilter string, callback func(event ChangeEvent) error) (bool, []byte, error) {
			return scan(state, callback)
		},
		ShouldBackfillFunc: func(streamID StreamID) bool { return tc.shouldBackfill == nil || *tc.shouldBackfill },
		Stream: &mockReplicationStream{
			StreamToFenceFunc: func(ctx context.Context, fenceAfter time.Duration, callback func(event DatabaseEvent) error) error {
				fenceCalls++
				if tc.events == nil {
					return nil
				}
				for _, event := range tc.events(fenceCalls) {
					if err := callback(event); err != nil {
						return err
					}
				}
				return nil
			},
		},
	}

	var resource = tc.resource
	resource.Namespace, resource.Stream = "test", "a"
	var state = &PersistentState{}
	if tc.state != nil {
		state.Streams = map[boilerplate.StateKey]*TableState{signalsTestStateKey: tc.state}
	}
	var stateKey = signalsTestStateKey
	if tc.stateKey != "" {
		stateKey = tc.stateKey
	}
	var out = &recordingOutputStream{}
	var c = &Capture{
		Name: "test/capture",
		Bindings: map[StreamID]*Binding{signalsTestStreamID: {
			StreamID:      signalsTestStreamID,
			StateKey:      stateKey,
			Resource:      resource,
			CollectionKey: []string{"/id"},
		}},
		State:    state,
		Output:   &boilerplate.PullOutput{Connector_CaptureServer: out},
		Database: db,
	}
	require.NoError(t, c.Run(context.Background()))

	requireSignalsStandAlone(t, out.Messages)
	var checkpoints int
	for _, msg := range out.Messages {
		if strings.HasPrefix(msg, "checkpoint ") {
			checkpoints++
		}
	}
	require.Len(t, c.pending.cursors, checkpoints, "every checkpoint awaits an acknowledgement")
	return out.Messages, c.State
}

// signalsTestRow is the backfill row of test.a with key k.
func signalsTestRow(k int) ChangeEvent {
	return &mockChangeEvent{ID: signalsTestStreamID, RowKey: []byte{byte(k)}, Doc: json.RawMessage(fmt.Sprintf(`{"id":%d}`, k))}
}

// requireSignalsStandAlone checks that each backfill signal is the only message of its
// checkpoint: the message before it is a checkpoint, as is the message after it.
func requireSignalsStandAlone(t *testing.T, msgs []string) {
	t.Helper()
	for i, msg := range msgs {
		if !strings.HasPrefix(msg, "begin ") && !strings.HasPrefix(msg, "complete ") {
			continue
		}
		require.True(t, i > 0 && strings.HasPrefix(msgs[i-1], "checkpoint "), "message %d (%s) follows a checkpoint", i, msg)
		require.True(t, i+1 < len(msgs) && strings.HasPrefix(msgs[i+1], "checkpoint "), "message %d (%s) is followed by a checkpoint", i, msg)
	}
}

func TestBackfillSignalsPrecise(t *testing.T) {
	var msgs, _ = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
	}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Pending","key_columns":null,"scanned":null,"backfilled":0}}}`,
		`checkpoint {"cursor":null}`,
		// The Begin's checkpoint carries Pending → Backfill.
		`checkpoint {"cursor":null}`,
		`begin 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":null,"backfilled":0,"awaiting_backfill_complete":true}}}`,
		`doc 0 {"id":1}`,
		`doc 0 {"id":2}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":"Ag==","backfilled":2,"awaiting_backfill_complete":true}}}`,
		// The last chunk commits with Backfill → Active, so a restart before the Complete
		// doesn't capture it again.
		`doc 0 {"id":3}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3,"awaiting_backfill_complete":true}}}`,
		`complete 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3,"awaiting_backfill_complete":false}}}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
	}, msgs)
}

// signalsOf returns the backfill signals among msgs.
func signalsOf(msgs []string) []string {
	var signals []string
	for _, msg := range msgs {
		if strings.HasPrefix(msg, "begin ") || strings.HasPrefix(msg, "complete ") {
			signals = append(signals, msg)
		}
	}
	return signals
}

func TestBackfillSignalsDisabled(t *testing.T) {
	// Without signals the output is the same as it was before they existed.
	var msgs, _ = signalsTest{rows: 3}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Pending","key_columns":null,"scanned":null,"backfilled":0}}}`,
		`checkpoint {"cursor":null}`,
		`doc 0 {"id":1}`,
		`doc 0 {"id":2}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":"Ag==","backfilled":2}}}`,
		`doc 0 {"id":3}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3}}}`,
		`checkpoint {"cursor":null}`,
	}, msgs)
}

func TestBackfillSignalsByMode(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    BackfillMode
		signals []string
	}{
		{"Automatic", BackfillModeAutomatic, []string{"begin 0", "complete 0"}},
		{"Precise", BackfillModePrecise, []string{"begin 0", "complete 0"}},
		{"Normal", BackfillModeNormal, []string{"begin 0", "complete 0"}},
		// Keyless backfills can skip rows, so they're never signalled, even when the
		// configuration is otherwise ignored.
		{"WithoutKey", BackfillModeWithoutKey, nil},
		{"OnlyChanges", BackfillModeOnlyChanges, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var msgs, state = signalsTest{
				rows:     3,
				signals:  BackfillSignals{Enabled: true, IgnoreBackfillFilter: true},
				resource: Resource{Mode: tc.mode},
			}.run(t)
			require.Equal(t, tc.signals, signalsOf(msgs))
			require.Equal(t, TableStateActive, state.Streams[signalsTestStateKey].Mode)
		})
	}
}

func TestBackfillSignalsBackfillFilter(t *testing.T) {
	var resource = Resource{Advanced: &AdvancedResourceOptions{AdditionalBackfillFilter: "id > 0"}}

	// The backfill only rereads the rows matching the filter.
	var msgs, state = signalsTest{rows: 3, signals: BackfillSignals{Enabled: true}, resource: resource}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Nil(t, state.Streams[signalsTestStateKey].AwaitingBackfillComplete)

	// Unless the filter is to be ignored.
	msgs, _ = signalsTest{rows: 3, signals: BackfillSignals{Enabled: true, IgnoreBackfillFilter: true}, resource: resource}.run(t)
	require.Equal(t, []string{"begin 0", "complete 0"}, signalsOf(msgs))
}

func TestBackfillSignalsSkippedBackfill(t *testing.T) {
	// A backfill skipped before its first chunk sends no BackfillBegin.
	var msgs, state = signalsTest{
		rows:           3,
		signals:        BackfillSignals{Enabled: true},
		shouldBackfill: new(false),
	}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Nil(t, state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
	require.Equal(t, TableStateActive, state.Streams[signalsTestStateKey].Mode)
}

func TestBackfillSignalsSkippedAfterBegin(t *testing.T) {
	// A backfill cut off after its BackfillBegin sends no BackfillComplete, and its
	// state records that it no longer awaits one.
	var msgs, _ = signalsTest{
		rows:           3,
		signals:        BackfillSignals{Enabled: true},
		shouldBackfill: new(false),
		state:          &TableState{Mode: TableStatePreciseBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2, AwaitingBackfillComplete: new(true)},
	}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":2,"awaiting_backfill_complete":false}}}`,
	}, msgs)
}

func TestBackfillSignalsResumedBackfill(t *testing.T) {
	// A backfill resumed after a restart sends no second BackfillBegin, but does send
	// the BackfillComplete its first one awaits.
	var msgs, _ = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
		state:   &TableState{Mode: TableStatePreciseBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2, AwaitingBackfillComplete: new(true)},
	}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`doc 0 {"id":3}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3,"awaiting_backfill_complete":true}}}`,
		`complete 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3,"awaiting_backfill_complete":false}}}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
	}, msgs)
}

func TestBackfillSignalsRestartedBeforeComplete(t *testing.T) {
	// A capture which restarts between a backfill's last chunk and its BackfillComplete
	// sends the BackfillComplete once it's caught up, without reading the table again.
	var finished = func() *TableState {
		return &TableState{Mode: TableStateActive, KeyColumns: []string{"id"}, BackfilledCount: 3, AwaitingBackfillComplete: new(true)}
	}
	var msgs, _ = signalsTest{rows: 3, signals: BackfillSignals{Enabled: true}, state: finished()}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`complete 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":3,"awaiting_backfill_complete":false}}}`,
		`checkpoint {"cursor":null}`,
	}, msgs)

	// Unless signals were turned off in the meantime.
	msgs, state := signalsTest{rows: 3, state: finished()}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Equal(t, new(false), state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
}

func TestBackfillSignalsBackfillWithoutBegin(t *testing.T) {
	// A backfill which started without signals, like one under way when they were
	// enabled, finishes without them.
	var msgs, state = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
		state:   &TableState{Mode: TableStatePreciseBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2},
	}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Nil(t, state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
}

func TestBackfillSignalsConfigChangedAfterBegin(t *testing.T) {
	// A backfill whose configuration stops qualifying for signals partway through sends
	// no BackfillComplete, and that's recorded no later than its next chunk, so changing
	// the configuration back doesn't bring the BackfillComplete back.
	var filtered = Resource{Advanced: &AdvancedResourceOptions{AdditionalBackfillFilter: "id > 0"}}
	for _, tc := range []struct {
		name     string
		signals  BackfillSignals
		resource Resource
		want     []string
	}{
		{"Disabled", BackfillSignals{}, Resource{}, nil},
		{"FilterAdded", BackfillSignals{Enabled: true}, filtered, nil},
		{"FilterAddedAndIgnored", BackfillSignals{Enabled: true, IgnoreBackfillFilter: true}, filtered, []string{"complete 0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var msgs, _ = signalsTest{
				rows:     5,
				signals:  tc.signals,
				resource: tc.resource,
				state:    &TableState{Mode: TableStatePreciseBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2, AwaitingBackfillComplete: new(true)},
			}.run(t)
			require.Equal(t, tc.want, signalsOf(msgs))
			require.Contains(t, msgs, fmt.Sprintf(`checkpoint {"cursor":null,"bindingStateV1":{"test%%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":"BA==","backfilled":4,"awaiting_backfill_complete":%t}}}`, tc.want != nil))
		})
	}
}

// restartingScan returns a ScanTableChunk behavior which, on its first call of a
// backfill already under way, restarts the backfill from the first row of the
// table, as a partition-ordered backfill which can't continue by partition does.
func restartingScan(rows int) func(state *TableState, callback func(event ChangeEvent) error) (bool, []byte, error) {
	var restarted bool
	return func(state *TableState, callback func(event ChangeEvent) error) (bool, []byte, error) {
		if !restarted {
			restarted = true
			return false, nil, nil
		}
		var next = 1
		if state.Scanned != nil {
			next = int(state.Scanned[0]) + 1
		}
		var last []byte
		for k := next; k <= rows && k < next+signalsTestChunk; k++ {
			last = []byte{byte(k)}
			if err := callback(signalsTestRow(k)); err != nil {
				return false, nil, err
			}
		}
		return next+signalsTestChunk > rows, last, nil
	}
}

func TestBackfillSignalsRestartedBackfill(t *testing.T) {
	// A backfill which restarts from the first row sends another BackfillBegin, whose
	// checkpoint carries the reset of its resume key.
	var msgs, _ = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
		state:   &TableState{Mode: TableStateUnfilteredBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2, AwaitingBackfillComplete: new(true)},
		scan:    restartingScan(3),
	}.run(t)
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
		`begin 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"UnfilteredBackfill","key_columns":["id"],"scanned":null,"backfilled":2,"awaiting_backfill_complete":true}}}`,
		`checkpoint {"cursor":null}`,
		`doc 0 {"id":1}`,
		`doc 0 {"id":2}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"UnfilteredBackfill","key_columns":["id"],"scanned":"Ag==","backfilled":4,"awaiting_backfill_complete":true}}}`,
		`doc 0 {"id":3}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":5,"awaiting_backfill_complete":true}}}`,
		`complete 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Active","key_columns":["id"],"scanned":null,"backfilled":5,"awaiting_backfill_complete":false}}}`,
		`checkpoint {"cursor":null}`,
		`checkpoint {"cursor":null}`,
	}, msgs)

	// Without a BackfillBegin to replace, a restart sends none.
	msgs, _ = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
		state:   &TableState{Mode: TableStateUnfilteredBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2},
		scan:    restartingScan(3),
	}.run(t)
	require.Empty(t, signalsOf(msgs))
}

func TestBackfillSignalsTableMissing(t *testing.T) {
	// A table which goes missing during its backfill sends no BackfillComplete, and
	// its Missing state explicitly clears the one its persisted state awaits.
	var msgs, state = signalsTest{
		rows:    5,
		signals: BackfillSignals{Enabled: true},
		events: func(call int) []DatabaseEvent {
			if call == 2 { // The stream to fence after the first chunk.
				return []DatabaseEvent{&TableDropEvent{StreamID: signalsTestStreamID, Cause: "test"}}
			}
			return nil
		},
	}.run(t)
	require.Equal(t, []string{"begin 0"}, signalsOf(msgs))
	require.Contains(t, msgs, `checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Missing","key_columns":null,"scanned":null,"metadata":null,"backfilled":0,"awaiting_backfill_complete":false}}}`)
	require.Equal(t, new(false), state.Streams[signalsTestStateKey].AwaitingBackfillComplete)

	// When the table reappears it's backfilled again, with signals.
	msgs, _ = signalsTest{
		rows:    3,
		signals: BackfillSignals{Enabled: true},
		state:   &TableState{Mode: TableStateMissing, AwaitingBackfillComplete: new(false)},
	}.run(t)
	require.Equal(t, []string{"begin 0", "complete 0"}, signalsOf(msgs))
}

func TestBackfillSignalsStaleState(t *testing.T) {
	// A persisted state can only claim a BackfillBegin which this backfill sent, even
	// when the stream's state is replaced wholesale. Here it's left over from a
	// backfill which went missing, and the next backfill isn't signalled.
	var msgs, state = signalsTest{
		rows:  3,
		state: &TableState{Mode: TableStateMissing, AwaitingBackfillComplete: new(true)},
	}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Contains(t, msgs, `checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":"Ag==","backfilled":2,"awaiting_backfill_complete":false}}}`)
	require.Equal(t, new(false), state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
}

func TestBackfillSignalsSeveralTables(t *testing.T) {
	// Each of several tables activated together gets its own BackfillBegin, whose
	// checkpoint carries its own Pending → Backfill and no other stream's.
	var bindings = make(map[StreamID]*Binding)
	var streams = make(map[boilerplate.StateKey]*TableState)
	var discovery = make(map[StreamID]*DiscoveryInfo)
	for i, table := range []string{"a", "b", "c"} {
		var streamID = JoinStreamID("test", table)
		var resource = Resource{Namespace: "test", Stream: table}
		if table == "b" {
			resource.Mode = BackfillModeWithoutKey // Not signalled.
		}
		bindings[streamID] = &Binding{Index: uint32(i), StreamID: streamID, StateKey: boilerplate.StateKey("test%2F" + table), Resource: resource, CollectionKey: []string{"/id"}}
		streams[boilerplate.StateKey("test%2F"+table)] = &TableState{Mode: TableStatePending}
		discovery[streamID] = &DiscoveryInfo{Name: table, Schema: "test", BaseTable: true, PrimaryKey: []string{"id"}}
	}
	var out = &recordingOutputStream{}
	var c = &Capture{
		Bindings: bindings,
		State:    &PersistentState{Streams: streams},
		Output:   &boilerplate.PullOutput{Connector_CaptureServer: out},
		Database: &mockDatabase{Signals: BackfillSignals{Enabled: true}},
	}
	startMockCapture(c, discovery)
	require.NoError(t, c.activatePendingStreams(context.Background()))
	require.Equal(t, []string{
		`checkpoint {"cursor":null}`,
		`begin 0`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"Backfill","key_columns":["id"],"scanned":null,"backfilled":0,"awaiting_backfill_complete":true}}}`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fb":{"mode":"KeylessBackfill","key_columns":null,"scanned":null,"backfilled":0}}}`,
		`begin 2`,
		`checkpoint {"cursor":null,"bindingStateV1":{"test%2Fc":{"mode":"Backfill","key_columns":["id"],"scanned":null,"backfilled":0,"awaiting_backfill_complete":true}}}`,
	}, out.Messages)
	require.Len(t, c.pending.cursors, 4)
}

func TestBackfillSignalsUnpredictableKeyOrdering(t *testing.T) {
	// An automatic backfill of a table with unpredictable key ordering is unfiltered,
	// and still rereads every row.
	var msgs, state = signalsTest{rows: 3, signals: BackfillSignals{Enabled: true}, unpredictableKeyOrdering: true}.run(t)
	require.Equal(t, []string{"begin 0", "complete 0"}, signalsOf(msgs))
	require.Contains(t, msgs, `checkpoint {"cursor":null,"bindingStateV1":{"test%2Fa":{"mode":"UnfilteredBackfill","key_columns":["id"],"scanned":null,"backfilled":0,"awaiting_backfill_complete":true}}}`)
	require.Equal(t, TableStateActive, state.Streams[signalsTestStateKey].Mode)
}

func TestBackfillSignalsView(t *testing.T) {
	// A binding which isn't a base table is ignored, and sends nothing.
	var msgs, state = signalsTest{rows: 3, signals: BackfillSignals{Enabled: true}, view: true}.run(t)
	require.Empty(t, signalsOf(msgs))
	require.Equal(t, TableStateIgnore, state.Streams[signalsTestStateKey].Mode)
	require.Nil(t, state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
}

func TestBackfillSignalsCounterBump(t *testing.T) {
	// A backfill counter bump mid-backfill gives the binding a new state key. The old
	// backfill's state is ignored without a BackfillComplete, and the new backfill
	// sends its own signals.
	var msgs, state = signalsTest{
		rows:     3,
		signals:  BackfillSignals{Enabled: true},
		stateKey: "test%2Fa.v1",
		state:    &TableState{Mode: TableStatePreciseBackfill, KeyColumns: []string{"id"}, Scanned: []byte{2}, BackfilledCount: 2, AwaitingBackfillComplete: new(true)},
	}.run(t)
	require.Equal(t, []string{"begin 0", "complete 0"}, signalsOf(msgs))
	require.Equal(t, TableStateIgnore, state.Streams[signalsTestStateKey].Mode)
	require.Equal(t, new(false), state.Streams[signalsTestStateKey].AwaitingBackfillComplete)
	require.Equal(t, TableStateActive, state.Streams["test%2Fa.v1"].Mode)
}

func TestBackfillSignalsNotImplemented(t *testing.T) {
	// A Database which doesn't implement backfill signals still backfills. It sends no
	// signals, and its state is the same as before signals existed.
	var msgs, _ = signalsTest{rows: 3, signalsErr: ErrBackfillSignalsNotImplemented}.run(t)
	var want, _ = signalsTest{rows: 3}.run(t)
	require.Equal(t, want, msgs)
	require.NotContains(t, strings.Join(msgs, "\n"), "awaiting_backfill_complete")
}

func TestBackfillSignalsError(t *testing.T) {
	// Any other error from BackfillSignals fails the capture.
	var c = &Capture{Database: &mockDatabase{SignalsErr: errors.New("test failure")}}
	var _, err = c.qualifiesForBackfillSignals(&Binding{StreamID: signalsTestStreamID}, TableStatePreciseBackfill)
	require.ErrorContains(t, err, "test failure")
}
