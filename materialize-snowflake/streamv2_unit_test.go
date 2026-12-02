package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	snowflake_auth "github.com/estuary/connectors/go/auth/snowflake"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/require"
)

// TestStreamV2CheckpointHoldsOneItemPerChannel pins the shape of the streaming
// v2 driver checkpoint against the only runtime this write path runs on. Every
// shard of a v2 task merge-patches its connector state into one task-global
// document, so two shards of the same binding write the same JSON path. The
// item each records is durable state rather than pending work, so it needs a
// key of its own: keyed by state key alone it is overwritten by whichever
// sibling reduced last, and the survivor is then reconciled against a channel it
// does not describe.
func TestStreamV2CheckpointHoldsOneItemPerChannel(t *testing.T) {
	const stateKey = "shared.v1"
	const loChannel, hiChannel = "task_00000000_shared_v1", "task_80000000_shared_v1"
	const loKey, hiKey = "00000000-7fffffff", "80000000-ffffffff"
	var lo = fmt.Sprintf(`{"ChannelName":%q,"Routed":7}`, loChannel)
	var hi = fmt.Sprintf(`{"ChannelName":%q,"Routed":3}`, hiChannel)

	// Under one key per state key the two shards collide: a merge patch replaces
	// the scalars of the object they share, so only the shard which reduced last
	// is left. This is the loss the per-channel key exists to prevent.
	collided, err := jsonpatch.MergePatch(
		fmt.Appendf(nil, `{%q:{"StreamV2":%s}}`, stateKey, lo),
		fmt.Appendf(nil, `{%q:{"StreamV2":%s}}`, stateKey, hi),
	)
	require.NoError(t, err)
	require.NotContains(t, string(collided), loChannel)

	// Under one key per channel, each shard patches a key of its own and both
	// items survive the reduce.
	reduced, err := jsonpatch.MergePatch(
		fmt.Appendf(nil, `{%q:{"StreamV2":{%q:%s}}}`, stateKey, loKey, lo),
		fmt.Appendf(nil, `{%q:{"StreamV2":{%q:%s}}}`, stateKey, hiKey, hi),
	)
	require.NoError(t, err)

	var cp checkpoint
	require.NoError(t, json.Unmarshal(reduced, &cp))
	require.Len(t, cp[stateKey].StreamV2, 2)
}

// TestStreamV2CommitPrecedesCheckpoint pins where the commit is awaited. The
// driver checkpoint records a routed offset, and Snowflake's committed offset
// token is what the next Open reconciles that offset against. The
// runtime's own checkpoint is durable before Acknowledge runs, so a commit
// awaited there cannot fail the transaction whose item it belongs to: the
// task would resume from an offset Snowflake never committed, which Open can
// only reject, and no replay can re-append rows the runtime considers
// delivered. So the wait belongs to the call which produces the item.
func TestStreamV2CommitPrecedesCheckpoint(t *testing.T) {
	var ctx = context.Background()

	// Appends succeed and the committed token never advances, as a channel whose
	// rows Snowflake accepted but never committed would report.
	t.Setenv("FAKE_SNOWPIPE_MODE", "commit_never_lands")
	defer func(d time.Duration) { streamV2CommitRetry.MaxElapsed = d }(streamV2CommitRetry.MaxElapsed)
	streamV2CommitRetry.MaxElapsed = 3 * time.Second

	var m = singleChannelLayout(newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/commitFirst",
		&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}))

	m.addBinding("DB", "SCH", "TBL", sql.Table{
		TableShape: sql.TableShape{Binding: 0, DeltaUpdates: true},
		Identifier: "TBL",
		Keys:       []sql.Column{{Identifier: `KEY`}},
		Values:     []sql.Column{{Identifier: `VAL`}},
		StateKey:   "committed.v1",
	}, nil)

	require.NoError(t, testWriteRow(ctx, m, 0, []any{"k", "v"}))

	entries, err := m.flush(ctx)
	require.ErrorContains(t, err, "not committed")
	require.Empty(t, entries)
}

// TestStreamV2PipeBinaryFormatCheckedBeforeFirstAppend covers a pipe that reads
// binary values in a format other than BASE64. A small append goes through /rows,
// which never fetches pipe info, so the pipe must be checked when the binding is
// opened rather than at the first file append.
func TestStreamV2PipeBinaryFormatCheckedBeforeFirstAppend(t *testing.T) {
	var ctx = context.Background()
	t.Setenv("FAKE_SNOWPIPE_MODE", "hex_binary_input")

	var m = singleChannelLayout(newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/hexBinary",
		&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}))

	m.addBinding("DB", "SCH", "TBL", sql.Table{
		TableShape: sql.TableShape{Binding: 0, DeltaUpdates: true},
		Identifier: "TBL",
		Keys:       []sql.Column{{Identifier: `KEY`}},
		Values:     []sql.Column{{Identifier: `VAL`}},
		StateKey:   "hexBinary.v1",
	}, nil)

	require.ErrorContains(t, testWriteRow(ctx, m, 0, []any{"k", "v"}), `binary input format "HEX"`)
}

// TestStreamV2RejectedRows covers, without credentials, what the live test
// covers against Snowflake: a rejected row fails the transaction that produced
// it, and goes on rejecting the channel it was appended to.
func TestStreamV2RejectedRows(t *testing.T) {
	var ctx = context.Background()

	// The single channel of the binding under a one-channel layout, at the epoch a
	// fresh binding mints.
	var channel = streamV2FormatChannelName("test/rejectedRows", 0,
		streamV2Range{keyBegin: 0, keyEnd: math.MaxUint32}, "rejected.v1")

	var newManager = func(t *testing.T, prior *streamV2ChannelCheckpointItem) *streamV2Manager {
		var m = singleChannelLayout(newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/rejectedRows",
			&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}))

		// The fake sidecar rejects a row which carries the REJECT column, as
		// Snowflake rejects one it cannot store: the append and the commit both
		// succeed, and only the channel's row-error count moves.
		var priorItems streamV2Checkpoint
		if prior != nil {
			prior.ChannelName = channel
			priorItems = streamV2Checkpoint{fullKeyRange: prior}
		}

		m.addBinding("DB", "SCH", "TBL", sql.Table{
			TableShape: sql.TableShape{Binding: 0, DeltaUpdates: true},
			Identifier: "TBL",
			Keys:       []sql.Column{{Identifier: `KEY`}},
			Values:     []sql.Column{{Identifier: `VAL`}, {Identifier: `REJECT`}},
			StateKey:   "rejected.v1",
		}, priorItems)
		return m
	}

	t.Run("a rejected row fails the commit", func(t *testing.T) {
		var m = newManager(t, nil)
		require.NoError(t, testWriteRow(ctx, m, 0, []any{"kept", "v", nil}))
		require.NoError(t, testWriteRow(ctx, m, 0, []any{"dropped", "v", true}))

		// The rejection is the transaction's own, so it must fail the transaction
		// rather than the one after it: the count is read as the commit is awaited,
		// which is before the routed offset reaches the checkpoint.
		entries, err := m.flush(ctx)
		require.ErrorContains(t, err, "1 row(s) rejected")
		require.ErrorContains(t, err, channel)
		require.ErrorContains(t, err, "fake rejection")
		require.Empty(t, entries)
	})

	t.Run("a channel carrying a row rejection is rejected when it opens", func(t *testing.T) {
		// The transaction that provoked a rejection fails before acknowledging,
		// so a restart replays it. Rejecting as the channel opens — before the
		// replay can append, and whether or not this session appends at all — is
		// what stops that replay from acknowledging rows Snowflake does not hold.
		t.Setenv("FAKE_SNOWPIPE_ROWS_ERROR_COUNT", "3")
		var m = newManager(t, &streamV2ChannelCheckpointItem{Routed: 2})

		require.ErrorContains(t, testWriteRow(ctx, m, 0, []any{"kept", "v", nil}), "3 row(s) rejected")
	})
}

// TestStreamV2DropChannel covers, without credentials, what the live test
// establishes against Snowflake: a channel name outlives the shard it was named
// for, and only dropping the channel stops the next shard to derive that name
// from adopting its committed offset token as its own.
func TestStreamV2DropChannel(t *testing.T) {
	var ctx = context.Background()

	// The fake Snowpipe's channel state outlives the manager, so each manager
	// below stands in for a separate session against one Snowflake.
	t.Setenv("FAKE_SNOWPIPE_STATE", filepath.Join(t.TempDir(), "channels.json"))

	var target = sql.Table{
		TableShape: sql.TableShape{Binding: 0, DeltaUpdates: true},
		Identifier: "TBL",
		Keys:       []sql.Column{{Identifier: `KEY`}},
		Values:     []sql.Column{{Identifier: `VAL`}},
		StateKey:   "drop.v1",
	}

	// Every manager here covers the whole key space, as the single shard of a
	// task does — which is the point: a name derived from a key-begin is
	// derived again, identically, by whichever shard next holds that key-begin.
	var newSession = func(t *testing.T) *streamV2Manager {
		var m = singleChannelLayout(newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/channel-drop",
			&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}))
		m.addBinding("DB", "SCH", "TBL", target, nil)
		return m
	}

	// A shard appends and commits three documents and is then deleted, leaving
	// the channel as its final transaction had it.
	var first = newSession(t)
	for i := range 3 {
		require.NoError(t, testWriteRow(ctx, first, 0, []any{"k", i}))
	}
	var channel = first.bindings[0].activeChannels[0].channelName
	entries, err := first.flush(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(3), soleCheckpointItem(t, entries, 0).Routed)

	// Undropped, that channel wedges the next shard to derive its name: the
	// documents it is about to store are taken for a replay of an interrupted
	// transaction it never ran, and skipped.
	var reused = newSession(t)
	require.NoError(t, testWriteRow(ctx, reused, 0, []any{"k", 0}))
	require.Equal(t, channel, reused.bindings[0].activeChannels[0].channelName)
	require.Equal(t, int64(3), reused.bindings[0].activeChannels[0].progress.committed)

	// Dropping it is what makes the name reusable.
	var dropping = newSession(t)
	var client = dropping.client
	_, err = client.OpenChannel(ctx, "DB", "SCH", "TBL", channel)
	require.NoError(t, err)
	require.NoError(t, client.DropChannel(ctx, "DB", "SCH", "TBL", channel))

	// A dropped channel is out of service, so appending to it fails rather than
	// quietly reviving it.
	require.ErrorContains(t, client.AppendRows(ctx, channel, "1", "1", streamV2BatchFile{}), "is not open")

	status, err := client.OpenChannel(ctx, "DB", "SCH", "TBL", channel)
	require.NoError(t, err)
	require.Nil(t, status.CommittedToken)

	// So the name now opens as a channel which has committed nothing, and the
	// documents of the shard which reused it are appended in full.
	var after = newSession(t)
	require.NoError(t, testWriteRow(ctx, after, 0, []any{"k", 0}))
	require.Equal(t, channel, after.bindings[0].activeChannels[0].channelName)
	require.Zero(t, after.bindings[0].activeChannels[0].progress.committed)

	entries, err = after.flush(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), soleCheckpointItem(t, entries, 0).Routed)
}

// TestStreamV2TwoTasksShareATable covers, without credentials, two tasks streaming
// into one table. A channel name carries its task, so each task recovers its
// committed offset from its own channel, and neither task's sweep drops the
// other's channel.
func TestStreamV2TwoTasksShareATable(t *testing.T) {
	var ctx = context.Background()
	var statePath = filepath.Join(t.TempDir(), "channels.json")
	t.Setenv("FAKE_SNOWPIPE_STATE", statePath)
	const taskOne, taskTwo = "test/sharedOne", "test/sharedTwo"

	// session runs one transaction of a task. It returns the flushed checkpoint and
	// the committed offset the session recovered when it opened its channel.
	var session = func(task string, prior streamV2Checkpoint, keys ...string) (streamV2Checkpoint, int64) {
		var m = singleChannelLayout(newTopologyManager(t, task, 0, math.MaxUint32, prior))
		storeKeys(t, m, keys)
		var recovered = m.bindings[0].activeChannels[0].progress.committed
		entries, err := m.flush(ctx)
		require.NoError(t, err)
		return mergeCheckpoints(entries), recovered
	}

	// The second task starts while the first task's channel stands on the table.
	one, recovered := session(taskOne, nil, "a", "b", "c")
	require.Zero(t, recovered)
	two, recovered := session(taskTwo, nil, "x")
	require.Zero(t, recovered)

	var oneName, twoName = one[fullKeyRange].ChannelName, two[fullKeyRange].ChannelName
	require.NotEqual(t, oneName, twoName)

	// The first task commits a transaction in Snowflake and loses its checkpoint.
	_, recovered = session(taskOne, one, "d", "e")
	require.Equal(t, int64(3), recovered)

	// The second task recovers from its own channel, behind the first task's.
	two, recovered = session(taskTwo, two, "y")
	require.Equal(t, int64(1), recovered)
	require.Equal(t, int64(2), two[fullKeyRange].Routed)

	// The first task's replay skips by its own channel's offset.
	one, recovered = session(taskOne, one, "d", "e")
	require.Equal(t, int64(5), recovered)
	require.Equal(t, int64(5), one[fullKeyRange].Routed)

	require.Equal(t, map[string]string{
		oneName: streamV2FormatOffsetToken(5, fullKeyRange),
		twoName: streamV2FormatOffsetToken(2, fullKeyRange),
	}, fakeCommittedTokens(t, statePath))

	raw, err := os.ReadFile(statePath)
	require.NoError(t, err)
	var state fakeSnowpipeState
	require.NoError(t, json.Unmarshal(raw, &state))
	require.Equal(t, []string{"a", "b", "c", "x", "d", "e", "y"}, state.Rows)
}

// TestStreamV2LeavesOtherChannelsStanding covers, without credentials, a binding
// whose table holds channels this task did not derive: the channels of a task that
// no longer exists, and a channel of no v2 shape. The binding starts and resumes
// under one state key, and those channels keep their committed offset tokens.
func TestStreamV2LeavesOtherChannelsStanding(t *testing.T) {
	var ctx = context.Background()
	var statePath = filepath.Join(t.TempDir(), "channels.json")
	t.Setenv("FAKE_SNOWPIPE_STATE", statePath)
	const task = "test/task"

	var deletedTasksChannel = streamV2FormatChannelName("deleted/task", 0, fullKeyRange, "topology.v1")
	var unattributable = "someone_elses_channel"
	require.NoError(t, os.WriteFile(statePath,
		fmt.Appendf(nil, `{"committed":{%q:"1",%q:"3"},"errors":{}}`, unattributable, deletedTasksChannel), 0o644))

	var first = singleChannelLayout(newTopologyManager(t, task, 0, math.MaxUint32, nil))
	storeKeys(t, first, []string{"a", "b"})
	require.Zero(t, first.bindings[0].activeChannels[0].progress.committed)
	entries, err := first.flush(ctx)
	require.NoError(t, err)
	var prior = mergeCheckpoints(entries)
	var name = prior[fullKeyRange].ChannelName

	var resumed = singleChannelLayout(newTopologyManager(t, task, 0, math.MaxUint32, prior))
	storeKeys(t, resumed, []string{"c"})
	require.Equal(t, []string{name}, activeNames(resumed))
	require.Equal(t, int64(2), resumed.bindings[0].activeChannels[0].progress.committed)
	_, err = resumed.flush(ctx)
	require.NoError(t, err)

	require.Equal(t, map[string]string{
		unattributable:      "1",
		deletedTasksChannel: "3",
		name:                streamV2FormatOffsetToken(3, fullKeyRange),
	}, fakeCommittedTokens(t, statePath))
}

// TestStreamV2SweepsBackfilledChannels covers, without credentials, the sweep of the
// channels a backfill leaves standing: a backfill truncates the table, so the channels
// this task derived under the state key it rotated away survive it. The shard whose
// range holds a stale channel's first key drops it, so a channel spanning the whole
// key space falls to the first shard alone, and a channel inside one shard's range
// falls to that shard.
func TestStreamV2SweepsBackfilledChannels(t *testing.T) {
	var ctx = context.Background()
	t.Setenv("FAKE_SNOWPIPE_STATE", filepath.Join(t.TempDir(), "channels.json"))

	var full = streamV2Range{keyEnd: math.MaxUint32}
	var upper = streamV2Range{keyBegin: 0x80000000, keyEnd: math.MaxUint32}
	var lower = streamV2Range{keyEnd: 0x7fffffff}
	var staleFull = streamV2FormatChannelName("test/task", 0, full, "topology.v0")
	var staleUpper = streamV2FormatChannelName("test/task", 3, upper, "topology.v0")

	require.NoError(t, os.WriteFile(os.Getenv("FAKE_SNOWPIPE_STATE"),
		fmt.Appendf(nil, `{"committed":{%q:"5",%q:"7"},"errors":{}}`, staleFull, staleUpper), 0o644))

	// The upper shard of the backfill drops the stale channel inside its range, and
	// leaves the one whose first key lies in the lower shard's range.
	var hi = singleChannelLayout(newTopologyManager(t, "test/task", upper.keyBegin, upper.keyEnd, nil))
	storeKeys(t, hi, keysHashingTo(upper, 1, "hi"))
	_, err := hi.flush(ctx)
	require.NoError(t, err)

	names, err := fakeSnowpipeChannels()
	require.NoError(t, err)
	require.Contains(t, names, staleFull)
	require.NotContains(t, names, staleUpper)
	require.Len(t, names, 2)

	// The lower shard drops the channel spanning the key space.
	var lo = singleChannelLayout(newTopologyManager(t, "test/task", lower.keyBegin, lower.keyEnd, nil))
	storeKeys(t, lo, keysHashingTo(lower, 1, "lo"))
	_, err = lo.flush(ctx)
	require.NoError(t, err)

	names, err = fakeSnowpipeChannels()
	require.NoError(t, err)
	require.NotContains(t, names, staleFull)
	require.Len(t, names, 2)
}

func TestReconcileStreamV2Channel(t *testing.T) {
	var token = func(s string) *string { return &s }

	// The channel under reconciliation covers one quarter of the key space.
	var r = streamV2Range{keyBegin: 0x10000000, keyEnd: 0x1fffffff}
	var sv2ChannelCheckpointItem = func(counter int64) *streamV2ChannelCheckpointItem {
		return &streamV2ChannelCheckpointItem{ChannelName: "chan", Routed: counter}
	}

	for _, tt := range []struct {
		name                     string
		committed                *string
		sv2ChannelCheckpointItem *streamV2ChannelCheckpointItem
		priorItems               int
		wantCommitted            int64
		wantErr                  string
	}{
		{
			name:      "nothing committed and nothing checkpointed",
			committed: nil,
		},
		{
			// Snowflake deletes a channel and its token after 30 days without
			// ingestion. The checkpoint item was written only once Snowflake
			// committed the channel through its routed offset, so the channel
			// resumes from there.
			name:                     "nothing committed with a checkpointed routed offset resumes from it",
			committed:                nil,
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantCommitted:            42,
		},
		{
			name:                     "nothing committed with nothing routed",
			committed:                nil,
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(0),
			priorItems:               1,
		},
		{
			name:                     "clean boundary",
			committed:                token("42@10000000-1fffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantCommitted:            42,
		},
		{
			// An interrupted attempt of the transaction now replayed. The channel's
			// contents are a function of the data, so the replay routes the same
			// documents here and skips them by offset.
			name:                     "committed ahead of the checkpoint is skipped",
			committed:                token("50@10000000-1fffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantCommitted:            50,
		},
		{
			// An interruption before this channel's first checkpoint, with the
			// checkpoint holding nothing for the binding at all: the token is this
			// channel's own interrupted first transaction, and the documents it
			// counts are the ones about to be replayed.
			name:          "committed ahead with an empty checkpoint is skipped",
			committed:     token("50@10000000-1fffffff"),
			wantCommitted: 50,
		},
		{
			// The binding holds state, so its channels' items are maintained by
			// every flush and its target channels are recorded before anything
			// routes to them. A token no item accounts for is something else
			// appending under this binding's names.
			name:       "committed ahead with no item beside a sibling's is rejected",
			committed:  token("50@10000000-1fffffff"),
			priorItems: 1,
			wantErr:    "does not account for",
		},
		{
			// The token's range must be the channel's own key range whatever the
			// offsets say: the key range is in the channel's name, so every token
			// this write path appends under it carries that key range. This guard is
			// unconditional where the old shard-range guard applied only beyond the
			// routed offset — a channel and its token can no longer drift apart by a
			// topology change, so a mismatch is always foreign.
			name:                     "a token for another key range is rejected at a clean offset",
			committed:                token("42@10000000-2fffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantErr:                  "was not written against this channel's key range",
		},
		{
			name:                     "a token for another key range is rejected ahead of the offset",
			committed:                token("50@00000000-ffffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantErr:                  "was not written against this channel's key range",
		},
		{
			name:      "a token for another key range with an empty checkpoint is rejected",
			committed: token("50@00000000-ffffffff"),
			wantErr:   "was not written against this channel's key range",
		},
		{
			name:                     "committed behind the checkpoint is rejected",
			committed:                token("41@10000000-1fffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantErr:                  "has lost committed data",
		},
		{
			name:                     "a token this connector could not have written is rejected",
			committed:                token("basetok0000000001:7"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantErr:                  "which carries no offset",
		},
		{
			name:                     "a token whose range this connector could not have written is rejected",
			committed:                token("50@10000000+1fffffff"),
			sv2ChannelCheckpointItem: sv2ChannelCheckpointItem(42),
			priorItems:               1,
			wantErr:                  "which carries no offset",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			committed, err := streamV2ValidateCommittedToken("chan", "WIDGETS", tt.committed, tt.sv2ChannelCheckpointItem, r, tt.priorItems)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantCommitted, committed)
		})
	}
}

// TestStreamV2WaitCommitRejectsAnOvertakenOffset covers a committed offset token
// beyond the one awaited, which only another writer can produce: the wait fails
// at once instead of running to its timeout.
func TestStreamV2WaitCommitRejectsAnOvertakenOffset(t *testing.T) {
	var ctx = context.Background()
	t.Setenv("FAKE_SNOWPIPE_STATE", filepath.Join(t.TempDir(), "channels.json"))
	var m = newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/overtaken",
		&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32})
	var client = m.client
	var _, err = client.OpenChannel(ctx, "DB", "SCH", "TBL", "ch")
	require.NoError(t, err)

	var ahead = streamV2FormatOffsetToken(9, fullKeyRange)
	require.NoError(t, os.WriteFile(os.Getenv("FAKE_SNOWPIPE_STATE"), fmt.Appendf(nil, `{"committed":{"ch":%q},"errors":{}}`, ahead), 0o644))

	var start = time.Now()
	_, err = client.WaitCommit(ctx, map[string]string{"ch": streamV2FormatOffsetToken(3, fullKeyRange)})
	require.ErrorContains(t, err, "in place of the awaited")
	require.Less(t, time.Since(start), 5*time.Second)
}

// TestStreamV2WaitCommitRejectsAForeignToken covers a committed offset token that
// this write path did not format, which only another writer can produce: the wait
// fails at once instead of running to its timeout.
func TestStreamV2WaitCommitRejectsAForeignToken(t *testing.T) {
	defer func(d time.Duration) { streamV2CommitRetry.MaxElapsed = d }(streamV2CommitRetry.MaxElapsed)
	streamV2CommitRetry.MaxElapsed = 10 * time.Second

	var ctx = context.Background()
	t.Setenv("FAKE_SNOWPIPE_STATE", filepath.Join(t.TempDir(), "channels.json"))
	var m = newFakeStreamV2Manager(t, ctx, &config{Credentials: &snowflake_auth.CredentialConfig{}}, "test/foreign",
		&pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32})
	var client = m.client
	var _, err = client.OpenChannel(ctx, "DB", "SCH", "TBL", "ch")
	require.NoError(t, err)

	require.NoError(t, os.WriteFile(os.Getenv("FAKE_SNOWPIPE_STATE"), []byte(`{"committed":{"ch":"foreign-token"},"errors":{}}`), 0o644))

	var start = time.Now()
	_, err = client.WaitCommit(ctx, map[string]string{"ch": streamV2FormatOffsetToken(3, fullKeyRange)})
	require.ErrorContains(t, err, "not one this write path formats")
	require.Less(t, time.Since(start), 5*time.Second)
}
