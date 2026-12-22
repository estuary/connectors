package connector

import (
	"encoding/json"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	jsonpatch "github.com/evanphx/json-patch/v5"
	"github.com/stretchr/testify/require"
)

const (
	fullRangeKey  = "00000000-ffffffff"
	lowerRangeKey = "00000000-7fffffff"
	upperRangeKey = "80000000-ffffffff"
)

// stateOf is the state that holds one flat-layout item, or nothing for a nil
// item.
func stateOf(stateKey string, item *legacyStateItem) connectorState {
	var s connectorState
	if item != nil {
		s.splitLegacy(stateKey, fullRangeKey, item, true)
	}
	return s
}

// inAnySpec treats every state key as one that a binding of the spec has.
func inAnySpec(string) bool { return true }

func TestStateRangeKeyFormat(t *testing.T) {
	require.Equal(t, fullRangeKey, stateRangeKey(0, math.MaxUint32))
	require.Equal(t, "80000000-bfffffff", stateRangeKey(0x80000000, 0xbfffffff))
}

func TestStateEncoding(t *testing.T) {
	var boundary = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	var s connectorState
	s.StagedFile.put("staged.v1", fullRangeKey, &stateStagedFile{
		Table: "STAGED", Query: "MERGE", StagedDir: "@m", CopyQuery: "COPY", CopyStagedDir: "@c",
		InferredDeletesBefore: &boundary, Round: 2, Rows: 10,
	})
	s.SnowpipeClassic.put("pipe.v1", fullRangeKey, &stateSnowpipeClassic{
		Table: "PIPED", PipeName: "P", StagedDir: "@p", PipeFiles: []fileRecord{{Path: "f", Size: 1}},
	})
	s.StreamingLegacy.put("v1.v1", fullRangeKey, &stateStreamingLegacy{StreamBlobs: []*blobMetadata{{Path: "b"}}, EncryptionKey: "k"})
	s.Streaming.set("v2.v1", fullRangeKey, fullKeyRange, &streamV2ChannelState{ChannelName: "chan", Routed: 3})

	var encoded, err = json.Marshal(s)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"staged.v1": {"00000000-ffffffff": {"stagedFile@v1": {
			"Table": "STAGED", "Query": "MERGE", "StagedDir": "@m", "CopyQuery": "COPY", "CopyStagedDir": "@c",
			"TruncateBefore": "2026-12-01T00:00:00Z", "Round": 2, "Rows": 10}}},
		"pipe.v1": {"00000000-ffffffff": {"snowpipeClassic@v1": {
			"Table": "PIPED", "PipeName": "P", "StagedDir": "@p", "PipeFiles": [{"Path": "f", "Size": 1}]}}},
		"v1.v1": {"00000000-ffffffff": {"streamingLegacy@v1": {
			"StreamBlobs": [{"path": "b", "md5": "", "chunks": null, "bdec_version": 0,
				"blob_stats": {"flush_start_ms": 0, "build_duration_ms": 0, "upload_duration_ms": 0}}],
			"EncryptionKey": "k"}}},
		"v2.v1": {"00000000-ffffffff": {"streaming@v1": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 3}}}}
	}`, string(encoded))

	decoded, legacy, err := decodeState(encoded, fullKeyRange, inAnySpec)
	require.NoError(t, err)
	require.Nil(t, legacy)
	require.Equal(t, s, decoded)

	// An empty state encodes as an empty patch.
	encoded, err = json.Marshal(connectorState{})
	require.NoError(t, err)
	require.Equal(t, `{}`, string(encoded))
}

// A shard clears only its own range's entry, and clearing an entry leaves an
// empty object under its range key.
func TestStateClearingPatch(t *testing.T) {
	var doc = []byte(`{"t.v1": {
		"00000000-7fffffff": {"stagedFile@v1": {"Table": "T", "Query": "lo"}},
		"80000000-ffffffff": {"stagedFile@v1": {"Table": "T", "Query": "hi"}}}}`)

	var cleared connectorState
	cleared.StagedFile.put("t.v1", "00000000-7fffffff", nil)
	patch, err := encodeStatePatch(cleared, nil)
	require.NoError(t, err)
	require.JSONEq(t, `{"t.v1": {"00000000-7fffffff": {"stagedFile@v1": null}}}`, string(patch))

	doc, err = jsonpatch.MergePatch(doc, patch)
	require.NoError(t, err)
	require.JSONEq(t, `{"t.v1": {
		"00000000-7fffffff": {},
		"80000000-ffffffff": {"stagedFile@v1": {"Table": "T", "Query": "hi"}}}}`, string(doc))

	cleared = connectorState{}
	cleared.StagedFile.put("t.v1", "80000000-ffffffff", nil)
	patch, err = encodeStatePatch(cleared, nil)
	require.NoError(t, err)
	doc, err = jsonpatch.MergePatch(doc, patch)
	require.NoError(t, err)
	require.JSONEq(t, `{"t.v1": {"00000000-7fffffff": {}, "80000000-ffffffff": {}}}`, string(doc))

	state, legacy, err := decodeState(doc, fullKeyRange, inAnySpec)
	require.NoError(t, err)
	require.Nil(t, legacy)
	require.Empty(t, state.StagedFile["t.v1"])
}

func TestDecodeStateRejects(t *testing.T) {
	for name, doc := range map[string]string{
		"a reserved top-level key":   `{"$future": {}}`,
		"an unknown write path":      `{"t.v1": {"00000000-ffffffff": {"future@v1": {}}}}`,
		"an unknown version":         `{"t.v1": {"00000000-ffffffff": {"streaming@v2": {}}}}`,
		"a path outside a range":     `{"t.v1": {"stagedFile@v1": {}}}`,
		"an unknown field":           `{"t.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "T", "Extra": 1}}}}`,
		"an undecodable flat item":   `{"t.v1": "not an item"}`,
		"a channel key range typo":   `{"t.v1": {"00000000-ffffffff": {"streaming@v1": {"nonsense": {"ChannelName": "c"}}}}}`,
		"a channel under two shards": `{"t.v1": {"00000000-7fffffff": {"streaming@v1": {"00000000-3fffffff": {"ChannelName": "c"}}}, "80000000-ffffffff": {"streaming@v1": {"00000000-3fffffff": {"ChannelName": "c"}}}}}`,
		"a document that isn't JSON": `nope`,
	} {
		t.Run(name, func(t *testing.T) {
			var _, _, err = decodeState(json.RawMessage(doc), fullKeyRange, inAnySpec)
			require.Error(t, err)
		})
	}
}

// The state of a state key that no binding has is skipped when it cannot be
// decoded, and decoded as usual when it can.
func TestDecodeStateSkipsUndecodableOrphans(t *testing.T) {
	var doc = json.RawMessage(`{
		"live.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "LIVE", "Query": "MERGE"}}},
		"strict.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "T", "Extra": 1}}},
		"future.v1": {"00000000-ffffffff": {"streaming@v2": {}}},
		"garbled.v1": "not an item",
		"mixed.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "M"}, "future@v1": {}}},
		"flat.v1": {"Table": "FLAT", "Query": "MERGE"}
	}`)
	var inSpec = func(stateKey string) bool { return stateKey == "live.v1" }

	var state, legacy, err = decodeState(doc, fullKeyRange, inSpec)
	require.NoError(t, err)
	require.Equal(t, []string{"flat.v1", "live.v1"}, slices.Sorted(maps.Keys(state.StagedFile)))
	require.Equal(t, []string{"flat.v1"}, slices.Sorted(maps.Keys(legacy)))

	for _, stateKey := range []string{"strict.v1", "future.v1", "garbled.v1", "mixed.v1"} {
		var _, _, err = decodeState(doc, fullKeyRange, func(k string) bool { return k == stateKey })
		require.Error(t, err, stateKey)
	}
}

// An older image decodes a state key as a flat-layout item, ignores its
// sections, and writes the item's fields back beside them. Those fields
// include the pending-work fields, even when the item holds no work. The
// error names that cause.
func TestDecodeStateRejectsADowngradedState(t *testing.T) {
	var doc = `{"t.v1": {"Table": "T", "Query": "", "PipeName": "", "Round": 0,
		"00000000-ffffffff": {"stagedFile@v1": {"Table": "T", "Query": "MERGE"}}}}`
	var _, _, err = decodeState(json.RawMessage(doc), fullKeyRange, inAnySpec)
	require.ErrorContains(t, err, "different connector image")
}

// Each flat-layout item is one write path's pending work, possibly beside
// streaming v2 channel state, and decodes into that path's section.
func TestDecodeStateSplitsTheFlatLayout(t *testing.T) {
	var doc = []byte(`{
		"staged.v1": {"Table": "STAGED", "Query": "MERGE", "StagedDir": "@m", "CopyQuery": "COPY",
			"CopyStagedDir": "@c", "Version": "old", "Round": 2, "Rows": 10,
			"StreamBlobs": null, "PipeName": "", "PipeFiles": null, "EncryptionKey": ""},
		"truncated.v1": {"Table": "TRUNC", "Query": "", "TruncateBefore": "2026-12-01T00:00:00Z"},
		"pipe.v1": {"Table": "PIPED", "PipeName": "P", "StagedDir": "@p", "PipeFiles": [{"Path": "f", "Size": 1}]},
		"v1.v1": {"StreamBlobs": [{"path": "b"}], "EncryptionKey": "k", "Round": 3, "Rows": 4},
		"v2.v1": {"Table": "V2", "StreamV2": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}},
		"left.v1": {"Table": "LEFT", "Query": "COPY", "StreamV2": {"00000000-ffffffff": {"ChannelName": "old", "Routed": 1}}},
		"drained.v1": {"Table": "DRAINED"},
		"cleared.v1": null
	}`)

	var state, legacy, err = decodeState(doc, fullKeyRange, inAnySpec)
	require.NoError(t, err)
	require.Len(t, legacy, 7)

	var boundary = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	require.Equal(t, shardedEntries[stateStagedFile]{
		"staged.v1": {fullRangeKey: {Table: "STAGED", Query: "MERGE", StagedDir: "@m", CopyQuery: "COPY",
			CopyStagedDir: "@c", Version: "old", Round: 2, Rows: 10}},
		"truncated.v1": {fullRangeKey: {Table: "TRUNC", InferredDeletesBefore: &boundary}},
		"left.v1":      {fullRangeKey: {Table: "LEFT", Query: "COPY"}},
	}, state.StagedFile)
	require.Equal(t, shardedEntries[stateSnowpipeClassic]{
		"pipe.v1": {fullRangeKey: {Table: "PIPED", PipeName: "P", StagedDir: "@p", PipeFiles: []fileRecord{{Path: "f", Size: 1}}}},
	}, state.SnowpipeClassic)
	require.Equal(t, shardedEntries[stateStreamingLegacy]{
		"v1.v1": {fullRangeKey: {StreamBlobs: []*blobMetadata{{Path: "b"}}, EncryptionKey: "k", Round: 3, Rows: 4}},
	}, state.StreamingLegacy)
	require.Equal(t, streamingSection{
		"v2.v1":   {legacyRangeKey: {fullKeyRange: {ChannelName: "chan", Routed: 7}}},
		"left.v1": {legacyRangeKey: {fullKeyRange: {ChannelName: "old", Routed: 1}}},
	}, state.Streaming)
}

// A document holding both layouts is one that a multi-shard task left part
// way through moving its channels. The sections hold what has moved.
func TestDecodeStateSectionsTakePrecedence(t *testing.T) {
	var doc = []byte(`{
		"v2.v1": {"StreamV2": {
			"00000000-7fffffff": {"ChannelName": "lo", "Routed": 1},
			"80000000-ffffffff": {"ChannelName": "hi", "Routed": 1}},
			"00000000-7fffffff": {"streaming@v1": {"00000000-7fffffff": {"ChannelName": "lo", "Routed": 9}}}}
	}`)

	var state, legacy, err = decodeState(doc, fullKeyRange, inAnySpec)
	require.NoError(t, err)
	require.Len(t, legacy, 1)
	require.Equal(t, streamV2State{
		{keyBegin: 0, keyEnd: 0x7fffffff}:          {ChannelName: "lo", Routed: 9},
		{keyBegin: 0x80000000, keyEnd: 0xffffffff}: {ChannelName: "hi", Routed: 1},
	}, state.Streaming.channels("v2.v1"))
}

// A shard of the full key range owns every flat-layout item, so its first
// state update clears each item whole and records what is left of it in the
// sections. Applied to the persisted document, that update leaves only the
// sections.
func TestMigrateLegacyFullRange(t *testing.T) {
	var doc = []byte(`{
		"pending.v1": {"Table": "PENDING", "Query": "MERGE", "StagedDir": "@m"},
		"drained.v1": {"Table": "DRAINED", "Query": "COPY", "StagedDir": "@c"},
		"v2.v1": {"Table": "V2", "StreamV2": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}},
		"switched.v1": {"Table": "SW", "StreamV2": {
			"00000000-7fffffff": {"ChannelName": "a", "Routed": 7},
			"80000000-ffffffff": {"ChannelName": "b", "Routed": 7}}}
	}`)
	var state, legacy, err = decodeState(doc, fullKeyRange, inAnySpec)
	require.NoError(t, err)

	// This update drains one item's work and switches one binding's layout,
	// whose patch deletes both of its old channels and records a new one.
	var patch connectorState
	patch.StagedFile.put("drained.v1", fullRangeKey, nil)
	state.StagedFile.remove("drained.v1", fullRangeKey)
	var switched = streamV2State{
		{keyBegin: 0, keyEnd: 0x7fffffff}:          nil,
		{keyBegin: 0x80000000, keyEnd: 0xffffffff}: nil,
		fullKeyRange: {ChannelName: "c"},
	}
	state.putStreaming(&patch, "switched.v1", fullRangeKey, switched)

	var clears = state.migrateLegacy(legacy, fullKeyRange, &patch)
	encoded, err := encodeStatePatch(patch, clears)
	require.NoError(t, err)

	doc, err = jsonpatch.MergePatch(doc, encoded)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"pending.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "PENDING", "Query": "MERGE", "StagedDir": "@m"}}},
		"drained.v1": {"00000000-ffffffff": {}},
		"v2.v1": {"00000000-ffffffff": {"streaming@v1": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}}},
		"switched.v1": {"00000000-ffffffff": {"streaming@v1": {"00000000-ffffffff": {"ChannelName": "c", "Routed": 0}}}}
	}`, string(doc))

	recovered, legacy, err := decodeState(doc, fullKeyRange, inAnySpec)
	require.NoError(t, err)
	require.Nil(t, legacy)
	require.Equal(t, state, recovered)
}

// A shard of part of the key range owns the flat-layout channels within its
// range, and the shard whose range begins at zero also owns each item's
// pending work. Each moves what it owns, and an item is cleared whole once
// nothing in it belongs to another shard.
func TestMigrateLegacyPartialRange(t *testing.T) {
	var lo = streamV2Range{keyBegin: 0, keyEnd: 0x7fffffff}
	var hi = streamV2Range{keyBegin: 0x80000000, keyEnd: 0xffffffff}
	var original = []byte(`{
		"v2.v1": {"Table": "V2", "StreamV2": {
			"00000000-3fffffff": {"ChannelName": "a", "Routed": 1},
			"40000000-7fffffff": {"ChannelName": "b", "Routed": 2},
			"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}},
		"gone.v1": {"Table": "GONE", "Query": "MERGE"}
	}`)

	var migration = func(t *testing.T, doc []byte, shard streamV2Range) []byte {
		var state, legacy, err = decodeState(doc, shard, inAnySpec)
		require.NoError(t, err)
		var patch connectorState
		var clears = state.migrateLegacy(legacy, shard, &patch)
		encoded, err := encodeStatePatch(patch, clears)
		require.NoError(t, err)
		return encoded
	}
	var apply = func(t *testing.T, doc, patch []byte) []byte {
		doc, err := jsonpatch.MergePatch(doc, patch)
		require.NoError(t, err)
		return doc
	}

	t.Run("in turn", func(t *testing.T) {
		var doc = apply(t, original, migration(t, original, hi))
		require.JSONEq(t, `{
			"v2.v1": {"Table": "V2", "StreamV2": {
				"00000000-3fffffff": {"ChannelName": "a", "Routed": 1},
				"40000000-7fffffff": {"ChannelName": "b", "Routed": 2}},
				"80000000-ffffffff": {"streaming@v1": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}}},
			"gone.v1": {"Table": "GONE", "Query": "MERGE"}
		}`, string(doc))

		doc = apply(t, doc, migration(t, doc, lo))
		require.JSONEq(t, `{
			"gone.v1": {"00000000-7fffffff": {"stagedFile@v1": {"Table": "GONE", "Query": "MERGE"}}},
			"v2.v1": {
				"00000000-7fffffff": {"streaming@v1": {
					"00000000-3fffffff": {"ChannelName": "a", "Routed": 1},
					"40000000-7fffffff": {"ChannelName": "b", "Routed": 2}}},
				"80000000-ffffffff": {"streaming@v1": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}}}
		}`, string(doc))
	})

	// Both shards recover the original document. The other shard's patch,
	// applied after the zero shard's, still sees pending work in gone.v1 and
	// leaves the key alone, and v2.v1 goes at a later recovery.
	t.Run("concurrently", func(t *testing.T) {
		var doc = apply(t, original, migration(t, original, lo))
		doc = apply(t, doc, migration(t, original, hi))
		require.JSONEq(t, `{
			"gone.v1": {"00000000-7fffffff": {"stagedFile@v1": {"Table": "GONE", "Query": "MERGE"}}},
			"v2.v1": {"Table": "V2", "StreamV2": {},
				"00000000-7fffffff": {"streaming@v1": {
					"00000000-3fffffff": {"ChannelName": "a", "Routed": 1},
					"40000000-7fffffff": {"ChannelName": "b", "Routed": 2}}},
				"80000000-ffffffff": {"streaming@v1": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}}}
		}`, string(doc))

		doc = apply(t, doc, migration(t, doc, hi))
		require.JSONEq(t, `{
			"gone.v1": {"00000000-7fffffff": {"stagedFile@v1": {"Table": "GONE", "Query": "MERGE"}}},
			"v2.v1": {
				"00000000-7fffffff": {"streaming@v1": {
					"00000000-3fffffff": {"ChannelName": "a", "Routed": 1},
					"40000000-7fffffff": {"ChannelName": "b", "Routed": 2}}},
				"80000000-ffffffff": {"streaming@v1": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}}}
		}`, string(doc))
	})

	// The zero shard of an item with channels beyond its range nulls only the
	// item's pending fields.
	t.Run("pending beside a sibling's channels", func(t *testing.T) {
		var doc = []byte(`{"mixed.v1": {"Table": "M", "Query": "MERGE", "StagedDir": "@m",
			"StreamV2": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}}}}`)
		var state, _, err = decodeState(doc, hi, inAnySpec)
		require.NoError(t, err)
		require.Empty(t, state.StagedFile, "only the zero shard takes pending work")

		doc = apply(t, doc, migration(t, doc, lo))
		require.JSONEq(t, `{
			"mixed.v1": {"Table": "M", "StreamV2": {"80000000-ffffffff": {"ChannelName": "c", "Routed": 3}},
				"00000000-7fffffff": {"stagedFile@v1": {"Table": "M", "Query": "MERGE", "StagedDir": "@m"}}}
		}`, string(doc))
	})
}

// A StartCommit patch names only that transaction's entries. Recovered
// entries are already in the persisted state.
func TestBuildStateNamesOnlyTheTransaction(t *testing.T) {
	var b = &binding{target: sql.Table{StateKey: "stored.v1", Identifier: "STORED"}}
	b.store.mergeStage = &stagedFile{}
	b.store.copyStage = &stagedFile{}
	var d = &transactor{
		bindings: []*binding{b},
		rangeKey: fullRangeKey,
		primary:  true,
		_range:   &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		state: connectorState{
			StagedFile: shardedEntries[stateStagedFile]{"removed.v1": {fullRangeKey: {Table: "REMOVED", Query: "MERGE"}}},
			Streaming:  streamingSection{"v2.v1": {fullRangeKey: {fullKeyRange: {ChannelName: "chan", Routed: 7}}}},
		},
		inferredDeletes: map[int]time.Time{0: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
	}

	patch, err := d.buildState(t.Context(), nil, 4)
	require.NoError(t, err)
	require.JSONEq(t, `{"stored.v1": {"00000000-ffffffff": {"stagedFile@v1": {
		"Table": "STORED", "Round": 4, "TruncateBefore": "2026-12-01T00:00:00Z"}}}}`, string(patch))
	require.Len(t, d.state.StagedFile, 2)
	require.Len(t, d.state.Streaming, 1)
}

// The first state update after recovering the flat layout migrates it, and
// later updates do not.
func TestBuildStateMigratesTheFlatLayoutOnce(t *testing.T) {
	var d = &transactor{
		rangeKey: fullRangeKey,
		primary:  true,
		_range:   &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
	}
	require.NoError(t, d.UnmarshalState([]byte(`{"v2.v1": {"Table": "V2",
		"StreamV2": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}}}`)))

	patch, err := d.buildState(t.Context(), nil, 1)
	require.NoError(t, err)
	require.JSONEq(t, `{"v2.v1": {"Table": null, "StreamV2": null,
		"00000000-ffffffff": {"streaming@v1": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}}}}`, string(patch))

	patch, err = d.buildState(t.Context(), nil, 2)
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(patch))
}

// After a split, a child shard finds its channels under its parent's range
// key. Its first write of each channel moves it under its own range key, and
// a channel it drops is cleared where it was.
func TestPutStreamingMovesChannelsUnderTheWriter(t *testing.T) {
	var a = streamV2Range{keyBegin: 0, keyEnd: 0x3fffffff}
	var b = streamV2Range{keyBegin: 0x40000000, keyEnd: 0x7fffffff}
	var c = streamV2Range{keyBegin: 0x80000000, keyEnd: 0xffffffff}
	var state = connectorState{Streaming: streamingSection{"s.v1": {fullRangeKey: {
		a: {ChannelName: "a", Routed: 1},
		b: {ChannelName: "b", Routed: 1},
		c: {ChannelName: "c", Routed: 1},
	}}}}

	var patch connectorState
	state.putStreaming(&patch, "s.v1", "00000000-7fffffff", streamV2State{
		a: {ChannelName: "a", Routed: 2},
		b: nil,
	})

	encoded, err := encodeStatePatch(patch, nil)
	require.NoError(t, err)
	require.JSONEq(t, `{"s.v1": {
		"00000000-ffffffff": {"streaming@v1": {"00000000-3fffffff": null, "40000000-7fffffff": null}},
		"00000000-7fffffff": {"streaming@v1": {"00000000-3fffffff": {"ChannelName": "a", "Routed": 2}}}
	}}`, string(encoded))
	require.Equal(t, streamingSection{"s.v1": {
		fullRangeKey:        {c: {ChannelName: "c", Routed: 1}},
		"00000000-7fffffff": {a: {ChannelName: "a", Routed: 2}},
	}}, state.Streaming)
}
