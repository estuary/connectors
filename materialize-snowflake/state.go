package connector

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

// stateRangeKey names a shard's key range in connectorState. It mirrors
// boilerplate.RangeKey.
func stateRangeKey(keyBegin, keyEnd uint32) string {
	return fmt.Sprintf("%08x-%08x", keyBegin, keyEnd)
}

// stateFullRangeKey names the whole key range, which the only shard of a task
// covers.
var stateFullRangeKey = stateRangeKey(0, math.MaxUint32)

// shardedEntries are pending entries by state key, then by the range key of
// the shard that staged them. A nil entry encodes as the null that clears it
// in a merge patch.
type shardedEntries[E any] map[string]map[string]*E

func (s *shardedEntries[E]) put(stateKey, rangeKey string, e *E) {
	if *s == nil {
		*s = make(shardedEntries[E])
	}
	if (*s)[stateKey] == nil {
		(*s)[stateKey] = make(map[string]*E)
	}
	(*s)[stateKey][rangeKey] = e
}

func (s shardedEntries[E]) remove(stateKey, rangeKey string) {
	delete(s[stateKey], rangeKey)
	if len(s[stateKey]) == 0 {
		delete(s, stateKey)
	}
}

// prune removes the state keys that hold no entries.
func (s shardedEntries[E]) prune() {
	for stateKey, entries := range s {
		if len(entries) == 0 {
			delete(s, stateKey)
		}
	}
}

// fill copies the entry of stateKey and rangeKey from src unless s already
// sets it.
func (s *shardedEntries[E]) fill(src shardedEntries[E], stateKey, rangeKey string) {
	var e, ok = src[stateKey][rangeKey]
	if !ok {
		return
	}
	if _, set := (*s)[stateKey][rangeKey]; !set {
		s.put(stateKey, rangeKey, e)
	}
}

// applyStreamV2 applies a binding's streaming v2 state patch, in which a nil
// channel state clears the channel.
func (s *connectorState) applyStreamV2(stateKey string, patch streamV2State) {
	for keyRange, ch := range patch {
		if ch == nil {
			delete(s.StreamingV2[stateKey], keyRange)
			continue
		}
		if s.StreamingV2 == nil {
			s.StreamingV2 = make(map[string]streamV2State)
		}
		if s.StreamingV2[stateKey] == nil {
			s.StreamingV2[stateKey] = make(streamV2State)
		}
		s.StreamingV2[stateKey][keyRange] = ch
	}
}

// connectorState is the persisted state of every write path, one section per
// path, each keyed by state key. The pending work of the staged-file, classic
// Snowpipe and streaming v1 paths is keyed next by the range key of the shard
// that staged it, so the merge patches of different shards never overlap.
// Streaming v2 holds durable channel state, keyed next by channel key range.
type connectorState struct {
	StagedFile      shardedEntries[stateStagedFile]      `json:"$stagedFile,omitempty"`
	SnowpipeClassic shardedEntries[stateSnowpipeClassic] `json:"$snowpipeClassic,omitempty"`
	StreamingV1     shardedEntries[stateStreamingV1]     `json:"$streamingV1,omitempty"`
	StreamingV2     map[string]streamV2State             `json:"$streamingV2,omitempty"`
}

// stateStagedFile is a staged-file transaction's pending work for one table.
// Applying it runs Query, then CopyQuery, then deletes the rows published
// before TruncateBefore. Query is a MERGE of the round's existing rows, or a
// COPY of its new rows when there were none. CopyQuery is a COPY of the new
// rows that accompanies a MERGE.
type stateStagedFile struct {
	Table          string
	Query          string     `json:",omitempty"`
	StagedDir      string     `json:",omitempty"`
	CopyQuery      string     `json:",omitempty"`
	CopyStagedDir  string     `json:",omitempty"`
	TruncateBefore *time.Time `json:",omitempty"`
	// Version is the spec version of the binding that staged the entry.
	Version string `json:",omitempty"`
	// Bounds are the rendered merge-bound literals of the keys staged for a
	// MERGE INTO, positional with the target table's key columns. A shard
	// records them when it covers part of the key range, so that the primary
	// can bound the MERGE INTO it combines from every shard's entries.
	Bounds []mergeBoundLiterals `json:",omitempty"`
	// Round and Rows are the transaction round and number of rows staged,
	// for reporting the commit's row stats when it is applied.
	Round int   `json:",omitempty"`
	Rows  int64 `json:",omitempty"`
}

// stateSnowpipeClassic is a transaction's staged files for one table, which
// applying submits to the table's pipe.
type stateSnowpipeClassic struct {
	Table     string
	PipeName  string
	StagedDir string       `json:",omitempty"`
	PipeFiles []fileRecord `json:",omitempty"`
	Round     int          `json:",omitempty"`
	Rows      int64        `json:",omitempty"`
}

// stateStreamingV1 is a transaction's uploaded blobs for one table, which
// applying registers with the table's Snowpipe Streaming channel.
type stateStreamingV1 struct {
	StreamBlobs   []*blobMetadata
	EncryptionKey string `json:",omitempty"`
	Round         int    `json:",omitempty"`
	Rows          int64  `json:",omitempty"`
}

// legacyStateItem is a state key's item in the flat {stateKey: item} layout,
// which holds every write path's state in one object.
//
// TODO(#5681): remove the flat layout's readers three months after the release
// that stops writing it.
type legacyStateItem struct {
	Table          string
	Query          string
	StagedDir      string
	StreamBlobs    []*blobMetadata
	StreamV2       streamV2State
	PipeName       string
	PipeFiles      []fileRecord
	EncryptionKey  string
	Version        string
	CopyQuery      string
	CopyStagedDir  string
	Round          int
	Rows           int64
	TruncateBefore *time.Time
}

// decodeState decodes a persisted state document for the shard of key range
// shard. A top-level key that begins with "$" names a section. Any other key
// is the state key of a flat-layout item, which is split across the sections
// and also returned. The item's pending work belongs to the shard whose range
// begins at zero, which keys it by its range key. A section entry takes
// precedence over the flat-layout item of the same state key.
func decodeState(doc json.RawMessage, shard streamV2Range) (connectorState, map[string]*legacyStateItem, error) {
	var state connectorState
	if len(doc) == 0 {
		return state, nil, nil
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(doc, &top); err != nil {
		return state, nil, err
	}

	var sections = make(map[string]json.RawMessage)
	var legacy = make(map[string]*legacyStateItem)
	for key, raw := range top {
		if strings.HasPrefix(key, "$") {
			sections[key] = raw
			continue
		}
		var item *legacyStateItem
		if err := json.Unmarshal(raw, &item); err != nil {
			return state, nil, fmt.Errorf("decoding the flat-layout item of state key %q: %w", key, err)
		} else if item != nil {
			legacy[key] = item
		}
	}

	if len(sections) > 0 {
		var encoded, err = json.Marshal(sections)
		if err != nil {
			return state, nil, err
		}
		var dec = json.NewDecoder(bytes.NewReader(encoded))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&state); err != nil {
			return state, nil, fmt.Errorf("decoding state sections, which a different connector image may have written in a form this one cannot read: %w", err)
		}
	}

	state.StagedFile.prune()
	state.SnowpipeClassic.prune()
	state.StreamingV1.prune()
	for stateKey, channels := range state.StreamingV2 {
		if len(channels) == 0 {
			delete(state.StreamingV2, stateKey)
		}
	}

	var rangeKey = stateRangeKey(shard.keyBegin, shard.keyEnd)
	for stateKey, item := range legacy {
		state.splitLegacy(stateKey, rangeKey, item, shard.keyBegin == 0)
	}
	if len(legacy) == 0 {
		legacy = nil
	}
	return state, legacy, nil
}

// decodePatchStagedFile strictly decodes the staged-file section of a state
// merge patch, in which a nil entry is one the patch clears.
func decodePatchStagedFile(patch json.RawMessage) (shardedEntries[stateStagedFile], error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(patch, &top); err != nil {
		return nil, err
	}
	var raw, ok = top["$stagedFile"]
	if !ok {
		return nil, nil
	}
	var entries shardedEntries[stateStagedFile]
	var dec = json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// splitLegacy adds a flat-layout item to the sections, except what they
// already hold for its state key. It adds the item's pending work only when
// withPending is set.
func (s *connectorState) splitLegacy(stateKey, rangeKey string, item *legacyStateItem, withPending bool) {
	for keyRange, ch := range item.StreamV2 {
		if _, ok := s.StreamingV2[stateKey][keyRange]; ok {
			continue
		}
		if s.StreamingV2 == nil {
			s.StreamingV2 = make(map[string]streamV2State)
		}
		if s.StreamingV2[stateKey] == nil {
			s.StreamingV2[stateKey] = make(streamV2State)
		}
		s.StreamingV2[stateKey][keyRange] = ch
	}

	if !withPending {
		return
	}
	var e = make(shardedEntries[stateStagedFile])
	var c = make(shardedEntries[stateSnowpipeClassic])
	var v1 = make(shardedEntries[stateStreamingV1])
	switch {
	case item.PipeName != "":
		c.put(stateKey, rangeKey, &stateSnowpipeClassic{
			Table:     item.Table,
			PipeName:  item.PipeName,
			StagedDir: item.StagedDir,
			PipeFiles: item.PipeFiles,
			Round:     item.Round,
			Rows:      item.Rows,
		})
	case len(item.StreamBlobs) > 0:
		v1.put(stateKey, rangeKey, &stateStreamingV1{
			StreamBlobs:   item.StreamBlobs,
			EncryptionKey: item.EncryptionKey,
			Round:         item.Round,
			Rows:          item.Rows,
		})
	case item.Query != "" || item.TruncateBefore != nil:
		e.put(stateKey, rangeKey, &stateStagedFile{
			Table:          item.Table,
			Query:          item.Query,
			StagedDir:      item.StagedDir,
			CopyQuery:      item.CopyQuery,
			CopyStagedDir:  item.CopyStagedDir,
			TruncateBefore: item.TruncateBefore,
			Version:        item.Version,
			Round:          item.Round,
			Rows:           item.Rows,
		})
	}
	s.StagedFile.fill(e, stateKey, rangeKey)
	s.SnowpipeClassic.fill(c, stateKey, rangeKey)
	s.StreamingV1.fill(v1, stateKey, rangeKey)
}

// pending reports whether the item holds work of a write path that splitLegacy
// moves into a section.
func (item *legacyStateItem) pending() bool {
	return item.PipeName != "" || len(item.StreamBlobs) > 0 || item.Query != "" || item.TruncateBefore != nil
}

// legacyPendingFields are the fields of a flat-layout item that hold its
// pending work.
var legacyPendingFields = []string{
	"Query", "StagedDir", "CopyQuery", "CopyStagedDir", "TruncateBefore",
	"PipeName", "PipeFiles", "StreamBlobs", "EncryptionKey", "Version", "Round", "Rows",
}

// migrateLegacy adds to patch the move of a shard's part of the flat-layout
// items into the sections, and returns the merge patch of the flat-layout keys
// that the move clears. A shard owns the streaming v2 channels within its
// range, and the shard whose range begins at zero also owns each item's
// pending work. A shard moves what it owns and clears it from the item, and
// clears the item whole once nothing in it belongs to another shard. Entries
// that patch already sets take precedence.
func (s connectorState) migrateLegacy(legacy map[string]*legacyStateItem, shard streamV2Range, patch *connectorState) map[string]any {
	var clears = make(map[string]any)
	var full = shard.keyBegin == 0 && shard.keyEnd == math.MaxUint32
	var ownsPending = shard.keyBegin == 0
	var rangeKey = stateRangeKey(shard.keyBegin, shard.keyEnd)

	for stateKey, item := range legacy {
		var moved = make(map[string]any)
		for keyRange := range item.StreamV2 {
			if full || classifyKeyRange(keyRange, shard) == streamV2KeyRangeOwned {
				moved[stateRangeKey(keyRange.keyBegin, keyRange.keyEnd)] = nil
				patch.fillStreamV2(s.StreamingV2[stateKey], stateKey, keyRange)
			}
		}

		var clear = make(map[string]any)
		if len(moved) > 0 {
			clear["StreamV2"] = moved
		}
		if ownsPending && item.pending() {
			for _, field := range legacyPendingFields {
				clear[field] = nil
			}
			patch.StagedFile.fill(s.StagedFile, stateKey, rangeKey)
			patch.SnowpipeClassic.fill(s.SnowpipeClassic, stateKey, rangeKey)
			patch.StreamingV1.fill(s.StreamingV1, stateKey, rangeKey)
		}

		if len(moved) == len(item.StreamV2) && (ownsPending || !item.pending()) {
			clears[stateKey] = nil
		} else if len(clear) > 0 {
			clears[stateKey] = clear
		}
	}
	return clears
}

// fillStreamV2 sets the channel state of keyRange from src unless the patch
// already sets it or clears the whole state key. A channel that src no longer
// holds is left unset.
func (p *connectorState) fillStreamV2(src streamV2State, stateKey string, keyRange streamV2Range) {
	var ch, ok = src[keyRange]
	if !ok {
		return
	}
	if cur, present := p.StreamingV2[stateKey]; present && cur == nil {
		return
	} else if _, set := cur[keyRange]; set {
		return
	}
	if p.StreamingV2 == nil {
		p.StreamingV2 = make(map[string]streamV2State)
	}
	if p.StreamingV2[stateKey] == nil {
		p.StreamingV2[stateKey] = make(streamV2State)
	}
	p.StreamingV2[stateKey][keyRange] = ch
}

// encodeStatePatch encodes a merge patch of the sections in patch and of the
// flat-layout keys in legacy.
func encodeStatePatch(patch connectorState, legacy map[string]any) (json.RawMessage, error) {
	var encoded, err = json.Marshal(patch)
	if err != nil || len(legacy) == 0 {
		return encoded, err
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &top); err != nil {
		return nil, err
	}
	for key, v := range legacy {
		if top[key], err = json.Marshal(v); err != nil {
			return nil, err
		}
	}
	return json.Marshal(top)
}
