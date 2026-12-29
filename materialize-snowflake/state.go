package connector

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// stateRangeKey names a shard's key range in connectorState. It mirrors
// boilerplate.RangeKey.
func stateRangeKey(keyBegin, keyEnd uint32) string {
	return fmt.Sprintf("%08x-%08x", keyBegin, keyEnd)
}

// stateRangeKeyPattern matches the keys that stateRangeKey returns.
var stateRangeKeyPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{8}$`)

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

// streamingSection is the streaming state of every binding, by state key, then
// by the range key of the shard that last wrote each channel, then by the
// channel's key range. A nil channel map or channel state encodes as the null
// that clears it in a merge patch.
type streamingSection map[string]map[string]streamV2State

// channels returns every channel that the state records for stateKey,
// whichever shard wrote it.
func (s streamingSection) channels(stateKey string) streamV2State {
	var out streamV2State
	for _, channels := range s[stateKey] {
		for keyRange, ch := range channels {
			if out == nil {
				out = make(streamV2State)
			}
			out[keyRange] = ch
		}
	}
	return out
}

// locate returns the range key that holds the channel of keyRange.
func (s streamingSection) locate(stateKey string, keyRange streamV2Range) (string, bool) {
	for rangeKey, channels := range s[stateKey] {
		if _, ok := channels[keyRange]; ok {
			return rangeKey, true
		}
	}
	return "", false
}

func (s *streamingSection) set(stateKey, rangeKey string, keyRange streamV2Range, ch *streamV2ChannelState) {
	if *s == nil {
		*s = make(streamingSection)
	}
	if (*s)[stateKey] == nil {
		(*s)[stateKey] = make(map[string]streamV2State)
	}
	if (*s)[stateKey][rangeKey] == nil {
		(*s)[stateKey][rangeKey] = make(streamV2State)
	}
	(*s)[stateKey][rangeKey][keyRange] = ch
}

func (s streamingSection) remove(stateKey, rangeKey string, keyRange streamV2Range) {
	delete(s[stateKey][rangeKey], keyRange)
	if len(s[stateKey][rangeKey]) == 0 {
		delete(s[stateKey], rangeKey)
	}
	if len(s[stateKey]) == 0 {
		delete(s, stateKey)
	}
}

// legacyRangeKey holds, in memory only, the channels of a recovered flat-layout
// state that no shard has yet moved under its own range key.
//
// TODO(#5681): remove with the flat layout's readers.
const legacyRangeKey = ""

// putStreaming records in s and in patch the channel states of stateKey that
// the shard of rangeKey wrote, in which a nil channel state clears the
// channel. A channel that another shard's range key holds moves under rangeKey.
func (s *connectorState) putStreaming(patch *connectorState, stateKey, rangeKey string, channels streamV2State) {
	for keyRange, ch := range channels {
		var at, found = s.Streaming.locate(stateKey, keyRange)
		if found {
			s.Streaming.remove(stateKey, at, keyRange)
		}
		if found && at != rangeKey && at != legacyRangeKey {
			patch.Streaming.set(stateKey, at, keyRange, nil)
		}
		if ch == nil {
			if found && at == rangeKey {
				patch.Streaming.set(stateKey, rangeKey, keyRange, nil)
			}
			continue
		}
		patch.Streaming.set(stateKey, rangeKey, keyRange, ch)
		s.Streaming.set(stateKey, rangeKey, keyRange, ch)
	}
}

// connectorState is the persisted state of every write path. It persists as
// {stateKey: {rangeKey: {"<path>@v<N>": entry}}}, so that each write path
// versions its entries independently. The pending work of the staged-file,
// classic Snowpipe and legacy streaming paths is keyed by the range key of the
// shard that staged it, so the merge patches of different shards never
// overlap. Streaming holds durable channel state; see streamingSection.
type connectorState struct {
	StagedFile      shardedEntries[stateStagedFile]
	SnowpipeClassic shardedEntries[stateSnowpipeClassic]
	StreamingLegacy shardedEntries[stateStreamingLegacy]
	Streaming       streamingSection
}

// The keys of each write path's entry under a range key.
const (
	stagedFileKey      = "stagedFile@v1"
	snowpipeClassicKey = "snowpipeClassic@v1"
	streamingLegacyKey = "streamingLegacy@v1"
	streamingKey       = "streaming@v1"
)

// stateStagedFile is a staged-file transaction's pending work for one table.
// Applying it runs Query, then CopyQuery, then deletes the rows published
// before InferredDeletesBefore. Query is a MERGE of the round's existing rows, or a
// COPY of its new rows when there were none. CopyQuery is a COPY of the new
// rows that accompanies a MERGE.
type stateStagedFile struct {
	Table                 string
	Query                 string     `json:",omitempty"`
	StagedDir             string     `json:",omitempty"`
	CopyQuery             string     `json:",omitempty"`
	CopyStagedDir         string     `json:",omitempty"`
	InferredDeletesBefore *time.Time `json:"TruncateBefore,omitempty"`
	// Version is the spec version of the binding that staged the entry.
	Version string `json:",omitempty"`
	// Bounds are the rendered merge-bound literals of the keys staged for a
	// MERGE INTO, positional with the target table's key columns.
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

// stateStreamingLegacy is a transaction's uploaded blobs for one table, which
// applying registers with the table's legacy Snowpipe Streaming channel.
type stateStreamingLegacy struct {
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
	Table                 string
	Query                 string
	StagedDir             string
	StreamBlobs           []*blobMetadata
	StreamV2              streamV2State
	PipeName              string
	PipeFiles             []fileRecord
	EncryptionKey         string
	Version               string
	CopyQuery             string
	CopyStagedDir         string
	Round                 int
	Rows                  int64
	InferredDeletesBefore *time.Time `json:"TruncateBefore"`

	// fields are the keys of the item's persisted object.
	fields []string
}

// decodeState decodes a persisted state document for the shard of key range
// shard. Each top-level key is a state key, and a top-level key that begins
// with "$" is reserved for state that belongs to no binding. Under a state
// key, a range key holds an entry of each write path under a key that names
// the path and the version of its entry, and any other key is a field of a
// flat-layout item. A flat-layout
// item is split into the sections and also returned. Its pending work belongs
// to the shard whose range begins at zero, which keys it by its range key. A
// section entry takes precedence over the flat-layout item of its state key.
//
// inSpec reports whether a binding of the task's spec has the state key. The
// state of any other state key is left behind by a removed or backfilled
// binding, so it is skipped with a warning when it cannot be decoded.
func decodeState(doc json.RawMessage, shard streamV2Range, inSpec func(stateKey string) bool) (connectorState, map[string]*legacyStateItem, error) {
	var state connectorState
	if len(doc) == 0 {
		return state, nil, nil
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(doc, &top); err != nil {
		return state, nil, err
	}

	var legacy = make(map[string]*legacyStateItem)
	for _, stateKey := range slices.Sorted(maps.Keys(top)) {
		if strings.HasPrefix(stateKey, "$") {
			return state, nil, fmt.Errorf("the connector state has the key %q, which a different connector image may have written in a form this one cannot read", stateKey)
		}
		var item, err = state.decodeStateKey(top[stateKey], stateKey)
		if err != nil && inSpec(stateKey) {
			return state, nil, err
		} else if err != nil {
			state.drop(stateKey)
			log.WithFields(log.Fields{"stateKey": stateKey, "error": err.Error()}).
				Warn("skipping the undecodable connector state of a state key that has no binding associated with it")
			continue
		}
		if item != nil {
			legacy[stateKey] = item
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

// decodeStateKey decodes the state of stateKey into s, and returns its
// flat-layout item if it has one.
func (s *connectorState) decodeStateKey(raw json.RawMessage, stateKey string) (*legacyStateItem, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, fmt.Errorf("decoding the state of state key %q: %w", stateKey, err)
	}

	var legacyFields = make(map[string]json.RawMessage)
	for _, key := range slices.Sorted(maps.Keys(fields)) {
		var raw = fields[key]
		var err error
		switch {
		case stateRangeKeyPattern.MatchString(key):
			err = s.decodeRange(raw, stateKey, key)
		case strings.Contains(key, "@"):
			err = errUnreadableKey
		default:
			legacyFields[key] = raw
		}
		if err != nil {
			return nil, fmt.Errorf("decoding %q of state key %q: %w", key, stateKey, err)
		}
	}

	if len(legacyFields) == 0 {
		return nil, nil
	}
	if s.holdsPendingWork(stateKey) && slices.ContainsFunc(legacyPendingFields, func(f string) bool { return legacyFields[f] != nil }) {
		return nil, fmt.Errorf("state key %q holds both pending work of this layout and the pending-work fields of the flat layout, which a different connector image wrote after this one", stateKey)
	}
	var encoded, err = json.Marshal(legacyFields)
	if err != nil {
		return nil, err
	}
	var item legacyStateItem
	if err := json.Unmarshal(encoded, &item); err != nil {
		return nil, fmt.Errorf("decoding the flat-layout item of state key %q: %w", stateKey, err)
	}
	item.fields = slices.Sorted(maps.Keys(legacyFields))
	return &item, nil
}

// drop removes every write path's state of stateKey.
func (s *connectorState) drop(stateKey string) {
	delete(s.StagedFile, stateKey)
	delete(s.SnowpipeClassic, stateKey)
	delete(s.StreamingLegacy, stateKey)
	delete(s.Streaming, stateKey)
}

// holdsPendingWork reports whether any write path's section holds pending work
// for stateKey.
func (s *connectorState) holdsPendingWork(stateKey string) bool {
	return len(s.StagedFile[stateKey])+len(s.SnowpipeClassic[stateKey])+len(s.StreamingLegacy[stateKey]) > 0
}

// MarshalJSON encodes the state in its persisted layout.
func (s connectorState) MarshalJSON() ([]byte, error) {
	return encodeStatePatch(s, nil)
}

var errUnreadableKey = fmt.Errorf("a different connector image may have written it in a form this one cannot read")

// decodeRange decodes the entries that the range key of stateKey holds.
func (s *connectorState) decodeRange(raw json.RawMessage, stateKey, rangeKey string) error {
	var paths map[string]json.RawMessage
	if err := json.Unmarshal(raw, &paths); err != nil {
		return err
	}
	for _, path := range slices.Sorted(maps.Keys(paths)) {
		var raw = paths[path]
		var err error
		switch path {
		case stagedFileKey:
			err = decodeEntry(raw, stateKey, rangeKey, &s.StagedFile)
		case snowpipeClassicKey:
			err = decodeEntry(raw, stateKey, rangeKey, &s.SnowpipeClassic)
		case streamingLegacyKey:
			err = decodeEntry(raw, stateKey, rangeKey, &s.StreamingLegacy)
		case streamingKey:
			err = decodeStreaming(raw, stateKey, rangeKey, &s.Streaming)
		default:
			err = errUnreadableKey
		}
		if err != nil {
			return fmt.Errorf("decoding %q: %w", path, err)
		}
	}
	return nil
}

// decodeEntry decodes an entry of one write path into s, rejecting fields that
// E doesn't declare.
func decodeEntry[E any](raw json.RawMessage, stateKey, rangeKey string, s *shardedEntries[E]) error {
	var e *E
	if err := decodeStrict(raw, &e); err != nil {
		return err
	}
	if e != nil {
		s.put(stateKey, rangeKey, e)
	}
	return nil
}

// decodeStreaming decodes the streaming channels of a range key into s, and
// rejects a channel that another range key holds.
func decodeStreaming(raw json.RawMessage, stateKey, rangeKey string, s *streamingSection) error {
	var channels streamV2State
	if err := decodeStrict(raw, &channels); err != nil {
		return err
	}
	for keyRange, ch := range channels {
		if ch == nil {
			continue
		}
		if at, ok := s.locate(stateKey, keyRange); ok {
			return fmt.Errorf("range keys %q and %q both hold the channel of key range %s", at, rangeKey, keyRange)
		}
		s.set(stateKey, rangeKey, keyRange, ch)
	}
	return nil
}

func decodeStrict(raw json.RawMessage, v any) error {
	var dec = json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// decodePatchStagedFile strictly decodes the staged-file entries of a state
// merge patch, in which a nil entry is one the patch clears.
func decodePatchStagedFile(patch json.RawMessage) (shardedEntries[stateStagedFile], error) {
	var top map[string]map[string]json.RawMessage
	if err := json.Unmarshal(patch, &top); err != nil {
		return nil, err
	}
	var entries shardedEntries[stateStagedFile]
	for stateKey, fields := range top {
		for rangeKey, raw := range fields {
			if !stateRangeKeyPattern.MatchString(rangeKey) {
				continue
			}
			var paths map[string]json.RawMessage
			if err := json.Unmarshal(raw, &paths); err != nil {
				return nil, fmt.Errorf("decoding %q of state key %q: %w", rangeKey, stateKey, err)
			}
			var raw, ok = paths[stagedFileKey]
			if !ok {
				continue
			}
			var e *stateStagedFile
			if err := decodeStrict(raw, &e); err != nil {
				return nil, fmt.Errorf("decoding %q of state key %q: %w", rangeKey, stateKey, err)
			}
			entries.put(stateKey, rangeKey, e)
		}
	}
	return entries, nil
}

// splitLegacy adds a flat-layout item to the sections, except what they
// already hold for its state key. It adds the item's pending work only when
// withPending is set.
func (s *connectorState) splitLegacy(stateKey, rangeKey string, item *legacyStateItem, withPending bool) {
	for keyRange, ch := range item.StreamV2 {
		if _, ok := s.Streaming.locate(stateKey, keyRange); ok || ch == nil {
			continue
		}
		s.Streaming.set(stateKey, legacyRangeKey, keyRange, ch)
	}

	if !withPending {
		return
	}
	var e = make(shardedEntries[stateStagedFile])
	var c = make(shardedEntries[stateSnowpipeClassic])
	var sl = make(shardedEntries[stateStreamingLegacy])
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
		sl.put(stateKey, rangeKey, &stateStreamingLegacy{
			StreamBlobs:   item.StreamBlobs,
			EncryptionKey: item.EncryptionKey,
			Round:         item.Round,
			Rows:          item.Rows,
		})
	case item.Query != "" || item.InferredDeletesBefore != nil:
		e.put(stateKey, rangeKey, &stateStagedFile{
			Table:                 item.Table,
			Query:                 item.Query,
			StagedDir:             item.StagedDir,
			CopyQuery:             item.CopyQuery,
			CopyStagedDir:         item.CopyStagedDir,
			InferredDeletesBefore: item.InferredDeletesBefore,
			Version:               item.Version,
			Round:                 item.Round,
			Rows:                  item.Rows,
		})
	}
	s.StagedFile.fill(e, stateKey, rangeKey)
	s.SnowpipeClassic.fill(c, stateKey, rangeKey)
	s.StreamingLegacy.fill(sl, stateKey, rangeKey)
}

// pending reports whether the item holds work of a write path that splitLegacy
// moves into a section.
func (item *legacyStateItem) pending() bool {
	return item.PipeName != "" || len(item.StreamBlobs) > 0 || item.Query != "" || item.InferredDeletesBefore != nil
}

// legacyPendingFields are the fields of a flat-layout item that hold its
// pending work.
var legacyPendingFields = []string{
	"Query", "StagedDir", "CopyQuery", "CopyStagedDir", "TruncateBefore",
	"PipeName", "PipeFiles", "StreamBlobs", "EncryptionKey", "Version", "Round", "Rows",
}

// migrateLegacy adds to patch the move of a shard's part of the flat-layout
// items into the sections, and returns, by state key, the merge patch of the
// flat-layout fields that the move clears. A shard owns the streaming
// channels within its range, and the shard whose range begins at zero also
// owns each item's pending work. A shard moves what it owns and clears it from
// the item, and clears every field of the item once nothing in it belongs to
// another shard. Entries that patch already sets take precedence.
func (s *connectorState) migrateLegacy(legacy map[string]*legacyStateItem, shard streamV2Range, patch *connectorState) map[string]map[string]any {
	var clears = make(map[string]map[string]any)
	var full = shard.keyBegin == 0 && shard.keyEnd == math.MaxUint32
	var ownsPending = shard.keyBegin == 0
	var rangeKey = stateRangeKey(shard.keyBegin, shard.keyEnd)

	for stateKey, item := range legacy {
		var moved = make(map[string]any)
		for keyRange := range item.StreamV2 {
			if full || classifyKeyRange(keyRange, shard) == streamV2KeyRangeOwned {
				moved[stateRangeKey(keyRange.keyBegin, keyRange.keyEnd)] = nil
				s.moveLegacyChannel(patch, stateKey, rangeKey, keyRange)
			}
		}

		var clear = make(map[string]any)
		if len(moved) == len(item.StreamV2) && (ownsPending || !item.pending()) {
			for _, field := range item.fields {
				clear[field] = nil
			}
		} else if len(moved) > 0 {
			clear["StreamV2"] = moved
		}
		if ownsPending && item.pending() {
			for _, field := range legacyPendingFields {
				if slices.Contains(item.fields, field) {
					clear[field] = nil
				}
			}
			patch.StagedFile.fill(s.StagedFile, stateKey, rangeKey)
			patch.SnowpipeClassic.fill(s.SnowpipeClassic, stateKey, rangeKey)
			patch.StreamingLegacy.fill(s.StreamingLegacy, stateKey, rangeKey)
		}
		if len(clear) > 0 {
			clears[stateKey] = clear
		}
	}
	return clears
}

// moveLegacyChannel moves the channel of keyRange from legacyRangeKey to
// rangeKey, in s and in patch, unless patch already sets the channel. A
// channel that s no longer holds there is left unset.
func (s *connectorState) moveLegacyChannel(patch *connectorState, stateKey, rangeKey string, keyRange streamV2Range) {
	var ch, ok = s.Streaming[stateKey][legacyRangeKey][keyRange]
	if !ok {
		return
	}
	if _, set := patch.Streaming.locate(stateKey, keyRange); set {
		return
	}
	s.Streaming.remove(stateKey, legacyRangeKey, keyRange)
	s.Streaming.set(stateKey, rangeKey, keyRange, ch)
	patch.Streaming.set(stateKey, rangeKey, keyRange, ch)
}

// stateDoc is a state document by state key, then by key under the state key.
type stateDoc map[string]map[string]any

func (d stateDoc) put(stateKey, key string, v any) {
	if d[stateKey] == nil {
		d[stateKey] = make(map[string]any)
	}
	d[stateKey][key] = v
}

func (d stateDoc) putEntry(stateKey, rangeKey, path string, v any) {
	var entries, _ = d[stateKey][rangeKey].(map[string]any)
	if entries == nil {
		entries = make(map[string]any)
		d.put(stateKey, rangeKey, entries)
	}
	entries[path] = v
}

func putEntries[E any](d stateDoc, path string, s shardedEntries[E]) {
	for stateKey, entries := range s {
		for rangeKey, e := range entries {
			d.putEntry(stateKey, rangeKey, path, e)
		}
	}
}

// encodeStatePatch encodes a merge patch of the sections in patch and of the
// flat-layout fields in legacy, both by state key.
func encodeStatePatch(patch connectorState, legacy map[string]map[string]any) (json.RawMessage, error) {
	var doc = make(stateDoc)
	putEntries(doc, stagedFileKey, patch.StagedFile)
	putEntries(doc, snowpipeClassicKey, patch.SnowpipeClassic)
	putEntries(doc, streamingLegacyKey, patch.StreamingLegacy)
	for stateKey, byRange := range patch.Streaming {
		for rangeKey, channels := range byRange {
			doc.putEntry(stateKey, rangeKey, streamingKey, channels)
		}
	}
	for stateKey, fields := range legacy {
		for field, v := range fields {
			doc.put(stateKey, field, v)
		}
	}
	return json.Marshal(doc)
}
