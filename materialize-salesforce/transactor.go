package connector

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"golang.org/x/text/cases"
)

type transactor struct {
	client   *client
	bindings []*binding
	be       *m.BindingEvents
}

// Flow's recovery log holds the checkpoint, and the connector keeps no state of
// its own. See Store for what a restart can repeat.
func (t *transactor) RecoverCheckpoint(context.Context, pf.MaterializationSpec, pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}

func (t *transactor) UnmarshalState(json.RawMessage) error { return nil }

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	if it.Next() {
		return errors.New("Salesforce only supports delta updates and cannot load records")
	}
	return it.Err()
}

// Delta bindings never infer deletes from a completed backfill.
func (t *transactor) Flush(context.Context, map[int]time.Time) error { return nil }

// Hash both spellings to detect collisions across batches without retaining
// variable-length keys for the whole transaction.
func keyHash(key string) [16]byte {
	sum := sha256.Sum256([]byte(key))
	return [16]byte(sum[:16])
}

// Every key of a binding stays in memory until its documents end, so keep only parts of
// the hashes. Sixteen million keys are still very unlikely to collide.
type (
	seenKey  [12]byte // hash of the matched key
	seenForm [4]byte  // hash of the packed Flow key
)

type bindingStore struct {
	*binding
	seen    map[seenKey]seenForm // cleared when the binding's documents end
	missed  int
	upserts batch
	flags   batch // deletes, sent after the upserts
	// Writes refused because another record has their unique value, by batch key.
	// Later writes to the same key follow them and have not been sent.
	held      map[[16]byte][]row
	heldBytes *int // shared by all bindings
	releasing bool // hold no more rows
	unchecked bool
	stored    int64
	skipped   int
	reasons   []rejection
}

func (s *bindingStore) miss() {
	s.unchecked = true
	s.missed++
}

// Salesforce trims Text keys with Java's Character.isWhitespace before storage.
func salesforceSpace(r rune) bool {
	switch r {
	case '\u0085', '\u00a0', '\u2007', '\u202f':
		return false
	}
	return r >= '\u001c' && r <= '\u001f' || unicode.IsSpace(r)
}

func normalizeKey(key string) string {
	return strings.ReplaceAll(strings.TrimFunc(key, salesforceSpace), "\n", " ")
}

func (b *binding) matchKey(key string) string {
	if b.key.Name == "Id" {
		return idKey(key)
	}
	normalized := normalizeKey(key)
	if b.key.Type == "email" {
		// Salesforce stores ASCII addresses in lowercase. SOQL compares them exactly.
		if strings.TrimSpace(key) != key || strings.ContainsFunc(key, func(r rune) bool { return r > unicode.MaxASCII }) {
			return ""
		}
		return strings.ToLower(normalized)
	}
	if b.key.CaseSensitive {
		return normalized
	}
	return cases.Fold().String(normalized)
}

type rejection struct {
	skippable bool
	duplicate bool // another record has the value
	fields    string
	warning   string
	err       error
}

func (s *bindingStore) reject(reasons ...rejection) error {
	if s.resource.RejectedRecords != "skip" {
		var err error
		for _, r := range reasons {
			err = errors.Join(err, r.err)
		}
		return err
	}
	s.skipped++
	for _, r := range reasons {
		if len(s.reasons) == 5 {
			break
		}
		if !slices.ContainsFunc(s.reasons, func(prev rejection) bool {
			return prev.fields == r.fields && prev.warning == r.warning
		}) {
			s.reasons = append(s.reasons, r)
		}
	}
	return nil
}

type row struct {
	key      string
	hash     [16]byte // hash of the batch key
	document int
	merged   bool
	deleted  bool // values only check the Deleted Field
	values   record
	encoded  json.RawMessage
}

func (r row) position() string {
	if r.merged {
		return fmt.Sprintf("key hash %x", r.hash[:6])
	}
	return fmt.Sprintf("document %d", r.document)
}

func (s *bindingStore) readRow(it *m.StoreIterator, maxBatchBytes int) (*row, error) {
	doc, err := decodeDocument(it.RawJSON)
	if err != nil {
		return nil, fmt.Errorf("%s at document %d: %w", s.resource.Object, it.Total, err)
	}
	// A deletion uses only the match key. On writes, an unsafe parent key
	// must stop the transaction before any skippable row error.
	op, _ := lookup(doc, "/_meta/op")
	deleting := op == "d"
	if deleting && s.resource.DeleteMode == "ignore" {
		s.unchecked = true
		return nil, nil
	}
	if !deleting {
		if err := s.checkParentKeys(doc); err != nil {
			return nil, fmt.Errorf("%w at document %d", err, it.Total)
		}
	}
	value, _ := lookup(doc, s.keyPtr)
	key, isString := value.(string)
	r := &row{key: key, document: it.Total, deleted: deleting}
	switch {
	case s.key.Type == "double":
		n, err := numberKey(value)
		if err != nil {
			return nil, fmt.Errorf("%s.%s %w at document %d", s.resource.Object, s.key.Name, err, it.Total)
		}
		if len(it.Key) != 1 || (it.Key[0] != n && it.Key[0] != float64(n)) {
			return nil, fmt.Errorf("%s.%s requires one integer key matching the value in document %d", s.resource.Object, s.key.Name, it.Total)
		}
		value = n
		r.key = strconv.FormatInt(n, 10)
	case !isString || len(it.Key) != 1 || it.Key[0] != key:
		return nil, fmt.Errorf("%s.%s requires one nonempty string key matching the value in document %d", s.resource.Object, s.key.Name, it.Total)
	case strings.TrimSpace(key) == "" || strings.TrimFunc(key, salesforceSpace) == "":
		reason := fmt.Sprintf("%s.%s requires one nonempty string key", s.resource.Object, s.key.Name)
		return nil, s.reject(rejection{err: fmt.Errorf("%s at document %d", reason, it.Total), warning: reason})
	case s.key.Name == "Id":
		if !validRecordID(key) {
			return nil, s.reject(s.rejection(rowError{Code: "MALFORMED_ID", Fields: []string{"Id"}}, *r, ""))
		}
		// Use the same batch index for both forms, but send the supplied Id.
		r.key = s.matchKey(key)
	}
	match := r.key
	if s.key.Type == "string" || s.key.Type == "email" {
		if match = s.matchKey(key); match == "" {
			return nil, s.reject(s.rejection(rowError{Code: "INVALID_EMAIL_ADDRESS", Fields: []string{s.key.Name}}, *r, ""))
		}
		if s.key.Type == "email" {
			r.key = match
		}
	}
	r.hash = keyHash(r.key)
	// Flow sorts by the packed key. Two forms of one key would arrive out of order, so
	// an older change could overwrite a newer one.
	matched, packed := keyHash(match), keyHash(string(it.PackedKey))
	id, form := seenKey(matched[:12]), seenForm(packed[:4])
	if prev, ok := s.seen[id]; ok && prev != form {
		return nil, s.mixedKeys(it.Total)
	}
	s.seen[id] = form

	if deleting {
		r.values = s.newRecord(value)
		r.values[s.resource.DeletedField] = true
	} else if r.values, err = s.convert(value, doc); err != nil {
		return nil, s.reject(rejection{err: fmt.Errorf("%w at document %d", err, it.Total), warning: err.Error()})
	}
	r.encoded, err = json.Marshal(r.values)
	if err != nil {
		return nil, fmt.Errorf("cannot encode %s at document %d", s.resource.Object, r.document)
	}
	if size := r.batchBytes(); size > maxBatchBytes {
		err := fmt.Errorf("%s at document %d needs %d bytes. Increase advanced.max_batch_bytes or reduce the record size", s.resource.Object, r.document, size)
		return nil, s.reject(rejection{err: err, warning: "RECORD_TOO_LARGE. Reduce the record size or increase Maximum Batch Bytes"})
	}
	return r, nil
}

func (b *binding) mixedKeys(document int) error {
	name := b.resource.Object + "." + b.key.Name
	switch {
	case b.key.Type == "double":
		return fmt.Errorf("%s gets the same number in two forms, such as 1 and 1.0, at document %d. Flow sorts them apart, so changes could apply in the wrong order. Use one form in your collection key", name, document)
	case b.key.Name == "Id":
		return fmt.Errorf("%s gets the same Id with 15 and 18 characters at document %d. Flow sorts them apart, so changes could apply in the wrong order. Use one form in your collection key", name, document)
	}
	return fmt.Errorf("%s would merge distinct keys at document %d. Check whitespace and the External ID's case sensitivity", name, document)
}

type batch struct {
	rows  []row
	index map[string]int
	size  int
}

const (
	// Each waiting upsert also retains its decoded values.
	maxPendingBytes = 16 << 20
	upsertPrefix    = `{"allOrNone":false,"records":[`
	upsertSuffix    = `]}`
)

func (r row) batchBytes() int {
	return len(upsertPrefix) + len(r.encoded) + len(upsertSuffix)
}

func (s *bindingStore) enqueue(ctx context.Context, c *client, r row) error {
	// This write clears the Deleted Field anyway.
	if !r.deleted && s.flags.drop(r.key) {
		s.unchecked = true
	}
	// A flush can refuse and hold an earlier write to the same key, so check again
	// after each one.
	for {
		if held, err := s.holdLater(ctx, c, r); err != nil || held {
			return err
		}
		added, err := s.add(r, c.cfg.Advanced)
		if err != nil {
			return err
		}
		if added && s.upserts.size <= maxPendingBytes && s.flags.size <= maxPendingBytes {
			return nil
		}
		if r.deleted {
			err = s.flush(ctx, c)
		} else {
			err = s.flushUpserts(ctx, c)
		}
		if err != nil || added {
			return err
		}
	}
}

// Leave the batch intact on overflow so the caller can write it and
// retry the original patch, even if merging the two made it too large.
// An empty batch takes a row of any size.
func (s *bindingStore) add(r row, cfg advancedConfig) (bool, error) {
	b := &s.upserts
	if r.deleted {
		b = &s.flags
	}
	if len(b.rows) == 0 {
		b.index = make(map[string]int)
		b.size = len(upsertPrefix) + len(upsertSuffix)
	}
	idx, repeat := b.index[r.key]
	size := b.size
	if repeat {
		merged := maps.Clone(b.rows[idx].values)
		// Clearing a relationship writes the raw reference field instead.
		for _, f := range s.parents {
			if _, set := r.values[f.RelationshipName]; set {
				delete(merged, f.Name)
			} else if _, clear := r.values[f.Name]; clear {
				delete(merged, f.RelationshipName)
			}
		}
		maps.Copy(merged, r.values)
		data, err := json.Marshal(merged)
		if err != nil {
			return false, fmt.Errorf("cannot encode merged %s record", s.resource.Object)
		}
		r.values, r.encoded, r.merged = merged, data, true
		size -= len(b.rows[idx].encoded)
	} else if len(b.rows) == cfg.BatchSize {
		return false, nil
	} else if len(b.rows) > 0 {
		size++ // comma between records
	}
	size += len(r.encoded)
	if len(b.rows) > 0 && size > min(cfg.MaxBatchBytes, maxPendingBytes) {
		return false, nil
	}
	if repeat {
		s.unchecked = true
		b.rows[idx] = r
	} else {
		b.index[r.key] = len(b.rows)
		b.rows = append(b.rows, r)
	}
	b.size = size
	return true, nil
}

// drop moves the last row into the gap so that it never shifts the batch.
func (b *batch) drop(key string) bool {
	idx, ok := b.index[key]
	if !ok {
		return false
	}
	last := len(b.rows) - 1
	b.size -= len(b.rows[idx].encoded)
	if last > 0 {
		b.size-- // comma between records
	}
	b.rows[idx] = b.rows[last]
	b.index[b.rows[idx].key] = idx
	b.rows = b.rows[:last]
	delete(b.index, key)
	return true
}

func (s *bindingStore) flushUpserts(ctx context.Context, c *client) error {
	if len(s.upserts.rows) == 0 {
		return nil
	}
	rows := s.upserts.rows
	s.upserts = batch{}
	return s.write(ctx, c, rows)
}

// flush sends deletes after the writes that came before them.
func (s *bindingStore) flush(ctx context.Context, c *client) error {
	if err := s.flushUpserts(ctx, c); err != nil {
		return err
	}
	var rows []row
	for _, r := range s.flags.rows {
		if s.held[r.hash] == nil || !s.hold(r) {
			rows = append(rows, r)
		}
	}
	s.flags = batch{}
	if len(rows) == 0 {
		return nil
	}
	return s.write(ctx, c, rows)
}

func (t *transactor) storeRows(it *m.StoreIterator, stores []bindingStore) error {
	ctx := it.Context()
	var s *bindingStore
	// Exists is always false because delta updates never load records.
	for it.Next(false) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if it.Binding >= len(stores) {
			return fmt.Errorf("unknown binding at document %d", it.Total)
		}
		// Flow groups documents by binding. Children may need the last parent batch.
		if next := &stores[it.Binding]; s != next {
			if s != nil {
				if err := s.finish(ctx, t.client); err != nil {
					return err
				}
			}
			s = next
			s.seen = make(map[seenKey]seenForm)
		}
		r, err := s.readRow(it, t.client.cfg.Advanced.MaxBatchBytes)
		if err != nil {
			return err
		} else if r == nil {
			continue
		}
		if err := s.enqueue(ctx, t.client, *r); err != nil {
			return err
		}
	}
	if err := it.Err(); err != nil {
		return err
	}
	if s != nil {
		if err := s.finish(ctx, t.client); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// Salesforce writes precede the Flow commit, so a restart can replay them.
func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	stores := make([]bindingStore, len(t.bindings))
	var heldBytes int
	for i, b := range t.bindings {
		stores[i] = bindingStore{
			binding: b, held: make(map[[16]byte][]row), heldBytes: &heldBytes,
		}
	}
	err := t.storeRows(it, stores)
	if err == nil {
		t.report(it.Round, stores)
		err = it.Context().Err()
	}
	if err != nil {
		var saved int64
		for i := range stores {
			saved += stores[i].stored
		}
		if saved > 0 {
			noun := "changes"
			if saved == 1 {
				noun = "change"
			}
			err = fmt.Errorf("%w. Salesforce already applied %d %s in this transaction. Each restart sends the whole transaction again", err, saved, noun)
			// On exit, only the message of the outermost UserError is shown.
			if _, ok := errors.AsType[*cerrors.UserError](err); ok {
				err = cerrors.NewUserError(err, err.Error())
			}
		}
	}
	return nil, err
}

func (t *transactor) report(round int, stores []bindingStore) {
	var warnings []string
	for i := range stores {
		s := &stores[i]
		object := s.resource.Object
		if s.missed > 0 {
			log.WithFields(log.Fields{"object": object, "unmatched": s.missed}).Info("Skipped updates or deletes with no matching Salesforce record visible to the integration user in this transaction")
		}
		if s.skipped > 0 {
			t.be.Warn(object, "Some records for "+object+" were skipped. "+s.reasons[0].warning)
			var examples []string
			for _, r := range s.reasons {
				examples = append(examples, r.err.Error())
			}
			warnings = append(warnings, fmt.Sprintf("Skipped rejected records for %s (%d in this transaction). %s", object, s.skipped, strings.Join(examples, ". ")))
		}
		// Flow counts every input document, including merged and omitted rows.
		if s.unchecked || s.skipped > 0 {
			t.be.ReportRowStats(round, []string{object}, m.RowStats{})
		} else if s.stored > 0 {
			t.be.ReportRowStats(round, []string{object}, m.TotalRowStats(s.stored))
		}
	}
	if len(warnings) > 0 {
		log.Warn(strings.Join(warnings, " "))
	}
}

func (t *transactor) Acknowledge(context.Context, []json.RawMessage, []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Destroy() { t.client.http.CloseIdleConnections() }
