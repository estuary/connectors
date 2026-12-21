package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/gazette/message"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	idField    = "_id"
	idFieldAlt = "_flow" + idField

	// publishedAtField holds a stored document's publication time as a BSON
	// date, so that the documents published before a boundary can be
	// selected by a query.
	publishedAtField = "_flow_published_at"

	batchByteLimit = 5 * 1024 * 1024

	// MongoDB docs recommend limiting this to "10's" of values, see
	// https://www.mongodb.com/docs/manual/reference/operator/query/in/#-in
	loadBatchSize = 100

	concurrentLoadWorkers = 5

	// The default batchWriteLimit is 100,000 documents. Practically speaking we will be limited to
	// less than that to keep connector memory usage reasonable.
	storeBatchSize = 10_000
)

type transactor struct {
	cfg      *config
	client   *mongo.Client
	bindings []*binding
	be       *m.BindingEvents

	// inferredDeletesEnabled permits deleting the documents published before
	// a completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for deletion after this transaction's stores.
	inferredDeletes map[int]time.Time
}

type binding struct {
	collection   *mongo.Collection
	path         []string
	deltaUpdates bool
	// keyRestorations holds, for each of the binding's key fields declared as
	// JSON-schema integer (the only type whose stored precision needs
	// restoring — see storeDocument), its index into a store's key tuple and
	// parsed RFC6901 JSON pointer tokens. Key fields of other declared types
	// are omitted so the per-document restore loop never re-derives their
	// (never-integer) type.
	keyRestorations []keyRestoration
}

// keyRestoration is a single entry of binding.keyRestorations. tupleIndex
// indexes into a store's key tuple; tokens is the pre-parsed JSON pointer to
// that key field's location in the stored document.
type keyRestoration struct {
	tupleIndex int
	tokens     []string
}

func (t *transactor) RecoverCheckpoint(ctx context.Context, spec pf.MaterializationSpec, rangeSpec pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}

func (t *transactor) UnmarshalState(state json.RawMessage) error { return nil }

func (t *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	t.inferredDeletes = make(map[int]time.Time, len(completes))
	for binding, boundary := range completes {
		var b = t.bindings[binding]
		if b.deltaUpdates {
			continue
		} else if !t.inferredDeletesEnabled {
			logrus.WithFields(logrus.Fields{
				"collection": b.path,
				"boundary":   boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		}
		t.inferredDeletes[binding] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	ctx := it.Context()
	it.WaitForAcknowledged()

	var mu sync.Mutex
	lockedAndLoaded := func(binding int, doc json.RawMessage) error {
		// Prevent concurrent load workers from interleaving |loaded| responses.
		mu.Lock()
		defer mu.Unlock()
		return loaded(binding, doc)
	}

	sendBatches := make(chan loadBatch)

	group, groupCtx := errgroup.WithContext(ctx)
	for idx := 0; idx < concurrentLoadWorkers; idx++ {
		group.Go(func() error {
			return t.loadWorker(groupCtx, lockedAndLoaded, sendBatches)
		})
	}

	sendBatch := func(binding int, batch []string) error {
		select {
		case <-groupCtx.Done():
			return group.Wait()
		case sendBatches <- loadBatch{binding: binding, keys: batch}:
			return nil
		}
	}

	batches := make([][]string, len(t.bindings))
	// Approximate the size of the batch in memory based on the length of the packed key as a
	// protection against huge document keys running the connector out of memory.
	batchSizes := make([]int, len(t.bindings))

	for it.Next() {
		key := fmt.Sprintf("%x", it.PackedKey) // Hex-encode

		batches[it.Binding] = append(batches[it.Binding], key)
		batchSizes[it.Binding] += len(it.PackedKey)

		if len(batches[it.Binding]) == loadBatchSize || batchSizes[it.Binding] >= batchByteLimit {
			if err := sendBatch(it.Binding, batches[it.Binding]); err != nil {
				return err
			}
			batches[it.Binding] = nil
			batchSizes[it.Binding] = 0
		}
	}

	// Drain residual batch items.
	for bindingIdx, batch := range batches {
		if len(batch) > 0 {
			if err := sendBatch(bindingIdx, batch); err != nil {
				return err
			}
		}
	}

	close(sendBatches)
	return group.Wait()
}

func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	var ctx = it.Context()

	sendBatches := make(chan storeBatch)

	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return t.storeWorker(groupCtx, sendBatches)
	})

	var batch []mongo.WriteModel
	// Approximate the size of the batch in memory based on the length of the document JSON as a
	// protection against huge documents running the connector out of memory.
	batchSize := 0
	lastBinding := -1

	sendBatch := func() error {
		select {
		case <-groupCtx.Done():
			return group.Wait()
		case sendBatches <- storeBatch{binding: lastBinding, round: it.Round, models: batch}:
			batch = nil
			batchSize = 0
			return nil
		}
	}

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(t.cfg.HardDelete) {
		if lastBinding != -1 && (lastBinding != it.Binding || len(batch) == storeBatchSize || batchSize >= batchByteLimit) {
			if err := sendBatch(); err != nil {
				return nil, err
			}
		}

		key := fmt.Sprintf("%x", it.PackedKey) // Hex-encode

		if it.Delete && t.cfg.HardDelete {
			del := &mongo.DeleteOneModel{Filter: map[string]string{idField: key}}
			batch = append(batch, del)
			batchSize += len(key)
		} else {
			b := t.bindings[it.Binding]
			doc, err := storeDocument(it.RawJSON, key, b.deltaUpdates, it.Key, b.keyRestorations)
			if err != nil {
				return nil, err
			}

			var m mongo.WriteModel
			if it.Exists {
				m = &mongo.ReplaceOneModel{
					Filter:      bson.D{{Key: idField, Value: bson.D{{Key: "$eq", Value: key}}}},
					Replacement: doc,
				}
			} else {
				m = &mongo.InsertOneModel{Document: doc}
			}

			batch = append(batch, m)
			batchSize += len(it.RawJSON)
		}

		lastBinding = it.Binding
	}

	// Drain the last batch.
	if len(batch) > 0 {
		if err := sendBatch(); err != nil {
			return nil, err
		}
	}

	close(sendBatches)
	if err := group.Wait(); err != nil {
		return nil, err
	}

	// Inferred deletes run after the stores, because a store of an existing
	// document replaces it in place and would match nothing once deleted.
	var inferredDeletes = t.inferredDeletes
	t.inferredDeletes = nil
	for binding, boundary := range inferredDeletes {
		var b = t.bindings[binding]
		applied, err := applyInferredDeletes(ctx, b, boundary, t.cfg.HardDelete)
		if err != nil {
			return nil, fmt.Errorf("applying inferred deletes to %s: %w", b.path, err)
		}
		boilerplate.LogInferredDeletes(map[string]any{
			"collection": b.path,
			"boundary":   boundary,
		}, applied, t.cfg.HardDelete)
		t.be.ReportRowStats(it.Round, b.path, m.ExactRowStats(0, 0, 0).WithTruncated(applied))
	}

	return nil, nil
}

// applyInferredDeletes applies inferred deletes to the documents of b's
// collection published before boundary, or stored without a publication time,
// returning how many documents it applied them to. With hard deletes it
// deletes those documents, and with soft deletes it sets their /_meta/op to
// 'd'. A document already marked 'd' is left alone, so later backfills don't
// rewrite or count it again. A document whose _meta is present but not an
// object can't hold /_meta/op, so soft deletes skip it rather than fail the
// whole update.
func applyInferredDeletes(ctx context.Context, b *binding, boundary time.Time, hardDelete bool) (int64, error) {
	// A BSON date holds milliseconds, so the boundary is floored to match the
	// stored precision.
	before := primitive.NewDateTimeFromTime(boundary)
	match := bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: publishedAtField, Value: bson.D{{Key: "$lt", Value: before}}}},
		bson.D{{Key: publishedAtField, Value: bson.D{{Key: "$exists", Value: false}}}},
	}}}

	if hardDelete {
		res, err := b.collection.DeleteMany(ctx, match)
		if err != nil {
			return 0, err
		}
		return res.DeletedCount, nil
	}

	res, err := b.collection.UpdateMany(ctx,
		bson.D{{Key: "$and", Value: bson.A{
			match,
			bson.D{{Key: "$or", Value: bson.A{
				bson.D{{Key: "_meta", Value: bson.D{{Key: "$type", Value: "object"}}}},
				bson.D{{Key: "_meta", Value: bson.D{{Key: "$exists", Value: false}}}},
			}}},
			bson.D{{Key: "_meta.op", Value: bson.D{{Key: "$ne", Value: "d"}}}},
		}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "_meta.op", Value: "d"}}}},
	)
	if err != nil {
		return 0, err
	}
	return res.ModifiedCount, nil
}

func (t *transactor) Destroy() {}

type loadBatch struct {
	binding int
	keys    []string
}

func (t *transactor) loadWorker(
	ctx context.Context,
	loaded func(i int, doc json.RawMessage) error,
	batches <-chan loadBatch,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return nil
			}

			if err := func() error { // Closure for the deferred cur.Close()
				b := t.bindings[batch.binding]
				collection := b.collection
				cur, err := collection.Find(ctx, bson.D{{
					Key:   idField,
					Value: bson.D{{Key: "$in", Value: batch.keys}},
				}})
				if err != nil {
					return fmt.Errorf("finding document in collection: %w", err)
				}
				defer cur.Close(ctx)

				for cur.Next(ctx) {
					var doc bson.M
					if err = cur.Decode(&doc); err != nil {
						return fmt.Errorf("decoding document in collection %s: %w", collection.Name(), err)
					}

					js, err := json.Marshal(sanitizedLoadedDocument(doc))
					if err != nil {
						return fmt.Errorf("encoding document in collection %s as json: %w", collection.Name(), err)
					} else if err := loaded(batch.binding, js); err != nil {
						return fmt.Errorf("sending loaded: %w", err)
					}
				}

				return nil
			}(); err != nil {
				return err
			}
		}
	}
}

type storeBatch struct {
	binding int
	round   int
	models  []mongo.WriteModel
}

func (t *transactor) storeWorker(
	ctx context.Context,
	batches <-chan storeBatch,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-batches:
			if !ok {
				return nil
			}

			var expectModified, expectInserted, expectDeleted int64
			for _, m := range batch.models {
				switch m.(type) {
				case *mongo.ReplaceOneModel:
					expectModified++
				case *mongo.InsertOneModel:
					expectInserted++
				case *mongo.DeleteOneModel:
					expectDeleted++
				default:
					return fmt.Errorf("invalid model type: %T", m)
				}
			}

			b := t.bindings[batch.binding]
			collection := b.collection

			// Ordered operations are not needed since each key can only be seen a single time in a
			// Flow transaction. Turning this off supposedly allows for optimizations by the server.
			res, err := storeBulk(ctx, batch.models,
				func(ctx context.Context, models []mongo.WriteModel) (*mongo.BulkWriteResult, error) {
					return collection.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
				},
			)
			if err != nil {
				return fmt.Errorf("bulk write for collection %s: %w", collection.Name(), err)
			}

			// Updates are reported as matched rather than modified for the same
			// reason the sanity check below uses MatchedCount.
			t.be.ReportRowStats(batch.round, b.path, m.ExactRowStats(
				res.InsertedCount+res.UpsertedCount, res.MatchedCount, res.DeletedCount))

			// Sanity check the result of the bulk write operation. For updated documents, we check
			// MatchedCount instead of ModifiedCount since certain Flow reduction strategies can
			// result in identical documents being stored, and MongoDB does not report an attempted
			// "replace" with an identical document as an update when it's part of a bulk write
			// operation.
			if res.MatchedCount != expectModified || res.InsertedCount != expectInserted || res.DeletedCount != expectDeleted {
				logrus.WithFields(logrus.Fields{
					"deleted":        res.DeletedCount,
					"inserted":       res.InsertedCount,
					"matched":        res.MatchedCount,
					"modified":       res.ModifiedCount,
					"upserted":       res.UpsertedCount,
					"expectModified": expectModified,
					"expectInserted": expectInserted,
					"expectDeleted":  expectDeleted,
				}).Warn("bulk write counts")

				return fmt.Errorf(
					"unexpected bulkWrite counts for MongoDB collection %s.%s: got %d matched vs %d expected, %d inserted vs %d expected, %d deleted vs %d expected",
					collection.Database().Name(),
					collection.Name(),
					res.MatchedCount,
					expectModified,
					res.InsertedCount,
					expectInserted,
					res.DeletedCount,
					expectDeleted,
				)
			}
		}
	}
}

// storeBulk writes models with send, re-sending only the models that failed
// with transient write errors, which did not land. Result counts are summed
// across attempts.
func storeBulk(
	ctx context.Context,
	models []mongo.WriteModel,
	send func(ctx context.Context, models []mongo.WriteModel) (*mongo.BulkWriteResult, error),
) (*mongo.BulkWriteResult, error) {
	var pending = models
	var total = &mongo.BulkWriteResult{}

	var err = storeRetry.Do(ctx, "bulk write", func(ctx context.Context) error {
		res, err := send(ctx, pending)
		if res != nil {
			total.InsertedCount += res.InsertedCount
			total.MatchedCount += res.MatchedCount
			total.ModifiedCount += res.ModifiedCount
			total.DeletedCount += res.DeletedCount
			total.UpsertedCount += res.UpsertedCount
		}
		if err == nil {
			return nil
		}

		failed, ok := transientFailures(err)
		if !ok {
			return err
		}
		var next = make([]mongo.WriteModel, len(failed))
		for i, idx := range failed {
			next[i] = pending[idx]
		}
		pending = next
		return &unwrittenModelsError{count: len(pending), err: err}
	})
	return total, err
}

// storeDocument builds the MongoDB document for a store from the raw Flow
// document JSON. It renames any field colliding with MongoDB's reserved _id
// field and, for standard updates, sets _id to the packed key.
//
// Integer key fields are restored to their exact values from the store's key
// tuple: json.Unmarshal decodes JSON numbers as float64, which rounds integers
// beyond 2^53, and because the runtime re-derives a store's key from the loaded
// document body a rounded key field would no longer match — provoking a
// duplicate-key crash loop. Non-key numbers are intentionally left as float64 so
// a field's BSON type stays stable regardless of its value.
func storeDocument(rawJSON json.RawMessage, idValue string, deltaUpdates bool, key tuple.Tuple, keyRestorations []keyRestoration) (bson.M, error) {
	var doc bson.M
	if err := json.Unmarshal(rawJSON, &doc); err != nil {
		return nil, fmt.Errorf("unmarshalling json doc: %w", err)
	}

	// Renaming runs before key restoration below so a key pointer can be
	// redirected to wherever its value actually ends up living.
	_, hadIDCollision := doc[idField]
	if hadIDCollision {
		// Preserve the original value of a collection field with a name
		// that collides with the MongoDB _id field by materializing it
		// with an alternate name.
		doc[idFieldAlt] = doc[idField]
		delete(doc, idField)
	}

	// Restoring exact integer keys only matters for standard updates, where the
	// runtime re-derives a store's key from the loaded document body. Delta
	// updates never load documents and let MongoDB mint a fresh _id, so it is
	// skipped there to avoid needlessly flipping a key field's BSON type from
	// double to long. Only int64 values are restored; strings and booleans
	// already decode exactly. keyRestorations is pre-filtered (see driver.go)
	// to only the key fields declared as JSON-schema integer, so non-integer
	// key fields never enter this loop.
	if !deltaUpdates {
		for _, kr := range keyRestorations {
			if kr.tupleIndex >= len(key) {
				return nil, fmt.Errorf("store key tuple has %d elements but binding declares a key field at index %d", len(key), kr.tupleIndex)
			}
			v, ok := key[kr.tupleIndex].(int64)
			if !ok {
				continue
			}

			// A key pointer of exactly /_id addresses the field the rename above
			// just relocated to _flow_id; redirect there so the value lands where
			// it now actually lives. A key pointer of exactly /_flow_id colliding
			// with a renamed _id is irreconcilable: the document has both a
			// literal _flow_id (the key) and a literal _id (an unrelated value
			// the rename just pushed onto _flow_id), so there's no single
			// location left to hold both — fail rather than let the rename
			// silently clobber the key.
			target := kr.tokens
			if hadIDCollision && len(target) == 1 {
				switch target[0] {
				case idField:
					target = []string{idFieldAlt}
				case idFieldAlt:
					return nil, fmt.Errorf("document has a field named %q which collides with the reserved name used to materialize its key %q", idField, idFieldAlt)
				}
			}

			// Fast path for the overwhelmingly common case: a key at the
			// document's root (a single pointer segment). This skips
			// setAtPointer's generic tree walk, which is only needed when a
			// key is nested under an object or array.
			if len(target) == 1 {
				doc[target[0]] = v
				continue
			}

			if !setAtPointer(doc, target, v) {
				return nil, fmt.Errorf("key field at pointer %v could not be located in the document body", target)
			}
		}
	}

	// In case of delta updates, we don't want to set the _id. We want MongoDB to generate a new
	// _id for each record we insert
	if !deltaUpdates {
		doc[idField] = idValue
		if err := setPublishedAt(doc); err != nil {
			return nil, err
		}
	}

	return doc, nil
}

// setPublishedAt stores the publication time carried by the document's
// /_meta/uuid under publishedAtField. A document without a UUID is stored
// without the field.
func setPublishedAt(doc bson.M) error {
	if _, ok := doc[publishedAtField]; ok {
		return fmt.Errorf("document has a field named %q which collides with the reserved name used to materialize its publication time", publishedAtField)
	}
	if meta, ok := doc["_meta"].(map[string]any); !ok {
		return nil
	} else if raw, ok := meta["uuid"].(string); !ok {
		return nil
	} else if id, err := uuid.Parse(raw); err != nil {
		return fmt.Errorf("parsing /_meta/uuid %q: %w", raw, err)
	} else {
		doc[publishedAtField] = primitive.NewDateTimeFromTime(message.GetClock(id).AsTime())
		return nil
	}
}

// parsePointerTokens splits an RFC6901 JSON pointer into its decoded reference
// tokens. It is computed once per binding (see binding.keyRestorations) so
// that setAtPointer need not re-parse the pointer on every stored document.
func parsePointerTokens(ptr string) []string {
	if ptr == "" {
		return nil
	}

	tokens := strings.Split(strings.TrimPrefix(ptr, "/"), "/")
	for i, token := range tokens {
		token = strings.ReplaceAll(token, "~1", "/")
		tokens[i] = strings.ReplaceAll(token, "~0", "~")
	}
	return tokens
}

// setAtPointer writes val at the location addressed by the parsed JSON pointer
// tokens within doc, traversing both JSON objects and arrays. It reports
// whether the write succeeded; it fails (returns false) without altering doc
// when the location is absent or a token does not address its parent's type,
// rather than guessing and altering the document's shape.
func setAtPointer(doc bson.M, tokens []string, val any) bool {
	if len(tokens) == 0 {
		return false
	}

	// Walk to the parent of the leaf. Objects decoded by json.Unmarshal are
	// map[string]interface{} (the root is the equivalent bson.M) and arrays are
	// []interface{}; slices are reference types, so writing back through the
	// parent below is visible in doc.
	var current any = map[string]interface{}(doc)
	for _, token := range tokens[:len(tokens)-1] {
		current = childAtToken(current, token)
		if current == nil {
			return false
		}
	}

	leaf := tokens[len(tokens)-1]
	switch parent := current.(type) {
	case map[string]interface{}:
		parent[leaf] = val
		return true
	case []interface{}:
		if idx, ok := arrayIndex(leaf, len(parent)); ok {
			parent[idx] = val
			return true
		}
	}
	return false
}

// childAtToken returns the child of node addressed by a single JSON pointer
// token, or nil when node is neither an object nor an array or the token does
// not address an existing element.
func childAtToken(node any, token string) any {
	switch n := node.(type) {
	case map[string]interface{}:
		return n[token]
	case []interface{}:
		if idx, ok := arrayIndex(token, len(n)); ok {
			return n[idx]
		}
	}
	return nil
}

// arrayIndex parses an RFC6901 array-index token and reports whether it is a
// valid in-bounds index into a slice of the given length.
func arrayIndex(token string, length int) (int, bool) {
	idx, err := strconv.Atoi(token)
	if err != nil || idx < 0 || idx >= length {
		return 0, false
	}
	return idx, true
}

func sanitizedLoadedDocument(doc map[string]interface{}) map[string]interface{} {
	// The publication time is the connector's own field, which the
	// collection's schema may forbid.
	delete(doc, publishedAtField)
	if idValAlt, ok := doc[idFieldAlt]; ok {
		// Reverse the renaming of a collection's _id field to _flow_id by
		// putting the original value back as _id and removing the alternate
		// field.
		doc[idField] = idValAlt
		delete(doc, idFieldAlt)
	} else {
		// Otherwise we need to remove the _id property from loaded documents
		// because the Flow collection schemas may forbid that property. If we
		// left it in, it could cause validation errors on loaded documents.
		delete(doc, idField)
	}

	return sanitizeDocumentInner(doc)
}

// sanitizeDocumentInner recurses through a loaded document's values, converting
// any BSON double NaN to the string "NaN" (json.Marshal rejects NaN outright).
// The mongo-driver decodes nested BSON sub-documents and arrays into the named
// types primitive.M and primitive.A respectively, never plain
// map[string]interface{} or []interface{}, so both the named and plain forms
// are matched here: a type switch only matches the exact dynamic type, and
// named/unnamed forms of the same underlying type are distinct for that
// purpose. The plain forms are kept so this is also callable with
// hand-constructed maps/slices, e.g. from tests.
func sanitizeDocumentInner(doc map[string]interface{}) map[string]interface{} {
	for key, value := range doc {
		switch v := value.(type) {
		case float64:
			if math.IsNaN(v) {
				doc[key] = "NaN"
			}
		case map[string]interface{}:
			doc[key] = sanitizeDocumentInner(v)
		case primitive.M:
			doc[key] = sanitizeDocumentInner(v)
		case primitive.A:
			doc[key] = sanitizeArrayInner(v)
		case []interface{}:
			doc[key] = sanitizeArrayInner(v)
		}
	}

	return doc
}

// sanitizeArrayInner is sanitizeDocumentInner's counterpart for array elements.
func sanitizeArrayInner(arr []interface{}) []interface{} {
	for i, value := range arr {
		switch v := value.(type) {
		case float64:
			if math.IsNaN(v) {
				arr[i] = "NaN"
			}
		case map[string]interface{}:
			arr[i] = sanitizeDocumentInner(v)
		case primitive.M:
			arr[i] = sanitizeDocumentInner(v)
		case primitive.A:
			arr[i] = sanitizeArrayInner(v)
		case []interface{}:
			arr[i] = sanitizeArrayInner(v)
		}
	}
	return arr
}
