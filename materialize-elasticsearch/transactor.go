package connector

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/elastic/go-elasticsearch/v8/esutil"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/connectors/go/retry"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

const (
	// Elasticsearch does not allow keys longer than 512 bytes, so a 1MB batch will allow for at least
	// ~2,000 keys.
	loadBatchSize = 1 * 1024 * 1024 // Bytes
	loadWorkers   = 5

	storeBatchSize = 5 * 1024 * 1024 // Bytes
	storeWorkers   = 5
)

type binding struct {
	index        string
	path         []string
	deltaUpdates bool

	// Ordered list of field names included in the field selection for the binding, which are used
	// to build the JSON document to be stored Elasticsearch.
	fields []string

	// Index of fields that are Float values, materialized as ElasticSearch "double" mappings, that
	// must be checked for special +/-Infinity & NaN string values, as ElasticSearch does not handle
	// these and we'll replace them with NULL.
	floatFields []bool

	// Index of fields that are date-time values where trailing lowercase 'z' must be normalized
	// to uppercase 'Z' for Elasticsearch compatibility.
	dateTimeFields []bool

	// Index of fields that are some type that cannot be materialized natively, and must be wrapped
	// in a synthetic object and materialized into a flattened mapping.
	wrapFields []bool

	// Present if the binding includes the root document, empty if not. This is usually the default
	// "flow_document" but may have an alternate user-defined projection name.
	docField string

	// Index within the collection key to use for the routing parameter. nil if no routing field
	// is configured.
	routingField *int

	// publishedAtField is the translated field name of the selected
	// projection of /_meta/uuid as a date-time, used to find documents
	// published before a completed backfill. It's empty for delta-updates
	// bindings.
	publishedAtField string
	// metaOpField is the translated field name of the selected projection of
	// /_meta/op as a string, which soft inferred deletes set to 'd'. It's
	// empty with hard deletes.
	metaOpField string
	// inferredDeletesErr explains why a standard binding can't apply inferred
	// deletes, when a field they need is empty.
	inferredDeletesErr error
}

type transactor struct {
	cfg                 config
	client              *client
	materializationName string
	bindings            []binding
	isServerless        bool
	be                  *m.BindingEvents

	// Used to correlate the binding number for loaded documents from Elasticsearch.
	indexToBinding map[string]int

	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for inferred deletes after this transaction's stores.
	inferredDeletes map[int]time.Time
}

func (t *transactor) RecoverCheckpoint(ctx context.Context, spec pf.MaterializationSpec, range_ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}
func (t *transactor) UnmarshalState(state json.RawMessage) error { return nil }

func (t *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	t.inferredDeletes = make(map[int]time.Time, len(completes))
	for idx, boundary := range completes {
		b := t.bindings[idx]
		if b.deltaUpdates {
			continue
		} else if !t.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"index":    b.index,
				"boundary": boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		} else if b.inferredDeletesErr != nil {
			t.be.Warn(b.index, fmt.Sprintf("Inferred deletes were not applied to index %q because %s.", b.index, b.inferredDeletesErr))
			continue
		}
		t.inferredDeletes[idx] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	ctx := it.Context()

	// We are evaluating loads as they come, so we must wait for the runtime's ack of the previous
	// commit.
	it.WaitForAcknowledged()

	var mu sync.Mutex
	loadFn := func(b int, d json.RawMessage) error {
		mu.Lock()
		defer mu.Unlock()
		return loaded(b, d)
	}

	batchCh := make(chan []getDoc)
	group, groupCtx := errgroup.WithContext(ctx)
	for range loadWorkers {
		group.Go(func() error {
			for {
				select {
				case <-groupCtx.Done():
					return groupCtx.Err()
				case batch, ok := <-batchCh:
					if !ok {
						return nil
					} else if err := t.loadDocs(ctx, batch, loadFn); err != nil {
						return err
					}
				}
			}
		})
	}

	sendBatch := func(b []getDoc) error {
		select {
		case <-groupCtx.Done():
			return group.Wait()
		case batchCh <- b:
			return nil
		}
	}

	var batch []getDoc
	batchSize := 0
	for it.Next() {
		id := base64.RawStdEncoding.EncodeToString(it.PackedKey)
		binding := t.bindings[it.Binding]

		var routing any
		if binding.routingField != nil {
			routing = it.Key[*binding.routingField]
		}

		batch = append(batch, getDoc{
			Id:      id,
			Index:   binding.index,
			Source:  binding.docField,
			Routing: routing,
		})
		batchSize += len(id)

		if batchSize > loadBatchSize {
			if err := sendBatch(batch); err != nil {
				return err
			}
			batch = nil
			batchSize = 0
		}
	}

	if len(batch) > 0 {
		if err := sendBatch(batch); err != nil {
			return err
		}
	}

	close(batchCh)
	return group.Wait()
}

func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()

	type storeBatch struct {
		// items holds one complete bulk item per element (an action line, plus a
		// document line for index/create actions, each terminated by '\n').
		// Keeping items separate rather than as one flat buffer lets doStore
		// re-send an exact subset of items when only some of them fail.
		items   [][]byte
		binding int
	}

	batchCh := make(chan storeBatch)
	group, groupCtx := errgroup.WithContext(ctx)
	for range storeWorkers {
		group.Go(func() error {
			for {
				select {
				case <-groupCtx.Done():
					return groupCtx.Err()
				case batch, ok := <-batchCh:
					if !ok {
						return nil
					} else if err := t.doStore(groupCtx, batch.items, batch.binding, it.Round); err != nil {
						return err
					}
				}
			}
		})
	}

	sendBatch := func(items [][]byte, binding int) error {
		select {
		case <-groupCtx.Done():
			return group.Wait()
		case batchCh <- storeBatch{items: items, binding: binding}:
			return nil
		}
	}

	var batch [][]byte
	var batchBytes int
	lastBinding := -1
	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(t.cfg.HardDelete) {
		b := t.bindings[it.Binding]

		if lastBinding != -1 && (batchBytes > storeBatchSize || lastBinding != it.Binding) {
			if err := sendBatch(batch, lastBinding); err != nil {
				return nil, err
			}
			batch = nil
			batchBytes = 0
		}
		lastBinding = it.Binding

		id := base64.RawStdEncoding.EncodeToString(it.PackedKey)

		var routingVal []byte
		if b.routingField != nil {
			routing := it.Key[*b.routingField]
			var err error
			routingVal, err = json.Marshal(routing)
			if err != nil {
				return nil, fmt.Errorf("marshaling routing value %v: %w", routing, err)
			}
		}

		if it.Delete && t.cfg.HardDelete && it.Exists {
			var item []byte
			item = append(item, []byte(`{"delete":{"_id":"`+id+`"`)...)
			if routingVal != nil {
				item = append(item, []byte(`,"routing":`+string(routingVal))...)
			}
			item = append(item, []byte(`}}`)...)
			item = append(item, '\n')
			batch = append(batch, item)
			batchBytes += len(item)
			continue
		}

		var item []byte
		item = append(item, storeAction(it.Exists, b.deltaUpdates, id, routingVal)...)
		item = append(item, '\n')

		doc := make(map[string]any)
		for idx, v := range append(it.Key, it.Values...) {
			if b, ok := v.([]byte); ok {
				v = json.RawMessage(b)
			}
			if s, ok := v.(string); b.floatFields[idx] && ok {
				// ElasticSearch does not supporting indexing these special Float values.
				if s == "Infinity" || s == "-Infinity" || s == "NaN" {
					v = nil
				}
			} else if s, ok := v.(string); b.dateTimeFields[idx] && ok {
				v = strings.Replace(s, "z", "Z", 1)
			} else if b.wrapFields[idx] {
				v = map[string]any{"json": v}
			}

			doc[b.fields[idx]] = v
		}
		if b.docField != "" {
			doc[b.docField] = it.RawJSON
		}

		bodyData, err := json.Marshal(doc)
		if err != nil {
			return nil, err
		}
		item = append(item, bodyData...)
		item = append(item, '\n')
		batch = append(batch, item)
		batchBytes += len(item)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}

	if len(batch) > 0 {
		if err := sendBatch(batch, lastBinding); err != nil {
			return nil, err
		}
	}

	close(batchCh)
	err := group.Wait()
	if err != nil {
		return nil, err
	}

	// Inferred deletes run after the stores, so their query sees each
	// document's post-store publication time and skips documents this
	// transaction just refreshed.
	for idx, boundary := range t.inferredDeletes {
		b := t.bindings[idx]
		applied, err := t.client.applyInferredDeletes(ctx, b.index, b.publishedAtField, b.metaOpField, boundary, inferredDeletesTagPrefix(t.materializationName, b.index), t.isServerless)
		if isForbidden(err) {
			t.be.Warn(b.index, fmt.Sprintf("Inferred deletes were not applied to index %q because the credentials lack the privileges to do so: %s.", b.index, err))
			continue
		} else if scriptsDisallowed(err) {
			t.be.Warn(b.index, fmt.Sprintf("Inferred deletes were not applied to index %q because the cluster doesn't allow the inline Painless script that sets %q to 'd' in the documents published before the backfill: %s.", b.index, b.metaOpField, err))
			continue
		} else if err != nil {
			return nil, fmt.Errorf("applying inferred deletes to index %q: %w", b.index, err)
		}
		boilerplate.LogInferredDeletes(map[string]any{
			"index":    b.index,
			"boundary": boundary,
		}, applied, t.cfg.HardDelete)
		t.be.ReportRowStats(it.Round, b.path, m.ExactRowStats(0, 0, 0).WithTruncated(applied))
	}
	clear(t.inferredDeletes)

	return nil, nil
}

func (t *transactor) Destroy() {}

// inferredDeletesTagPrefix is the prefix of the X-Opaque-Id that tags the
// delete by query tasks of materializationName applying inferred deletes to
// index. Elasticsearch copies the header onto the task, where listing tasks
// reports it. Neither name can contain a colon, so the prefix of one
// materialization and index is never a prefix of another's.
func inferredDeletesTagPrefix(materializationName string, index string) string {
	return fmt.Sprintf("estuary-truncate:%s:%s:", materializationName, index)
}

// cancelInferredDeletes cancels this materialization's inferred deletes of
// documents published before a completed backfill that may still be running
// from an earlier transaction attempt. It returns an error if they can't be
// listed. Failing to cancel one is reported as a warning.
func (t *transactor) cancelInferredDeletes(ctx context.Context) error {
	prefixes := make([]string, 0, len(t.bindings))
	for _, b := range t.bindings {
		prefixes = append(prefixes, inferredDeletesTagPrefix(t.materializationName, b.index))
	}

	var running map[string]string
	err := requestRetry.Do(ctx, "listing running inferred deletes", func(ctx context.Context) error {
		var err error
		running, err = t.client.listInferredDeletesTasks(ctx, prefixes)
		return err
	})
	if err != nil {
		return fmt.Errorf("listing running inferred deletes: %w", err)
	}

	for taskID, tag := range running {
		var index string
		for _, b := range t.bindings {
			if strings.HasPrefix(tag, inferredDeletesTagPrefix(t.materializationName, b.index)) {
				index = b.index
				break
			}
		}
		err := t.client.cancelTask(ctx, taskID)
		if isForbidden(err) {
			t.be.Warn("cancel inferred deletes "+index, fmt.Sprintf("Inferred deletes of index %q from an earlier run are still running and were not cancelled because the credentials lack the privileges to do so: %s.", index, err))
			continue
		} else if err != nil {
			t.be.Warn("cancel inferred deletes "+index, fmt.Sprintf("Inferred deletes of index %q from an earlier run are still running and could not be cancelled: %s.", index, err))
			continue
		}
		log.WithFields(log.Fields{
			"index": index,
			"task":  taskID,
		}).Info("cancelled inferred deletes from an earlier run")
	}
	return nil
}

// isForbidden reports whether err is Elasticsearch rejecting a request because
// the credentials lack the privilege for it.
func isForbidden(err error) bool {
	e, ok := errors.AsType[*responseError](err)
	return ok && e.status == http.StatusForbidden
}

// storeAction returns the Elasticsearch _bulk action metadata line for storing
// (not deleting) a single document.
//
// The "create" action will fail if an item by the provided ID already exists, and "index"
// is like a PUT where it will create or replace. We could just use "index" all the time,
// but using "create" when we believe the item does not already exist provides a bit of
// extra consistency checking.
func storeAction(exists, deltaUpdates bool, id string, routingVal []byte) []byte {
	var line []byte
	if exists {
		line = append(line, []byte(`{"index":{"_id":"`+id+`"`)...)
		if routingVal != nil {
			line = append(line, []byte(`,"routing":`+string(routingVal))...)
		}
		line = append(line, []byte(`}}`)...)
	} else if !deltaUpdates {
		line = append(line, []byte(`{"create":{"_id":"`+id+`"`)...)
		if routingVal != nil {
			line = append(line, []byte(`,"routing":`+string(routingVal))...)
		}
		line = append(line, []byte(`}}`)...)
	} else {
		// Leaving the ID blank will cause Elasticsearch to generate one automatically for
		// delta updates, where we otherwise could not insert multiple rows with the same ID.
		line = append(line, []byte(`{"create":{`)...)
		if routingVal != nil {
			line = append(line, []byte(`"routing":`+string(routingVal))...)
		}
		line = append(line, []byte(`}}`)...)
	}
	return line
}

type getDoc struct {
	Id      string `json:"_id"`
	Index   string `json:"_index"`
	Source  string `json:"_source"`
	Routing any    `json:"routing,omitempty"`
}

type gotDoc struct {
	Id      string                     `json:"_id"`
	Index   string                     `json:"_index"`
	Found   bool                       `json:"found"`
	Source  map[string]json.RawMessage `json:"_source"`
	Error   *esError                   `json:"error"`
	Timeout bool                       `json:"timed_out"`
}

func (t *transactor) loadDocs(ctx context.Context, getDocs []getDoc, loaded func(int, json.RawMessage) error) error {
	// Only the request is retried: once results stream into loaded, a repeat
	// would load documents twice.
	var res *esapi.Response
	if err := requestRetry.Do(ctx, "loading documents", func(ctx context.Context) error {
		r, err := t.client.es.Mget(
			esutil.NewJSONReader(map[string][]getDoc{"docs": getDocs}),
			t.client.es.Mget.WithContext(ctx),
		)
		if err != nil {
			return &transportError{err}
		} else if r.IsError() {
			defer r.Body.Close()
			return newResponseError(r)
		}
		res = r
		return nil
	}); err != nil {
		return fmt.Errorf("loadDocs mGet: %w", err)
	}
	defer res.Body.Close()

	// Stream the results of the request directly into the loaded callback from the response body.
	dec := json.NewDecoder(res.Body)

	// Read until the start of the response items array.
	for {
		if t, err := dec.Token(); err != nil {
			return err
		} else if t, ok := t.(json.Delim); ok {
			if t.String() == "[" {
				break
			}
		}

		if !dec.More() {
			return fmt.Errorf("response parsing error: did not find array of response items")
		}
	}

	gotCount := 0
	for dec.More() {
		var d gotDoc
		if err := dec.Decode(&d); err != nil {
			return fmt.Errorf("decoding batch response item: %w", err)
		}
		gotCount++

		if d.Error != nil {
			return fmt.Errorf("loadDocs error: %s (%s)", d.Error.Reason, d.Error.Type)
		} else if d.Timeout {
			log.WithField("source", d.Source).Warn("loadDocs timeout")
			return fmt.Errorf("loadDocs timeout")
		} else if !d.Found {
			// We get a response item for every document requested, even if it does not exist. If it
			// does not exist, nothing more needs to be done.
			continue
		}

		binding, ok := t.indexToBinding[d.Index]
		if !ok {
			return fmt.Errorf("invalid index name %q for loaded document id %q", d.Index, d.Id)
		}

		if len(d.Source) != 1 {
			// This should never be possible, since we ask for a single key from the source
			// document. It's here to make the intent of looping over values of d.Source below
			// explicit, since we'll only see a single value.
			log.WithField("gotDoc", d).Warn("unexpected number of returned source fields")
			return fmt.Errorf("unexpected number of returned source fields: %d", len(d.Source))
		}

		var docJson json.RawMessage
		for _, v := range d.Source {
			docJson = v
		}

		if err := loaded(binding, docJson); err != nil {
			return err
		}
	}

	// Sanity check: There should have been a response document for every input document, even if it
	// wasn't found.
	if len(getDocs) != gotCount {
		return fmt.Errorf("invalid Mget response: expected %d response docs but got %d", len(getDocs), gotCount)
	}

	return nil
}

// retryableBulkErrorTypes are Elasticsearch per-item error types that are
// transient and safe to retry by re-sending only the affected items. They show
// up inside an HTTP 200 bulk response (the request as a whole succeeded), most
// commonly when an index's primary shard is briefly unavailable.
var retryableBulkErrorTypes = map[string]bool{
	"retry_on_primary_exception":      true,
	"unavailable_shards_exception":    true,
	"es_rejected_execution_exception": true,
}

type bulkResponse struct {
	Items []map[string]struct {
		Status int    `json:"status"`
		Result string `json:"result"`
		Error  struct {
			Type   string `json:"type"`
			Reason string `json:"reason"`
		} `json:"error"`
	} `json:"items"`
}

// classify inspects the per-item results of a bulk response. Item i corresponds
// to request item i. It returns the first terminal (non-retryable) item error,
// if any, and the indices of items that failed with a retryable error. A
// terminal error takes precedence: when one is present the caller should fail
// rather than retry.
func (b bulkResponse) classify() (terminal error, retryableIdx []int) {
	for i, item := range b.Items {
		for action, res := range item {
			if res.Error.Type == "" {
				continue
			}
			if retryableBulkErrorTypes[res.Error.Type] {
				retryableIdx = append(retryableIdx, i)
			} else if terminal == nil {
				terminal = fmt.Errorf("(%s) %s: %s", action, res.Error.Type, res.Error.Reason)
			}
		}
	}
	return terminal, retryableIdx
}

// rowCounts tallies the results of the successful items. A "noop" update counts
// as updated: the document existed and was matched, it just wasn't changed. A
// "not_found" delete is not counted, since nothing was affected.
func (b bulkResponse) rowCounts() (inserted, updated, deleted int64) {
	for _, item := range b.Items {
		for _, res := range item {
			if res.Error.Type != "" {
				continue
			}
			switch res.Result {
			case "created":
				inserted++
			case "updated", "noop":
				updated++
			case "deleted":
				deleted++
			}
		}
	}
	return inserted, updated, deleted
}

// itemError returns the formatted error for the first errored item at one of
// the given indices.
func (b bulkResponse) itemError(idx []int) error {
	for _, i := range idx {
		for action, res := range b.Items[i] {
			if res.Error.Type != "" {
				return fmt.Errorf("(%s) %s: %s", action, res.Error.Type, res.Error.Reason)
			}
		}
	}
	return nil
}

// sendBulk submits a single bulk request and returns the parsed per-item
// response. A non-nil error indicates a transport- or HTTP-level failure;
// per-item errors are carried in the returned bulkResponse.
func (t *transactor) sendBulk(ctx context.Context, body []byte, index string) (*bulkResponse, error) {
	opts := []func(*esapi.BulkRequest){
		t.client.es.Bulk.WithContext(ctx),
		// Request bodies are structured so that all documents belong to the
		// same index, which is set in the request path as a query parameter
		// rather than on each individual document.
		t.client.es.Bulk.WithIndex(index),
		// Without this filter, the response body will contain a bit of metadata
		// for every single item in the bulk request. We only care about each
		// item's error, status and result, which keeps the response small in the common
		// case of no or few errors while still returning one entry per item (so
		// response item i aligns with request item i).
		t.client.es.Bulk.WithFilterPath("items.*.error", "items.*.status", "items.*.result"),
	}

	if !t.isServerless {
		// Makes sure the changes are propagated to all replica shards.
		// TODO(whb): I'm not totally convinced we need to always be requiring this. It may only
		// really be applicable to case where there is a single replica shard and Elasticsearch
		// considers a quorum to be possible by writing only to the primary shard, which could
		// result in data loss if there is then a hardware failure on that single primary shard. At
		// the very least we could consider making this an advanced configuration option in the
		// future if it is problematic.
		opts = append(opts, t.client.es.Bulk.WithWaitForActiveShards("all"))
	}

	res, err := t.client.es.Bulk(bytes.NewReader(body), opts...)
	if err != nil {
		return nil, fmt.Errorf("bulk request submission failed: %w", &transportError{err})
	}
	defer res.Body.Close()

	if res.IsError() {
		return nil, newResponseError(res)
	}

	var parsed bulkResponse
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("failed to decode bulk response: %w", err)
	}
	return &parsed, nil
}

func (t *transactor) doStore(ctx context.Context, items [][]byte, binding int, round int) error {
	b := t.bindings[binding]
	stats, err := storeBulk(ctx, requestRetry, items,
		func(ctx context.Context, body []byte) (*bulkResponse, error) { return t.sendBulk(ctx, body, b.index) },
	)
	if err != nil {
		return fmt.Errorf("bulk request to index %q failed: %w", b.index, err)
	}
	t.be.ReportRowStats(round, b.path, stats)
	return nil
}

// storeBulk sends items as a single bulk request and, if any items fail with a
// retryable per-item error, re-sends only those items. A failed item did not
// land, so re-sending it never duplicates it. The returned stats tally the
// items that succeeded across all attempts.
func storeBulk(
	ctx context.Context,
	policy retry.Policy,
	items [][]byte,
	send func(ctx context.Context, body []byte) (*bulkResponse, error),
) (m.RowStats, error) {
	pending := items
	var inserted, updated, deleted int64
	err := policy.Do(ctx, "storing documents", func(ctx context.Context) error {
		resp, err := send(ctx, bytes.Join(pending, nil))
		if err != nil {
			return err
		}
		i, u, d := resp.rowCounts()
		inserted, updated, deleted = inserted+i, updated+u, deleted+d

		terminal, retryableIdx := resp.classify()
		if terminal != nil {
			return terminal
		} else if len(retryableIdx) == 0 {
			return nil
		}

		next := make([][]byte, len(retryableIdx))
		for i, idx := range retryableIdx {
			next[i] = pending[idx]
		}
		pending = next
		return &bulkItemsError{count: len(retryableIdx), err: resp.itemError(retryableIdx)}
	})
	return m.ExactRowStats(inserted, updated, deleted), err
}
