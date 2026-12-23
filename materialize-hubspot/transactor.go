package hubspot

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/estuary/connectors/go/materialize"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

const (
	MaxConcurrentRequests = 5

	// RecordIDProperty is the property holding the Record ID.  HubSpot sets it
	// when a record is created and it is read-only.
	RecordIDProperty = "hs_object_id"

	// MergedObjectIDsProperty is the property listing the Record IDs of the
	// records merged into a record, separated by semicolons.
	MergedObjectIDsProperty = "hs_merged_object_ids"

	// EmailProperty is the property holding the primary email of a contact.
	EmailProperty = "email"

	// AdditionalEmailsProperty is the property listing the secondary emails
	// of a contact, separated by semicolons.
	AdditionalEmailsProperty = "hs_additional_emails"
)

type binding struct {
	object     ObjectTypeID
	path       []string
	properties map[string]*Property
	idProperty *Property
	fields     []*MappedField
	docField   *MappedField
	// updateOnly updates existing records and skips documents that do not
	// match one, it never creates records.
	updateOnly bool
}

// matchesRecordID is true if records are matched by their Record ID rather
// than by the value of a property.
func (b binding) matchesRecordID() bool {
	return b.idProperty.Name == RecordIDProperty
}

// matchesContactEmail is true if records are contacts matched by email.
// HubSpot matches a contact by its primary email or any secondary email, and
// ignores case.
func (b binding) matchesContactEmail() bool {
	return b.object == ObjectTypeID(ContactsObject.String()) && b.idProperty.Name == EmailProperty
}

// searchesAnyCase is true if a search by the idProperty matches its values
// without regard to case.  It is limited to update only bindings, because they
// combine the items which match the same record.
func (b binding) searchesAnyCase() bool {
	return b.updateOnly && b.idProperty.Type == StringPropertyType
}

func (b binding) convertKey(ts tuple.Tuple) (string, error) {
	if len(ts) != 1 {
		return "", fmt.Errorf("unexpected key tuple length: %v", len(ts))
	}

	mapped := b.fields[0]
	return mapped.ConvertString(ts[0], mapped.Property)
}

func (b binding) convert(ts tuple.Tuple, doc json.RawMessage) (map[string]any, error) {
	values := make(map[string]any, len(ts)+1)
	for idx, elem := range ts {
		mapped := b.fields[idx]

		value, err := mapped.Convert(elem, mapped.Property)
		if err != nil {
			return nil, err
		}

		if value != nil {
			values[mapped.Property.Name] = value
		}
	}

	if doc != nil && b.docField != nil {
		property := b.properties[b.docField.Property.Name]
		value, err := b.docField.Convert(doc, property)
		if err != nil {
			return nil, err
		}
		values[b.docField.Property.Name] = value
	}
	return values, nil
}

type transactor struct {
	client   *Client
	bindings []*binding
	be       *materialize.BindingEvents
}

var _ materialize.Transactor = (*transactor)(nil)

func (t *transactor) RecoverCheckpoint(context.Context, pf.MaterializationSpec, pf.RangeSpec) (materialize.RuntimeCheckpoint, error) {
	return nil, nil
}

func (t *transactor) UnmarshalState(state json.RawMessage) error {
	return nil
}

func (t *transactor) Flush(context.Context, map[int]time.Time) error {
	return nil
}

func (t *transactor) Acknowledge(context.Context, []json.RawMessage, []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Destroy() {
	t.client.Close()
}

func (t *transactor) Load(it *materialize.LoadIterator, loaded func(int, json.RawMessage) error) error {
	for it.Next() {
		panic("driver only supports delta updates")
	}
	return nil
}

func (t *transactor) storeUniqueProperty(ctx context.Context, b *binding, batch *Batch) error {
	inputs := make([]*BatchUpsertInput, 0, len(batch.Items))
	for _, item := range batch.Items {
		input := &BatchUpsertInput{
			IDProperty: b.idProperty.Name,
			ID:         item.ID,
			Properties: item.Properties,
		}
		inputs = append(inputs, input)
	}

	return t.client.BatchUpsert(ctx, b.object, inputs)
}

func (t *transactor) storeNonUniqueProperty(ctx context.Context, b *binding, batch *Batch) error {
	creates := []*BatchCreateInput{}
	updates := []*BatchUpdateInput{}

	recordIDs, err := t.searchRecordIDs(ctx, b, batch)
	if err != nil {
		return err
	}

	for _, item := range batch.Items {
		if id, ok := recordIDs[item.ID]; ok {
			updates = append(updates, &BatchUpdateInput{
				ID:         id,
				Properties: item.Properties,
			})
		} else {
			creates = append(creates, &BatchCreateInput{
				Properties: item.Properties,
			})
		}
	}

	if len(creates) != 0 {
		err := t.client.BatchCreate(ctx, b.object, creates)
		if err != nil {
			return err
		}
	}

	if len(updates) != 0 {
		err := t.client.BatchUpdate(ctx, b.object, updates)
		if err != nil {
			return err
		}
	}

	return nil
}

// searchRecordIDs uses the search API to find the Record IDs of the batch's
// items by the binding's non-unique idProperty.  The result maps an item's ID
// to its Record ID, items with no matching record are absent.
func (t *transactor) searchRecordIDs(ctx context.Context, b *binding, batch *Batch) (map[string]string, error) {
	ids := make([]any, 0, len(batch.Items))
	for _, item := range batch.Items {
		id := item.ID
		if b.searchesAnyCase() {
			// The IN operator requires lowercase values for string properties.
			id = strings.ToLower(id)
		}
		if !slices.Contains(ids, any(id)) {
			ids = append(ids, id)
		}
	}

	// Batches are no more than 100 items so this should never happen.  We
	// don't want to page because if the objects are deleted during paging
	// a result can be skipped.
	if len(batch.Items) > MaxSearchPageLimit {
		panic("search limit too large")
	}

	var results []SearchResult
	for remaining := ids; ; {
		searchRequest := &SearchRequest{
			FilterGroups: NewFilterGroupsIn(b.idProperty.Name, remaining),
			Properties:   []string{"id", b.idProperty.Name},
			Limit:        101, // One more than the largest batch; for duplicate detection below.
		}
		response, err := t.client.Search(ctx, b.object, searchRequest)
		if err != nil {
			return nil, err
		}
		results = append(results, response.Results...)

		if !b.updateOnly || response.Total <= len(response.Results) {
			break
		}

		// Duplicate records can fill the results, leaving out the records of
		// other ids.  Search again for only the ids which were not found.
		found := make(map[string]bool, len(response.Results))
		for _, record := range response.Results {
			if value, ok := record.Properties[b.idProperty.Name].(string); ok {
				found[strings.ToLower(value)] = true
			}
		}
		notFound := slices.DeleteFunc(slices.Clone(remaining), func(id any) bool {
			return found[strings.ToLower(id.(string))]
		})
		if len(notFound) == 0 {
			break
		}
		if len(notFound) == len(remaining) {
			return nil, fmt.Errorf("search by %q was cut off at %d of %d records, none matching the values searched for",
				b.idProperty.Name, len(response.Results), response.Total)
		}
		remaining = notFound
	}

	// If we received more results than we have ids, there are duplicate
	// records with this idProperty.  A user will need to go in and merge the
	// records to fix this, or better yet switch to a unique property.
	if len(results) > len(ids) {
		log.WithFields(log.Fields{
			"object":      b.object,
			"id_property": b.idProperty.Name,
		}).Warn("duplicate records matched")
	}

	recordIDs, err := recordIDsByProperty(b.idProperty.Name, results)
	if err != nil || !b.searchesAnyCase() {
		return recordIDs, err
	}

	matchAnyCase(recordIDs, batch.Items)
	return recordIDs, nil
}

// matchAnyCase adds the items missing from recordIDs, which maps values of the
// idProperty to Record IDs, that have the same value in another case.
func matchAnyCase(recordIDs map[string]string, items []BatchItem) {
	lower := make(map[string]string, len(recordIDs))
	for value, id := range recordIDs {
		lower[strings.ToLower(value)] = id
	}
	for _, item := range items {
		if _, ok := recordIDs[item.ID]; ok {
			continue
		}
		if id, ok := lower[strings.ToLower(item.ID)]; ok {
			recordIDs[item.ID] = id
		}
	}
}

// recordIDsByProperty maps the value of the idProperty of each record to its
// Record ID.
func recordIDsByProperty(idProperty string, records []SearchResult) (map[string]string, error) {
	recordIDs := make(map[string]string, len(records))
	for _, record := range records {
		idPropertyValue, ok := record.Properties[idProperty]
		if !ok {
			return nil, fmt.Errorf("idProperty not set")
		}

		// In search and batch read results, all values are strings or null
		// regardless of their property type.  For this query the idProperty
		// should always be set.
		switch v := idPropertyValue.(type) {
		case string:
			recordIDs[v] = record.ID
		default:
			return nil, fmt.Errorf("unexpected idProperty type: %T", idPropertyValue)
		}
	}
	return recordIDs, nil
}

// readRecordIDs uses the batch read API to find the Record IDs of the batch's
// items, either by Record ID or by the binding's unique idProperty.  The
// result maps an item's ID to its Record ID, items with no matching record are
// absent.
func (t *transactor) readRecordIDs(ctx context.Context, b *binding, batch *Batch) (map[string]string, error) {
	// canonical is the Record ID to look up for each item matching by Record
	// ID, which may be written differently than the item's ID.
	canonical := make(map[string]string, len(batch.Items))
	ids := make([]string, 0, len(batch.Items))
	for _, item := range batch.Items {
		if !b.matchesRecordID() {
			ids = append(ids, item.ID)
			continue
		}

		// Record IDs are always integers.  Anything else can't match a record
		// and HubSpot may reject the whole request, so it isn't sent.
		id, ok := canonicalRecordID(item.ID)
		if !ok {
			continue
		}
		canonical[item.ID] = id
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return map[string]string{}, nil
	}

	read := &BatchReadRequest{
		Inputs:     NewBatchReadInputs(ids),
		Properties: []string{b.idProperty.Name},
	}
	if b.matchesRecordID() {
		read.Properties = append(read.Properties, MergedObjectIDsProperty)
	} else {
		read.IDProperty = b.idProperty.Name
		if b.matchesContactEmail() {
			read.Properties = append(read.Properties, AdditionalEmailsProperty)
		}
	}

	results, err := t.client.BatchRead(ctx, b.object, read)
	if err != nil {
		return nil, err
	}

	records := make([]SearchResult, 0, len(results))
	for _, raw := range results {
		var record SearchResult
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, fmt.Errorf("unable to parse batch read result: %w", err)
		}
		records = append(records, record)
	}

	if !b.matchesRecordID() {
		recordIDs, err := recordIDsByProperty(b.idProperty.Name, records)
		if err != nil || !b.matchesContactEmail() {
			return recordIDs, err
		}

		for _, record := range records {
			additional, _ := record.Properties[AdditionalEmailsProperty].(string)
			for _, email := range strings.Split(additional, ";") {
				if email != "" {
					recordIDs[email] = record.ID
				}
			}
		}
		matchAnyCase(recordIDs, batch.Items)
		return recordIDs, nil
	}

	// A record merged into another is read as the record it was merged into,
	// which has a new Record ID.  The Record IDs of the merged records are
	// listed in its hs_merged_object_ids, so items with an old Record ID are
	// matched to the record that replaced it.
	byRecordID := make(map[string]string, len(records))
	for _, record := range records {
		byRecordID[record.ID] = record.ID
		if merged, ok := record.Properties[MergedObjectIDsProperty].(string); ok {
			for _, id := range strings.Split(merged, ";") {
				if id != "" {
					byRecordID[id] = record.ID
				}
			}
		}
	}

	recordIDs := make(map[string]string, len(canonical))
	for itemID, id := range canonical {
		if recordID, ok := byRecordID[id]; ok {
			recordIDs[itemID] = recordID
		}
	}
	return recordIDs, nil
}

// canonicalRecordID returns id as HubSpot writes Record IDs, without leading
// zeros, and false if id can't be a Record ID.
func canonicalRecordID(id string) (string, bool) {
	n, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return "", false
	}
	return strconv.FormatUint(n, 10), true
}

// updateOnlyCounts are the outcomes of the documents of an update only
// binding.
type updateOnlyCounts struct {
	// updated is the number of records updated.
	updated int
	// unmatched is the number of documents with no matching record.
	unmatched int
	// notFound is the number of records which were matched, but did not exist
	// when they were updated.
	notFound int
	// combined is the number of documents folded into the update of another
	// document matching the same record.
	combined int
}

func (c *updateOnlyCounts) add(o updateOnlyCounts) {
	c.updated += o.updated
	c.unmatched += o.unmatched
	c.notFound += o.notFound
	c.combined += o.combined
}

// skipped is the number of documents that were not written as a record of
// their own.
func (c updateOnlyCounts) skipped() int {
	return c.unmatched + c.notFound + c.combined
}

// storeUpdateOnly updates the records matching the batch's items and skips
// the items that do not match a record.
func (t *transactor) storeUpdateOnly(ctx context.Context, b *binding, batch *Batch) (updateOnlyCounts, error) {
	var counts updateOnlyCounts
	var recordIDs map[string]string
	var err error
	if b.matchesRecordID() || b.idProperty.HasUniqueValue {
		recordIDs, err = t.readRecordIDs(ctx, b, batch)
	} else {
		recordIDs, err = t.searchRecordIDs(ctx, b, batch)
	}
	if err != nil {
		return updateOnlyCounts{}, err
	}

	updates := make([]*BatchUpdateInput, 0, len(batch.Items))
	// updateIdx is the index in updates of the update for each Record ID.
	updateIdx := make(map[string]int, len(batch.Items))
	for _, item := range batch.Items {
		id, ok := recordIDs[item.ID]
		if !ok {
			counts.unmatched++
			continue
		}

		properties := item.Properties
		if b.matchesRecordID() {
			// The Record ID is read-only and can't be included in an update.
			delete(properties, RecordIDProperty)
		}
		if b.matchesContactEmail() {
			// The item may have matched a secondary email, and writing it
			// would make it the contact's primary email.
			delete(properties, EmailProperty)
		}

		// More than one item can match the same record, for example the
		// Record IDs of records that were merged together.  HubSpot rejects a
		// batch update with the same Record ID twice, so their properties are
		// combined with the later item's values taking precedence.
		if idx, ok := updateIdx[id]; ok {
			maps.Copy(updates[idx].Properties, properties)
			counts.combined++
			continue
		}
		updateIdx[id] = len(updates)

		updates = append(updates, &BatchUpdateInput{
			ID:         id,
			Properties: properties,
		})
	}

	if len(updates) == 0 {
		return counts, nil
	}

	// Records deleted or merged since they were read are not found, and are
	// skipped like the documents which did not match a record.
	notFound, err := t.client.BatchUpdateExisting(ctx, b.object, updates)
	if err != nil {
		return updateOnlyCounts{}, err
	}
	counts.notFound = len(notFound)
	counts.updated = len(updates) - len(notFound)

	return counts, nil
}

func (t *transactor) Store(it *materialize.StoreIterator) (materialize.StartCommitFunc, error) {
	ctx := it.Context()

	batches := make(chan *Batch)
	group, groupCtx := errgroup.WithContext(ctx)
	round := it.Round
	// stored counts the records HubSpot accepted per binding, for the
	// transaction health report.  Update only bindings are counted by
	// updateOnly instead, which is guarded by mu.
	stored := make([]atomic.Int64, len(t.bindings))
	updateOnly := make([]updateOnlyCounts, len(t.bindings))
	var mu sync.Mutex

	for range MaxConcurrentRequests {
		group.Go(func() error {
			for batch := range batches {
				b := t.bindings[batch.BindingIdx]

				if b.updateOnly {
					counts, err := t.storeUpdateOnly(groupCtx, b, batch)
					if err != nil {
						return err
					}
					mu.Lock()
					updateOnly[batch.BindingIdx].add(counts)
					mu.Unlock()
					continue
				}

				if b.idProperty.HasUniqueValue {
					err := t.storeUniqueProperty(groupCtx, b, batch)
					if err != nil {
						return err
					}
				} else {
					err := t.storeNonUniqueProperty(groupCtx, b, batch)
					if err != nil {
						return err
					}
				}
				stored[batch.BindingIdx].Add(int64(len(batch.Items)))
			}
			return nil
		})
	}

	group.Go(func() error {
		defer close(batches)

		for batch, err := range t.storeBatches(it, MaxBatchRecords) {
			if err != nil {
				return err
			}

			select {
			case <-groupCtx.Done():
				return groupCtx.Err()
			case batches <- batch:
			}
		}
		return nil
	})

	if err := group.Wait(); err != nil {
		return nil, err
	}
	for i, b := range t.bindings {
		if b.updateOnly {
			counts := updateOnly[i]
			skipped := counts.skipped()
			if skipped > 0 {
				log.WithFields(log.Fields{
					"object":      b.object,
					"id_property": b.idProperty.Name,
					"updated":     counts.updated,
					"unmatched":   counts.unmatched,
					"not_found":   counts.notFound,
					"combined":    counts.combined,
				}).Warn("skipped or combined documents of update only binding")
			}
			if counts.updated+skipped > 0 {
				t.be.ReportRowStats(round, b.path, materialize.TotalRowStats(int64(counts.updated)).WithSkipped(int64(skipped)))
			}
			continue
		}

		if n := stored[i].Load(); n > 0 {
			t.be.ReportRowStats(round, b.path, materialize.TotalRowStats(n))
		}
	}
	return nil, nil
}

// BatchItem is a record to send to the Batch API.
//
// ID is the stringified key/match-property value for the record.
type BatchItem struct {
	ID         string
	Properties map[string]any
}

// Batch is the records for a binding to send in a Batch API request.
//
// The Batch API operates on no more than MaxBatchRecords per request, so the
// length of Items will be no longer than this.
type Batch struct {
	BindingIdx int
	Items      []BatchItem
}

func (t *transactor) storeBatches(it *materialize.StoreIterator, size int) iter.Seq2[*Batch, error] {
	return func(yield func(*Batch, error) bool) {
		var activeKey string
		var haveActive bool
		activeBinding := -1
		activeProperties := make(map[string]any)
		items := make([]BatchItem, 0, MaxBatchRecords)

		for it.Next(true) {
			if it.Err() != nil {
				yield(nil, fmt.Errorf("unable to iterate: %w", it.Err()))
				return
			}

			b := t.bindings[it.Binding]

			key, err := b.convertKey(it.Key)
			if err != nil {
				yield(nil, fmt.Errorf("unable to convert key for object %q: %w", b.object, err))
				return
			}

			properties, err := b.convert(append(it.Key, it.Values...), it.RawJSON)
			if err != nil {
				yield(nil, fmt.Errorf("unable to convert values for object %q: %w", b.object, err))
				return
			}

			changedBinding := activeBinding != it.Binding

			// Flush items whenever the binding changes.
			if changedBinding {
				if haveActive {
					items = append(items, BatchItem{
						ID:         activeKey,
						Properties: activeProperties,
					})

					haveActive = false

					if len(items) != 0 {
						if !yield(&Batch{BindingIdx: activeBinding, Items: items}, nil) {
							return
						}
						items = make([]BatchItem, 0, MaxBatchRecords)
					}
				}
			}

			changedKey := !haveActive || activeKey != key

			// Merge changes.
			if !changedKey {
				for k, v := range properties {
					activeProperties[k] = v
				}
				continue
			}

			// Add the item unless first in the binding.
			if haveActive {
				items = append(items, BatchItem{
					ID:         activeKey,
					Properties: activeProperties,
				})

				haveActive = false

				if len(items) == size {
					if !yield(&Batch{BindingIdx: activeBinding, Items: items}, nil) {
						return
					}
					items = make([]BatchItem, 0, MaxBatchRecords)
				}
			}

			activeBinding = it.Binding
			activeKey = key
			activeProperties = properties
			haveActive = true
		}

		if haveActive {
			items = append(items, BatchItem{
				ID:         activeKey,
				Properties: activeProperties,
			})
		}

		if len(items) != 0 {
			if !yield(&Batch{BindingIdx: activeBinding, Items: items}, nil) {
				return
			}
		}
	}
}
