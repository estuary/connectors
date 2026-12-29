package hubspot

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/estuary/connectors/go/materialize"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// fakeHubSpot is a minimal HubSpot CRM API holding records of one object
// type.  It records the requests it receives.
type fakeHubSpot struct {
	mu sync.Mutex
	// records maps Record ID to the record's properties.
	records map[string]map[string]string

	reads   []BatchReadRequest
	updates [][]*BatchUpdateInput
	creates int
	upserts int
	// searches counts search requests.
	searches int

	// deleteAfterRead are Record IDs of records deleted after the next batch
	// read, as if they were deleted between a read and an update.
	deleteAfterRead []string
	// readErrorCategory, if set, fails every batch read input with this error
	// category.
	readErrorCategory string
	// updateErrorCategory, if set, fails every batch update input with this
	// error category.
	updateErrorCategory string
}

func (f *fakeHubSpot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch {
	case strings.HasSuffix(r.URL.Path, "/batch/read"):
		var read BatchReadRequest
		if err := json.NewDecoder(r.Body).Decode(&read); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.reads = append(f.reads, read)

		// Like HubSpot, a record is returned once however many inputs match
		// it, and a merged record's Record ID matches the record it was merged
		// into.
		results := []SearchResult{}
		found := map[string]bool{}
		missing := []string{}
		for _, input := range read.Inputs {
			if f.readErrorCategory != "" {
				missing = append(missing, input["id"])
				continue
			}
			matched := false
			for id, props := range f.records {
				merged := strings.Split(props[MergedObjectIDsProperty], ";")
				// Emails match in any case, and by a contact's secondary
				// emails.
				email := strings.ToLower(input["id"])
				emails := append(strings.Split(props[AdditionalEmailsProperty], ";"), props["email"])
				if (read.IDProperty == "" && (id == input["id"] || slices.Contains(merged, input["id"]))) ||
					(read.IDProperty == "email" && slices.Contains(emails, email)) ||
					(read.IDProperty != "" && props[read.IDProperty] == input["id"]) {
					matched = true
					if !found[id] {
						found[id] = true
						results = append(results, f.result(id, read.Properties))
					}
				}
			}
			if !matched {
				missing = append(missing, input["id"])
			}
		}
		for _, id := range f.deleteAfterRead {
			delete(f.records, id)
		}
		f.deleteAfterRead = nil

		if len(missing) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE", "results": results})
			return
		}
		// HubSpot responds with a 207 when some inputs are not found.
		category := objectNotFoundCategory
		if f.readErrorCategory != "" {
			category = f.readErrorCategory
		}
		w.WriteHeader(http.StatusMultiStatus)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":  "COMPLETE",
			"results": results,
			"errors": []map[string]any{{
				"status":   "error",
				"category": category,
				"message":  "Could not get some objects.",
				"context":  map[string]any{"ids": missing},
			}},
			"numErrors": 1,
		})

	case strings.HasSuffix(r.URL.Path, "/search"):
		var search SearchRequest
		if err := json.NewDecoder(r.Body).Decode(&search); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.searches++

		// Like HubSpot, the IN operator only matches lowercase values, to
		// records with the value in any case.
		filter := search.FilterGroups[0].Filters[0]
		results := []SearchResult{}
		for id, props := range f.records {
			for _, v := range filter.Values {
				if strings.ToLower(props[filter.PropertyName]) == v {
					results = append(results, f.result(id, search.Properties))
				}
			}
		}
		total := len(results)
		if search.Limit > 0 && total > search.Limit {
			results = results[:search.Limit]
		}
		_ = json.NewEncoder(w).Encode(SearchResponse{Total: total, Results: results})

	case strings.HasSuffix(r.URL.Path, "/batch/update"):
		var update struct {
			Inputs []*BatchUpdateInput `json:"inputs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Like HubSpot, invalid inputs fail the whole batch, while records
		// that don't exist fail only their own input with a 207.
		seen := map[string]bool{}
		for _, input := range update.Inputs {
			id, _ := input.ID.(string)
			if seen[id] {
				http.Error(w, `{"message":"Duplicate IDs found in batch input"}`, http.StatusBadRequest)
				return
			}
			seen[id] = true
			if input.IDProperty != "" {
				http.Error(w, `{"message":"unexpected idProperty"}`, http.StatusBadRequest)
				return
			}
			if _, ok := input.Properties[RecordIDProperty]; ok {
				http.Error(w, `{"message":"hs_object_id is a read only property"}`, http.StatusBadRequest)
				return
			}
		}

		updated := []*BatchUpdateInput{}
		notFound := []string{}
		for _, input := range update.Inputs {
			id, _ := input.ID.(string)
			if _, ok := f.records[id]; ok && f.updateErrorCategory == "" {
				updated = append(updated, input)
			} else {
				notFound = append(notFound, id)
			}
		}
		f.updates = append(f.updates, updated)

		if len(notFound) == 0 {
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE"})
			return
		}
		category := objectNotFoundCategory
		if f.updateErrorCategory != "" {
			category = f.updateErrorCategory
		}
		w.WriteHeader(http.StatusMultiStatus)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "COMPLETE",
			"errors": []map[string]any{{
				"status":   "error",
				"category": category,
				"message":  "Could not get some COMPANY objects, they may be deleted or not exist.",
				"context":  map[string]any{"ids": notFound},
			}},
			"numErrors": 1,
		})

	case strings.HasSuffix(r.URL.Path, "/batch/create"):
		f.creates++
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE"})

	case strings.HasSuffix(r.URL.Path, "/batch/upsert"):
		f.upserts++
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE"})

	default:
		http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
	}
}

// result returns a record as the API does, with every value as a string.
func (f *fakeHubSpot) result(id string, properties []string) SearchResult {
	props := map[string]any{RecordIDProperty: id}
	for _, name := range properties {
		if v, ok := f.records[id][name]; ok {
			props[name] = v
		}
	}
	return SearchResult{ID: id, Properties: props}
}

func newFakeHubSpot(t *testing.T, records map[string]map[string]string) (*fakeHubSpot, *transactor) {
	t.Helper()

	fake := &fakeHubSpot{records: records}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)

	original := baseURL
	u, err := url.Parse(server.URL)
	require.NoError(t, err)
	baseURL = u
	t.Cleanup(func() { baseURL = original })

	client, err := NewClient(Credentials{
		AuthType:              ServiceKeyAuthType,
		ServiceKeyCredentials: ServiceKeyCredentials{ServiceKey: "test"},
	}, nil, nil)
	require.NoError(t, err)

	return fake, &transactor{client: client}
}

func TestStoreUpdateOnly(t *testing.T) {
	companies := ObjectTypeID(CompaniesObject.String())
	contacts := ObjectTypeID(ContactsObject.String())

	records := func() map[string]map[string]string {
		return map[string]map[string]string{
			"101": {"domain": "initech.net", "name": "Initech", "email": "bill@initech.net"},
			"102": {"domain": "globex.com", "name": "Globex", "email": "hank@globex.com"},
		}
	}

	t.Run("record id updates matches and skips the rest", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "101", Properties: map[string]any{RecordIDProperty: int64(101), "name": "Initech LLC"}},
			{ID: "999", Properties: map[string]any{RecordIDProperty: int64(999), "name": "Missing"}},
			{ID: "not-an-id", Properties: map[string]any{RecordIDProperty: "not-an-id", "name": "Invalid"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)

		// Read by Record ID, without an idProperty, and only for possible
		// Record IDs.
		require.Len(t, fake.reads, 1)
		require.Equal(t, "", fake.reads[0].IDProperty)
		require.Equal(t, NewBatchReadInputs([]string{"101", "999"}), fake.reads[0].Inputs)

		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
		}}, fake.updates)
		require.Zero(t, fake.creates)
		require.Zero(t, fake.upserts)
		require.Zero(t, fake.searches)
	})

	t.Run("record id with leading zeros", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "000101", Properties: map[string]any{RecordIDProperty: "000101", "name": "Initech LLC"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)

		require.Equal(t, NewBatchReadInputs([]string{"101"}), fake.reads[0].Inputs)
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
		}}, fake.updates)
	})

	t.Run("record id of merged records", func(t *testing.T) {
		// 201 and 202 were merged into 103, which has a new Record ID.
		fake, tr := newFakeHubSpot(t, map[string]map[string]string{
			"103": {"name": "Hooli", MergedObjectIDsProperty: "201;202"},
		})
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "103", Properties: map[string]any{RecordIDProperty: int64(103), "city": "Palo Alto"}},
			{ID: "201", Properties: map[string]any{RecordIDProperty: int64(201), "city": "Austin", "name": "Hooli Inc"}},
			{ID: "202", Properties: map[string]any{RecordIDProperty: int64(202), "city": "Cleveland"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)

		require.Equal(t, []string{RecordIDProperty, MergedObjectIDsProperty}, fake.reads[0].Properties)
		// One update for the record, with the properties of every item
		// matching it and the later items' values taking precedence.
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "103", Properties: map[string]any{"city": "Cleveland", "name": "Hooli Inc"}},
		}}, fake.updates)
		require.Zero(t, fake.creates)
	})

	t.Run("record deleted after it was read is skipped", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		fake.deleteAfterRead = []string{"102"}
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
			{ID: "102", Properties: map[string]any{"name": "Globex Corp"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
		}}, fake.updates)
		require.Zero(t, fake.creates)
	})

	t.Run("partial read failures are errors", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		fake.readErrorCategory = "INTERNAL_ERROR"
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
		}}

		_, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.ErrorContains(t, err, "INTERNAL_ERROR")
		require.Empty(t, fake.updates)
	})

	t.Run("other partial update failures are errors", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		fake.updateErrorCategory = "VALIDATION_ERROR"
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
		}}

		_, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.ErrorContains(t, err, "VALIDATION_ERROR")
	})

	t.Run("default mode still fails updating a deleted record", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		err := tr.client.BatchUpdate(t.Context(), companies, []*BatchUpdateInput{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC"}},
			{ID: "999", Properties: map[string]any{"name": "Missing"}},
		})
		require.Error(t, err)
		require.Zero(t, fake.creates)
	})

	t.Run("record id with no matches sends no update", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     companies,
			idProperty: companiesProperties[RecordIDProperty],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "998", Properties: map[string]any{"name": "Missing"}},
			{ID: "999", Properties: map[string]any{"name": "Missing"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Zero(t, counts.updated)
		require.Empty(t, fake.updates)
		require.Zero(t, fake.creates)
	})

	t.Run("unique property", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     contacts,
			idProperty: contactsProperties["email"],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "hank@globex.com", Properties: map[string]any{"email": "hank@globex.com", "firstname": "Hank"}},
			{ID: "nobody@example.com", Properties: map[string]any{"email": "nobody@example.com", "firstname": "Nobody"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)

		require.Len(t, fake.reads, 1)
		require.Equal(t, "email", fake.reads[0].IDProperty)
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "102", Properties: map[string]any{"firstname": "Hank"}},
		}}, fake.updates)
		require.Zero(t, fake.upserts)
		require.Zero(t, fake.creates)
	})

	t.Run("email matches any case and secondary emails", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, map[string]map[string]string{
			"101": {"email": "bill@initech.net"},
			"102": {"email": "hank@globex.com", AdditionalEmailsProperty: "h.scorpio@globex.com;scorpio@globex.com"},
		})
		b := &binding{
			object:     contacts,
			idProperty: contactsProperties["email"],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "Bill@Initech.net", Properties: map[string]any{"email": "Bill@Initech.net", "firstname": "Bill"}},
			{ID: "Scorpio@globex.com", Properties: map[string]any{"email": "Scorpio@globex.com", "firstname": "Hank"}},
			{ID: "hank@globex.com", Properties: map[string]any{"email": "hank@globex.com", "city": "Cypress Creek"}},
			{ID: "nobody@example.com", Properties: map[string]any{"email": "nobody@example.com", "firstname": "Nobody"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, updateOnlyCounts{updated: 2, unmatched: 1, combined: 1}, counts)
		// The email isn't written, a secondary email would become the primary.
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"firstname": "Bill"}},
			{ID: "102", Properties: map[string]any{"firstname": "Hank", "city": "Cypress Creek"}},
		}}, fake.updates)
	})

	t.Run("non-unique property", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     companies,
			idProperty: companiesProperties["domain"],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "initech.net", Properties: map[string]any{"domain": "initech.net", "name": "Initech LLC"}},
			{ID: "vandelayindustries.com", Properties: map[string]any{"domain": "vandelayindustries.com", "name": "Vandelay"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 1, counts.updated)

		require.Equal(t, 1, fake.searches)
		require.Empty(t, fake.reads)
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"domain": "initech.net", "name": "Initech LLC"}},
		}}, fake.updates)
		require.Zero(t, fake.creates)
	})

	t.Run("non-unique property matches any case", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, map[string]map[string]string{
			"101": {"domain": "Initech.net"},
			"102": {"domain": "globex.com"},
			"103": {"domain": "HOOLI.com"},
			"104": {"domain": "hooli.com"},
		})
		b := &binding{
			object:     companies,
			idProperty: companiesProperties["domain"],
			updateOnly: true,
		}
		batch := &Batch{Items: []BatchItem{
			// The same record twice, in cases other than the record's.
			{ID: "INITECH.net", Properties: map[string]any{"name": "Initech", "city": "Austin"}},
			{ID: "initech.net", Properties: map[string]any{"name": "Initech LLC"}},
			{ID: "Globex.com", Properties: map[string]any{"name": "Globex"}},
			// Records which differ only by case are matched by the same case.
			{ID: "HOOLI.com", Properties: map[string]any{"name": "Upper"}},
			{ID: "hooli.com", Properties: map[string]any{"name": "Lower"}},
		}}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, 4, counts.updated)
		require.Equal(t, [][]*BatchUpdateInput{{
			{ID: "101", Properties: map[string]any{"name": "Initech LLC", "city": "Austin"}},
			{ID: "102", Properties: map[string]any{"name": "Globex"}},
			{ID: "103", Properties: map[string]any{"name": "Upper"}},
			{ID: "104", Properties: map[string]any{"name": "Lower"}},
		}}, fake.updates)
		require.Zero(t, fake.creates)
	})

	t.Run("non-unique property with more records than the search limit", func(t *testing.T) {
		records := map[string]map[string]string{}
		batch := &Batch{}
		for i := range MaxBatchRecords {
			domain := fmt.Sprintf("Company%d.example", i)
			for j := range 3 {
				records[fmt.Sprintf("%d%03d", j+1, i)] = map[string]string{"domain": domain}
			}
			batch.Items = append(batch.Items, BatchItem{ID: domain, Properties: map[string]any{"name": "Updated"}})
		}
		// The last item has no record.
		batch.Items[MaxBatchRecords-1].ID = "missing.example"

		fake, tr := newFakeHubSpot(t, records)
		b := &binding{
			object:     companies,
			idProperty: companiesProperties["domain"],
			updateOnly: true,
		}

		counts, err := tr.storeUpdateOnly(t.Context(), b, batch)
		require.NoError(t, err)
		require.Equal(t, MaxBatchRecords-1, counts.updated)
		require.Greater(t, fake.searches, 1)
		require.Zero(t, fake.creates)
	})

	t.Run("default mode still creates unmatched records", func(t *testing.T) {
		fake, tr := newFakeHubSpot(t, records())
		b := &binding{
			object:     companies,
			idProperty: companiesProperties["domain"],
		}
		batch := &Batch{Items: []BatchItem{
			{ID: "initech.net", Properties: map[string]any{"domain": "initech.net"}},
			{ID: "vandelayindustries.com", Properties: map[string]any{"domain": "vandelayindustries.com"}},
		}}

		require.NoError(t, tr.storeNonUniqueProperty(t.Context(), b, batch))
		require.Equal(t, 1, fake.creates)
		require.Len(t, fake.updates, 1)
	})
}

func TestCanonicalRecordID(t *testing.T) {
	for id, want := range map[string]string{
		"101":         "101",
		"33247042608": "33247042608",
		"000101":      "101",
	} {
		got, ok := canonicalRecordID(id)
		require.True(t, ok, id)
		require.Equal(t, want, got, id)
	}

	for _, id := range []string{"", "-1", "+1", "1.5", "abc", " 101", "1_000", "99999999999999999999999"} {
		_, ok := canonicalRecordID(id)
		require.False(t, ok, id)
	}
}

func TestStoreUpdateOnlyLogsOncePerTransaction(t *testing.T) {
	// 102 is deleted before it is updated, and 201 was merged into 103.
	fake, tr := newFakeHubSpot(t, map[string]map[string]string{
		"101": {},
		"102": {},
		"103": {MergedObjectIDsProperty: "201"},
	})
	fake.deleteAfterRead = []string{"102"}
	tr.be = materialize.NewBindingEvents()
	tr.bindings = []*binding{{
		object:     ObjectTypeID(CompaniesObject.String()),
		path:       []string{"crm", "companies"},
		properties: companiesProperties,
		idProperty: companiesProperties[RecordIDProperty],
		fields: []*MappedField{
			{Property: companiesProperties[RecordIDProperty]},
			{Property: companiesProperties["name"]},
		},
		updateOnly: true,
	}}

	// Several batches of documents, most of which match no record.
	var items []StoreIteratorItem
	for _, id := range []int64{101, 102, 103, 201} {
		items = append(items, StoreIteratorItem{Key: tuple.Tuple{id}, Values: tuple.Tuple{"Updated"}})
	}
	const unmatched = 3 * MaxBatchRecords
	for i := range unmatched {
		items = append(items, StoreIteratorItem{Key: tuple.Tuple{int64(1000 + i)}, Values: tuple.Tuple{"Missing"}})
	}

	hook := logtest.NewGlobal()
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(make(log.LevelHooks)) })

	_, err := tr.Store(NewStoreIterator(t, items))
	require.NoError(t, err)
	require.Greater(t, len(fake.reads), 1)

	var warnings []log.Fields
	for _, entry := range hook.AllEntries() {
		if entry.Level == log.WarnLevel {
			warnings = append(warnings, entry.Data)
		}
	}
	require.Len(t, warnings, 1)
	require.Equal(t, 2, warnings[0]["updated"])
	require.Equal(t, 1, warnings[0]["combined"])
	// 102 is either unmatched or not found, depending on which batch was
	// read first.
	require.Equal(t, unmatched+1, warnings[0]["unmatched"].(int)+warnings[0]["not_found"].(int))
}
