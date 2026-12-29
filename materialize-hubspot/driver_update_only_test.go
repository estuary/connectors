package hubspot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestIntegrationUpdateOnly runs an update only Record ID binding against
// HubSpot: existing records are updated by Record ID and documents that do not
// match a record are skipped without creating records.
//
// By default it creates a new test-account, which requires interactively
// authorizing the app.  Set HUBSPOT_SERVICE_KEY_FILE to a file containing a
// service key for an existing test-account to use that account instead.  The
// key needs the crm.objects.companies.read, crm.objects.companies.write,
// crm.schemas.companies.read, crm.objects.contacts.read and
// crm.objects.contacts.write scopes.
func TestIntegrationUpdateOnly(t *testing.T) {
	if !*integration {
		t.Skip("skipping integration test; add -interactive to enable")
	}
	ctx := t.Context()

	client := updateOnlyTestClient(t)

	resource := Resource{Name: "companies", Object: "Companies", UpdateOnly: true}
	schema, err := LoadSchema(ctx, client, []Resource{resource})
	require.NoError(t, err)
	companies := schema.CRM.Objects[ObjectName(CompaniesObject.String())].ObjectTypeID

	// The real Record ID property validates as the key of an update only
	// binding, and is forbidden as the key otherwise.
	recordIDProperty, ok := schema.GetProperty(ObjectName(CompaniesObject.String()), RecordIDProperty)
	require.True(t, ok)
	t.Logf("hs_object_id property: type=%s readOnly=%t unique=%t",
		recordIDProperty.Type, recordIDProperty.ModificationMetadata.ReadOnlyValue, recordIDProperty.HasUniqueValue)

	validateBinding := &pm.Request_Validate_Binding{
		GroupBy: []string{"hs_object_id"},
		Collection: pf.CollectionSpec{
			Name: "acmeCo/company_scores",
			Projections: []pf.Projection{
				{Ptr: "/hs_object_id", Field: "hs_object_id", IsPrimaryKey: true,
					Inference: pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST}},
				{Ptr: "/name", Field: "name",
					Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST}},
			},
		},
	}
	constraints, err := NewValidator(schema).ValidateBinding(resource, validateBinding, &validateBinding.Collection, nil)
	require.NoError(t, err)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, constraints["hs_object_id"][0].Type)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, constraints["name"][0].Type)

	constraints, err = NewValidator(schema).ValidateBinding(Resource{Name: "companies", Object: "Companies"}, validateBinding, &validateBinding.Collection, nil)
	require.NoError(t, err)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, constraints["hs_object_id"][0].Type)

	// Existing companies to update.
	initech := createRecord(t, client, companies, map[string]any{"name": "Initech", "domain": "initech.example"})
	globex := createRecord(t, client, companies, map[string]any{"name": "Globex", "domain": "globex.example"})
	before := listCompanies(t, client, companies)

	tr := &transactor{client: client}
	b := &binding{
		object:     companies,
		idProperty: recordIDProperty,
		updateOnly: true,
	}
	batch := &Batch{Items: []BatchItem{
		{ID: initech, Properties: map[string]any{RecordIDProperty: initech, "name": "Initech Updated"}},
		{ID: globex, Properties: map[string]any{RecordIDProperty: globex, "name": "Globex Updated"}},
		// A Record ID that doesn't exist and a value that can't be one.
		{ID: "999999999999", Properties: map[string]any{RecordIDProperty: "999999999999", "name": "Missing"}},
		{ID: "not-an-id", Properties: map[string]any{RecordIDProperty: "not-an-id", "name": "Invalid"}},
	}}

	counts, err := tr.storeUpdateOnly(ctx, b, batch)
	require.NoError(t, err)
	require.Equal(t, 2, counts.updated)

	after := listCompanies(t, client, companies)
	require.Len(t, after, len(before), "update only must not create records")
	require.Equal(t, "Initech Updated", after[initech])
	require.Equal(t, "Globex Updated", after[globex])
	for _, name := range after {
		require.NotEqual(t, "Missing", name)
		require.NotEqual(t, "Invalid", name)
	}

	// A batch where nothing matches sends no update and succeeds.
	counts, err = tr.storeUpdateOnly(ctx, b, &Batch{Items: []BatchItem{
		{ID: "999999999998", Properties: map[string]any{"name": "Missing"}},
	}})
	require.NoError(t, err)
	require.Zero(t, counts.updated)
	require.Len(t, listCompanies(t, client, companies), len(before))

	// Companies merged together are replaced by a company with a new Record
	// ID.  The old Record IDs, written with or without leading zeros, match
	// the new company and their documents are combined into one update.
	hooli := createRecord(t, client, companies, map[string]any{"name": "Hooli", "domain": "hooli.example"})
	piedPiper := createRecord(t, client, companies, map[string]any{"name": "Pied Piper", "domain": "piedpiper.example"})
	merged := mergeRecords(t, client, companies, hooli, piedPiper)
	t.Logf("merged %s and %s into %s", hooli, piedPiper, merged)

	before = map[string]string{}
	require.Eventually(t, func() bool {
		before = listCompanies(t, client, companies)
		_, ok := before[merged]
		return ok
	}, 60*time.Second, 2*time.Second, "merged company not listed")

	mergedBatch := &Batch{Items: []BatchItem{
		{ID: "000" + hooli, Properties: map[string]any{RecordIDProperty: "000" + hooli, "name": "Hooli XYZ"}},
		{ID: piedPiper, Properties: map[string]any{RecordIDProperty: piedPiper, "name": "Pied Piper Hooli"}},
	}}
	// Reads of a just merged company may briefly not find it.
	require.Eventually(t, func() bool {
		counts, err = tr.storeUpdateOnly(ctx, b, mergedBatch)
		return err == nil && counts.updated == 1
	}, 60*time.Second, 2*time.Second, "merged company not updated: updated=%d err=%v", counts.updated, err)

	after = listCompanies(t, client, companies)
	require.Len(t, after, len(before), "update only must not create records")
	require.Equal(t, "Pied Piper Hooli", after[merged])

	// A record deleted after it was read is skipped by the update, which
	// still updates the other records, while a default mode update fails.
	umbrella := createRecord(t, client, companies, map[string]any{"name": "Umbrella", "domain": "umbrella.example"})
	archiveRecord(t, client, companies, umbrella)

	notFound, err := client.BatchUpdateExisting(ctx, companies, []*BatchUpdateInput{
		{ID: initech, Properties: map[string]any{"name": "Initech Again"}},
		{ID: umbrella, Properties: map[string]any{"name": "Umbrella Updated"}},
	})
	require.NoError(t, err)
	require.Equal(t, []string{umbrella}, notFound)
	require.Equal(t, "Initech Again", listCompanies(t, client, companies)[initech])

	err = client.BatchUpdate(ctx, companies, []*BatchUpdateInput{
		{ID: umbrella, Properties: map[string]any{"name": "Umbrella Updated"}},
	})
	require.Error(t, err)
	t.Logf("default mode update of a deleted record: %v", err)

	t.Run("contacts by email", func(t *testing.T) { testUpdateOnlyContacts(t, client) })
	t.Run("companies by name", func(t *testing.T) { testUpdateOnlySearch(t, client, companies) })
}

// testUpdateOnlyContacts matches contacts by primary and secondary emails in
// any case.
func testUpdateOnlyContacts(t *testing.T, client *Client) {
	ctx := t.Context()
	contacts := ObjectTypeID(ContactsObject.String())
	domain := uuid.NewString()[:8] + ".example.com"

	hank := createRecord(t, client, contacts, map[string]any{"email": "hank@" + domain})
	primary := createRecord(t, client, contacts, map[string]any{"email": "primary@" + domain})
	second := createRecord(t, client, contacts, map[string]any{"email": "second@" + domain})
	merged := mergeRecords(t, client, contacts, primary, second)

	tr := &transactor{client: client}
	b := &binding{
		object:     contacts,
		idProperty: &Property{Name: EmailProperty, Type: StringPropertyType, HasUniqueValue: true},
		updateOnly: true,
	}
	item := func(email, name string) BatchItem {
		return BatchItem{ID: email, Properties: map[string]any{EmailProperty: email, "firstname": name}}
	}

	// Reads of a just merged contact may briefly not find it.
	want := updateOnlyCounts{updated: 2, unmatched: 3}
	var counts updateOnlyCounts
	var err error
	require.Eventually(t, func() bool {
		counts, err = tr.storeUpdateOnly(ctx, b, &Batch{Items: []BatchItem{
			item("HANK@"+domain, "Hank"),
			item("Second@"+domain, "Merged"),
			item("nobody@"+domain, "Missing"),
			item("not-an-email", "Malformed"),
			item("", "Empty"),
		}})
		return err == nil && counts == want
	}, 30*time.Second, 2*time.Second, "contacts not updated")

	read := &BatchReadRequest{Inputs: NewBatchReadInputs([]string{hank, merged}), Properties: []string{EmailProperty, "firstname"}}
	results, err := client.BatchRead(ctx, contacts, read)
	require.NoError(t, err)
	got := map[string][2]any{}
	for _, raw := range results {
		var record SearchResult
		require.NoError(t, json.Unmarshal(raw, &record))
		got[record.ID] = [2]any{record.Properties[EmailProperty], record.Properties["firstname"]}
	}
	// The secondary email did not replace the primary email.
	require.Equal(t, map[string][2]any{
		hank:   {"hank@" + domain, "Hank"},
		merged: {"primary@" + domain, "Merged"},
	}, got)
}

// testUpdateOnlySearch matches companies by a non-unique property in any case,
// with enough duplicates that a search can't return every record.
func testUpdateOnlySearch(t *testing.T, client *Client, companies ObjectTypeID) {
	ctx := t.Context()
	suffix := uuid.NewString()[:8]

	inputs := make([]*BatchCreateInput, 0, MaxBatchRecords)
	for i := range MaxBatchRecords {
		// HubSpot creates only one record for identical inputs.
		inputs = append(inputs, &BatchCreateInput{Properties: map[string]any{
			"name": "Duplicate " + suffix,
			"city": fmt.Sprintf("City %d", i),
		}})
	}
	require.NoError(t, client.BatchCreate(ctx, companies, inputs))
	names := []any{"duplicate " + suffix}
	for _, name := range []string{"Initech ", "Globex ", "Hooli "} {
		createRecord(t, client, companies, map[string]any{"name": name + suffix})
		names = append(names, strings.ToLower(name+suffix))
	}

	search := &SearchRequest{FilterGroups: NewFilterGroupsIn("name", names), Properties: []string{"name"}, Limit: MaxSearchPageLimit}
	var found *SearchResponse
	t.Cleanup(func() {
		if found == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		ids := make([]string, 0, len(found.Results))
		for _, record := range found.Results {
			if record.Properties["name"] == "Duplicate "+suffix {
				ids = append(ids, record.ID)
			}
		}
		data, err := json.Marshal(map[string]any{"inputs": NewBatchReadInputs(ids)})
		if err != nil {
			t.Logf("unable to archive duplicates: %v", err)
			return
		}
		req, err := client.newRequest(ctx, "POST", baseURL.JoinPath(objectPath, companies.String(), "batch/archive"), bytes.NewReader(data))
		if err != nil {
			t.Logf("unable to archive duplicates: %v", err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.httpClient.Do(req)
		if err != nil {
			t.Logf("unable to archive duplicates: %v", err)
			return
		}
		resp.Body.Close()
		t.Logf("archived %d duplicates: %s", len(ids), resp.Status)
	})
	// Search doesn't return new records right away.
	require.Eventually(t, func() bool {
		var err error
		found, err = client.Search(ctx, companies, search)
		return err == nil && len(found.Results) == MaxBatchRecords+3
	}, 90*time.Second, 3*time.Second, "companies not searchable")

	tr := &transactor{client: client}
	b := &binding{object: companies, idProperty: &Property{Name: "name", Type: StringPropertyType}, updateOnly: true}
	batch := &Batch{}
	for _, name := range []string{"DUPLICATE ", "INITECH ", "globex ", "Hooli ", "Missing "} {
		batch.Items = append(batch.Items, BatchItem{ID: name + suffix, Properties: map[string]any{"city": "Austin"}})
	}
	counts, err := tr.storeUpdateOnly(ctx, b, batch)
	require.NoError(t, err)
	require.Equal(t, updateOnlyCounts{updated: 4, unmatched: 1}, counts)
}

// archiveRecord archives a record.
func archiveRecord(t *testing.T, client *Client, object ObjectTypeID, id string) {
	t.Helper()

	req, err := client.newRequest(t.Context(), "DELETE", baseURL.JoinPath(objectPath, object.String(), id), nil)
	require.NoError(t, err)
	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
}

// mergeRecords merges two records and returns the Record ID of the record
// replacing them, which is archived when the test completes.
func mergeRecords(t *testing.T, client *Client, object ObjectTypeID, primary, merge string) string {
	t.Helper()

	data, err := json.Marshal(map[string]string{"primaryObjectId": primary, "objectIdToMerge": merge})
	require.NoError(t, err)

	req, err := client.newRequest(t.Context(), "POST", baseURL.JoinPath(objectPath, object.String(), "merge"), bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var merged struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&merged))
	require.NotEmpty(t, merged.ID)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req, err := client.newRequest(ctx, "DELETE", baseURL.JoinPath(objectPath, object.String(), merged.ID), nil)
		if err != nil {
			t.Logf("unable to archive record %s: %v", merged.ID, err)
			return
		}
		resp, err := client.httpClient.Do(req)
		if err != nil {
			t.Logf("unable to archive record %s: %v", merged.ID, err)
			return
		}
		resp.Body.Close()
		t.Logf("archived record %s: %s", merged.ID, resp.Status)
	})
	return merged.ID
}

// updateOnlyTestClient returns a client for the account to test against.
func updateOnlyTestClient(t *testing.T) *Client {
	t.Helper()
	ctx := t.Context()

	if keyFile := os.Getenv("HUBSPOT_SERVICE_KEY_FILE"); keyFile != "" {
		key, err := os.ReadFile(keyFile)
		require.NoError(t, err)

		client, err := NewClient(Credentials{
			AuthType:              ServiceKeyAuthType,
			ServiceKeyCredentials: ServiceKeyCredentials{ServiceKey: Secret(strings.TrimSpace(string(key)))},
		}, nil, nil)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		return client
	}

	devClient := NewLocalDevClient()
	t.Cleanup(devClient.Close)

	portal, err := NewPortal("testdata/portal.yaml")
	require.NoError(t, err)
	require.NoError(t, portal.RefreshToken(ctx, devClient))

	accountName := fmt.Sprintf("update_only_%d_%s", time.Now().Unix(), uuid.NewString()[:4])
	testAccount, err := devClient.CreateTestAccount(ctx, portal, NewTestAccountConfig(accountName))
	require.NoError(t, err)
	Cleanup(t, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := devClient.DeleteTestAccount(ctx, portal, testAccount); err != nil {
			t.Logf("unable to delete test account: %v", err)
		} else {
			t.Logf("removed test-account: %s", testAccount.AccountName)
		}
	})
	t.Logf("created test-account: %s", testAccount.AccountName)

	// This is an interactive step.
	config, _, err := createConfig(ctx, "testdata/materialize-hubspot.template.config.yaml", t.TempDir())
	require.NoError(t, err)

	client, err := NewClient(config.Credentials, config.Limiter(), config.SearchLimiter())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

// createRecord creates a record and returns its Record ID.  The record is
// archived when the test completes.
func createRecord(t *testing.T, client *Client, object ObjectTypeID, properties map[string]any) string {
	t.Helper()

	data, err := json.Marshal(map[string]any{"properties": properties})
	require.NoError(t, err)

	req, err := client.newRequest(t.Context(), "POST", baseURL.JoinPath(objectPath, object.String()), bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.httpClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&created))
	require.NotEmpty(t, created.ID)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		req, err := client.newRequest(ctx, "DELETE", baseURL.JoinPath(objectPath, object.String(), created.ID), nil)
		if err != nil {
			t.Logf("unable to archive record %s: %v", created.ID, err)
			return
		}
		resp, err := client.httpClient.Do(req)
		if err != nil {
			t.Logf("unable to archive record %s: %v", created.ID, err)
			return
		}
		resp.Body.Close()
		t.Logf("archived record %s: %s", created.ID, resp.Status)
	})
	return created.ID
}

// listCompanies returns the name of every company by its Record ID.  It uses
// the list API rather than search, which may not include new records.
func listCompanies(t *testing.T, client *Client, object ObjectTypeID) map[string]string {
	t.Helper()

	names := map[string]string{}
	get := &GetRequest{Properties: []string{"name"}, Limit: 100}
	for {
		resp, err := client.Get(t.Context(), object, get)
		require.NoError(t, err)
		for _, result := range resp.Results {
			name, _ := result.Properties["name"].(string)
			names[result.ID] = name
		}
		if resp.Paging.Next.After == "" {
			return names
		}
		get.After = resp.Paging.Next.After
	}
}
