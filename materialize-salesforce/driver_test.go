package connector

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
)

const keyName = "External_Key__c"

func testObject(name string) object {
	account := name == "Account"
	signal := "boolean"
	if account {
		signal = "picklist"
	}
	return object{Name: name, Createable: true, Updateable: true, Fields: []field{
		{Name: keyName, Type: "string", Createable: true, Updateable: true, ExternalID: true, Unique: true, CaseSensitive: account},
		{Name: "Name", Type: "string", Createable: true, Updateable: true},
		{Name: "Signal__c", Type: signal, Createable: true, Updateable: true, DefaultedOnCreate: true},
		{Name: "Canary__c", Type: "string", Createable: true, Updateable: true, Nillable: true},
		{Name: "Deleted__c", Type: "boolean", Createable: true, Updateable: true, DefaultedOnCreate: true},
		{Name: "Formula__c", Type: "string", Calculated: true},
		{Name: "ReadOnly__c", Type: "string"},
		{Name: "Id", Type: "id"},
	}}
}

func testSpec() *pf.MaterializationSpec {
	journal := &pb.JournalSpec{
		Name: "example/journal", Replication: 1,
		Fragment: pb.JournalSpec_Fragment{Length: 1 << 18, CompressionCodec: pb.CompressionCodec_GZIP, RefreshInterval: time.Minute},
	}
	spec := &pf.MaterializationSpec{
		Name: "example/materialize", ConnectorType: pf.MaterializationSpec_IMAGE,
		ConfigJson:          json.RawMessage(strings.Replace(testConfig, `"endpoint"`, `"requests_per_second":100000,"endpoint"`, 1)),
		ShardTemplate:       &pc.ShardSpec{Id: "example/shard", MaxTxnDuration: time.Second},
		RecoveryLogTemplate: journal,
	}
	for i, raw := range []string{accountConfig, itemConfig} {
		name, signal := "Account", "string"
		if i == 1 {
			name, signal = "Factory_Item__c", "boolean"
		}
		text := pf.Inference{Types: []string{"string"}}
		spec.LinkedCollections = append(spec.LinkedCollections, pf.CollectionSpec{
			Name: pf.Collection("example/" + name), Key: []string{"/" + keyName}, PartitionTemplate: journal,
			Projections: []pf.Projection{
				{Field: "Canary__c", Ptr: "/canary", Inference: text, Explicit: true},
				{Field: keyName, Ptr: "/" + keyName, IsPrimaryKey: true, Inference: pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST}},
				{Field: "Formula__c", Ptr: "/Formula__c", Inference: text},
				{Field: "Name", Ptr: "/Name", Inference: text},
				{Field: "ReadOnly__c", Ptr: "/ReadOnly__c", Inference: text},
				{Field: "Signal__c", Ptr: "/Signal__c", Inference: pf.Inference{Types: []string{signal}}},
				{Field: "_meta/op", Ptr: "/_meta/op", Inference: text},
				{Field: "canary", Ptr: "/canary", Inference: text},
				{Field: "flow_document", Ptr: "", Inference: pf.Inference{Types: []string{"object"}}},
			},
		})
		spec.Bindings = append(spec.Bindings, &pf.MaterializationSpec_Binding{
			CollectionIndex: uint32(i), ResourceConfigJson: json.RawMessage(raw), ResourcePath: []string{name}, DeltaUpdates: true,
			FieldSelection: pf.FieldSelection{Keys: []string{keyName}, Values: []string{"Canary__c", "Name", "Signal__c"}, Document: "flow_document"},
		})
	}
	return spec
}

func validateRequest(spec *pf.MaterializationSpec) *pm.Request_Validate {
	req := &pm.Request_Validate{Name: spec.Name, ConfigJson: spec.ConfigJson, ConnectorType: spec.ConnectorType, LinkedCollections: spec.LinkedCollections}
	for _, b := range spec.Bindings {
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{ResourceConfigJson: b.ResourceConfigJson, CollectionIndex: b.CollectionIndex, GroupBy: b.FieldSelection.Keys})
	}
	return req
}

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local Salesforce lifecycle test")
	}
	t.Run("lifecycle", testLifecycle)
	t.Run("schema changes", testSchemaChanges)
	t.Run("materialize", testMaterialize)
}

func metadataDriver(t *testing.T, calls *[]string, describe func(string) object) Driver {
	return Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "factory-salesforce:8000", req.Host)
		*calls = append(*calls, req.Method+" "+req.URL.Path)
		if req.URL.Path == tokenPath {
			require.Equal(t, "POST", req.Method)
			return reply(200, `{"access_token":"invented","instance_url":"https://unused.invalid"}`)
		}
		require.Equal(t, "GET", req.Method)
		require.Equal(t, "Bearer invented", req.Header.Get("Authorization"))
		switch req.URL.Path {
		case "/services/data/":
			return reply(200, `[{"version":"61.0"},{"version":"62.0"}]`)
		case "/services/data/v62.0/limits":
			return reply(200, `{"DailyApiRequests":{"Max":100000,"Remaining":99998}}`)
		case apiPath + "/sobjects/Account/describe", apiPath + "/sobjects/Factory_Item__c/describe",
			apiPath + "/sobjects/Contact/describe", apiPath + "/sobjects/User/describe":
			data, err := json.Marshal(describe(strings.Split(req.URL.Path, "/")[5]))
			require.NoError(t, err)
			return reply(200, string(data))
		default:
			t.Fatalf("unexpected request to %s", req.URL.Path)
			return nil, nil
		}
	})}
}

func testLifecycle(t *testing.T) {
	spec := testSpec()
	var calls []string
	driver := metadataDriver(t, &calls, testObject)
	ctx := t.Context()
	validated, err := driver.Validate(ctx, validateRequest(spec))
	require.NoError(t, err)
	require.NoError(t, validated.Validate())
	require.Len(t, validated.Bindings, 2)
	for i, b := range validated.Bindings {
		require.Equal(t, spec.Bindings[i].ResourcePath, b.ResourcePath)
		require.True(t, b.DeltaUpdates)
		require.False(t, b.CaseInsensitiveFields)
		got := make(map[string]pm.Response_Validated_Constraint_Type)
		for _, c := range b.ProjectionConstraints {
			got[c.Field] = c.Constraint.Type
		}
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, got["flow_document"])
		require.Equal(t, pm.Response_Validated_Constraint_LOCATION_REQUIRED, got[keyName])
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, got["Name"])
		for _, name := range []string{"Canary__c", "Signal__c"} {
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, got[name])
		}
		for _, name := range []string{"canary", "Formula__c", "ReadOnly__c"} {
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, got[name])
		}
	}
	apply := &pm.Request_Apply{Materialization: spec}
	for range 2 {
		applied, err := driver.Apply(ctx, apply)
		require.NoError(t, err)
		require.Empty(t, applied.ActionDescription)
		apply.LastMaterialization = testSpec()
		spec.Bindings[0].Backfill++
	}
	open := pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
	tx, opened, _, err := driver.NewTransactor(ctx, open, m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	require.Nil(t, opened.RuntimeCheckpoint)
	require.Equal(t, "/canary", tx.(*transactor).bindings[0].values[0].ptr)
	require.NoError(t, tx.Flush(ctx, map[int]time.Time{0: time.Now()}))
	cp, err := tx.RecoverCheckpoint(ctx, *spec, *open.Range)
	require.NoError(t, err)
	require.Empty(t, cp)
	state, err := tx.Acknowledge(ctx, nil, nil)
	require.NoError(t, err)
	require.Nil(t, state)
	want := []string{
		"POST /services/oauth2/token", "GET /services/data/", "GET /services/data/v62.0/limits",
		"GET /services/data/v62.0/sobjects/Account/describe", "GET /services/data/v62.0/sobjects/Factory_Item__c/describe",
	}
	require.Len(t, calls, 4*len(want))
	for i := 0; i < len(calls); i += len(want) {
		require.Equal(t, want, calls[i:i+len(want)])
	}
	duplicate := validateRequest(spec)
	duplicate.Bindings[1].ResourceConfigJson = duplicate.Bindings[0].ResourceConfigJson
	_, err = driver.Validate(ctx, duplicate)
	require.ErrorContains(t, err, "one binding")
}

func testSchemaChanges(t *testing.T) {
	ctx := t.Context()
	var calls []string
	account := testObject("Account")
	driver := metadataDriver(t, &calls, func(name string) object {
		if name == account.Name {
			return account
		}
		return testObject(name)
	})

	spec := testSpec()
	spec.Bindings = spec.Bindings[:1]
	spec.Bindings[0].ResourceConfigJson = []byte(strings.Replace(accountConfig, "{", `{"update_only":true,`, 1))
	req := &pm.Request_Apply{Materialization: spec, LastMaterialization: testSpec()}
	_, err := driver.Validate(ctx, validateRequest(spec))
	require.NoError(t, err)
	applied, err := driver.Apply(ctx, req)
	require.NoError(t, err)
	require.Empty(t, applied.ActionDescription)
	require.NotContains(t, calls, "GET "+apiPath+"/sobjects/Factory_Item__c/describe")

	// Removing a binding requires no access to the removed object. Losing
	// access to a selected field on a remaining object must stop both RPCs.
	for i := range account.Fields {
		if account.Fields[i].Name == "Signal__c" {
			account.Fields[i].Updateable = false
		}
	}
	_, err = driver.Apply(ctx, req)
	require.ErrorContains(t, err, "Account.Signal__c")
	open := pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
	_, _, _, err = driver.NewTransactor(ctx, open, m.NewBindingEvents())
	require.ErrorContains(t, err, "Account.Signal__c")
}

func TestFlushFeatureFlags(t *testing.T) {
	for _, flag := range []string{"inferred_deletes", "no_inferred_deletes"} {
		t.Run(flag, func(t *testing.T) {
			var calls []string
			driver := metadataDriver(t, &calls, testObject)
			spec := testSpec()
			cfg, err := sjson.SetBytes(spec.ConfigJson, "advanced.feature_flags", flag)
			require.NoError(t, err)
			spec.ConfigJson = cfg
			open := pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
			tx, _, _, err := driver.NewTransactor(t.Context(), open, m.NewBindingEvents())
			require.NoError(t, err)
			defer tx.Destroy()

			// An inferred-delete flag must not let a backfill sweep a delta binding, even after Store completes.
			calls = nil
			boundary := time.Now()
			require.NoError(t, tx.Flush(t.Context(), map[int]time.Time{0: boundary, 1: boundary}))
			require.NoError(t, store(t.Context(), tx.(*transactor)))
			_, err = tx.Acknowledge(t.Context(), nil, nil)
			require.NoError(t, err)
			require.Empty(t, calls)
		})
	}
}

// The repository runner starts a fresh fixture. Set TEST_DATABASE=yes to
// use the same fixture already running on localhost during development.
func testMaterialize(t *testing.T) {
	if os.Getenv("TEST_DATABASE") != "yes" {
		t.Cleanup(func() {
			out, err := exec.Command("docker", "compose", "down", "-v").CombinedOutput()
			require.NoError(t, err, "%s", out)
		})
		out, err := exec.CommandContext(t.Context(), "docker", "compose", "up", "--wait", "--force-recreate", "db").CombinedOutput()
		require.NoError(t, err, "%s", out)
	}

	t.Run("prerequisites", testPrerequisites)
	var snap bytes.Buffer
	for i, fixture := range []string{"fixture.materialize.json", "fixture.update.json"} {
		args := []string{"raw", "preview-next", "--shards", "1"}
		if testutil.RuntimeV1() {
			// Check both bindings after a single session, before any recovery drain.
			sessions := "--sessions=-1"
			if i == 1 {
				sessions = "--sessions=-1,0"
			}
			args = []string{"preview", sessions}
		}
		testutil.RunFlowctl(t, append(args, "--source", "testdata/materialize.flow.yaml",
			"--fixture", "testdata/"+fixture, "--timeout", "2m")...)

		body := readFixture(t, "/_snapshot")
		if i == 0 {
			var snapshot struct{ Records map[string]map[string]record }
			require.NoError(t, json.Unmarshal(body, &snapshot))
			require.Equal(t, "Café Nimbus", snapshot.Records["Account"]["A'01"]["Name"])
			require.Equal(t, true, snapshot.Records["Item__c"]["i-01"]["Signal__c"])
		}
		snap.WriteString(fixture + "\n")
		require.NoError(t, json.Indent(&snap, body, "", "  "))
		snap.WriteString("\n")
	}
	cupaloy.SnapshotT(t, strings.TrimSuffix(snap.String(), "\n"))
	t.Run("child and update-only bindings", testUpdates)
	if !testutil.RuntimeV1() {
		testOrderedUpdates(t)
		t.Run("root exclusions", testRootExclusions)
	}
}

func testUpdates(t *testing.T) {
	for _, updated := range []int{8, 13} {
		args := []string{"raw", "preview-next", "--shards", "1"}
		if testutil.RuntimeV1() {
			args = []string{"preview", "--sessions=-1"}
		}
		testutil.RunFlowctl(t, append(args, "--source", "testdata/updates.flow.yaml",
			"--fixture", "testdata/fixture.updates.json", "--timeout", "2m")...)
		// One grant, versions, limits, and one Describe per object, including the shared parent.
		require.Equal(t, "6", string(readFixture(t, "/_open_calls")))
		var snapshot struct {
			Records map[string]map[string]record
			Writes  map[string]int
		}
		require.NoError(t, json.Unmarshal(readFixture(t, "/_snapshot"), &snapshot))
		// Replay updates both children with the original parent, then omits it.
		require.Equal(t, map[string]int{"created": 7, "updated": updated}, snapshot.Writes)
		require.Len(t, snapshot.Records["Account"], 4)
		require.Equal(t, "555-0108", snapshot.Records["Account"]["manual"]["Phone"])
		require.Len(t, snapshot.Records["Item__c"], 2)
		require.Equal(t, "001000000000001AAA", snapshot.Records["Item__c"]["i-01"]["AccountId"])
		require.Equal(t, map[string]record{
			"one": {keyName: "one", "Parent__c": "001000000000001AAA", "Memo__c": "original"},
			"two": {keyName: "two", "Parent__c": "001000000000001AAA", "Memo__c": "updated"},
		}, snapshot.Records["Child__c"])
	}
}

// Exercise Flow's selection of explicit projections, including user exclusions.
func testRootExclusions(t *testing.T) {
	dir := t.TempDir()
	config, err := os.ReadFile("testdata/config.local.yaml")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.local.yaml"), config, 0600))
	catalog, err := os.ReadFile("testdata/materialize.flow.yaml")
	require.NoError(t, err)
	source := filepath.Join(dir, "materialize.flow.yaml")
	flowctl := os.Getenv("FLOW_TEST_FLOWCTL")
	if flowctl == "" {
		flowctl = "flowctl"
	}
	for _, excluded := range []string{"root_a", "root_b"} {
		fields := "recommended: true\n          exclude: [" + excluded + "]"
		spec := strings.Replace(string(catalog), "recommended: false", fields, 1)
		require.NoError(t, os.WriteFile(source, []byte(spec), 0600))
		out, err := exec.CommandContext(t.Context(), flowctl, "raw", "preview-next", "--source", source,
			"--fixture", "-", "--timeout", "2m").CombinedOutput()
		if excluded == "root_a" {
			require.Error(t, err)
			require.Contains(t, string(out), "conflict for field")
			require.Contains(t, string(out), "root_a")
		} else {
			require.NoError(t, err, "%s", out)
		}
	}
}

func readFixture(t *testing.T, path string) []byte {
	t.Helper()
	client := http.Client{Timeout: 10 * time.Second}
	res, err := client.Get("http://127.0.0.1:18127" + path)
	require.NoError(t, err)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, res.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	return body
}

func testOrderedUpdates(t *testing.T) {
	var before, after map[string]record
	require.NoError(t, json.Unmarshal(readFixture(t, "/_accounts"), &before))
	testutil.RunFlowctl(t, "raw", "preview-next", "--source", "testdata/materialize.flow.yaml",
		"--fixture", "testdata/fixture.ordered.json", "--shards", "1", "--timeout", "2m")
	require.NoError(t, json.Unmarshal(readFixture(t, "/_accounts"), &after))
	t.Run("delete and write again", func(t *testing.T) {
		want := maps.Clone(before["manual"])
		require.NotEmpty(t, want["Id"])
		want["Name"] = "Recreated"
		want["Memo__c"] = "before" // only the first document sets it
		require.Equal(t, want, after["manual"])
	})
	t.Run("three partial updates", func(t *testing.T) {
		require.Equal(t, record{"Id": before["A-03"]["Id"], keyName: "A-03", "Deleted__c": false, "Name": "Renamed", "Signal__c": "LIVE", "Memo__c": "after"}, after["A-03"])
	})
}

func testPrerequisites(t *testing.T) {
	for _, tc := range []struct{ clientID, want string }{
		{"unknown", "client credentials grant"},
		{"old-version", "REST API version 62.0"},
		{"no-setup", "View Setup and Configuration"},
	} {
		t.Run(tc.clientID, func(t *testing.T) {
			spec := testSpec()
			cfg, err := json.Marshal(map[string]any{
				"credentials": map[string]string{"auth_type": clientCredentials, "client_id": tc.clientID, "client_secret": "test+only&local"},
				"advanced":    map[string]string{"endpoint": "http://127.0.0.1:18127"},
			})
			require.NoError(t, err)
			spec.ConfigJson = cfg
			_, err = (Driver{}).Validate(t.Context(), validateRequest(spec))
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), "test+only&local")
		})
	}
}

func TestSingleShard(t *testing.T) {
	driver := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		t.Fatal("unexpected login for a split task")
		return nil, nil
	})}
	open := pm.Request_Open{Materialization: testSpec(), Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32 / 2, RClockEnd: math.MaxUint32}}
	_, _, _, err := driver.NewTransactor(t.Context(), open, nil)
	require.ErrorContains(t, err, "multiple shards")
}

func TestKeyAlias(t *testing.T) {
	spec := testSpec()
	c := &spec.LinkedCollections[0]
	c.Key = []string{"/company_name"}
	key := c.GetProjection(keyName)
	name := c.GetProjection("Name")
	key.Field, key.Ptr = "company_name", c.Key[0]
	name.Ptr, name.Explicit, name.IsPrimaryKey, name.Inference = key.Ptr, true, true, key.Inference
	slices.SortFunc(c.Projections, func(a, b pf.Projection) int { return strings.Compare(a.Field, b.Field) })
	spec.Bindings[0].FieldSelection.Keys = []string{"company_name"}
	var calls []string
	d := metadataDriver(t, &calls, testObject)
	ctx := t.Context()
	for _, groupBy := range [][]string{nil, {"company_name"}} {
		req := validateRequest(spec)
		req.Bindings[0].GroupBy = groupBy
		validated, err := d.Validate(ctx, req)
		require.NoError(t, err)
		got := make(map[string]pm.Response_Validated_Constraint_Type)
		for _, p := range validated.Bindings[0].ProjectionConstraints {
			got[p.Field] = p.Constraint.Type
		}
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, got["Name"])
		require.Equal(t, pm.Response_Validated_Constraint_LOCATION_REQUIRED, got["company_name"])
	}
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	open := pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
	tx, _, _, err := d.NewTransactor(ctx, open, m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	b := tx.(*transactor).bindings[0]
	require.Equal(t, "/company_name", b.keyPtr)
	rec, err := b.convert("Company", map[string]any{"company_name": "Company"})
	require.NoError(t, err)
	require.Equal(t, "Company", rec[keyName])
	require.Equal(t, "Company", rec["Name"])
}

func openRequest(spec *pf.MaterializationSpec) pm.Request_Open {
	return pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
}

func TestMetadataKey(t *testing.T) {
	for _, tc := range []struct{ field, ptr string }{
		{"flow_published_at", "/_meta/uuid"}, {"published", "/_meta/uuid"}, {"operation", "/_meta/op"},
		{"metadata", "/_meta"}, {"raw_uuid", "/uuid"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			inference := pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST}
			if tc.ptr == "/_meta/uuid" {
				inference.String_ = &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}
			}
			c.Projections = append(c.Projections, pf.Projection{Field: tc.field, Ptr: tc.ptr, Inference: inference, Explicit: tc.field != "flow_published_at"})
			spec.Bindings[0].FieldSelection.Keys = []string{tc.field}
			var calls []string
			d := metadataDriver(t, &calls, testObject)
			_, validateErr := d.Validate(t.Context(), validateRequest(spec))
			_, applyErr := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
			tx, _, _, openErr := d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
			if tx != nil {
				defer tx.Destroy()
			}
			for _, err := range []error{validateErr, applyErr, openErr} {
				if tc.ptr == "/uuid" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "/_meta")
				}
			}
		})
	}
}

func TestRootAliases(t *testing.T) {
	for _, want := range []string{"root_a", "root_b"} {
		t.Run(want, func(t *testing.T) {
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			root := c.GetProjection("flow_document")
			root.Field, root.Explicit = "root_a", true
			other := *root
			other.Field = "root_b"
			c.Projections = append(c.Projections, other)
			req := validateRequest(spec)
			if want == "root_b" {
				last := testSpec()
				last.LinkedCollections[0] = *c
				last.Bindings[0].FieldSelection.Document = want
				req.LastMaterialization = last
			}
			var calls []string
			d := metadataDriver(t, &calls, testObject)
			out, err := d.Validate(t.Context(), req)
			require.NoError(t, err)
			var required []string
			for _, p := range out.Bindings[0].ProjectionConstraints {
				if c.GetProjection(p.Field).IsRootDocumentProjection() {
					if p.Constraint.Type == pm.Response_Validated_Constraint_FIELD_REQUIRED {
						required = append(required, p.Field)
					} else {
						require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, p.Constraint.Type)
					}
				}
			}
			require.Equal(t, []string{want}, required)
			spec.Bindings[0].FieldSelection.Document = required[0]
			_, err = d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec, LastMaterialization: req.LastMaterialization})
			require.NoError(t, err)
			tx, _, _, err := d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
			require.NoError(t, err)
			tx.Destroy()
		})
	}
}

func TestBindingConfigError(t *testing.T) {
	var calls []string
	d := metadataDriver(t, &calls, testObject)
	spec := testSpec()
	spec.Bindings[1].ResourceConfigJson = []byte(`{"object":"Factory_Item__c"}`)
	_, err := d.Validate(t.Context(), validateRequest(spec))
	require.ErrorContains(t, err, "binding 1")
	require.ErrorContains(t, err, "external_id_field")
	_, err = d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
	require.ErrorContains(t, err, "binding 1")
	_, _, _, err = d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
	require.ErrorContains(t, err, "binding 1")
}

func TestInactiveObjectConflict(t *testing.T) {
	var calls []string
	d := metadataDriver(t, &calls, testObject)
	spec := testSpec()
	spec.InactiveBindings = testSpec().Bindings[:1]
	_, err := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
	require.ErrorContains(t, err, "one binding for the Salesforce object Account")
	_, _, _, err = d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
	require.ErrorContains(t, err, "one binding for the Salesforce object Account")
}

func TestContactAndUser(t *testing.T) {
	spec := testSpec()
	for i, name := range []string{"Contact", "User"} {
		b := spec.Bindings[i]
		b.ResourceConfigJson = []byte(strings.Replace(string(b.ResourceConfigJson), b.ResourcePath[0], name, 1))
		b.ResourcePath = []string{name}
		spec.LinkedCollections[i].GetProjection("Name").Field = "LastName"
		b.FieldSelection.Values = []string{"LastName"}
	}
	spec.Bindings[0].FieldSelection.Values = []string{"Canary__c", "LastName"}
	spec.Bindings[1].ResourceConfigJson = []byte(`{"object":"User","external_id_field":"External_Key__c","update_only":true}`)
	var calls []string
	d := metadataDriver(t, &calls, func(name string) object {
		obj := testObject(name)
		for i, f := range obj.Fields {
			switch f.Name {
			case "Name":
				obj.Fields[i].Name = "LastName"
			case "Canary__c":
				obj.Fields[i].Updateable = name == "Contact"
			}
		}
		return obj
	})
	out, err := d.Validate(t.Context(), validateRequest(spec))
	require.NoError(t, err)
	var permissions []pm.Response_Validated_Constraint_Type
	for _, b := range out.Bindings {
		for _, p := range b.ProjectionConstraints {
			if p.Field == "Canary__c" {
				permissions = append(permissions, p.Constraint.Type)
			}
		}
	}
	require.Equal(t, []pm.Response_Validated_Constraint_Type{pm.Response_Validated_Constraint_FIELD_OPTIONAL, pm.Response_Validated_Constraint_FIELD_FORBIDDEN}, permissions)
	_, err = d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tx, _, _, err := d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	var writes int
	tr := tx.(*transactor)
	tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		writes++
		require.Equal(t, collectionsPath+"/Contact/"+keyName, req.URL.Path)
		rows := readPatch(t, req)
		require.Len(t, rows, 1)
		require.JSONEq(t, `{"attributes":{"type":"Contact"},"External_Key__c":"c","LastName":"Smith","Canary__c":"x"}`, string(rows[0]))
		return reply(200, "["+success(1)+"]")
	})
	require.NoError(t, store(t.Context(), tr, storeRequest(0, "c", `"Name":"Smith","canary":"x"`)))
	require.Equal(t, 1, writes)
}
