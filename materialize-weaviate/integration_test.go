package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate/testutil"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
	"gopkg.in/yaml.v3"
)

// TestIntegration guards end-to-end loads, updates, deletes and replays against a live Weaviate,
// plus Apply schema changes: fields added, nested additions need a backfill, bad types refused.
func TestIntegration(t *testing.T) {
	if testing.Short() || (os.Getenv("WEAVIATE_INTEGRATION") != "yes" && os.Getenv("VERSION") != "local") {
		t.Skip("set WEAVIATE_INTEGRATION=yes or VERSION=local to run the Compose integration tests")
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		out, err := exec.CommandContext(ctx, "bash", "../tests/materialize-weaviate/cleanup.sh").CombinedOutput()
		t.Log(string(out))
		require.NoError(t, err)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "bash", "../tests/materialize-weaviate/setup.sh").CombinedOutput()
	t.Log(string(out))
	require.NoError(t, err)

	raw, err := os.ReadFile("testdata/config.local.yaml")
	require.NoError(t, err)
	var endpoint map[string]any
	require.NoError(t, yaml.Unmarshal(raw, &endpoint))
	raw, err = json.Marshal(endpoint)
	require.NoError(t, err)
	cfg, err := resolveEndpointConfig(raw)
	require.NoError(t, err)
	m, err := NewMaterializer(t.Context(), "factory/materialize-weaviate/materialize", cfg, nil)
	require.NoError(t, err)
	defer m.Close(context.Background())

	if !t.Run("first_load", func(t *testing.T) {
		previewIntegration(t, "testdata/fixture_a.jsonl")
		assertIntegrationSchema(t, m.(*materialization))
		snapshotIntegration(t, integrationRows(t, m.(*materialization)))
	}) {
		return
	}
	var updated string
	if !t.Run("updates_and_deletes", func(t *testing.T) {
		previewIntegration(t, "testdata/fixture_b.jsonl")
		assertIntegrationSchema(t, m.(*materialization))
		updated = integrationRows(t, m.(*materialization))
		snapshotIntegration(t, updated)
	}) {
		return
	}
	t.Run("replay", func(t *testing.T) {
		previewIntegration(t, "testdata/fixture_b.jsonl")
		require.Equal(t, updated, integrationRows(t, m.(*materialization)))
	})
	t.Run("apply", func(t *testing.T) {
		boilerplate.SkipRuntimeV1(t)
		testIntegrationApply(t, m.(*materialization), raw)
	})
}

func previewIntegration(t *testing.T, fixture string) {
	t.Helper()
	var args []string
	if boilerplate.RuntimeV1() {
		args = []string{"preview", "--sessions=-1"}
	} else {
		args = []string{"raw", "preview-next", "--shards", "1"}
	}
	boilerplate.RunFlowctl(t, append(args,
		"--name", "factory/materialize-weaviate/materialize",
		"--source", "testdata/materialize.flow.yaml",
		"--fixture", fixture,
		"--timeout", "5m",
		"--network", "flow-test",
	)...)
}

func assertIntegrationSchema(t *testing.T, m *materialization) {
	t.Helper()
	schema, err := m.client.Schema().Getter().Do(t.Context())
	require.NoError(t, err)
	require.Len(t, schema.Classes, 2)
	slices.SortFunc(schema.Classes, func(a, b *models.Class) int { return strings.Compare(a.Class, b.Class) })
	for i, b := range fixtureSpec(t).Bindings {
		res, err := resolveResourceConfig(b.ResourceConfigJson)
		require.NoError(t, err)
		want, err := collectionSchema(b.Collection, res)
		require.NoError(t, err)
		got := schema.Classes[i]
		require.Equal(t, res.Collection, got.Class)
		// Check settings and every property, including nested fields and their types.
		additions, err := classUpdates(got, want.class(res))
		require.NoError(t, err)
		require.Empty(t, additions)
		additions, err = classUpdates(want.class(res), got)
		require.NoError(t, err)
		require.Empty(t, additions)
		require.Equal(t, classPropertyTypes(want.class(res)), classPropertyTypes(got))
		require.NotNil(t, got.ReplicationConfig)
		require.EqualValues(t, 1, got.ReplicationConfig.Factor)
	}
}

func integrationRows(t *testing.T, m *materialization) string {
	t.Helper()
	var rows [][]any
	for _, collection := range []string{"FactoryArticles", "FactoryEmbeddings"} {
		_, objects, err := m.SnapshotTestResource(t.Context(), []string{collection})
		require.NoError(t, err)
		require.Len(t, objects, 3, "exact object count in %s", collection)
		slices.SortFunc(objects, func(a, b []any) int {
			return bytes.Compare(integrationKey(t, a), integrationKey(t, b))
		})
		rows = append(rows, objects...)
	}
	data, err := boilerplate.RenderRows([]string{"class", "uuid", "value", "vector"}, rows)
	require.NoError(t, err)
	return strings.TrimSuffix(data, "\n")
}

func integrationKey(t *testing.T, row []any) []byte {
	t.Helper()
	value := row[2].(map[string]any)
	if row[0] == "FactoryArticles" {
		n, err := value["doc_key"].(json.Number).Int64()
		require.NoError(t, err)
		return tuple.Tuple{n}.Pack()
	}
	n, err := value["seq"].(json.Number).Int64()
	require.NoError(t, err)
	return tuple.Tuple{value["region"], n}.Pack()
}

func snapshotIntegration(t *testing.T, got string) {
	t.Helper()
	path := filepath.Join(".snapshots", strings.ReplaceAll(t.Name(), "/", "-"))
	if expected, err := os.ReadFile(path); err == nil && string(expected) != got+"\n" {
		require.NoError(t, os.WriteFile(path+".actual", []byte(got+"\n"), 0o644))
	}
	cupaloy.SnapshotT(t, got)
}

func testIntegrationApply(t *testing.T, m *materialization, endpoint json.RawMessage) {
	t.Helper()
	ctx := t.Context()
	before := integrationRows(t, m)
	spec := fixtureSpec(t)
	spec.ConfigJson = endpoint
	response, err := (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	require.Empty(t, response.ActionDescription)
	require.Equal(t, before, integrationRows(t, m))

	updated := fixtureSpec(t)
	updated.ConfigJson = endpoint
	updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(
		articlesSchema, `"properties":{`, `"properties":{"newField":{"type":"string"},`, 1))
	response, err = (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
	require.NoError(t, err)
	require.Contains(t, response.ActionDescription, `add properties to collection "FactoryArticles"`)
	require.Equal(t, before, integrationRows(t, m))
	class, err := m.client.Schema().ClassGetter().WithClassName("FactoryArticles").Do(ctx)
	require.NoError(t, err)
	want, err := collectionSchema(updated.Bindings[0].Collection, resource{Collection: "FactoryArticles"})
	require.NoError(t, err)
	additions, err := classUpdates(class, want.class(resource{Collection: "FactoryArticles"}))
	require.NoError(t, err)
	require.Empty(t, additions)
	require.Equal(t, classPropertyTypes(want.class(resource{Collection: "FactoryArticles"})), classPropertyTypes(class))

	tr := openFixture(t, driver{}, updated)
	request := storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"title":"Copper kite revised","canary":"wv-a1-v2","active":false,"newField":"added","details":{"city":"Lima","rank":4}}`, false)
	require.NoError(t, storeDocuments(ctx, tr, request))
	after := integrationRows(t, m)
	snapshotIntegration(t, after)

	validation := &pm.Request_Validate{ConfigJson: endpoint, LastMaterialization: updated}
	for _, b := range updated.Bindings {
		validation.Bindings = append(validation.Bindings, &pm.Request_Validate_Binding{Collection: b.Collection, ResourceConfigJson: b.ResourceConfigJson, Backfill: b.Backfill})
	}
	_, err = (driver{}).Validate(ctx, validation)
	require.NoError(t, err)
	response, err = (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: updated})
	require.NoError(t, err)
	require.Empty(t, response.ActionDescription)
	require.Equal(t, after, integrationRows(t, m))
	tr = openFixture(t, driver{}, updated)
	require.NoError(t, storeDocuments(ctx, tr, request))
	require.Equal(t, after, integrationRows(t, m), "replaying the write replaces the same object")

	backfill := fixtureSpec(t)
	backfill.ConfigJson = endpoint
	backfill.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(string(updated.Bindings[0].Collection.WriteSchemaJson),
		`"city":{"type":"string"}`, `"city":{"type":"string"},"population":{"type":"integer"}`, 1))
	validation.Bindings[0].Collection = backfill.Bindings[0].Collection
	const wantErr = `property "details/population" is a new nested field; Weaviate cannot add nested fields reliably, so adding it requires a backfill of collection "FactoryArticles"`
	_, err = (driver{}).Validate(ctx, validation)
	require.ErrorContains(t, err, wantErr)
	_, err = (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: backfill, LastMaterialization: updated})
	require.ErrorContains(t, err, wantErr)

	incompatible := fixtureSpec(t)
	incompatible.ConfigJson = endpoint
	incompatible.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(articlesSchema, `"city":{"type":"string"}`, `"city":{"type":"integer"}`, 1))
	_, err = (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: incompatible, LastMaterialization: updated})
	require.ErrorContains(t, err, "incompatible type")
	require.Equal(t, after, integrationRows(t, m))

	backfill.Bindings[0].Backfill++
	_, err = (driver{}).Apply(ctx, &pm.Request_Apply{Materialization: backfill, LastMaterialization: updated})
	require.NoError(t, err)
	class, err = m.client.Schema().ClassGetter().WithClassName("FactoryArticles").Do(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"int"}, classPropertyTypes(class)["details/population"])
	_, rows, err := m.SnapshotTestResource(ctx, []string{"FactoryArticles"})
	require.NoError(t, err)
	require.Empty(t, rows)
	_, rows, err = m.SnapshotTestResource(ctx, []string{"FactoryEmbeddings"})
	require.NoError(t, err)
	require.Len(t, rows, 3)
}
