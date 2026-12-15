package connector

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

// TestSpecification guards the spec response, including the config schemas users see, against
// unreviewed changes by comparing it to the saved snapshot.
func TestSpecification(t *testing.T) {
	resp, err := driver{}.Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(resp, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, formatted)
}

// TestEndpointConfig guards endpoint checks: bad URLs, URLs carrying secrets, blank keys and
// unknown fields are rejected without echoing secrets, and hard delete stays off by default.
func TestEndpointConfig(t *testing.T) {
	for _, tt := range []struct {
		name string
		raw  string
		err  string
	}{
		{"http", `{"endpoint":"http://factory-weaviate:8080","apiKey":"made-up-key"}`, ""},
		{"https", `{"endpoint":"https://weaviate.example.test/","apiKey":"made-up-key"}`, ""},
		{"ipv6", `{"endpoint":"http://[::1]:8080","apiKey":"made-up-key"}`, ""},
		{"missing endpoint", `{"apiKey":"made-up-key"}`, "missing required property 'endpoint'"},
		{"missing key", `{"endpoint":"http://factory-weaviate:8080"}`, "missing required property 'apiKey'"},
		{"blank key", `{"endpoint":"http://factory-weaviate:8080","apiKey":" "}`, "missing required property 'apiKey'"},
		{"relative", `{"endpoint":"factory-weaviate:8080","apiKey":"made-up-key"}`, "absolute HTTP or HTTPS URL"},
		{"scheme", `{"endpoint":"ftp://factory-weaviate","apiKey":"made-up-key"}`, "absolute HTTP or HTTPS URL"},
		{"missing host", `{"endpoint":"http:///v1","apiKey":"made-up-key"}`, "absolute HTTP or HTTPS URL"},
		{"malformed URL", `{"endpoint":"http://%invalid","apiKey":"made-up-key"}`, "absolute HTTP or HTTPS URL"},
		{"credentials", `{"endpoint":"https://user:made-up-password@weaviate.example.test","apiKey":"made-up-key"}`, "must not include credentials"},
		{"query", `{"endpoint":"https://weaviate.example.test?key=made-up-key","apiKey":"made-up-key"}`, "must not include credentials"},
		{"fragment", `{"endpoint":"https://weaviate.example.test/#fragment","apiKey":"made-up-key"}`, "must not include credentials"},
		{"unknown field", `{"endpoint":"http://factory-weaviate:8080","apiKey":"made-up-key","typo":true}`, `unknown field "typo"`},
		{"unknown advanced field", `{"endpoint":"http://factory-weaviate:8080","apiKey":"made-up-key","advanced":{"typo":true}}`, `unknown field "typo"`},
		{"invalid hardDelete", `{"endpoint":"http://factory-weaviate:8080","apiKey":"made-up-key","hardDelete":"true"}`, "cannot unmarshal string"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := resolveEndpointConfig(json.RawMessage(tt.raw))
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
				require.NotContains(t, err.Error(), "made-up-password")
				require.NotContains(t, err.Error(), "made-up-key")
			} else {
				require.NoError(t, err)
				require.False(t, cfg.HardDelete)
			}
		})
	}
}

// TestFeatureFlags guards config parsing of hardDelete and feature flags, and the default and
// overridden values of inferred_deletes and retain_existing_data_on_backfill.
func TestFeatureFlags(t *testing.T) {
	cfg, err := resolveEndpointConfig(json.RawMessage(`{
		"endpoint":"http://factory-weaviate:8080",
		"apiKey":"made-up-key",
		"hardDelete":true,
		"advanced":{"feature_flags":"allow_existing_tables_for_new_bindings"}
	}`))
	require.NoError(t, err)
	require.True(t, cfg.HardDelete)
	require.Equal(t, "allow_existing_tables_for_new_bindings", cfg.Advanced.FeatureFlags)

	flags, err := boilerplate.ResolveFlags(cfg, nil)
	require.NoError(t, err)
	require.True(t, flags["allow_existing_tables_for_new_bindings"])
	require.True(t, flags["inferred_deletes"])
	require.NotContains(t, flags, "truncate_after_backfill")
	require.False(t, flags["retain_existing_data_on_backfill"])

	cfg.Advanced.FeatureFlags = ""
	flags, err = boilerplate.ResolveFlags(cfg, nil)
	require.NoError(t, err)
	require.False(t, flags["allow_existing_tables_for_new_bindings"])
	require.True(t, flags["inferred_deletes"])
	require.False(t, flags["retain_existing_data_on_backfill"])

	cfg.Advanced.FeatureFlags = "no_truncate_after_backfill,retain_existing_data_on_backfill"
	flags, err = boilerplate.ResolveFlags(cfg, nil)
	require.NoError(t, err)
	require.False(t, flags["inferred_deletes"])
	require.True(t, flags["retain_existing_data_on_backfill"])
}

func TestSingleShard(t *testing.T) {
	fixture := newRestFixture(t)
	_, _, _, err := fixture.driver().NewTransactor(t.Context(), pm.Request_Open{
		Materialization: fixtureSpec(t), Version: "test",
		Range: &pf.RangeSpec{KeyEnd: math.MaxInt32, RClockEnd: math.MaxUint32},
	}, nil)
	require.ErrorContains(t, err, "does not support tasks split into multiple shards")
	require.Empty(t, fixture.calls)
}

// TestResourceConfig guards binding config: only capitalized ASCII collection names and valid JSON
// Pointers pass, and every valid binding maps to its collection name with delta updates on.
func TestResourceConfig(t *testing.T) {
	for _, tt := range []struct {
		name string
		raw  string
		err  string
	}{
		{"articles", `{"collection":"FactoryArticles"}`, ""},
		{"embeddings", `{"collection":"FactoryEmbeddings","vectorField":"/embedding"}`, ""},
		{"verbatim name", `{"collection":"Mixed_Case_123"}`, ""},
		{"escaped pointer", `{"collection":"Vectors","vectorField":"/a~1b/c~0d/0"}`, ""},
		{"empty token", `{"collection":"Vectors","vectorField":"/"}`, ""},
		{"missing name", `{}`, "collection must match"},
		{"lowercase", `{"collection":"articles"}`, "collection must match"},
		{"spaces", `{"collection":"Factory Articles"}`, "collection must match"},
		{"punctuation", `{"collection":"Factory-Articles"}`, "collection must match"},
		{"leading digit", `{"collection":"1Articles"}`, "collection must match"},
		{"non ASCII", `{"collection":"Artícles"}`, "collection must match"},
		{"trailing newline", `{"collection":"Articles\n"}`, "collection must match"},
		{"relative pointer", `{"collection":"Vectors","vectorField":"embedding"}`, "vectorField must be a JSON Pointer"},
		{"fragment pointer", `{"collection":"Vectors","vectorField":"#/embedding"}`, "vectorField must be a JSON Pointer"},
		{"bad escape", `{"collection":"Vectors","vectorField":"/a~2b"}`, "vectorField must be a JSON Pointer"},
		{"incomplete escape", `{"collection":"Vectors","vectorField":"/a~"}`, "vectorField must be a JSON Pointer"},
		{"unknown field", `{"collection":"FactoryArticles","deltaUpdates":false}`, `unknown field "deltaUpdates"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res, err := resolveResourceConfig(json.RawMessage(tt.raw))
			if tt.err != "" {
				require.ErrorContains(t, err, tt.err)
			} else {
				require.NoError(t, err)
				path, deltaUpdates, err := res.Parameters()
				require.NoError(t, err)
				require.Equal(t, []string{res.Collection}, path)
				require.True(t, deltaUpdates)
				require.Equal(t, res, res.WithDefaults(config{}))
			}
		})
	}
}

// TestValidate guards binding checks: field constraints, linked collections, duplicate targets,
// vectorField or vector size changes needing a new backfill, and clashing existing collections.
func TestValidate(t *testing.T) {
	d := newRestFixture(t).driver()
	req := &pm.Request_Validate{
		ConfigJson: json.RawMessage(`{"endpoint":"http://factory-weaviate:8080","apiKey":"made-up-key","hardDelete":true,"advanced":{"feature_flags":"allow_existing_tables_for_new_bindings"}}`),
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: json.RawMessage(`{"collection":"FactoryEmbeddings","vectorField":"/embedding"}`),
			Collection: pf.CollectionSpec{
				Name:            "factory/embeddings",
				Key:             []string{"/region", "/seq"},
				WriteSchemaJson: json.RawMessage(`{"type":"object","properties":{"region":{"type":"string"},"seq":{"type":"integer"},"canary":{"type":"string"},"embedding":{"type":"array","items":{"type":"number"}}}}`),
				Projections: []pf.Projection{
					{Field: "region", Ptr: "/region", IsPrimaryKey: true},
					{Field: "seq", Ptr: "/seq", IsPrimaryKey: true},
					{Field: "flow_document", Ptr: "", Inference: pf.Inference{Types: []string{"object"}}},
					{Field: "embedding", Ptr: "/embedding", Inference: pf.Inference{Types: []string{"array"}}},
					{Field: "canary", Ptr: "/canary", Inference: pf.Inference{Types: []string{"string"}}},
					{Field: "_meta/op", Ptr: "/_meta/op", Inference: pf.Inference{Types: []string{"string"}}},
				},
			},
		}},
	}

	// Keys and the root document are required; every other field is forbidden.
	resp, err := d.Validate(context.Background(), req)
	require.NoError(t, err)
	require.Len(t, resp.Bindings, 1)
	b := resp.Bindings[0]
	require.Equal(t, []string{"FactoryEmbeddings"}, b.ResourcePath)
	require.True(t, b.DeltaUpdates)
	require.False(t, b.CaseInsensitiveFields)

	constraints := make(map[string]pm.Response_Validated_Constraint_Type)
	for _, p := range b.ProjectionConstraints {
		constraints[p.Field] = p.Constraint.Type
		require.NotEmpty(t, p.Constraint.Reason)
	}
	require.Equal(t, map[string]pm.Response_Validated_Constraint_Type{
		"region":        pm.Response_Validated_Constraint_LOCATION_REQUIRED,
		"seq":           pm.Response_Validated_Constraint_LOCATION_REQUIRED,
		"flow_document": pm.Response_Validated_Constraint_LOCATION_REQUIRED,
		"embedding":     pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
		"canary":        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
		"_meta/op":      pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
	}, constraints)

	// A binding that names its collection by index into LinkedCollections
	// validates the same way, and a bad index is refused.
	linkedReq := *req
	linkedReq.LinkedCollections = []pf.CollectionSpec{req.Bindings[0].Collection}
	linkedReq.Bindings = []*pm.Request_Validate_Binding{{
		ResourceConfigJson: req.Bindings[0].ResourceConfigJson,
		CollectionIndex:    0,
	}}
	linkedResp, err := d.Validate(context.Background(), &linkedReq)
	require.NoError(t, err)
	require.Equal(t, resp, linkedResp)

	linkedReq.Bindings[0].CollectionIndex = 1
	_, err = d.Validate(context.Background(), &linkedReq)
	require.ErrorContains(t, err, "missing source collection")

	// A second binding without a vectorField.
	req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
		ResourceConfigJson: json.RawMessage(`{"collection":"FactoryArticles"}`),
		Collection:         req.Bindings[0].Collection,
	})
	resp, err = d.Validate(context.Background(), req)
	require.NoError(t, err)
	require.Len(t, resp.Bindings, 2)
	require.Equal(t, []string{"FactoryArticles"}, resp.Bindings[1].ResourcePath)
	require.True(t, resp.Bindings[1].DeltaUpdates)

	// Changing vectorField needs a backfill: the new binding's backfill count
	// must be higher than the last one's.
	last := &pf.MaterializationSpec_Binding{
		ResourcePath:       []string{"FactoryEmbeddings"},
		ResourceConfigJson: json.RawMessage(`{"collection":"FactoryEmbeddings","vectorField":"/embedding_v1"}`),
	}
	req.LastMaterialization = &pf.MaterializationSpec{Bindings: []*pf.MaterializationSpec_Binding{last}}
	_, err = d.Validate(context.Background(), req)
	require.ErrorContains(t, err, `collection "FactoryEmbeddings" cannot change vectorField without a backfill`)
	req.Bindings[0].Backfill = 1
	_, err = d.Validate(context.Background(), req)
	require.NoError(t, err)
	last.Backfill = 1
	req.Bindings[0].Backfill = 0
	_, err = d.Validate(context.Background(), req)
	require.ErrorContains(t, err, `collection "FactoryEmbeddings" cannot change vectorField without a backfill`)

	// Changing fixed vector dimensions (minItems == maxItems) also needs a backfill.
	last.Backfill = 0
	last.ResourceConfigJson = req.Bindings[0].ResourceConfigJson
	req.LastMaterialization.LinkedCollections = []pf.CollectionSpec{{WriteSchemaJson: json.RawMessage(embeddingsSchema)}}
	_, err = d.Validate(context.Background(), req)
	require.NoError(t, err, "only the previous schema declares fixed dimensions")
	req.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(embeddingsSchema,
		`"minItems":3,"maxItems":3`, `"minItems":4,"maxItems":4`, 1))
	_, err = d.Validate(context.Background(), req)
	require.ErrorContains(t, err, `collection "FactoryEmbeddings" cannot change vector dimensions without a backfill`)
	req.Bindings[0].Backfill = 1
	_, err = d.Validate(context.Background(), req)
	require.NoError(t, err)
	req.LastMaterialization = nil

	// Two bindings may not write to one Weaviate collection.
	req.Bindings = append(req.Bindings, req.Bindings[0])
	_, err = d.Validate(context.Background(), req)
	require.ErrorContains(t, err, `duplicate destination collection "FactoryEmbeddings"`)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = d.Validate(ctx, req)
	require.ErrorIs(t, err, context.Canceled)

	t.Run("new binding with incompatible existing collection", func(t *testing.T) {
		d, spec := newRestFixture(t).driver(), fixtureSpec(t)
		_, err := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
		require.NoError(t, err)

		b := spec.Bindings[0]
		collection := b.Collection
		collection.WriteSchemaJson = json.RawMessage(strings.Replace(articlesSchema,
			`"rank":{"type":"integer"}`, `"rank":{"type":"integer"},"population":{"type":"integer"}`, 1))
		_, err = d.Validate(t.Context(), &pm.Request_Validate{
			ConfigJson: spec.ConfigJson,
			Bindings: []*pm.Request_Validate_Binding{{
				ResourceConfigJson: b.ResourceConfigJson,
				Collection:         collection,
			}},
		})
		require.EqualError(t, err, `existing collection "FactoryArticles" is not compatible with this new binding, so drop it in Weaviate or change the source schema: property "details/population" is a new nested field; Weaviate cannot add nested fields reliably, so adding it requires a backfill of collection "FactoryArticles"`)
	})
}
