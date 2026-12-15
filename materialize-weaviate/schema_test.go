package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
)

func classPropertyTypes(class *models.Class) map[string][]string {
	types := make(map[string][]string)
	var nested func(string, []*models.NestedProperty)
	nested = func(path string, properties []*models.NestedProperty) {
		for _, property := range properties {
			name := path + "/" + property.Name
			types[name] = property.DataType
			nested(name, property.NestedProperties)
		}
	}
	for _, property := range class.Properties {
		types[property.Name] = property.DataType
		nested(property.Name, property.NestedProperties)
	}
	return types
}

// TestClassSchema guards the Weaviate class built from a collection schema: property types, no
// vectorizer, a skipped index without a vector field, and cosine distance plus dimensions with one.
func TestClassSchema(t *testing.T) {
	res := resource{Collection: "Articles"}
	schema, err := collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(articlesSchema)}, res)
	require.NoError(t, err)
	raw, err := json.Marshal(schema.class(res))
	require.NoError(t, err)
	var actual map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &actual))
	require.JSONEq(t, `[{"name":"active","dataType":["boolean"]},{"name":"canary","dataType":["text"]},{"name":"details","dataType":["object"],"nestedProperties":[{"name":"city","dataType":["text"]},{"name":"rank","dataType":["int"]}]},{"name":"doc_key","dataType":["int"]},{"name":"note","dataType":["text"]},{"name":"title","dataType":["text"]}]`, string(actual["properties"]))
	require.JSONEq(t, `{"skip":true}`, string(actual["vectorIndexConfig"]))
	require.JSONEq(t, `{"factor":1,"asyncEnabled":false}`, string(actual["replicationConfig"]))
	require.Equal(t, `"none"`, string(actual["vectorizer"]))
	require.Equal(t, `"hnsw"`, string(actual["vectorIndexType"]))

	res.VectorField = "/embedding"
	schema, err = collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(embeddingsSchema)}, res)
	require.NoError(t, err)
	require.Equal(t, 3, schema.atPointer(res.VectorField).dimensions)
	require.Equal(t, map[string]any{"distance": "cosine"}, schema.class(res).VectorIndexConfig)
}

// TestPropertyTypesAndValues guards the JSON-to-Weaviate type mapping and document conversion:
// nulls and top-level _meta are dropped, nested _meta is kept, mismatched values are rejected.
func TestPropertyTypesAndValues(t *testing.T) {
	res := resource{Collection: "Documents"}
	schema, err := collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(`{
		"type":"object","properties":{
			"_meta":{}, "nothing":{"type":"null"}, "camelCase":{"type":["null","string"]},
			"texts":{"type":"array","items":{"type":"string"}},
			"ints":{"type":"array","items":{"type":"integer"}},
			"numbers":{"type":"array","items":{"type":"number"}},
			"bools":{"type":"array","items":{"type":"boolean"}},
			"objects":{"type":"array","items":{"type":"object","properties":{
				"child":{"type":"object","properties":{"flag":{"type":"boolean"},"note":{"type":["null","string"]}}},
				"_meta":{"type":"string"}}}}
		}}`)}, res)
	require.NoError(t, err)
	types := make(map[string]string)
	for _, property := range schema.class(res).Properties {
		types[property.Name] = property.DataType[0]
	}
	require.Equal(t, map[string]string{"camelCase": "text", "texts": "text[]", "ints": "int[]", "numbers": "number[]", "bools": "boolean[]", "objects": "object[]"}, types)
	b := binding{resource: res, schema: schema}
	object, err := b.object(objectID(res.Collection, tuple.Tuple{int64(1)}.Pack()), json.RawMessage(`{
		"_meta":{"op":"u"},"nothing":null,"camelCase":null,"texts":["one","two"],"ints":[1,9223372036854775807],
		"numbers":[0.25,0.5],"bools":[true,false],"objects":[{"_meta":"business field","child":{"flag":true,"note":null}}]}`))
	require.NoError(t, err)
	raw, err := json.Marshal(object.Properties)
	require.NoError(t, err)
	require.JSONEq(t, `{"texts":["one","two"],"ints":[1,9223372036854775807],"numbers":[0.25,0.5],"bools":[true,false],"objects":[{"_meta":"business field","child":{"flag":true}}]}`, string(raw))
	for _, doc := range []string{
		`{"undeclared":null}`, `{"ints":[1,"two"]}`, `{"bools":[null]}`, `{"ints":[1.5]}`,
		`{"objects":[{"child":{"missing":1}}]}`, `{"nothing":"not null"}`, `{"texts":"not an array"}`,
	} {
		_, err := b.object("", json.RawMessage(doc))
		require.Error(t, err, doc)
	}
}

// TestInvalidPropertySchemas guards that reserved or invalid property names, and field schemas
// Weaviate cannot store (mixed types, untyped, nested arrays, empty objects), are rejected.
func TestInvalidPropertySchemas(t *testing.T) {
	for _, name := range []string{"id", "_id", "_additional", "Uppercase", "contains space", "with-dash", "7start", "café", ""} {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(map[string]any{"type": "object", "properties": map[string]any{name: map[string]any{"type": "string"}}})
			require.NoError(t, err)
			_, err = collectionSchema(pf.CollectionSpec{WriteSchemaJson: raw}, resource{Collection: "Articles"})
			require.ErrorContains(t, err, "invalid or reserved property name")
		})
	}
	for _, property := range []string{
		`{"type":["integer","string"]}`, `{}`, `{"type":"array","items":[{"type":"number"},{"type":"string"}]}`,
		`{"type":"array","items":{"type":"array","items":{"type":"number"}}}`, `{"type":"object"}`,
		`{"type":"object","properties":{"id":{"type":"integer"}}}`,
	} {
		_, err := collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(`{"type":"object","properties":{"field":` + property + `}}`)}, resource{Collection: "Articles"})
		require.Error(t, err, property)
	}
}

// TestSuppliedVectors guards that supplied vectors must be finite numbers of the expected length,
// that the length stays fixed across documents, and that the vector field selects a number array.
func TestSuppliedVectors(t *testing.T) {
	res := resource{Collection: "Vectors", VectorField: "/embedding"}
	schema, err := collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(embeddingsSchema)}, res)
	require.NoError(t, err)
	b := binding{resource: res, schema: schema, dimensions: 3}
	for _, doc := range []string{
		`{}`, `{"embedding":null}`, `{"embedding":[]}`, `{"embedding":"vector"}`, `{"embedding":[1,2]}`,
		`{"embedding":[1,"2",3]}`, `{"embedding":[1,null,3]}`, `{"embedding":[1,1e40,3]}`, `{"embedding":[1,1e400,3]}`,
	} {
		_, err := b.object("", json.RawMessage(doc))
		require.Error(t, err, doc)
	}
	for _, number := range []string{"NaN", "+Inf", "-Inf"} {
		_, err := suppliedVector([]any{json.Number(number)})
		require.Error(t, err)
	}
	b.dimensions = 0
	_, err = b.object("", json.RawMessage(`{"embedding":[0.25,0.5,0.75]}`))
	require.NoError(t, err)
	_, err = b.object("", json.RawMessage(`{"embedding":[0.25,0.5]}`))
	require.ErrorContains(t, err, "dimensions changed")

	res.VectorField = "/missing"
	_, err = collectionSchema(pf.CollectionSpec{WriteSchemaJson: json.RawMessage(embeddingsSchema)}, res)
	require.ErrorContains(t, err, "must select an array of numbers")
	require.Equal(t, json.Number("1"), pointerValue(map[string]any{"a/b": map[string]any{"c~d": []any{json.Number("1")}}}, "/a~1b/c~0d/0"))
}

// TestNestedUpdates guards that nested fields keep their exact type and that a new nested field
// fails with a backfill error, since Weaviate cannot add nested fields reliably.
func TestNestedUpdates(t *testing.T) {
	field := func(name, dataType string, children ...*models.NestedProperty) *models.NestedProperty {
		return &models.NestedProperty{Name: name, DataType: []string{dataType}, NestedProperties: children}
	}
	backfillError := func(path string) string {
		return fmt.Sprintf("property %q is a new nested field; Weaviate cannot add nested fields reliably, so adding it requires a backfill of collection %q", path, "Articles")
	}
	for _, tc := range []struct {
		name     string
		existing *models.NestedProperty
		desired  *models.NestedProperty
		err      string
	}{
		{"existing integer", field("count", "int"), field("count", "int"), ""},
		{"existing number array", field("counts", "number[]"), field("counts", "number[]"), ""},
		{"number to integer", field("count", "number"), field("count", "int"), `property "details/count" has incompatible type [number] (expected [int])`},
		{"number array to integer array", field("counts", "number[]"), field("counts", "int[]"), `property "details/counts" has incompatible type [number[]] (expected [int[]])`},
		{"integer to number", field("count", "int"), field("count", "number"), `property "details/count" has incompatible type [int] (expected [number])`},
		{"inferred date", field("label", "date"), field("label", "text"), `property "details/label" has incompatible type [date] (expected [text])`},
		{"new integer", nil, field("count", "int"), backfillError("details/count")},
		{"new boolean", nil, field("active", "boolean"), backfillError("details/active")},
		{"new object array", nil, field("items", "object[]", field("counts", "int[]")), backfillError("details/items")},
		{"new string", nil, field("label", "text"), backfillError("details/label")},
		{"new object", nil, field("address", "object", field("city", "text")), backfillError("details/address")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var existing []*models.NestedProperty
			if tc.existing != nil {
				existing = append(existing, tc.existing)
			}
			err := nestedUpdates(existing, []*models.NestedProperty{tc.desired}, "details", "Articles")
			if tc.err != "" {
				require.EqualError(t, err, tc.err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestApplyLifecycle guards Apply across schema changes: new top-level fields are added in place,
// incompatible types and vector settings fail, and a backfill drops the class and its objects.
func TestApplyLifecycle(t *testing.T) {
	ctx := context.Background()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tr := openFixture(t, d, spec)
	require.NoError(t, storeDocuments(ctx, tr, storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"title":"Keep me"}`, false)))

	updated := fixtureSpec(t)
	updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(
		articlesSchema, `"properties":{`, `"properties":{"newField":{"type":"string"},`, 1))
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
	require.NoError(t, err)
	require.Contains(t, fixture.calls, "POST /v1/schema/FactoryArticles/properties")
	require.Equal(t, []string{"text"}, classPropertyTypes(fixture.classes["FactoryArticles"])["newField"])
	require.Len(t, fixture.objects, 1)
	response, err := d.Apply(ctx, &pm.Request_Apply{Materialization: updated})
	require.NoError(t, err)
	require.Empty(t, response.ActionDescription)

	updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(articlesSchema, `"city":{"type":"string"}`, `"city":{"type":"integer"}`, 1))
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
	require.ErrorContains(t, err, "incompatible type")
	require.Len(t, fixture.objects, 1)

	updated = fixtureSpec(t)
	updated.Bindings[1].ResourceConfigJson = json.RawMessage(`{"collection":"FactoryEmbeddings"}`)
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated})
	require.ErrorContains(t, err, "incompatible vector settings")

	updated = fixtureSpec(t)
	updated.Bindings[0].Backfill++
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
	require.NoError(t, err)
	require.Empty(t, fixture.objects)
	require.Contains(t, fixture.calls, "DELETE /v1/schema/FactoryArticles")
}

// TestApplyNestedProperties guards that a new nested field is refused by Validate, Apply and Store
// with a backfill error, and that only schema reads reach Weaviate, leaving classes and data as is.
func TestApplyNestedProperties(t *testing.T) {
	for _, tc := range []struct {
		name, schema, before, fieldPath string
	}{
		{"object", `{"type":"object","properties":{"city":{"type":"string"}}}`,
			`{"city":"Lima"}`, "details/population"},
		{"nested object", `{"type":"object","properties":{"address":{"type":"object","properties":{"city":{"type":"string"}}}}}`,
			`{"address":{"city":"Lima"}}`, "details/address/population"},
		{"object array", `{"type":"array","items":{"type":"object","properties":{"city":{"type":"string"}}}}`,
			`[{"city":"Lima"}]`, "details/population"},
		{"nested object array", `{"type":"object","properties":{"addresses":{"type":"array","items":{"type":"object","properties":{"city":{"type":"string"}}}}}}`,
			`{"addresses":[{"city":"Lima"}]}`, "details/addresses/population"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			fixture, spec := newRestFixture(t), fixtureSpec(t)
			schema := `{"type":"object","properties":{"doc_key":{"type":"integer"},"details":` + tc.schema + `}}`
			spec.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(schema)
			d := fixture.driver()
			_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
			require.NoError(t, err)
			tr := openFixture(t, d, spec)
			require.NoError(t, storeDocuments(ctx, tr,
				storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"details":`+tc.before+`}`, false)))
			beforeClasses, err := json.Marshal(fixture.classes)
			require.NoError(t, err)
			beforeObjects, err := json.Marshal(fixture.objects)
			require.NoError(t, err)
			fixture.calls = nil

			updated := fixtureSpec(t)
			updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(schema,
				`"city":{"type":"string"}`, `"city":{"type":"string"},"population":{"type":"integer"}`, 1))
			validation := &pm.Request_Validate{ConfigJson: updated.ConfigJson, LastMaterialization: spec}
			for _, b := range updated.Bindings {
				validation.Bindings = append(validation.Bindings, &pm.Request_Validate_Binding{Collection: b.Collection, ResourceConfigJson: b.ResourceConfigJson})
			}
			wantErr := fmt.Sprintf("property %q is a new nested field; Weaviate cannot add nested fields reliably, so adding it requires a backfill of collection %q", tc.fieldPath, "FactoryArticles")
			_, err = d.Validate(ctx, validation)
			require.ErrorContains(t, err, wantErr)
			_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
			require.ErrorContains(t, err, wantErr)
			tr = openFixture(t, d, updated)
			require.ErrorContains(t, storeDocuments(ctx, tr, storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1}`, false)), wantErr)
			for _, call := range fixture.calls {
				require.True(t, strings.HasPrefix(call, "GET /v1/schema/"), call)
			}
			afterClasses, err := json.Marshal(fixture.classes)
			require.NoError(t, err)
			afterObjects, err := json.Marshal(fixture.objects)
			require.NoError(t, err)
			require.JSONEq(t, string(beforeClasses), string(afterClasses))
			require.JSONEq(t, string(beforeObjects), string(afterObjects))
		})
	}
}

// TestApplyPropertyConflict guards that a failed property add (422 conflict) leaves the class and
// objects untouched even on retry, and that only an explicit backfill recreates the collection.
func TestApplyPropertyConflict(t *testing.T) {
	ctx := t.Context()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tr := openFixture(t, d, spec)
	require.NoError(t, storeDocuments(ctx, tr,
		storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"details":{"city":"Oslo","rank":3}}`, false),
		storeRequest(1, tuple.Tuple{"eu", int64(7)}, `{"region":"eu","seq":7,"embedding":[0.125,0.25,0.5]}`, false),
	))
	beforeClasses, err := json.Marshal(fixture.classes)
	require.NoError(t, err)
	beforeObjects, err := json.Marshal(fixture.objects)
	require.NoError(t, err)

	updated := fixtureSpec(t)
	updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(
		articlesSchema, `"properties":{`, `"properties":{"newField":{"type":"string"},`, 1))
	// Top-level schema writes can still conflict, including on retry.
	fixture.propertyError = fmt.Sprintf("class %q: conflict for property %q: already in use or provided multiple times", "FactoryArticles", "newField")
	for range 2 {
		_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
		require.ErrorContains(t, err, `adding property "newField": status code: 422`)
		require.ErrorContains(t, err, "already in use or provided multiple times")
		afterClasses, err := json.Marshal(fixture.classes)
		require.NoError(t, err)
		afterObjects, err := json.Marshal(fixture.objects)
		require.NoError(t, err)
		require.JSONEq(t, string(beforeClasses), string(afterClasses))
		require.JSONEq(t, string(beforeObjects), string(afterObjects))
	}
	require.NotContains(t, fixture.calls, "DELETE /v1/schema/FactoryArticles")

	// Only an explicit backfill may recreate the collection after this failure.
	updated.Bindings[0].Backfill++
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec})
	require.NoError(t, err)
	require.Len(t, fixture.objects, 1)
	require.Contains(t, fixture.objects, "FactoryEmbeddings/003f9948-7618-5a62-9f0a-1e9f91a10b67")
	want, err := collectionSchema(updated.Bindings[0].Collection, resource{Collection: "FactoryArticles"})
	require.NoError(t, err)
	additions, err := classUpdates(fixture.classes["FactoryArticles"], want.class(resource{Collection: "FactoryArticles"}))
	require.NoError(t, err)
	require.Empty(t, additions)
	require.Equal(t, classPropertyTypes(want.class(resource{Collection: "FactoryArticles"})), classPropertyTypes(fixture.classes["FactoryArticles"]))
}

// TestLinkedSpecifications guards that bindings pointing at linked collections by index still
// apply and open, without mutating the caller's specification.
func TestLinkedSpecifications(t *testing.T) {
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	for i, binding := range spec.Bindings {
		spec.LinkedCollections = append(spec.LinkedCollections, binding.Collection)
		binding.Collection, binding.CollectionIndex = pf.CollectionSpec{}, uint32(i)
	}
	d := fixture.driver()
	_, err := d.Apply(context.Background(), &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	openFixture(t, d, spec)
	require.Len(t, spec.LinkedCollections, 2)
	require.Empty(t, spec.Bindings[0].Collection.Name, "do not mutate caller's specification")
}
