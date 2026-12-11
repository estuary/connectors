package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestSpecification(t *testing.T) {
	driver := driver{}
	response, err := driver.Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

func TestNormalizeIndexName(t *testing.T) {
	for _, tt := range []struct {
		name       string
		byteLength int
		input      string
		want       string
	}{
		{
			name:       "not normalized",
			byteLength: maxByteLength,
			input:      "some_collection",
			want:       "some_collection",
		},
		{
			name:       "dots",
			byteLength: maxByteLength,
			input:      ".some..collection",
			want:       "some..collection",
		},
		{
			name:       "normalized characters",
			byteLength: maxByteLength,
			input:      `??weird*<"\/,|>?:#index`,
			want:       "weird___________index",
		},
		{
			name:       "capitalized",
			byteLength: maxByteLength,
			input:      "SomeCollection",
			want:       "somecollection",
		},
		{
			name:       "strip prefixes",
			byteLength: maxByteLength,
			input:      "-_.collection",
			want:       "collection",
		},
		{
			name:       "truncate Ascii",
			byteLength: 3,
			input:      "__aaaa",
			want:       "aaa",
		},
		{
			name:       "truncate UTF-8",
			byteLength: 10,
			input:      "__中文内码",
			want:       "中文内",
		},
		{
			name:       "empty input",
			byteLength: maxByteLength,
			input:      "",
			want:       "",
		},
		{
			name:       "no valid characters",
			byteLength: maxByteLength,
			input:      "._-",
			want:       "",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, normalizeIndexName(tt.input, tt.byteLength))
		})
	}
}

func TestValidateRoutingField(t *testing.T) {
	var routing = json.RawMessage(`{"routing":true}`)

	var keyFields, valueFields []string
	for _, p := range routingValidateReq(t).Bindings[0].Collection.Projections {
		if p.IsPrimaryKey {
			keyFields = append(keyFields, p.Field)
		} else {
			valueFields = append(valueFields, p.Field)
		}
	}
	require.Len(t, keyFields, 2)

	for _, tt := range []struct {
		name    string
		fields  map[string]json.RawMessage
		wantErr string
	}{
		{
			name:    "non-key field",
			fields:  map[string]json.RawMessage{valueFields[0]: routing},
			wantErr: fmt.Sprintf("routing field %q must be part of the key", valueFields[0]),
		},
		{
			name:    "two key fields",
			fields:  map[string]json.RawMessage{keyFields[0]: routing, keyFields[1]: routing},
			wantErr: fmt.Sprintf("only one field can be configured for routing, found: %q and %q", keyFields[0], keyFields[1]),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("inline request", func(t *testing.T) {
				var req = routingValidateReq(t)
				req.Bindings[0].FieldConfigJsonMap = tt.fields
				_, err := driver{}.Validate(t.Context(), req)
				require.ErrorContains(t, err, tt.wantErr)
			})

			for i := range 2 {
				t.Run(fmt.Sprintf("indirect request, binding %d", i), func(t *testing.T) {
					var req = testutil.IndirectValidateReq(t, routingValidateReq(t), json.RawMessage(`{"index":"routing_b"}`))
					req.Bindings[i].FieldConfigJsonMap = tt.fields
					_, err := driver{}.Validate(t.Context(), req)
					require.ErrorContains(t, err, tt.wantErr)
				})
			}
		})
	}
}

// routingValidateReq returns a single-binding inline Validate request, with no
// field configuration, on the shared boilerplate test collection that has a
// two-field key. Its endpoint config is empty, so validation fails before
// connecting if it gets past the routing field check.
func routingValidateReq(t *testing.T) *pm.Request_Validate {
	t.Helper()

	specBytes, err := os.ReadFile("../materialize-boilerplate/testdata/validate_apply_test_cases/generated_specs/challenging-fields.flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(specBytes))

	return &pm.Request_Validate{
		Name:          spec.Name,
		ConnectorType: pf.MaterializationSpec_IMAGE,
		ConfigJson:    json.RawMessage(`{}`),
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: json.RawMessage(`{"index":"routing_a"}`),
			Collection:         spec.Bindings[0].Collection,
		}},
	}
}

func TestFindMetaOpField(t *testing.T) {
	var projection = func(field, ptr string, types []string, str *pf.Inference_String, mapped elasticPropertyType) boilerplate.MappedProjection[property] {
		return boilerplate.MappedProjection[property]{
			Projection: boilerplate.Projection{
				Projection: pf.Projection{
					Field:     field,
					Ptr:       ptr,
					Inference: pf.Inference{Types: types, String_: str},
				},
			},
			Mapped: property{Type: mapped},
		}
	}
	var str = []string{"string"}

	for _, tc := range []struct {
		name    string
		values  []boilerplate.MappedProjection[property]
		field   string
		wantErr string
	}{
		{
			name:   "text mapping",
			values: []boilerplate.MappedProjection[property]{projection("other", "/other", str, nil, elasticTypeText), projection("_meta/op", "/_meta/op", str, nil, elasticTypeText)},
			field:  "_meta/op",
		},
		{
			name:   "keyword mapping",
			values: []boilerplate.MappedProjection[property]{projection("_meta/op", "/_meta/op", str, nil, elasticTypeKeyword)},
			field:  "_meta/op",
		},
		{
			name:   "translated field name",
			values: []boilerplate.MappedProjection[property]{projection("meta.op", "/_meta/op", str, nil, elasticTypeText)},
			field:  "meta_op",
		},
		{
			name:    "field excluded",
			values:  []boilerplate.MappedProjection[property]{projection("other", "/other", str, nil, elasticTypeText)},
			wantErr: boilerplate.ErrMetaOpExcluded.Error(),
		},
		{
			name:    "not a string",
			values:  []boilerplate.MappedProjection[property]{projection("_meta/op", "/_meta/op", []string{"integer"}, nil, elasticTypeLong)},
			wantErr: `field "_meta/op" projects /_meta/op with the types ["integer"], where a string is required`,
		},
		{
			name:    "unexpected mapping",
			values:  []boilerplate.MappedProjection[property]{projection("_meta/op", "/_meta/op", str, nil, elasticTypeFlattened)},
			wantErr: `field "_meta/op" is mapped as type "flattened", where a "text" or "keyword" mapping is required`,
		},
		{
			name:   "later qualifying field wins over earlier mismatch",
			values: []boilerplate.MappedProjection[property]{projection("custom", "/_meta/op", []string{"integer"}, nil, elasticTypeLong), projection("_meta/op", "/_meta/op", str, nil, elasticTypeText)},
			field:  "_meta/op",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field, err := findMetaOpField(tc.values)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Empty(t, field)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.field, field)
		})
	}
}

func TestSetupInferredDeletes(t *testing.T) {
	var published = boilerplate.MappedProjection[property]{
		Projection: boilerplate.Projection{Projection: pf.Projection{
			Field:     "flow_published_at",
			Ptr:       "/_meta/uuid",
			Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}},
		}},
		Mapped: property{Type: elasticTypeDate},
	}
	var op = boilerplate.MappedProjection[property]{
		Projection: boilerplate.Projection{Projection: pf.Projection{
			Field:     "_meta/op",
			Ptr:       "/_meta/op",
			Inference: pf.Inference{Types: []string{"string"}},
		}},
		Mapped: property{Type: elasticTypeText},
	}

	for _, tc := range []struct {
		name       string
		values     []boilerplate.MappedProjection[property]
		hardDelete bool
		wantPub    string
		wantOp     string
		wantErr    error
	}{
		{
			name:       "hard delete",
			values:     []boilerplate.MappedProjection[property]{published, op},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete",
			values:  []boilerplate.MappedProjection[property]{published, op},
			wantPub: "flow_published_at",
			wantOp:  "_meta/op",
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []boilerplate.MappedProjection[property]{published},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete without _meta/op",
			values:  []boilerplate.MappedProjection[property]{published},
			wantErr: boilerplate.ErrMetaOpExcluded,
		},
		{
			name:    "published at excluded",
			values:  []boilerplate.MappedProjection[property]{op},
			wantErr: boilerplate.ErrPublishedAtExcluded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pubField, opField, err := setupInferredDeletes(tc.values, tc.hardDelete)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantPub, pubField)
			require.Equal(t, tc.wantOp, opField)
		})
	}
}
