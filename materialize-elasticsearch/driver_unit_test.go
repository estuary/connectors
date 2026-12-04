package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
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
