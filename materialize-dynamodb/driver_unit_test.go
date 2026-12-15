package connector

import (
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestSpec(t *testing.T) {
	t.Parallel()

	driver := driver{}
	response, err := driver.Spec(t.Context(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

func TestNormalizeTableName(t *testing.T) {
	for _, tt := range []struct {
		name    string
		input   string
		want    string
		wantErr error
	}{
		{
			name:    "not normalized",
			input:   ".-Som3_collectioN",
			want:    ".-Som3_collectioN",
			wantErr: nil,
		},
		{
			name:    "normalized",
			input:   "@hello \U0001f1f1\U0001f1ee",
			want:    "_hello___",
			wantErr: nil,
		},
		{
			name:    "too short",
			input:   "a",
			want:    "",
			wantErr: errors.New("table name 'a' is invalid: must contain at least 3 alphanumeric, dash ('-'), dot ('.'), or underscore ('_') characters"),
		},
		{
			name:    "empty input",
			input:   "",
			want:    "",
			wantErr: errors.New("table name '' is invalid: must contain at least 3 alphanumeric, dash ('-'), dot ('.'), or underscore ('_') characters"),
		},
		{
			name:    "truncated",
			input:   strings.Repeat("a", maxTableNameLength+1),
			want:    strings.Repeat("a", maxTableNameLength),
			wantErr: nil,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeTableName(tt.input)
			require.Equal(t, tt.wantErr, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestValidateTooManyKeys(t *testing.T) {
	var twoKeys = twoKeyCollection(t)
	var threeKeys = twoKeyCollection(t)
	threeKeys.Name = "key/three"
	threeKeys.Key = append(slices.Clone(threeKeys.Key), "/value")
	threeKeys.Projections = slices.Clone(threeKeys.Projections)
	var value = threeKeys.GetProjection("value")
	require.NotNil(t, value)
	value.IsPrimaryKey = true

	var wantErr = "cannot materialize collection 'key/three' because it has more than 2 keys (has 3 keys)"
	var second = json.RawMessage(`{"table":"too_many_keys_b"}`)

	t.Run("inline request", func(t *testing.T) {
		_, err := driver{}.Validate(t.Context(), tooManyKeysValidateReq(threeKeys))
		require.ErrorContains(t, err, wantErr)
	})

	t.Run("indirect request, binding 0", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, tooManyKeysValidateReq(threeKeys), second)
		_, err := driver{}.Validate(t.Context(), req)
		require.ErrorContains(t, err, wantErr)
	})

	t.Run("indirect request, binding 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, tooManyKeysValidateReq(twoKeys), second)
		req.LinkedCollections = append(req.LinkedCollections, threeKeys)
		req.Bindings[1].CollectionIndex = 1
		_, err := driver{}.Validate(t.Context(), req)
		require.ErrorContains(t, err, wantErr)
	})
}

// twoKeyCollection returns the shared boilerplate test collection that has a
// two-field key.
func twoKeyCollection(t *testing.T) pf.CollectionSpec {
	t.Helper()

	specBytes, err := os.ReadFile("../materialize-boilerplate/testdata/validate_apply_test_cases/generated_specs/key-change-group-by.flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(specBytes))
	require.Len(t, spec.Bindings[0].Collection.Key, 2)

	return spec.Bindings[0].Collection
}

// tooManyKeysValidateReq returns a single-binding inline Validate request on
// collection. Its endpoint config is empty, so validation fails before
// connecting if it gets past the key count check.
func tooManyKeysValidateReq(collection pf.CollectionSpec) *pm.Request_Validate {
	return &pm.Request_Validate{
		Name:          "acmeCo/too-many-keys",
		ConnectorType: pf.MaterializationSpec_IMAGE,
		ConfigJson:    json.RawMessage(`{}`),
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: json.RawMessage(`{"table":"too_many_keys_a"}`),
			Collection:         collection,
		}},
	}
}
