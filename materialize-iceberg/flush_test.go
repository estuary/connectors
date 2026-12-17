package connector

import (
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

func TestFlushFeatureFlags(t *testing.T) {
	var boundary = time.Date(2026, 9, 29, 0, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		flags string
		want  map[int]time.Time
	}{
		{flags: "", want: map[int]time.Time{0: boundary}},
		{flags: "no_inferred_deletes", want: map[int]time.Time{}},
		{flags: "retain_existing_data_on_backfill", want: map[int]time.Time{}},
	} {
		t.Run(tc.flags, func(t *testing.T) {
			var flags = common.ResolveFlags(tc.flags, featureFlagDefaults, common.CreatedAt{})
			var tr = &transactor{
				bindings: []binding{{
					Mapped: &boilerplate.MappedBinding[config, resource, mapped]{},
					publishedAtColumn: &boilerplate.MappedProjection[mapped]{
						Mapped: mapped{Name: "flow_published_at"},
					},
				}},
				inferredDeletesEnabled: sql.InferredDeletesEnabled(flags),
			}
			require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, tr.inferredDeletes)
		})
	}
}

func TestFlushInferredDeletesReason(t *testing.T) {
	var tr = &transactor{
		bindings: []binding{{
			Mapped:                &boilerplate.MappedBinding[config, resource, mapped]{},
			inferredDeletesReason: boilerplate.ErrMetaOpExcluded,
		}},
		inferredDeletesEnabled: true,
	}
	require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: time.Now()}))
	require.Equal(t, map[int]time.Time{}, tr.inferredDeletes)
}

func TestSetupInferredDeletes(t *testing.T) {
	var projection = func(field, ptr string, types []string, str *pf.Inference_String) boilerplate.MappedProjection[mapped] {
		return boilerplate.MappedProjection[mapped]{
			Projection: boilerplate.Projection{Projection: pf.Projection{
				Field:     field,
				Ptr:       ptr,
				Inference: pf.Inference{Types: types, String_: str},
			}},
			Mapped: mapped{Name: field},
		}
	}
	var str = []string{"string"}
	var published = projection("flow_published_at", "/_meta/uuid", str, &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"})
	var op = projection("_meta/op", "/_meta/op", str, nil)

	for _, tc := range []struct {
		name       string
		values     []boilerplate.MappedProjection[mapped]
		hardDelete bool
		wantPub    string
		wantOp     string
		wantErr    string
	}{
		{
			name:       "hard delete",
			values:     []boilerplate.MappedProjection[mapped]{published, op},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete",
			values:  []boilerplate.MappedProjection[mapped]{published, op},
			wantPub: "flow_published_at",
			wantOp:  "_meta/op",
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []boilerplate.MappedProjection[mapped]{published},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete without _meta/op",
			values:  []boilerplate.MappedProjection[mapped]{published},
			wantErr: boilerplate.ErrMetaOpExcluded.Error(),
		},
		{
			name:       "published at excluded",
			values:     []boilerplate.MappedProjection[mapped]{op},
			hardDelete: true,
			wantErr:    boilerplate.ErrPublishedAtExcluded.Error(),
		},
		{
			name:    "_meta/op not a string",
			values:  []boilerplate.MappedProjection[mapped]{published, projection("_meta/op", "/_meta/op", []string{"integer"}, nil)},
			wantErr: `field "_meta/op" projects /_meta/op with the types ["integer"], where a string is required`,
		},
		{
			name:    "later qualifying _meta/op wins over earlier mismatch",
			values:  []boilerplate.MappedProjection[mapped]{published, projection("custom", "/_meta/op", []string{"integer"}, nil), op},
			wantPub: "flow_published_at",
			wantOp:  "_meta/op",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mb = boilerplate.MappedBinding[config, resource, mapped]{Values: tc.values}
			pub, op, err := setupInferredDeletes(&mb, tc.hardDelete)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, pub)
				require.Nil(t, op)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantPub, pub.Field)
			if tc.wantOp == "" {
				require.Nil(t, op)
			} else {
				require.Equal(t, tc.wantOp, op.Field)
			}
		})
	}
}
