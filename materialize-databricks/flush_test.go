package connector

import (
	"math"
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
			var d = &transactor{
				bindings:               []*binding{{target: sql.Table{}, inferredDeletesSQL: "DELETE"}},
				state:                  boilerplate.NewShardedState[*stateItem](0, math.MaxUint32, nil),
				inferredDeletesEnabled: sql.InferredDeletesEnabled(flags),
			}
			require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, d.inferredDeletes)
		})
	}
}

func TestFlushNonPrimary(t *testing.T) {
	var d = &transactor{
		bindings:               []*binding{{target: sql.Table{}, inferredDeletesSQL: "DELETE"}},
		state:                  boilerplate.NewShardedState[*stateItem](1, math.MaxUint32, nil),
		inferredDeletesEnabled: true,
	}
	require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: time.Now()}))
	require.Nil(t, d.inferredDeletes)
}

func TestFlushDeltaUpdatesExempt(t *testing.T) {
	var d = &transactor{
		bindings:               []*binding{{target: sql.Table{TableShape: sql.TableShape{DeltaUpdates: true}}, inferredDeletesSQL: "DELETE"}},
		state:                  boilerplate.NewShardedState[*stateItem](0, math.MaxUint32, nil),
		inferredDeletesEnabled: true,
	}
	require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: time.Now()}))
	require.Equal(t, map[int]time.Time{}, d.inferredDeletes)
}

func TestFlushNoPublishedAtColumn(t *testing.T) {
	var d = &transactor{
		bindings:               []*binding{{target: sql.Table{}, inferredDeletesSQL: ""}},
		state:                  boilerplate.NewShardedState[*stateItem](0, math.MaxUint32, nil),
		inferredDeletesEnabled: true,
	}
	require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: time.Now()}))
	require.Equal(t, map[int]time.Time{}, d.inferredDeletes)
}

func TestSetupInferredDeletes(t *testing.T) {
	var published = sql.Column{
		Identifier: "flow_published_at",
		Projection: sql.Projection{Projection: pf.Projection{
			Field:     "flow_published_at",
			Ptr:       "/_meta/uuid",
			Inference: pf.Inference{String_: &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}},
		}},
	}
	var op = sql.Column{
		Identifier: "_meta_op",
		Projection: sql.Projection{Projection: pf.Projection{
			Field:     "_meta/op",
			Ptr:       "/_meta/op",
			Inference: pf.Inference{Types: []string{"string"}},
		}},
	}

	for _, tc := range []struct {
		name       string
		values     []sql.Column
		hardDelete bool
		want       string
		wantErr    string
	}{
		{
			name:       "hard delete",
			values:     []sql.Column{published, op},
			hardDelete: true,
			want:       "DELETE FROM the_table WHERE flow_published_at < ?;",
		},
		{
			name:   "soft delete",
			values: []sql.Column{published, op},
			want:   "UPDATE the_table SET _meta_op = 'd' WHERE flow_published_at < ? AND _meta_op IS DISTINCT FROM 'd';",
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []sql.Column{published},
			hardDelete: true,
			want:       "DELETE FROM the_table WHERE flow_published_at < ?;",
		},
		{
			name:    "soft delete without _meta/op",
			values:  []sql.Column{published},
			wantErr: "the binding excludes the _meta/op field, which must be included to apply inferred deletes as soft deletes",
		},
		{
			name:       "published at excluded",
			values:     []sql.Column{op},
			hardDelete: true,
			wantErr:    "the binding excludes the flow_published_at field, which must be included to apply inferred deletes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := setupInferredDeletes(sql.Table{Identifier: "the_table", Values: tc.values}, tc.hardDelete)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
