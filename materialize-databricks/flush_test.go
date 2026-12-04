package connector

import (
	"math"
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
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
