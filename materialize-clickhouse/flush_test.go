package connector

import (
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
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
			var b = &binding{target: sql.Table{}}
			b.inferredDeletes.applySQL = "DELETE"
			var d = &transactor{
				bindings:               []*binding{b},
				inferredDeletesEnabled: sql.InferredDeletesEnabled(flags),
			}
			require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, d.inferredDeletes)
		})
	}
}

func TestSetupInferredDeletes(t *testing.T) {
	var dialect = clickHouseDialect(testConfig().Database)
	var id = sql.Projection{Projection: pf.Projection{
		Field:     "id",
		Inference: pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST},
	}}
	var published = sql.Projection{Projection: pf.Projection{
		Field: "flow_published_at",
		Ptr:   "/_meta/uuid",
		Inference: pf.Inference{
			Types:   []string{"string"},
			Exists:  pf.Inference_MUST,
			String_: &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"},
		},
	}}
	var op = sql.Projection{Projection: pf.Projection{
		Field:     "_meta/op",
		Ptr:       "/_meta/op",
		Inference: pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST},
	}}

	for _, tc := range []struct {
		name       string
		values     []sql.Projection
		hardDelete bool
		wantCount  string
		wantApply  string
		wantErr    string
	}{
		{
			name:       "hard delete",
			values:     []sql.Projection{published, op},
			hardDelete: true,
			wantCount:  "SELECT count() FROM the_table FINAL WHERE flow_published_at < toDateTime64(?, 6, 'UTC') SETTINGS select_sequential_consistency = 1;",
			wantApply:  "DELETE FROM the_table WHERE flow_published_at < toDateTime64(?, 6, 'UTC');",
		},
		{
			name:      "soft delete",
			values:    []sql.Projection{published, op},
			wantCount: "SELECT count() FROM the_table FINAL WHERE flow_published_at < toDateTime64(?, 6, 'UTC') AND (`_meta/op` IS NULL OR `_meta/op` != 'd') SETTINGS select_sequential_consistency = 1;",
			wantApply: "ALTER TABLE the_table UPDATE `_meta/op` = 'd' WHERE flow_published_at < toDateTime64(?, 6, 'UTC') AND (`_meta/op` IS NULL OR `_meta/op` != 'd') SETTINGS mutations_sync = 1;",
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []sql.Projection{published},
			hardDelete: true,
			wantCount:  "SELECT count() FROM the_table FINAL WHERE flow_published_at < toDateTime64(?, 6, 'UTC') SETTINGS select_sequential_consistency = 1;",
			wantApply:  "DELETE FROM the_table WHERE flow_published_at < toDateTime64(?, 6, 'UTC');",
		},
		{
			name:    "soft delete without _meta/op",
			values:  []sql.Projection{published},
			wantErr: "the binding excludes the _meta/op field, which must be included to apply inferred deletes as soft deletes",
		},
		{
			name:       "published at excluded",
			values:     []sql.Projection{op},
			hardDelete: true,
			wantErr:    "the binding excludes the flow_published_at field, which must be included to apply inferred deletes",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			table, err := sql.ResolveTable(sql.TableShape{
				Path:   sql.TablePath{"the_table"},
				Keys:   []sql.Projection{id},
				Values: tc.values,
			}, dialect)
			require.NoError(t, err)

			countSQL, applySQL, err := setupInferredDeletes(table, tc.hardDelete)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Empty(t, countSQL)
				require.Empty(t, applySQL)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantCount, countSQL)
			require.Equal(t, tc.wantApply, applySQL)
		})
	}
}
