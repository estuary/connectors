package connector

import (
	"strings"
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
			var d = &transactor{
				bindings:               []*binding{{target: sql.Table{}, inferredDeletesSQL: "DELETE"}},
				inferredDeletesEnabled: sql.InferredDeletesEnabled(flags),
			}
			require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, d.inferredDeletes)
		})
	}
}

func TestSetupInferredDeletes(t *testing.T) {
	var published = func(fc sql.FieldConfig) sql.Column {
		var p = sql.Projection{Projection: pf.Projection{
			Field: "flow_published_at",
			Ptr:   "/_meta/uuid",
			Inference: pf.Inference{
				Types:   []string{"string"},
				String_: &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"},
				Exists:  pf.Inference_MUST,
			},
		}}
		return sql.Column{Projection: p, Identifier: "flow_published_at", MappedType: testDialect.MapType(&p, fc)}
	}
	var op = sql.Column{
		Identifier: `"_meta/op"`,
		Projection: sql.Projection{Projection: pf.Projection{
			Field:     "_meta/op",
			Ptr:       "/_meta/op",
			Inference: pf.Inference{Types: []string{"string"}},
		}},
	}
	var table = func(values ...sql.Column) sql.Table {
		return sql.Table{Identifier: "the_table", Values: values}
	}

	for _, tc := range []struct {
		name       string
		target     sql.Table
		hardDelete bool
		want       string
		wantErr    string
	}{
		{
			name:       "hard delete",
			target:     table(published(sql.FieldConfig{}), op),
			hardDelete: true,
			want:       `DELETE FROM the_table WHERE flow_published_at < TO_TIMESTAMP_TZ(:1, 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM')`,
		},
		{
			name:   "soft delete",
			target: table(published(sql.FieldConfig{}), op),
			want:   `UPDATE the_table SET "_meta/op" = 'd' WHERE flow_published_at < TO_TIMESTAMP_TZ(:1, 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM') AND ("_meta/op" IS NULL OR "_meta/op" <> 'd')`,
		},
		{
			name:       "hard delete needs no _meta/op",
			target:     table(published(sql.FieldConfig{})),
			hardDelete: true,
			want:       `DELETE FROM the_table WHERE flow_published_at < TO_TIMESTAMP_TZ(:1, 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM')`,
		},
		{
			name:    "soft delete without _meta/op",
			target:  table(published(sql.FieldConfig{})),
			wantErr: "the binding excludes the _meta/op field, which must be included to apply inferred deletes as soft deletes",
		},
		{
			name:       "published at excluded",
			target:     table(op),
			hardDelete: true,
			wantErr:    "the binding excludes the flow_published_at field, which must be included to apply inferred deletes",
		},
		{
			name:       "published at cast to string",
			target:     table(published(sql.FieldConfig{CastToString_: true}), op),
			hardDelete: true,
			wantErr:    "column flow_published_at is not a TIMESTAMP",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := setupInferredDeletes(tc.target, tc.hardDelete)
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

func TestLongColumns(t *testing.T) {
	var row = []any{"1", strings.Repeat("x", 4001), nil, []byte("small"), strings.Repeat("y", 4000)}
	require.Equal(t, ".L...", longColumns(row, 4000))
	require.Equal(t, ".....", longColumns(row, 32767))
}
