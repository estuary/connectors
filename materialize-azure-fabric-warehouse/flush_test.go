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
			var tr = &transactor{
				bindings:               []*binding{{target: sql.Table{}}},
				inferredDeletesEnabled: sql.InferredDeletesEnabled(flags),
			}
			require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, tr.inferredDeletes)
		})
	}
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
		Identifier: `"_meta/op"`,
		Projection: sql.Projection{Projection: pf.Projection{
			Field:     "_meta/op",
			Ptr:       "/_meta/op",
			Inference: pf.Inference{Types: []string{"string"}},
		}},
	}
	var templates = renderTemplates(testDialect)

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
			want:       `DELETE FROM the_table WHERE flow_published_at < '2026-09-29T12:00:00.5';`,
		},
		{
			name:   "soft delete",
			values: []sql.Column{published, op},
			want:   `UPDATE the_table SET "_meta/op" = 'd' WHERE flow_published_at < '2026-09-29T12:00:00.5' AND ("_meta/op" IS NULL OR "_meta/op" <> 'd');`,
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []sql.Column{published},
			hardDelete: true,
			want:       `DELETE FROM the_table WHERE flow_published_at < '2026-09-29T12:00:00.5';`,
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
			var target = sql.Table{Identifier: "the_table", Values: tc.values}
			published, op, err := setupInferredDeletes(target, tc.hardDelete)
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, published)
				require.Nil(t, op)
				return
			}
			require.NoError(t, err)

			var params = inferredDeletesParams{
				Table:             target,
				PublishedAtColumn: published,
				OpColumn:          op,
				Boundary:          "2026-09-29T12:00:00.5",
			}
			var query strings.Builder
			require.NoError(t, templates.inferredDeletesQuery.Execute(&query, params))
			require.Equal(t, tc.want, strings.TrimSpace(query.String()))
		})
	}
}
