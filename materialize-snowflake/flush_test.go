package connector

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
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

func TestFlushDeltaUpdatesExempt(t *testing.T) {
	var d = &transactor{
		bindings:               []*binding{{target: sql.Table{TableShape: sql.TableShape{DeltaUpdates: true}}, inferredDeletesSQL: "DELETE"}},
		inferredDeletesEnabled: true,
	}
	require.NoError(t, d.Flush(t.Context(), map[int]time.Time{0: time.Now()}))
	require.Equal(t, map[int]time.Time{}, d.inferredDeletes)
}

func TestCheckpointCarriesInferredDeletes(t *testing.T) {
	var boundary = time.Date(2026, 9, 29, 0, 0, 0, 100, time.UTC)
	var newBinding = func(stateKey string) *binding {
		var b = &binding{target: sql.Table{StateKey: stateKey, Identifier: stateKey}}
		b.store.mergeStage = &stagedFile{}
		b.store.copyStage = &stagedFile{}
		return b
	}
	var d = &transactor{
		bindings:        []*binding{newBinding("deleted"), newBinding("untouched")},
		cp:              make(checkpoint),
		inferredDeletes: map[int]time.Time{0: boundary},
	}

	cpJSON, err := d.buildDriverCheckpoint(t.Context(), nil, 7)
	require.NoError(t, err)
	require.Nil(t, d.inferredDeletes)

	// A binding that stored nothing still gets an item carrying the boundary,
	// and an item without one stays readable by builds that predate it.
	var got map[string]map[string]any
	require.NoError(t, json.Unmarshal(cpJSON, &got))
	require.Equal(t, map[string]map[string]any{
		"deleted": {
			"Table": "deleted", "Query": "", "StagedDir": "", "StreamBlobs": nil,
			"PipeName": "", "PipeFiles": nil, "Version": "", "EncryptionKey": "",
			"Round": float64(7), "Rows": float64(0),
			"TruncateBefore": "2026-09-29T00:00:00.0000001Z",
		},
	}, got)
}

func TestMergeBoundsCoverOnlyTheirRound(t *testing.T) {
	var key = sql.Column{
		Projection: sql.Projection{Projection: pf.Projection{
			Field:     "id",
			Inference: pf.Inference{Types: []string{"string"}, Exists: pf.Inference_MUST},
		}},
		Identifier: "ID",
	}
	var b = &binding{target: sql.Table{StateKey: "t", Identifier: "T", Keys: []sql.Column{key}}}
	b.store.mergeBounds = sql.NewMergeBoundsBuilder(b.target.Keys, testDialect.Literal)
	var d = &transactor{
		bindings:  []*binding{b},
		cp:        make(checkpoint),
		templates: testTemplates,
		profiler:  newQueryProfiler(nil, []*binding{b}),
	}

	var staged = func(started bool) *stagedFile {
		return &stagedFile{started: started, finished: started, group: &errgroup.Group{}}
	}
	var round = func(copied bool, merged ...string) *checkpointItem {
		b.store.mergeStage, b.store.copyStage = staged(len(merged) > 0), staged(copied)
		for _, k := range merged {
			b.store.mergeBounds.NextKey([]any{k})
		}
		_, err := d.buildDriverCheckpoint(t.Context(), nil, 0)
		require.NoError(t, err)
		return d.cp["t"]
	}

	require.Contains(t, round(true, "a", "z").CopyQuery, "COPY INTO")
	require.Contains(t, round(true).Query, "COPY INTO")
	var merge = round(false, "m").Query
	require.Contains(t, merge, "MERGE INTO")
	require.Contains(t, merge, "l.ID >= 'm' AND l.ID <= 'm'")
}

func TestSetupInferredDeletes(t *testing.T) {
	var published = sql.Column{
		Identifier: "FLOW_PUBLISHED_AT",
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
			want:       `DELETE FROM THE_TABLE WHERE FLOW_PUBLISHED_AT < ?;`,
		},
		{
			name:   "soft delete",
			values: []sql.Column{published, op},
			want:   `UPDATE THE_TABLE SET "_meta/op" = 'd' WHERE FLOW_PUBLISHED_AT < ? AND "_meta/op" IS DISTINCT FROM 'd';`,
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []sql.Column{published},
			hardDelete: true,
			want:       `DELETE FROM THE_TABLE WHERE FLOW_PUBLISHED_AT < ?;`,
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
			got, err := setupInferredDeletes(sql.Table{Identifier: "THE_TABLE", Values: tc.values}, tc.hardDelete)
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
