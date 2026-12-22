package connector

import (
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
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
				bindings: []binding{
					{path: []string{"standard"}, publishedAtField: "flow_published_at", metaOpField: "_meta/op"},
				},
				inferredDeletesEnabled: inferredDeletesEnabled(flags),
			}
			require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
			require.Equal(t, tc.want, tr.inferredDeletes)
		})
	}

	t.Run("excludes flow_published_at", func(t *testing.T) {
		var flags = common.ResolveFlags("", featureFlagDefaults, common.CreatedAt{})
		var tr = &transactor{
			bindings: []binding{{
				tableName:          "no_published_at",
				path:               []string{"no_published_at"},
				metaOpField:        "_meta/op",
				inferredDeletesErr: boilerplate.ErrPublishedAtExcluded,
			}},
			inferredDeletesEnabled: inferredDeletesEnabled(flags),
		}
		require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
		require.Equal(t, map[int]time.Time{}, tr.inferredDeletes)
	})

	t.Run("excludes _meta/op", func(t *testing.T) {
		var flags = common.ResolveFlags("", featureFlagDefaults, common.CreatedAt{})
		var tr = &transactor{
			bindings: []binding{{
				tableName:          "no_meta_op",
				path:               []string{"no_meta_op"},
				publishedAtField:   "flow_published_at",
				inferredDeletesErr: boilerplate.ErrMetaOpExcluded,
			}},
			inferredDeletesEnabled: inferredDeletesEnabled(flags),
		}
		require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
		require.Equal(t, map[int]time.Time{}, tr.inferredDeletes)
	})
}

func TestPublishedAtField(t *testing.T) {
	var projection = func(field, ptr string, str *pf.Inference_String) boilerplate.MappedProjection[mappedType] {
		return boilerplate.MappedProjection[mappedType]{
			Projection: boilerplate.Projection{
				Projection: pf.Projection{
					Field:     field,
					Ptr:       ptr,
					Inference: pf.Inference{String_: str},
				},
			},
		}
	}
	var dateTime = &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}

	for _, tc := range []struct {
		name    string
		values  []boilerplate.MappedProjection[mappedType]
		field   string
		wantErr string
	}{
		{
			name:   "qualifying field",
			values: []boilerplate.MappedProjection[mappedType]{projection("other", "/other", nil), projection("flow_published_at", "/_meta/uuid", dateTime)},
			field:  "flow_published_at",
		},
		{
			name:    "field excluded",
			values:  []boilerplate.MappedProjection[mappedType]{projection("other", "/other", nil)},
			wantErr: boilerplate.ErrPublishedAtExcluded.Error(),
		},
		{
			name:    "not a string",
			values:  []boilerplate.MappedProjection[mappedType]{projection("flow_published_at", "/_meta/uuid", nil)},
			wantErr: `field "flow_published_at" projects /_meta/uuid without a string type, where a date-time with uuid encoding is required`,
		},
		{
			name:   "later qualifying field wins over earlier mismatch",
			values: []boilerplate.MappedProjection[mappedType]{projection("custom", "/_meta/uuid", nil), projection("flow_published_at", "/_meta/uuid", dateTime)},
			field:  "flow_published_at",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b = boilerplate.MappedBinding[config, resource, mappedType]{Values: tc.values}
			field, err := publishedAtField(&b)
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

func TestMetaOpField(t *testing.T) {
	var projection = func(field, ptr string, types []string, str *pf.Inference_String) boilerplate.MappedProjection[mappedType] {
		return boilerplate.MappedProjection[mappedType]{
			Projection: boilerplate.Projection{
				Projection: pf.Projection{
					Field:     field,
					Ptr:       ptr,
					Inference: pf.Inference{Types: types, String_: str},
				},
			},
		}
	}
	var str = []string{"string"}

	for _, tc := range []struct {
		name    string
		values  []boilerplate.MappedProjection[mappedType]
		field   string
		wantErr string
	}{
		{
			name:   "qualifying field",
			values: []boilerplate.MappedProjection[mappedType]{projection("other", "/other", str, nil), projection("_meta/op", "/_meta/op", str, nil)},
			field:  "_meta/op",
		},
		{
			name:   "nullable string",
			values: []boilerplate.MappedProjection[mappedType]{projection("_meta/op", "/_meta/op", []string{"null", "string"}, nil)},
			field:  "_meta/op",
		},
		{
			name:    "field excluded",
			values:  []boilerplate.MappedProjection[mappedType]{projection("other", "/other", str, nil)},
			wantErr: boilerplate.ErrMetaOpExcluded.Error(),
		},
		{
			name:    "not a string",
			values:  []boilerplate.MappedProjection[mappedType]{projection("_meta/op", "/_meta/op", []string{"integer"}, nil)},
			wantErr: `field "_meta/op" projects /_meta/op with the types ["integer"], where a string is required`,
		},
		{
			name:    "unexpected format",
			values:  []boilerplate.MappedProjection[mappedType]{projection("_meta/op", "/_meta/op", str, &pf.Inference_String{Format: "date-time"})},
			wantErr: `field "_meta/op" projects /_meta/op with the unexpected format "date-time" and content encoding "", where a plain string is required`,
		},
		{
			name:   "later qualifying field wins over earlier mismatch",
			values: []boilerplate.MappedProjection[mappedType]{projection("custom", "/_meta/op", []string{"integer"}, nil), projection("_meta/op", "/_meta/op", str, nil)},
			field:  "_meta/op",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b = boilerplate.MappedBinding[config, resource, mappedType]{Values: tc.values}
			field, err := metaOpField(&b)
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
	var published = boilerplate.MappedProjection[mappedType]{
		Projection: boilerplate.Projection{Projection: pf.Projection{
			Field:     "flow_published_at",
			Ptr:       "/_meta/uuid",
			Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}},
		}},
	}
	var op = boilerplate.MappedProjection[mappedType]{
		Projection: boilerplate.Projection{Projection: pf.Projection{
			Field:     "_meta/op",
			Ptr:       "/_meta/op",
			Inference: pf.Inference{Types: []string{"string"}},
		}},
	}

	for _, tc := range []struct {
		name       string
		values     []boilerplate.MappedProjection[mappedType]
		hardDelete bool
		wantPub    string
		wantOp     string
		wantErr    error
	}{
		{
			name:       "hard delete",
			values:     []boilerplate.MappedProjection[mappedType]{published, op},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete",
			values:  []boilerplate.MappedProjection[mappedType]{published, op},
			wantPub: "flow_published_at",
			wantOp:  "_meta/op",
		},
		{
			name:       "hard delete needs no _meta/op",
			values:     []boilerplate.MappedProjection[mappedType]{published},
			hardDelete: true,
			wantPub:    "flow_published_at",
		},
		{
			name:    "soft delete without _meta/op",
			values:  []boilerplate.MappedProjection[mappedType]{published},
			wantErr: boilerplate.ErrMetaOpExcluded,
		},
		{
			name:    "published at excluded",
			values:  []boilerplate.MappedProjection[mappedType]{op},
			wantErr: boilerplate.ErrPublishedAtExcluded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b = boilerplate.MappedBinding[config, resource, mappedType]{Values: tc.values}
			pubField, opField, err := setupInferredDeletes(&b, tc.hardDelete)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantPub, pubField)
			require.Equal(t, tc.wantOp, opField)
		})
	}
}
