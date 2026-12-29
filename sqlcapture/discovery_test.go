package sqlcapture

import (
	"context"
	"encoding/json"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecommendedCatalogName(t *testing.T) {
	tests := []struct {
		schema string
		table  string
		want   string
	}{
		{
			schema: "something",
			table:  "typical",
			want:   "something/typical",
		},
		{
			schema: "Capital",
			table:  "LetterS",
			want:   "capital/letters",
		},
		{
			schema: "for$bidden",
			table:  "char%s",
			want:   "for_bidden/char_s",
		},
		{
			schema: "schema",
			table:  "/table",
			want:   "schema/_table",
		},
		{
			schema: "path-like",
			table:  "/../this",
			want:   "path-like/_.._this",
		},
		{
			schema: "@",
			table:  "!",
			want:   "_/_",
		},
		{
			schema: ".",
			table:  "/",
			want:   "_/_",
		},
		{
			schema: "..",
			table:  "table",
			want:   "__/table",
		},
		{
			schema: "/",
			table:  "./",
			want:   "_/._",
		},
		{
			schema: "multiple////",
			table:  "slashes",
			want:   "multiple____/slashes",
		},
	}

	for _, tt := range tests {
		t.Run(tt.schema+"."+tt.table, func(t *testing.T) {
			got := recommendedCatalogName(tt.schema, tt.table)
			require.Equal(t, path.Clean(got), got)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestKeyRoundTrip(t *testing.T) {
	for _, pk := range []string{
		"standard",
		"with/slash",
		"with~tilde",
		"/start",
		"~start",
		"end/",
		"end~",
		"has~0escape~1already",
		"~/",
		"~0~1",
		"~1~0",
		"~~01",
		"~~10",
		"~01~",
		"~0",
		"~1",
		"~",
		"/",
		"",
	} {
		t.Run(pk, func(t *testing.T) {
			require.Equal(t, pk, collectionKeyToPrimaryKey(primaryKeyToCollectionKey(pk)))
		})
	}
}

func TestParseVersion(t *testing.T) {
	tests := []struct {
		version   string
		major     int
		minor     int
		shouldErr bool
	}{
		{
			version:   "invalid",
			major:     0,
			minor:     0,
			shouldErr: true,
		},
		{
			version:   "",
			major:     0,
			minor:     0,
			shouldErr: true,
		},
		{
			version:   "10",
			major:     0,
			minor:     0,
			shouldErr: true,
		},
		{
			version:   "10.0",
			major:     10,
			minor:     0,
			shouldErr: false,
		},
		{
			version:   "11.0 (Debian 11.0-1.pgdg90+2)",
			major:     11,
			minor:     0,
			shouldErr: false,
		},
		{
			version:   "v11.0 (Debian 11.0-1.pgdg90+2)",
			major:     11,
			minor:     0,
			shouldErr: false,
		},
		{
			version:   "10.3.38-MariaDB-1:10.3.38+maria~ubu2004-log",
			major:     10,
			minor:     3,
			shouldErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			major, minor, err := ParseVersion(tt.version)
			if tt.shouldErr {
				require.Error(t, err)
				return
			}

			require.Equal(t, tt.major, major)
			require.Equal(t, tt.minor, minor)
		})
	}
}

func TestValidVersion(t *testing.T) {
	tests := []struct {
		name               string
		major, minor       int
		reqMajor, reqMinor int
		valid              bool
	}{
		{
			name:     "equal major and minor",
			major:    2,
			minor:    3,
			reqMajor: 2,
			reqMinor: 3,
			valid:    true,
		},
		{
			name:     "bigger major, smaller minor",
			major:    2,
			minor:    3,
			reqMajor: 1,
			reqMinor: 4,
			valid:    true,
		},
		{
			name:     "smaller major, bigger minor",
			major:    2,
			minor:    3,
			reqMajor: 3,
			reqMinor: 2,
			valid:    false,
		},
		{
			name:     "bigger major, bigger minor",
			major:    2,
			minor:    3,
			reqMajor: 1,
			reqMinor: 2,
			valid:    true,
		},
		{
			name:     "smaller major, smaller minor",
			major:    2,
			minor:    3,
			reqMajor: 3,
			reqMinor: 4,
			valid:    false,
		},
		{
			name:     "bigger major, equal minor",
			major:    2,
			minor:    3,
			reqMajor: 1,
			reqMinor: 3,
			valid:    true,
		},
		{
			name:     "smaller major, equal minor",
			major:    2,
			minor:    3,
			reqMajor: 3,
			reqMinor: 3,
			valid:    false,
		},
		{
			name:     "equal major, bigger minor",
			major:    2,
			minor:    3,
			reqMajor: 2,
			reqMinor: 2,
			valid:    true,
		},
		{
			name:     "equal major, smaller minor",
			major:    2,
			minor:    3,
			reqMajor: 2,
			reqMinor: 4,
			valid:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.valid, ValidVersion(tt.major, tt.minor, tt.reqMajor, tt.reqMinor))
		})
	}
}

func TestBindingKeyColumns(t *testing.T) {
	var fallback = []string{"/_meta/source/pos"}
	for _, tc := range []struct {
		key, override, want []string
	}{
		{[]string{"/id"}, nil, []string{"id"}},
		{[]string{"/_meta/source/schema", "/_meta/source/table", "/id~1part"}, nil, []string{"id/part"}},
		{fallback, nil, nil},
		{[]string{"/_meta/source/schema", "/_meta/source/table", "/_meta/source/pos"}, nil, nil},
		{fallback, []string{"custom"}, []string{"custom"}},
	} {
		b := Binding{CollectionKey: tc.key, Resource: Resource{PrimaryKey: tc.override}}
		require.Equal(t, tc.want, b.keyColumns(fallback))
	}
}

func TestDiscoverMappedCollections(t *testing.T) {
	var rules DiscoveryRules
	require.NoError(t, json.Unmarshal([]byte(`[
		{"action":"map","pattern":"*","collection":"{table}"},
		{"action":"map","pattern":"sandbox.*","collection":"{schema}/{table}"},
		{"action":"exclude","pattern":"private.*"}
	]`), &rules))
	db := &mockDatabase{
		Rules:       rules,
		FallbackKey: []string{"/_meta/source/position"},
		ListTablesFunc: func(context.Context) ([]TableID, error) {
			return []TableID{
				{"b", "events"}, {"a", "events"}, {"sandbox", "orders"}, {"a", "orders"}, {"b", "orders"},
				{"private", "orders"}, {"a", "view"}, {"b", "view"}, {"a", "omit"}, {"b", "omit"},
				{"a", "materialized"}, {"b", "materialized"}, {"a", "flow_checkpoints_v1"}, {"a", "flow_materializations_v2"},
			}, nil
		},
		DiscoverTableDetailsFunc: func(_ context.Context, ids []TableID) (map[StreamID]*DiscoveryInfo, error) {
			require.Equal(t, []TableID{{"a", "events"}, {"a", "materialized"}, {"a", "omit"}, {"a", "orders"}, {"a", "view"}, {"sandbox", "orders"}}, ids)
			out := make(map[StreamID]*DiscoveryInfo)
			for _, id := range ids {
				info := &DiscoveryInfo{Schema: id.Schema, Name: id.Table, BaseTable: true}
				switch id.Table {
				case "view":
					info.BaseTable = false
				case "omit":
					info.OmitBinding = true
				case "materialized":
					info.ColumnNames = []string{"flow_published_at"}
				case "orders":
					info.PrimaryKey = []string{"id"}
					info.Columns = map[string]ColumnInfo{"id": {Name: "id"}}
				}
				out[JoinStreamID(id.Schema, id.Table)] = info
			}
			// Some connectors also return watermark details for replication.
			out[JoinStreamID("flow", "watermarks")] = &DiscoveryInfo{BaseTable: true}
			return out, nil
		},
	}
	discovered, err := DiscoverCatalog(t.Context(), db)
	require.NoError(t, err)
	require.NoError(t, discovered.Validate())
	require.Len(t, discovered.LinkedCollections, 3)
	require.Len(t, discovered.Bindings, 5)
	var destinations = make(map[TableID]string)
	for _, b := range discovered.Bindings {
		var r Resource
		require.NoError(t, json.Unmarshal(b.ResourceConfigJson, &r))
		c := discovered.LinkedCollections[b.CollectionIndex]
		destinations[TableID{r.Namespace, r.Stream}] = c.RecommendedName
		switch c.RecommendedName {
		case "events":
			require.True(t, c.IsFallbackKey)
			require.Equal(t, BackfillModeWithoutKey, r.Mode)
			require.Equal(t, []string{"/_meta/source/schema", "/_meta/source/table", "/_meta/source/position"}, c.Key)
		case "orders":
			require.False(t, c.IsFallbackKey)
			require.Equal(t, []string{"/_meta/source/schema", "/_meta/source/table", "/id"}, c.Key)
		case "sandbox/orders":
			require.Equal(t, []string{"/id"}, c.Key)
		}
	}
	require.Equal(t, map[TableID]string{
		{"a", "events"}: "events", {"b", "events"}: "events", {"a", "orders"}: "orders", {"b", "orders"}: "orders",
		{"sandbox", "orders"}: "sandbox/orders",
	}, destinations)
}
