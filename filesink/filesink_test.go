package filesink

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

type nullStore struct {
}

func (*nullStore) SupportsPathPatternExpansion() bool {
	return true
}

func (*nullStore) StageObject(ctx context.Context, r io.Reader, key string) (*SinglePhase, error) {
	panic("not implemented")
}

func (*nullStore) CompleteObject(ctx context.Context, info *SinglePhase) error {
	panic("not implemented")
}

func TestNextFilekey(t *testing.T) {
	sk := "val"

	tests := []struct {
		name      string
		prefix    string
		path      string
		backfill  uint32
		prevCount uint64
		locString string
		want      string
	}{
		{
			prefix:    "",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "",
			path:      "path",
			backfill:  1,
			prevCount: 0,
			want:      "path/v0000000001/00000000000000000000.something.gz",
		},
		{
			prefix:    "",
			path:      "path",
			backfill:  0,
			prevCount: 1,
			want:      "path/v0000000000/00000000000000000002.something.gz",
		},
		{
			prefix:    "prefix/",
			path:      "path",
			backfill:  2,
			prevCount: 3,
			want:      "prefix/path/v0000000002/00000000000000000004.something.gz",
		},
		{
			prefix:    "prefix/%Y/%m/%d",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/2026/02/11/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/%Y-%m-%dT%H:%M:%S%z",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/2026-02-11T10:02:03+0000/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/%Y-%m-%dT%H:%M:%S %Z",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/2026-02-11T10:02:03 UTC/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/%Y-%m-%dT%H:%M:%S%z",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			locString: "America/Los_Angeles",
			want:      "prefix/2026-02-11T02:02:03-0800/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/%Y-%m-%dT%H:%M:%S%z",
			path:      "path",
			backfill:  0,
			prevCount: 0,
			locString: "Asia/Kathmandu",
			want:      "prefix/2026-02-11T15:47:03+0545/path/v0000000000/00000000000000000000.something.gz",
		},
		{
			prefix:    "prefix/",
			path:      "path/%Y/%m/%d",
			backfill:  0,
			prevCount: 0,
			want:      "prefix/path/2026/02/11/v0000000000/00000000000000000000.something.gz",
		},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			b := binding{
				stateKey: sk,
				backfill: tt.backfill,
				path:     tt.path,
			}

			ta := transactor[*SinglePhase]{
				state: connectorState[*SinglePhase]{
					FileCounts: make(map[string]uint64),
				},
				store: &nullStore{},
			}
			ta.common.Extension = ".something.gz"

			if tt.prevCount != 0 {
				ta.state.FileCounts[sk] = tt.prevCount
			}

			if tt.prefix != "" {
				ta.common.Prefix = tt.prefix
			}

			tm := time.Date(2026, time.February, 11, 10, 2, 3, 4, time.UTC)
			if tt.locString != "" {
				loc, err := time.LoadLocation(tt.locString)
				require.NoError(t, err)
				tm = tm.In(loc)
			}
			require.Equal(t, tt.want, ta.nextFileKey(b, tm))
		})
	}
}

type testConfig struct{}

func (testConfig) CommonConfig() CommonConfig              { return CommonConfig{} }
func (testConfig) FeatureFlags() (string, map[string]bool) { return "", nil }

func testCollection(name string, fields ...string) pf.CollectionSpec {
	c := pf.CollectionSpec{Name: pf.Collection(name)}
	for _, f := range fields {
		c.Projections = append(c.Projections, pf.Projection{Field: f, Ptr: "/" + f})
	}
	return c
}

func testFileDriver(newWriter func(Config, map[string]bool, *pf.MaterializationSpec_Binding, io.WriteCloser) (StreamWriter, error)) FileDriver[*SinglePhase, Resource] {
	return FileDriver[*SinglePhase, Resource]{
		NewConfig: func(json.RawMessage) (Config, error) { return testConfig{}, nil },
		NewStore: func(context.Context, Config, map[string]bool) (Store[*SinglePhase], error) {
			return &nullStore{}, nil
		},
		NewWriter: newWriter,
		NewConstraints: func(p *pf.Projection) *pm.Response_Validated_Constraint {
			return &pm.Response_Validated_Constraint{
				Type:   pm.Response_Validated_Constraint_FIELD_OPTIONAL,
				Reason: p.Ptr,
			}
		},
	}
}

func TestValidateIndirectForm(t *testing.T) {
	coll := testCollection("acmeCo/things", "id", "value")
	d := testFileDriver(nil)

	inline := &pm.Request_Validate{
		ConfigJson: json.RawMessage(`{}`),
		Bindings: []*pm.Request_Validate_Binding{
			{ResourceConfigJson: json.RawMessage(`{"path":"a"}`), Collection: coll},
			{ResourceConfigJson: json.RawMessage(`{"path":"b"}`), Collection: coll},
		},
	}
	indirect := &pm.Request_Validate{
		ConfigJson:        json.RawMessage(`{}`),
		LinkedCollections: []pf.CollectionSpec{coll},
		Bindings: []*pm.Request_Validate_Binding{
			{ResourceConfigJson: json.RawMessage(`{"path":"a"}`), CollectionIndex: 0},
			{ResourceConfigJson: json.RawMessage(`{"path":"b"}`), CollectionIndex: 0},
		},
	}

	want, err := d.Validate(context.Background(), inline)
	require.NoError(t, err)
	require.Len(t, want.Bindings[0].ProjectionConstraints, 2)

	got, err := d.Validate(context.Background(), indirect)
	require.NoError(t, err)
	require.Equal(t, want, got)

	indirect.Bindings[1].CollectionIndex = 1
	_, err = d.Validate(context.Background(), indirect)
	require.ErrorContains(t, err, "cannot resolve collection")
}

func TestNewTransactorIndirectForm(t *testing.T) {
	collA := testCollection("acmeCo/a", "id", "value")
	collB := testCollection("acmeCo/b", "key")

	var received []pf.CollectionSpec
	d := testFileDriver(func(_ Config, _ map[string]bool, b *pf.MaterializationSpec_Binding, _ io.WriteCloser) (StreamWriter, error) {
		received = append(received, b.Collection)
		return nil, nil
	})

	open := pm.Request_Open{
		Materialization: &pf.MaterializationSpec{
			ConfigJson:        json.RawMessage(`{}`),
			LinkedCollections: []pf.CollectionSpec{collA, collB},
			Bindings: []*pf.MaterializationSpec_Binding{
				{ResourceConfigJson: json.RawMessage(`{"path":"a1"}`), CollectionIndex: 0},
				{ResourceConfigJson: json.RawMessage(`{"path":"b"}`), CollectionIndex: 1},
				{ResourceConfigJson: json.RawMessage(`{"path":"a2"}`), CollectionIndex: 0},
			},
		},
	}

	tr, _, _, err := d.NewTransactor(context.Background(), open, nil)
	require.NoError(t, err)
	for _, b := range tr.(*transactor[*SinglePhase]).bindings {
		_, err := b.newWriter(nil)
		require.NoError(t, err)
	}
	require.Equal(t, []pf.CollectionSpec{collA, collB, collA}, received)

	for _, b := range open.Materialization.Bindings {
		require.Empty(t, b.Collection.Name)
	}

	open.Materialization.Bindings[1].CollectionIndex = 2
	_, _, _, err = d.NewTransactor(context.Background(), open, nil)
	require.ErrorContains(t, err, "cannot resolve collection")
}
