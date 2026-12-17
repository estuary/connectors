package connector

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	snowflake_auth "github.com/estuary/connectors/go/auth/snowflake"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"resty.dev/v3"
)

func TestStateSplitsExistingAndNewRows(t *testing.T) {
	var staged = func(uuid string) *stagedFile {
		return &stagedFile{uuid: uuid, started: true, finished: true, group: new(errgroup.Group)}
	}
	var newTransactor = func(merge, copy *stagedFile) *transactor {
		var b = &binding{target: sql.Table{StateKey: "a_table", Identifier: "a_table"}}
		b.store.mergeStage, b.store.copyStage = merge, copy
		b.store.mergeBounds = sql.NewMergeBoundsBuilder(nil, nil)
		return &transactor{bindings: []*binding{b}, rangeKey: fullRangeKey, primary: true, templates: testTemplates}
	}

	t.Run("existing and new rows", func(t *testing.T) {
		var d = newTransactor(staged("merged"), staged("copied"))
		_, err := d.buildState(t.Context(), nil, 3)
		require.NoError(t, err)

		var item = d.state.StagedFile["a_table"][fullRangeKey]
		require.True(t, strings.HasPrefix(item.Query, "\nMERGE INTO"))
		require.Contains(t, item.Query, "@flow_v1/merged")
		require.Equal(t, "@flow_v1/merged", item.StagedDir)
		require.True(t, strings.HasPrefix(item.CopyQuery, "\nCOPY INTO"))
		require.Contains(t, item.CopyQuery, "@flow_v1/copied")
		require.Equal(t, "@flow_v1/copied", item.CopyStagedDir)
	})

	t.Run("only new rows", func(t *testing.T) {
		var d = newTransactor(newStagedFile("", nil), staged("copied"))
		stateJSON, err := d.buildState(t.Context(), nil, 3)
		require.NoError(t, err)

		var item = d.state.StagedFile["a_table"][fullRangeKey]
		require.True(t, strings.HasPrefix(item.Query, "\nCOPY INTO"))
		require.Equal(t, "@flow_v1/copied", item.StagedDir)
		require.NotContains(t, string(stateJSON), "CopyQuery")
		require.NotContains(t, string(stateJSON), "CopyStagedDir")
	})

	t.Run("only existing rows", func(t *testing.T) {
		var d = newTransactor(staged("merged"), newStagedFile("", nil))
		_, err := d.buildState(t.Context(), nil, 3)
		require.NoError(t, err)

		var item = d.state.StagedFile["a_table"][fullRangeKey]
		require.True(t, strings.HasPrefix(item.Query, "\nMERGE INTO"))
		require.Empty(t, item.CopyQuery)
	})
}

func TestAcknowledgeSubsetLeavesOtherKeysPending(t *testing.T) {
	d := &transactor{
		primary: true,
		state: connectorState{StagedFile: shardedEntries[stateStagedFile]{
			"a_table.v1": {fullRangeKey: {Table: "a_table", Query: "MERGE INTO a", StagedDir: "dir"}},
		}},
		bindings: []*binding{{target: sql.Table{StateKey: "a_table.v1"}}},
	}

	// The staged entry's state key is not requested: nothing may execute (the
	// nil database would panic if a query ran) and no state update is
	// returned, so the entry remains pending in the persisted state.
	state, err := d.Acknowledge(context.Background(), nil, []string{"other_table.v1"})
	require.NoError(t, err)
	require.Nil(t, state)
	require.NotNil(t, d.state.StagedFile["a_table.v1"][fullRangeKey])
	require.True(t, d.didRecovery)
}

// Streaming v2 channel state is durable per-binding state, not a staged
// transaction: the state-clearing pass of Acknowledge - which is also what
// the Apply-time pending-transaction drain relies on - must leave it in place,
// and must report no state update on its account, since an update which changes
// nothing would burn an iteration of the runtime's bounded Apply loop.
func TestAcknowledgeKeepsStreamV2Item(t *testing.T) {
	d := &transactor{
		primary: true,
		state: connectorState{Streaming: streamingSection{
			"a_table.v1": {fullRangeKey: {fullKeyRange: {ChannelName: "chan", Routed: 42}}},
		}},
		bindings: []*binding{{target: sql.Table{StateKey: "a_table.v1"}, streamingV2: true}},
		be:       m.NewBindingEvents(),
		// The rows the item accounts for were committed as the state was
		// produced, so Acknowledge needs nothing from the manager and no client
		// is started.
		snowpipeStreamingV2: &streamV2Manager{},
	}

	state, err := d.Acknowledge(context.Background(), nil, []string{"a_table.v1"})
	require.NoError(t, err)
	require.Nil(t, state)
	require.Equal(t, int64(42), d.state.Streaming["a_table.v1"][fullRangeKey][fullKeyRange].Routed)
}

func TestSpecification(t *testing.T) {
	var resp, err = NewDriver().
		Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(resp, "", "  ")
	require.NoError(t, err)

	cupaloy.SnapshotT(t, formatted)
}

func TestValidHost(t *testing.T) {
	for _, tt := range []struct {
		host string
		want error
	}{
		{"orgname-accountname.snowflakecomputing.com", nil},
		{"identifer.snowflakecomputing.com", nil},
		{"ORGNAME-accountname.snowFLAKEcomputing.coM", nil},
		{"orgname-accountname.aws.us-east-2.snowflakecomputing.com", nil},
		{"http://orgname-accountname.snowflakecomputing.com", fmt.Errorf("invalid host %q (must not include a protocol)", "http://orgname-accountname.snowflakecomputing.com")},
		{"https://orgname-accountname.snowflakecomputing.com", fmt.Errorf("invalid host %q (must not include a protocol)", "https://orgname-accountname.snowflakecomputing.com")},
		{"orgname-accountname.snowflakecomputin.com", fmt.Errorf("invalid host %q (must end in snowflakecomputing.com)", "orgname-accountname.snowflakecomputin.com")},
	} {
		t.Run(tt.host, func(t *testing.T) {
			require.Equal(t, tt.want, validHost(tt.host))
		})
	}
}

// A flat-layout item can hold a downgrade's streaming v1 blobs beside
// streaming v2 channel state. Acknowledge drains the blobs, and its patch moves
// the item into the sections, keeping the channel state.
func TestAcknowledgeDrainsFlatLayoutStreamV1BesideStreamV2(t *testing.T) {
	var token = "base:1"
	var persisted = []byte(`{"a_table.v1": {
		"Table": "a_table",
		"StreamV2": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 42}},
		"StreamBlobs": [{"path": "blob", "chunks": [{"database": "D", "schema": "S", "table": "T",
			"channels": [{"channel_name": "C", "offset_token": "base:1"}]}]}],
		"EncryptionKey": "key"
	}}`)

	// The channel already holds the blob's token, so the drain registers nothing
	// and only asks Snowflake whether that token is persisted.
	var mux = http.NewServeMux()
	mux.HandleFunc("POST /v1/streaming/channels/status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"message":"Success","status_code":0,"channels":[{"persisted_offset_token":%q,"status_code":0}]}`, token)
	})
	var ts = httptest.NewServer(mux)
	t.Cleanup(ts.Close)
	pkey, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)

	var d = &transactor{
		bindings: []*binding{{target: sql.Table{TableShape: sql.TableShape{Path: []string{"a_table"}}, StateKey: "a_table.v1"}, streaming: true}},
		be:       m.NewBindingEvents(),
		_range:   &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		rangeKey: fullRangeKey,
		primary:  true,
		snowpipeStreaming: &streamManager{
			c: &streamClient{
				r:        resty.New().SetBaseURL(ts.URL + "/v1/streaming").SetDisableWarn(true),
				key:      pkey,
				user:     "TEST_USER",
				database: "D",
				account:  "TEST_ACCOUNT",
			},
			tableStreams: map[int]*tableStream{
				0: {channel: &channel{Schema: "S", Table: "T", ChannelName: "C", OffsetToken: &token}},
			},
		},
	}
	require.NoError(t, d.UnmarshalState(persisted))
	require.NotEmpty(t, d.state.StreamingLegacy["a_table.v1"], "the recovered item carries both")
	require.NotEmpty(t, d.state.Streaming.channels("a_table.v1"), "the recovered item carries both")

	state, err := d.Acknowledge(context.Background(), nil, []string{"a_table.v1"})
	require.NoError(t, err)
	require.NotNil(t, state)
	require.JSONEq(t, `{"a_table.v1": {
		"Table": null, "StreamV2": null, "StreamBlobs": null, "EncryptionKey": null,
		"00000000-ffffffff": {"streamingLegacy@v1": null,
			"streaming@v1": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 42}}}
	}}`, string(state.UpdatedJson))
	require.Empty(t, d.state.StreamingLegacy)
	require.Nil(t, d.legacyState)
}

// An Acknowledge that drains nothing returns no update, so a recovered flat
// layout waits for the next state update to migrate it.
func TestAcknowledgeWithoutWorkLeavesTheFlatLayout(t *testing.T) {
	var d = &transactor{
		bindings: []*binding{{target: sql.Table{StateKey: "v2.v1"}}},
		_range:   &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		rangeKey: fullRangeKey,
		primary:  true,
	}
	require.NoError(t, d.UnmarshalState([]byte(`{"v2.v1": {"Table": "V2",
		"StreamV2": {"00000000-ffffffff": {"ChannelName": "chan", "Routed": 7}}}}`)))

	state, err := d.Acknowledge(context.Background(), nil, nil)
	require.NoError(t, err)
	require.Nil(t, state)
	require.NotNil(t, d.legacyState)
}

// The Apply-time drain selects state keys. Its update migrates the flat-layout
// item of a state key it did not select into the sections, without applying
// the item's work.
func TestAcknowledgeMigratesUnselectedFlatLayoutItems(t *testing.T) {
	var d = &transactor{
		bindings: []*binding{
			{target: sql.Table{StateKey: "selected.v1"}},
			{target: sql.Table{StateKey: "other.v1"}},
		},
		_range:   &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		rangeKey: fullRangeKey,
		primary:  true,
	}
	require.NoError(t, d.UnmarshalState([]byte(`{
		"selected.v1": {"00000000-ffffffff": {"stagedFile@v1": {"Table": "SELECTED"}}},
		"other.v1": {"Table": "OTHER", "Query": "MERGE"}
	}`)))

	// The nil database would panic if the unselected MERGE ran.
	state, err := d.Acknowledge(context.Background(), nil, []string{"selected.v1"})
	require.NoError(t, err)
	require.NotNil(t, state)
	require.JSONEq(t, `{
		"selected.v1": {"00000000-ffffffff": {"stagedFile@v1": null}},
		"other.v1": {"Table": null, "Query": null,
			"00000000-ffffffff": {"stagedFile@v1": {"Table": "OTHER", "Query": "MERGE"}}}
	}`, string(state.UpdatedJson))
	require.NotNil(t, d.state.StagedFile["other.v1"][fullRangeKey])
	require.Nil(t, d.legacyState)
}

func TestStreamingChannelQuotesSchema(t *testing.T) {
	for _, tc := range []struct {
		schema string
		want   string
	}{
		{schema: "simple_schema", want: "SIMPLE_SCHEMA"},
		{schema: "hyphen-schema", want: `"hyphen-schema"`},
		{schema: "table", want: `"table"`},
	} {
		t.Run(tc.schema, func(t *testing.T) {
			var gotSchema, gotTable string
			var mux = http.NewServeMux()
			mux.HandleFunc("POST /v1/streaming/channels/open", func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Schema string `json:"schema"`
					Table  string `json:"table"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				gotSchema, gotTable = body.Schema, body.Table
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"message":"Success","status_code":0}`)
			})
			var ts = httptest.NewServer(mux)
			t.Cleanup(ts.Close)
			pkey, err := rsa.GenerateKey(rand.Reader, 1024)
			require.NoError(t, err)

			var d = &transactor{
				cfg:          config{Credentials: &snowflake_auth.CredentialConfig{AuthType: snowflake_auth.JWT}},
				featureFlags: map[string]bool{flagSnowpipeStreaming: true},
				ep:           &sql.Endpoint[config]{Dialect: snowflakeDialect("PUBLIC", timestampTypeLTZ, nil)},
				snowpipeStreaming: &streamManager{
					c: &streamClient{
						r:        resty.New().SetBaseURL(ts.URL + "/v1/streaming").SetDisableWarn(true),
						key:      pkey,
						user:     "TEST_USER",
						database: "D",
						account:  "TEST_ACCOUNT",
					},
					tableStreams: make(map[int]*tableStream),
				},
			}
			var target = sql.Table{TableShape: sql.TableShape{Path: []string{tc.schema, "my-table"}, DeltaUpdates: true}}
			require.NoError(t, d.addBinding(context.Background(), target, nil))
			require.Equal(t, tc.want, gotSchema)
			require.Equal(t, `"my-table"`, gotTable)
		})
	}
}

func TestExistingFieldCollation(t *testing.T) {
	for _, tc := range []struct {
		dataType string
		want     string
	}{
		{dataType: `{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false,"collation":"en-ci"}`, want: "en-ci"},
		{dataType: `{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false}`},
	} {
		field, err := showColumnsResult{ColumnName: "ID", DataType: tc.dataType}.existingField()
		require.NoError(t, err)
		require.Equal(t, existingColumn{Collation: tc.want}, field.Meta)
	}
}

func TestMergeBoundRangesNeedUncollatedKeys(t *testing.T) {
	var identity = func(s string) string { return s }
	var target = sql.Table{
		TableShape: sql.TableShape{Path: []string{"S", "T"}},
		Keys: []sql.Column{{Identifier: "ID", Projection: sql.Projection{Projection: pf.Projection{
			Field:     "ID",
			Inference: pf.Inference{Types: []string{"string"}},
		}}}},
	}
	// A band of keys and an outlier far below it, which a split bound gives a
	// range of its own.
	var keys = []string{"0123ffff"}
	for i := range 500 {
		keys = append(keys, fmt.Sprintf("019a2b3c-%04x", i))
	}

	var ranges = func(is *boilerplate.InfoSchema) []sql.MergeRange {
		var b = sql.NewMergeBoundsBuilder(target.Keys, testDialect.Literal, mergeBoundsOptions(target, is)...)
		for _, k := range keys {
			b.NextKey([]any{k})
		}
		return b.Build()[0].Ranges
	}
	var existing = func(collation string) *boilerplate.InfoSchema {
		var is = boilerplate.NewInfoSchema(func(p []string) []string { return p }, identity, identity, false, false)
		is.PushResource("S", "T").PushField(boilerplate.ExistingField{Name: "ID", Type: "TEXT", Meta: existingColumn{Collation: collation}})
		return is
	}

	require.Len(t, ranges(existing("")), 2)
	require.Nil(t, ranges(existing("en-ci")), "a collated column doesn't order keys byte by byte")
	require.Nil(t, ranges(boilerplate.NewInfoSchema(func(p []string) []string { return p }, identity, identity, false, false)), "the table's columns are unknown")
	require.Nil(t, ranges(nil))

	// An integer key's order doesn't depend on a collation.
	var integer = sql.NewMergeBoundsBuilder([]sql.Column{{Identifier: "N", Projection: sql.Projection{Projection: pf.Projection{
		Field:     "N",
		Inference: pf.Inference{Types: []string{"integer"}},
	}}}}, testDialect.Literal, mergeBoundsOptions(target, nil)...)
	for _, k := range []int64{1, 500000, 500001} {
		require.NoError(t, integer.NextKey([]any{k}))
	}
	require.Equal(t, []sql.MergeRange{{LiteralLower: "1", LiteralUpper: "1"}, {LiteralLower: "500000", LiteralUpper: "500001"}}, integer.Build()[0].Ranges)
}
