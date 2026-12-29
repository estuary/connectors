package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	boilerplate "github.com/estuary/connectors/source-boilerplate"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	pc "github.com/estuary/flow/go/protocols/capture"
	"github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestEventPosition(t *testing.T) {
	var token = func(seconds, increment uint32) bson.Raw {
		raw, err := bson.Marshal(bson.D{{Key: "_data", Value: fmt.Sprintf("82%08X%08X", seconds, increment)}})
		require.NoError(t, err)
		return raw
	}
	var at = func(seconds, increment uint32) primitive.Timestamp {
		return primitive.Timestamp{T: seconds, I: increment}
	}

	var p = eventPosition{}.next(at(10, 1))
	require.Equal(t, int64(0), p.ordinal)
	p = p.next(at(10, 1)).next(at(10, 1))
	require.Equal(t, int64(2), p.ordinal)

	// A token at the event's cluster time continues its count when resumed.
	n, err := p.ordinalAt(token(10, 1))
	require.NoError(t, err)
	require.Equal(t, int64(3), eventPosition{at: at(10, 1), ordinal: n}.next(at(10, 1)).ordinal)

	// A post-batch token past the event has no events of its own cluster time.
	n, err = p.ordinalAt(token(10, 2))
	require.NoError(t, err)
	require.Equal(t, int64(0), eventPosition{at: at(10, 2), ordinal: n}.next(at(10, 2)).ordinal)

	require.Equal(t, int64(0), p.next(at(10, 2)).ordinal)
	require.Equal(t, int64(0), p.next(at(11, 1)).ordinal)
}

func TestDeclaresClusterTime(t *testing.T) {
	const older = `{"properties":{"_meta":{"properties":{"source":{"additionalProperties":false,"properties":{"db":{}}}}}}}`
	for name, tt := range map[string]struct {
		schema string
		want   bool
	}{
		"discovered now":            {string(minimalSchema), true},
		"discovered before":         {older, false},
		"discovered before, nested": {`{"$defs":{"flow://connector-schema":` + older + `},"$ref":"flow://connector-schema"}`, false},
		"added beside an older one": {`{"$defs":{"flow://connector-schema":` + older + `},"$ref":"flow://connector-schema","properties":{"_meta":{"properties":{"source":{"properties":{"clusterTime":{}}}}}}}`, false},
		"without a source":          {`{"type":"object","properties":{"_id":{"type":"string"}}}`, false},
		"refactored by a user":      {`{"$defs":{"source":{"additionalProperties":false}},"properties":{"_meta":{"properties":{"source":{"$ref":"#/$defs/source"}}}}}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := declaresClusterTime(json.RawMessage(tt.schema))
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// indirectSpecDriver opens captures with their collections in LinkedCollections.
type indirectSpecDriver struct{ driver }

func (d *indirectSpecDriver) Pull(open *pc.Request_Open, stream *boilerplate.PullOutput) error {
	spec := *open.Capture
	spec.Bindings = nil
	for i, b := range open.Capture.Bindings {
		linked := *b
		linked.Collection, linked.CollectionIndex = flow.CollectionSpec{}, uint32(i)
		spec.Bindings = append(spec.Bindings, &linked)
		spec.LinkedCollections = append(spec.LinkedCollections, b.Collection)
	}
	indirect := *open
	indirect.Capture = &spec
	return d.driver.Pull(&indirect, stream)
}

// Every write of a transaction has the same cluster time, so its ordinals must
// order them, including when the capture restarts partway through them.
func TestCaptureClusterTime(t *testing.T) {
	const database, collection = "testClusterTime", "docs"
	ctx := context.Background()
	client, cfg := testClient(t)

	cleanup := func() { require.NoError(t, client.Database(database).Drop(ctx)) }
	cleanup()
	t.Cleanup(cleanup)

	db := client.Database(database)
	_, err := db.Collection(collection).InsertMany(ctx, []any{bson.D{{Key: "_id", Value: "a"}}, bson.D{{Key: "_id", Value: "b"}}})
	require.NoError(t, err)

	binding := makeBinding(t, database, collection, captureModeChangeStream, "")
	newSpec := func(checkpoint []byte) *st.CaptureSpec {
		return &st.CaptureSpec{
			Driver:       &driver{},
			EndpointSpec: &cfg,
			Checkpoint:   checkpoint,
			Validator:    &st.OrderedCaptureValidator{},
			Bindings:     []*flow.CaptureSpec_Binding{binding},
		}
	}
	clusterTimes := func(cs *st.CaptureSpec) (out [][]int64) {
		captureCtx, cancel := context.WithCancel(ctx)
		defer time.AfterFunc(3*time.Second, cancel).Stop()
		cs.Capture(captureCtx, t, func(data json.RawMessage) {
			var doc struct {
				ID   string `json:"_id"`
				Meta struct {
					Source sourceMeta `json:"source"`
				} `json:"_meta"`
			}
			require.NoError(t, json.Unmarshal(data, &doc))
			if doc.ID != "" {
				out = append(out, doc.Meta.Source.ClusterTime)
			}
		})
		for _, e := range cs.Errors {
			require.NoError(t, e)
		}
		return out
	}

	cs := newSpec([]byte("{}"))
	require.Equal(t, [][]int64{{-1, 0, 0}, {-1, 1, 0}}, clusterTimes(cs))

	// Observe the resume token of each event, for a restart from the second.
	watch, err := db.Watch(ctx, mongo.Pipeline{})
	require.NoError(t, err)
	defer watch.Close(ctx)

	const writes = 5
	session, err := client.StartSession()
	require.NoError(t, err)
	defer session.EndSession(ctx)
	_, err = session.WithTransaction(ctx, func(sc mongo.SessionContext) (any, error) {
		for i := range writes {
			if _, err := db.Collection(collection).UpdateByID(sc, "a", bson.M{"$set": bson.M{"n": i}}); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	require.NoError(t, err)

	var token bson.Raw
	for range 2 {
		require.True(t, watch.Next(ctx))
		id, _ := watch.Current.Lookup("_id").DocumentOK()
		token = append(bson.Raw(nil), id...)
	}

	var at primitive.Timestamp
	at, err = extractTimestamp(token)
	require.NoError(t, err)
	var want [][]int64
	for i := range writes {
		want = append(want, []int64{int64(at.T), int64(at.I), int64(i)})
	}
	require.Equal(t, want, clusterTimes(cs))

	checkpoint, err := json.Marshal(captureState{
		Resources: map[boilerplate.StateKey]resourceState{
			boilerplate.StateKey(binding.StateKey): {Backfill: backfillState{Done: makePtr(true)}},
		},
		DatabaseResumeTokens:  map[string]bson.Raw{database: token},
		DatabaseEventOrdinals: map[string]int64{database: 1},
	})
	require.NoError(t, err)
	require.Equal(t, want[2:], clusterTimes(newSpec(checkpoint)))

	indirect := newSpec(checkpoint)
	indirect.Driver = &indirectSpecDriver{}
	require.Equal(t, want[2:], clusterTimes(indirect))

	require.Contains(t, string(cs.Checkpoint), "databaseEventOrdinals")

	// Collections discovered by an older connector don't get a cluster time.
	binding.Collection.WriteSchemaJson = json.RawMessage(
		`{"properties":{"_meta":{"properties":{"source":{"additionalProperties":false,"properties":{"db":{},"collection":{}}}}}}}`)
	older := newSpec(checkpoint)
	require.Equal(t, [][]int64{nil, nil, nil}, clusterTimes(older))

	// A capture of only such collections can roll back to an older connector,
	// which reads its state strictly and doesn't know of ordinals.
	require.NotEqual(t, string(checkpoint), string(older.Checkpoint))
	var olderState struct {
		Resources            map[boilerplate.StateKey]resourceState `json:"bindingStateV1,omitempty"`
		DatabaseResumeTokens map[string]bson.Raw                    `json:"databaseResumeTokens,omitempty"`
	}
	readStrict := func(state []byte) error {
		d := json.NewDecoder(bytes.NewReader(state))
		d.DisallowUnknownFields()
		return d.Decode(&olderState)
	}
	require.Error(t, readStrict(checkpoint))
	require.NoError(t, readStrict(older.Checkpoint))
	require.NotEmpty(t, olderState.DatabaseResumeTokens)
}
