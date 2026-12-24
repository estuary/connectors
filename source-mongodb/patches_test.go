package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	boilerplate "github.com/estuary/connectors/source-boilerplate"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	"github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func makePatchBinding(t *testing.T, database, collection string, patches bool) *flow.CaptureSpec_Binding {
	t.Helper()
	b := makeBinding(t, database, collection, captureModeChangeStream, "")
	b.ResourceConfigJson = resourceSpecJson(t, resource{Collection: collection, Database: database, Mode: captureModeChangeStream, PatchUpdates: patches})
	return b
}

// newPatchCapture returns a function that runs the capture until it's idle, and
// returns the captured documents of a collection without their `_meta.source`.
func newPatchCapture(t *testing.T, cfg config, bindings ...*flow.CaptureSpec_Binding) (*st.CaptureSpec, func(collection string) []string) {
	cs := &st.CaptureSpec{
		Driver:       &driver{},
		EndpointSpec: &cfg,
		Checkpoint:   []byte("{}"),
		Validator:    &st.OrderedCaptureValidator{},
		Bindings:     bindings,
	}
	return cs, func(collection string) (out []string) {
		captureCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		idle := time.AfterFunc(5*time.Second, cancel)
		cs.Capture(captureCtx, t, func(data json.RawMessage) {
			idle.Reset(500 * time.Millisecond)

			var doc map[string]any
			dec := json.NewDecoder(bytes.NewReader(data))
			dec.UseNumber()
			require.NoError(t, dec.Decode(&doc))
			meta, ok := doc[metaProperty].(map[string]any)
			if !ok {
				return // A checkpoint.
			}
			if meta[sourceProperty].(map[string]any)["collection"] != collection {
				return
			}
			delete(meta, sourceProperty)
			bs, err := json.Marshal(doc)
			require.NoError(t, err)
			out = append(out, string(bs))
		})
		for _, err := range cs.Errors {
			require.NoError(t, err)
		}
		return out
	}
}

func setupPatchTest(t *testing.T, database string, collections ...string) (*mongo.Client, config) {
	ctx := context.Background()
	client, cfg := testClient(t)
	cleanup := func() { require.NoError(t, client.Database(database).Drop(ctx)) }
	cleanup()
	t.Cleanup(cleanup)
	for _, c := range collections {
		require.NoError(t, client.Database(database).CreateCollection(ctx, c))
	}
	return client, cfg
}

func TestCapturePatches(t *testing.T) {
	const database = "testPatches"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database, "patched", "whole")
	patched, whole := client.Database(database).Collection("patched"), client.Database(database).Collection("whole")
	_, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "patched", true), makePatchBinding(t, database, "whole", false))

	const (
		reset = `"_meta":{"before":null,"op":"u","snapshot":null},"_meta_mongo_patch":"reset"`
		set   = `"_meta":{"before":null,"op":"u","snapshot":null},"_meta_mongo_patch":"set"`
		// The pre-image is only in the first patch of an update.
		thenSet = `"_meta":{"op":"u"},"_meta_mongo_patch":"set"`
		full    = `"_meta":{"op":"u"}`
	)

	initial := bson.D{
		{Key: "a", Value: 1}, {Key: "o", Value: bson.D{{Key: "p", Value: 1}}}, {Key: "l", Value: bson.A{1, 2, 3}},
		{Key: "x.y", Value: 1}, {Key: "x", Value: bson.D{{Key: "y", Value: 1}, {Key: "0", Value: 1}}},
	}
	long := make(bson.A, 101)
	for i := range long {
		long[i] = 0
	}
	upd := func(op string, path string, value any) bson.D {
		return bson.D{{Key: op, Value: bson.D{{Key: path, Value: value}}}}
	}
	field := func(op string, name string, value any) mongo.Pipeline {
		args := bson.D{{Key: "field", Value: name}, {Key: "input", Value: "$$ROOT"}}
		if value != nil {
			args = append(args, bson.E{Key: "value", Value: value})
		}
		return mongo.Pipeline{{{Key: "$replaceWith", Value: bson.D{{Key: op, Value: args}}}}}
	}

	var tests = []struct {
		name   string
		update any
		want   []string // Properties following those of _meta, or whole documents.
	}{
		{"scalar", upd("$set", "a", 2), []string{set + `,"a":2`}},
		{"null field", upd("$set", "a", nil), []string{set + `,"a":null`}},
		{"nested field", upd("$set", "o.q", "v"), []string{set + `,"o":{"q":"v"}`}},
		{"removed field", upd("$unset", "o.p", 1), []string{reset + `,"o":{"p":null}`}},
		{"replaced object", upd("$set", "o", bson.D{{Key: "z", Value: 1}}), []string{reset + `,"o":{}`, thenSet + `,"o":{"z":1}`}},
		{"emptied object", upd("$set", "o", bson.D{}), []string{reset + `,"o":{}`, thenSet + `,"o":{}`}},
		{"replaced array", upd("$set", "l", bson.A{9}), []string{reset + `,"l":[]`, thenSet + `,"l":[9]`}},
		{"pushed item", upd("$push", "l", 4), []string{set + `,"l":[null,null,null,4]`}},
		{"item set to an object", upd("$set", "l.1", bson.D{{Key: "z", Value: 1}}), []string{reset + `,"l":[null,{}]`, thenSet + `,"l":[null,{"z":1}]`}},
		{"dotted name", field("$setField", "x.y", 2), []string{set + `,"x.y":2`}},
		{"removed dotted name", field("$unsetField", "x.y", nil), []string{reset + `,"x.y":null`}},
		{"path like the dotted name", upd("$set", "x.y", 2), []string{set + `,"x":{"y":2}`}},
		{"numeric name", upd("$set", "x.0", 2), []string{set + `,"x":{"0":2}`}},
		{"several changes", bson.D{
			{Key: "$set", Value: bson.D{{Key: "o", Value: bson.D{{Key: "z", Value: 1}}}, {Key: "l.1", Value: "new"}}},
			{Key: "$unset", Value: bson.D{{Key: "a", Value: 1}}},
		}, []string{reset + `,"a":null,"o":{}`, thenSet + `,"l":[null,"new"],"o":{"z":1}`}},
		{"name with a leading zero", upd("$set", "x.01", 2), []string{set + `,"x":{"01":2}`}},
		{"numeric root name", upd("$set", "0", 2), []string{`{"0":2,"_id":"15 numeric root name",` + set + `}`}},
		{"numeric root name of an object", upd("$set", "0.p", 2), []string{
			`{"0":{},"_id":"16 numeric root name of an object",` + reset + `}`,
			`{"0":{"p":2},"_id":"16 numeric root name of an object",` + thenSet + `}`,
		}},
		{"reserved names", bson.D{{Key: "$set", Value: bson.D{{Key: "_meta", Value: 1}, {Key: patchMarker, Value: "reset"}, {Key: "a", Value: 2}}}}, []string{set + `,"a":2`}},
		{"only reserved names", upd("$set", "_meta", 1), []string{set}},

		// These can't be patches.
		{"null item", upd("$set", "l.0", nil), []string{full + `,"a":1,"l":[null,2,3],"o":{"p":1},"x":{"0":1,"y":1},"x.y":1`}},
		{"unset item", upd("$unset", "l.0", 1), []string{full + `,"a":1,"l":[null,2,3],"o":{"p":1},"x":{"0":1,"y":1},"x.y":1`}},
		{"truncated array", mongo.Pipeline{{{Key: "$set", Value: bson.D{{Key: "l", Value: bson.D{{Key: "$slice", Value: bson.A{"$l", 2}}}}}}}}, []string{full + `,"a":1,"l":[1,2],"o":{"p":1},"x":{"0":1,"y":1},"x.y":1`}},
	}

	docs := func(id string, props []string) (out []string) {
		for _, p := range props {
			if strings.HasPrefix(p, "{") {
				out = append(out, p)
				continue
			}
			out = append(out, fmt.Sprintf(`{"_id":%q,%s}`, id, p))
		}
		return out
	}
	var want []string
	var ids []any
	for i, tt := range tests {
		id := fmt.Sprintf("%02d %s", i, tt.name)
		ids = append(ids, append(bson.D{{Key: "_id", Value: id}}, initial...))
		want = append(want, docs(id, tt.want)...)
	}
	_, err := patched.InsertMany(ctx, append(ids,
		bson.D{{Key: "_id", Value: "long"}, {Key: "l", Value: long[:99]}},
		bson.D{{Key: "_id", Value: "reserved"}, {Key: patchMarker, Value: "reset"}, {Key: "a", Value: 1}},
		bson.D{{Key: "_id", Value: "gone"}, {Key: "l", Value: bson.A{1}}},
	))
	require.NoError(t, err)
	_, err = whole.InsertOne(ctx, bson.D{{Key: "_id", Value: "w"}, {Key: "a", Value: 1}, {Key: "b", Value: 1}})
	require.NoError(t, err)

	// A source document can't pass for a patch.
	backfilled := run("patched")
	require.Contains(t, backfilled, `{"_id":"reserved","_meta":{"op":"c","snapshot":true},"a":1}`)
	require.NotContains(t, strings.Join(backfilled, ""), patchMarker)

	for i, tt := range tests {
		_, err := patched.UpdateByID(ctx, fmt.Sprintf("%02d %s", i, tt.name), tt.update)
		require.NoError(t, err)
	}

	// Items 99 and 100 are to either side of the limit of a patch.
	for i := 99; i <= 100; i++ {
		_, err = patched.UpdateByID(ctx, "long", upd("$push", "l", 7))
		require.NoError(t, err)
	}
	zeros, nulls := strings.Repeat("0,", 99), strings.Repeat("null,", 99)
	want = append(want, docs("long", []string{set + `,"l":[` + nulls + `7]`, full + `,"l":[` + zeros + `7,7]`})...)

	// A looked-up document that is gone emits only its deletion.
	_, err = patched.UpdateByID(ctx, "gone", upd("$set", "l.0", nil))
	require.NoError(t, err)
	_, err = patched.DeleteOne(ctx, bson.D{{Key: "_id", Value: "gone"}})
	require.NoError(t, err)
	want = append(want, `{"_id":"gone","_meta":{"op":"d"}}`)

	_, err = patched.ReplaceOne(ctx, bson.D{{Key: "_id", Value: "reserved"}}, bson.D{{Key: "a", Value: 2}})
	require.NoError(t, err)
	want = append(want, `{"_id":"reserved","_meta":{"op":"u"},"a":2}`)

	// An unpatched collection of the same database is unaffected.
	_, err = whole.UpdateByID(ctx, "w", upd("$set", "a", 2))
	require.NoError(t, err)

	require.Equal(t, want, run("patched"))

	_, err = whole.UpdateByID(ctx, "w", upd("$set", "a", 3))
	require.NoError(t, err)
	require.Equal(t, []string{`{"_id":"w","_meta":{"op":"u"},"a":3,"b":1}`}, run("whole"))
}

func TestPatchLookupReasons(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transcoder, err := NewTranscoder(ctx)
	require.NoError(t, err)

	var want = []string{"truncatedArray", "highArrayIndex", "nullArrayItem", "removedArrayItem", "", "highArrayIndex", "invalidString", "invalidString"}
	var events []bson.Raw
	var opts []transcodeOptions
	for _, update := range []bson.D{
		{{Key: "truncatedArrays", Value: bson.A{bson.D{{Key: "field", Value: "l"}, {Key: "newSize", Value: 1}}}}},
		{{Key: "updatedFields", Value: bson.D{{Key: "l.100", Value: 1}}}},
		{{Key: "updatedFields", Value: bson.D{{Key: "l.1", Value: nil}}}},
		{{Key: "removedFields", Value: bson.A{"l.1"}}},
		{{Key: "updatedFields", Value: bson.D{{Key: "l.1", Value: 1}}}},
		{{Key: "removedFields", Value: bson.A{"l.100.x"}}},
		{{Key: "updatedFields", Value: bson.D{{Key: "s", Value: "a\x80b"}}}},
		{{Key: "removedFields", Value: bson.A{"a\x80b"}}},
	} {
		event, err := bson.Marshal(bson.D{
			{Key: "operationType", Value: "update"},
			{Key: "ns", Value: bson.D{{Key: "db", Value: "db"}, {Key: "coll", Value: "c"}}},
			{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "d"}}},
			{Key: "updateDescription", Value: update},
		})
		require.NoError(t, err)
		events, opts = append(events, event), append(opts, transcodeOptions{patches: true})
	}
	responses, err := transcoder.TranscodeBatch(events, opts)
	require.NoError(t, err)
	for i, resp := range responses {
		require.Equal(t, want[i], resp.LookupReason)
		require.Equal(t, want[i] != "", resp.LookupEvent != nil)
	}
	require.Equal(t, "d", responses[0].LookupEvent.Lookup("documentKey", "_id").StringValue())
}

// Updates during a backfill are patches too, and the backfill then captures the whole
// document.
func TestCapturePatchesDuringBackfill(t *testing.T) {
	const database = "testPatchesBackfill"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database, "c", "other")
	coll := client.Database(database).Collection("c")
	cs, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "c", true), makePatchBinding(t, database, "other", true))
	_, err := client.Database(database).Collection("other").InsertOne(ctx, bson.D{{Key: "_id", Value: "o"}})
	require.NoError(t, err)
	require.Empty(t, run("c")) // Sets the resume token of the database.

	var state captureState
	require.NoError(t, json.Unmarshal(cs.Checkpoint, &state))
	require.NotEmpty(t, state.DatabaseResumeTokens)
	delete(state.Resources, boilerplate.StateKey(cs.Bindings[0].StateKey))
	cs.Checkpoint, err = json.Marshal(state)
	require.NoError(t, err)

	update := func(n int) {
		_, err := coll.UpdateByID(ctx, "d", bson.D{{Key: "$set", Value: bson.D{{Key: "n", Value: n}}}})
		require.NoError(t, err)
	}
	_, err = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d"}, {Key: "a", Value: 1}})
	require.NoError(t, err)
	update(1)
	require.Equal(t, []string{
		`{"_id":"d","_meta":{"op":"c"},"a":1}`,
		`{"_id":"d","_meta":{"before":null,"op":"u","snapshot":null},"_meta_mongo_patch":"set","n":1}`,
		`{"_id":"d","_meta":{"op":"c","snapshot":true},"a":1,"n":1}`,
	}, run("c"))

	update(2)
	require.Equal(t, []string{
		`{"_id":"d","_meta":{"before":null,"op":"u","snapshot":null},"_meta_mongo_patch":"set","n":2}`,
	}, run("c"))
}

// Turning patches on or off needs no backfill, including when the capture stopped
// after a change event that was split under the other setting.
func TestCapturePatchesToggled(t *testing.T) {
	const database = "testPatchesToggled"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database)
	require.NoError(t, client.Database(database).CreateCollection(ctx, "c",
		options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})))
	coll := client.Database(database).Collection("c")

	cs, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "c", false))
	big := strings.Repeat("value", 1_800_000)
	_, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d"}, {Key: "big", Value: big}, {Key: "n", Value: 0}})
	require.NoError(t, err)
	require.Len(t, run("c"), 1)

	for i, patches := range []bool{false, true, false, true} {
		cs.Bindings = []*flow.CaptureSpec_Binding{makePatchBinding(t, database, "c", patches)}
		_, err = coll.UpdateByID(ctx, "d", bson.D{{Key: "$set", Value: bson.D{{Key: "n", Value: i + 1}}}})
		require.NoError(t, err)

		// Resuming after an event that is no longer split captures it again.
		docs := run("c")
		require.NotEmpty(t, docs)
		require.LessOrEqual(t, len(docs), 2)
		docs = docs[len(docs)-1:]
		require.Contains(t, docs[0], fmt.Sprintf(`"n":%d`, i+1))
		require.Equal(t, patches, strings.Contains(docs[0], patchMarker))
		require.Contains(t, docs[0], `"before":{`)
		// The value of `big` is in the pre-image, and in the document if it's whole.
		want := 1
		if !patches {
			want = 2
		}
		require.Equal(t, want, strings.Count(docs[0], `"big":`))
	}
}

// An update can become two patches of an event that MongoDB split.
func TestCapturePatchesSplitEvent(t *testing.T) {
	const database = "testPatchesSplit"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database)
	require.NoError(t, client.Database(database).CreateCollection(ctx, "c",
		options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})))
	coll := client.Database(database).Collection("c")
	_, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "c", true))

	value := func(s string) bson.D { return bson.D{{Key: "v", Value: strings.Repeat(s, 9_000_000)}} }
	_, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "d"}, {Key: "o", Value: value("a")}})
	require.NoError(t, err)
	require.Len(t, run("c"), 1)

	_, err = coll.UpdateByID(ctx, "d", bson.D{{Key: "$set", Value: bson.D{{Key: "o", Value: value("b")}}}})
	require.NoError(t, err)
	docs := run("c")
	require.Len(t, docs, 2)
	require.Contains(t, docs[0], `"_meta_mongo_patch":"reset","o":{}}`)
	require.Contains(t, docs[0], `"before":{"_id":"d","o":{"v":"aaa`)
	require.Contains(t, docs[1], `"_meta_mongo_patch":"set","o":{"v":"bbb`)
	require.NotContains(t, docs[1], `"before"`)
}

// Looking up documents must not disturb a split event that the same batch starts, or
// ends. Each update keeps its own pre-image.
func TestCapturePatchesLookups(t *testing.T) {
	const database = "testPatchesLookups"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database)
	require.NoError(t, client.Database(database).CreateCollection(ctx, "c",
		options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})))
	coll := client.Database(database).Collection("c")
	_, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "c", true))

	const small = maxLookups + 5
	docs := []any{bson.D{{Key: "_id", Value: "big"}, {Key: "v", Value: strings.Repeat("a", 9_000_000)}}}
	for i := range small {
		docs = append(docs, bson.D{{Key: "_id", Value: fmt.Sprintf("small%02d", i)}, {Key: "l", Value: bson.A{1, 2}}})
	}
	_, err := coll.InsertMany(ctx, docs)
	require.NoError(t, err)
	require.Len(t, run("c"), len(docs))

	setNulls := func() {
		for item := range 2 {
			_, err := coll.UpdateMany(ctx, bson.D{{Key: "l", Value: bson.D{{Key: "$exists", Value: true}}}},
				bson.D{{Key: "$set", Value: bson.D{{Key: fmt.Sprintf("l.%d", item), Value: nil}}}})
			require.NoError(t, err)
		}
	}
	setNulls()
	_, err = coll.UpdateByID(ctx, "big", bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: strings.Repeat("b", 9_000_000)}}}})
	require.NoError(t, err)
	_, err = coll.UpdateMany(ctx, bson.D{{Key: "l", Value: bson.D{{Key: "$exists", Value: true}}}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "l", Value: bson.A{1, 2}}}}})
	require.NoError(t, err)
	setNulls()

	var big, before int
	last := make(map[string]string)
	for _, doc := range run("c") {
		var parsed struct {
			ID    string `json:"_id"`
			Patch string `json:"_meta_mongo_patch"`
			L     json.RawMessage
			Meta  struct{ Before json.RawMessage } `json:"_meta"`
		}
		require.NoError(t, json.Unmarshal([]byte(doc), &parsed))
		if len(parsed.Meta.Before) > 4 { // Not null.
			before++
		}
		if parsed.ID == "big" {
			big++
		} else if parsed.Patch == "" {
			last[parsed.ID] = string(parsed.L)
		} else {
			delete(last, parsed.ID) // An update after the lookup, which has to be followed by another.
		}
	}
	require.Equal(t, 1, big)
	require.Equal(t, 1+5*small, before)
	require.Len(t, last, small)
	for id, l := range last {
		require.Equal(t, "[null,null]", l, id)
	}
}

func TestMergeLookups(t *testing.T) {
	lookup := func(collection string, id any, reason string) *TranscoderResponse {
		event, err := bson.Marshal(bson.D{{Key: "documentKey", Value: bson.D{{Key: "_id", Value: id}}}})
		require.NoError(t, err)
		return &TranscoderResponse{Collection: collection, LookupEvent: event, LookupReason: reason}
	}
	withPreImage := lookup("a", 1, "z")
	event, err := bson.Marshal(bson.D{{Key: "documentKey", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "fullDocumentBeforeChange", Value: bson.D{}}})
	require.NoError(t, err)
	withPreImage.LookupEvent = event
	patch := &TranscoderResponse{Collection: "a", Document: json.RawMessage(`{}`)}
	responses := []*TranscoderResponse{lookup("a", 1, "x"), withPreImage, lookup("b", 1, "x"), patch, lookup("a", "1", "y"), lookup("a", 1, "y"), patch}
	want := append([]*TranscoderResponse{{IsSkip: true}}, responses[1:]...)

	c := &capture{lookedUpDocs: make(map[string]int)}
	c.mergeLookups(responses)
	require.Equal(t, want, responses)
	require.Equal(t, map[string]int{"x": 2, "y": 2, "z": 1}, c.lookedUpDocs)
}

// The capture can stop after an event of a type that only patches request.
func TestCapturePatchesOffAfterExpandedEvent(t *testing.T) {
	const database = "testPatchesExpanded"
	ctx := context.Background()
	client, cfg := setupPatchTest(t, database, "c")
	coll := client.Database(database).Collection("c")
	cs, run := newPatchCapture(t, cfg, makePatchBinding(t, database, "c", false))
	_, err := coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "a"}})
	require.NoError(t, err)
	require.Len(t, run("c"), 1)

	watch, err := client.Database(database).Watch(ctx, mongo.Pipeline{}, options.ChangeStream().SetShowExpandedEvents(true))
	require.NoError(t, err)
	defer watch.Close(ctx)
	_, err = coll.Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "x", Value: 1}}})
	require.NoError(t, err)
	require.True(t, watch.Next(ctx))
	require.Equal(t, "createIndexes", watch.Current.Lookup("operationType").StringValue())
	_, err = coll.InsertOne(ctx, bson.D{{Key: "_id", Value: "b"}})
	require.NoError(t, err)

	var state captureState
	require.NoError(t, json.Unmarshal(cs.Checkpoint, &state))
	state.DatabaseResumeTokens[database] = watch.Current.Lookup("_id").Document()
	cs.Checkpoint, err = json.Marshal(state)
	require.NoError(t, err)
	require.Equal(t, []string{`{"_id":"b","_meta":{"op":"c"}}`}, run("c"))
}

func TestCheckPatchSupport(t *testing.T) {
	ctx := context.Background()
	client, cfg := testClient(t)
	server, err := getServerInfo(ctx, cfg, client, cfg.Database)
	require.NoError(t, err)
	require.NoError(t, checkPatchSupport(ctx, client, cfg.Database, server))

	for _, version := range [][]int{nil, {5, 0, 0}, {6, 0, 28, 0}} {
		require.ErrorContains(t, checkPatchSupport(ctx, client, cfg.Database, &serverInfo{versionArray: version}), "requires MongoDB 6.1 or later")
	}
}

func TestValidatePatchCollection(t *testing.T) {
	bundled := json.RawMessage(`{"$defs":{"flow://connector-schema":` + string(minimalSchema) + `},"$ref":"flow://connector-schema"}`)
	valid := func() flow.CollectionSpec {
		return flow.CollectionSpec{
			Name:            "acmeCo/c",
			Key:             []string{"/_id"},
			WriteSchemaJson: bundled,
			Projections: []flow.Projection{
				{Field: "db", Ptr: "/_meta/source/db"}, // Ordered by field.
				{Field: "op", Ptr: "/_meta/op"},
				{Field: "status", Ptr: "/status"},
			},
		}
	}
	require.NoError(t, validatePatchCollection(valid()))

	for _, tt := range []struct {
		name string
		edit func(*flow.CollectionSpec)
		want string
	}{
		{"partitioned on the source", func(c *flow.CollectionSpec) { c.PartitionFields = []string{"db"} }, ""},
		{"partitioned on a document field", func(c *flow.CollectionSpec) { c.PartitionFields = []string{"status"} }, "partitioned"},
		{"partitioned on the operation", func(c *flow.CollectionSpec) { c.PartitionFields = []string{"op"} }, "partitioned"},
		{"other key", func(c *flow.CollectionSpec) { c.Key = []string{"/status"} }, "must have the key"},
		{"discovered before patches", func(c *flow.CollectionSpec) { c.WriteSchemaJson = json.RawMessage(`{"type":"object"}`) }, "refresh"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := valid()
			tt.edit(&c)
			err := validatePatchCollection(c)
			if tt.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tt.want)
			}
		})
	}
}
