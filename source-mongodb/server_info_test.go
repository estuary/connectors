package main

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestRejectsPreImages(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		// What real servers answer.
		{"DocumentDB 8.0.1", mongo.CommandError{Code: 20, Message: "$changeStreamSplitLargeEvent is not permitted in a $changeStream pipeline"}, true},
		{"DocumentDB 8.0.3", mongo.CommandError{Code: 40415, Message: "BSON field '$changeStream.fullDocumentBeforeChange' is an unknown field."}, true},

		{"other command error", mongo.CommandError{Code: 8000, Message: "something else"}, false},
		{"not a command error", errors.New("dialing for fullDocumentBeforeChange"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, rejectsPreImages(tc.err))
		})
	}
}

func TestSupportsPreImages(t *testing.T) {
	ctx := context.Background()
	_, cfg := testClient(t)

	var probes []bson.Raw
	uri := cfg.ToURI()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri.String()).SetMonitor(&event.CommandMonitor{
		Started: func(_ context.Context, e *event.CommandStartedEvent) {
			if e.CommandName == "aggregate" {
				probes = append(probes, append(bson.Raw(nil), e.Command...))
			}
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { client.Disconnect(ctx) })

	var info buildInfo
	require.NoError(t, client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info))

	ok, err := supportsPreImages(ctx, client, cfg.Database, info)
	require.NoError(t, err)
	require.True(t, ok)

	// The probe has to ask for what captures ask for.
	require.Len(t, probes, 1)
	require.Equal(t, "whenAvailable", probes[0].Lookup("pipeline", "0", "$changeStream", "fullDocumentBeforeChange").StringValue())
	_, err = probes[0].LookupErr("pipeline", "1", "$changeStreamSplitLargeEvent")
	require.NoError(t, err)
}
