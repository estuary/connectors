package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

// The rejections are what real servers answer.
func TestSupportsPreImagesRejected(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	for _, tc := range []struct {
		name string
		err  mtest.CommandError
	}{
		{
			name: "DocumentDB 8.0.1",
			err:  mtest.CommandError{Code: 20, Message: "$changeStreamSplitLargeEvent is not permitted in a $changeStream pipeline"},
		},
		{
			name: "DocumentDB 8.0.3",
			err:  mtest.CommandError{Code: 40415, Message: "BSON field '$changeStream.fullDocumentBeforeChange' is an unknown field."},
		},
	} {
		mt.Run(tc.name, func(mt *mtest.T) {
			mt.AddMockResponses(mtest.CreateCommandErrorResponse(tc.err))
			ok, err := supportsPreImages(context.Background(), mt.Client, "test", buildInfo{Version: "8.0.0", VersionArray: []int{8, 0, 0, 0}})
			require.NoError(mt, err)
			require.False(mt, ok)

			// The probe has to ask for what captures ask for.
			cmd := mt.GetStartedEvent().Command
			option := cmd.Lookup("pipeline", "0", "$changeStream", "fullDocumentBeforeChange")
			require.Equal(mt, "whenAvailable", option.StringValue())
		})
	}

	mt.Run("other errors are reported", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 8000, Message: "something else"}))
		_, err := supportsPreImages(context.Background(), mt.Client, "test", buildInfo{Version: "8.0.0", VersionArray: []int{8, 0, 0, 0}})
		require.ErrorContains(mt, err, "something else")
	})
}

func TestSupportsPreImages(t *testing.T) {
	ctx := context.Background()
	client, cfg := testClient(t)

	var info buildInfo
	require.NoError(t, client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info))

	ok, err := supportsPreImages(ctx, client, cfg.Database, info)
	require.NoError(t, err)
	require.True(t, ok)
}
