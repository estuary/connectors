package main

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"
)

// The errors are what real servers answer.
func TestIsChangeStreamsNotEnabled(t *testing.T) {
	require.True(t, isChangeStreamsNotEnabled(mongo.CommandError{Code: 136, Message: "modifyChangeStreams has not been run for this collection/database/cluster"}))
	// MongoDB uses the same code for another error.
	require.False(t, isChangeStreamsNotEnabled(mongo.CommandError{Code: 136, Message: "CollectionScan died due to position in capped collection being deleted"}))
	require.False(t, isChangeStreamsNotEnabled(mongo.CommandError{Code: 13, Message: "Authorization failure"}))
}

// The error responses are what real Amazon DocumentDB clusters answer. There is
// one binding, because the mock can't answer concurrent requests.
// CI skips this test, because the mock doesn't run with -short.
func TestCheckChangeStreamsEnabled(t *testing.T) {
	ctx := context.Background()
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	bindings := []bindingInfo{{resource: resource{Database: "db", Collection: "coll"}}}
	unauthorized := mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "Authorization failure"})
	authorized := mtest.CreateCursorResponse(0, "admin.$cmd.aggregate", mtest.FirstBatch)
	notEnabled := mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 136, Message: "modifyChangeStreams has not been run for this collection/database/cluster"})
	opened := mtest.CreateCursorResponse(0, "db.coll", mtest.FirstBatch)

	mt.Run("names the collection that is not enabled", func(mt *mtest.T) {
		for _, first := range []bson.D{unauthorized, authorized} {
			mt.AddMockResponses(first, notEnabled)
			err := checkChangeStreamsEnabled(ctx, mt.Client, bindings)
			require.ErrorContains(mt, err, "for 1 collection(s), so their changes can't be captured: db.coll. ")
		}
	})

	mt.Run("passes when enabled", func(mt *mtest.T) {
		mt.AddMockResponses(unauthorized, opened)
		require.NoError(mt, checkChangeStreamsEnabled(ctx, mt.Client, bindings))
	})

	mt.Run("ignores the server's other errors", func(mt *mtest.T) {
		mt.AddMockResponses(unauthorized, mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 136, Message: "CollectionScan died due to position in capped collection being deleted"}))
		require.NoError(mt, checkChangeStreamsEnabled(ctx, mt.Client, bindings))
	})

	mt.Run("reports network errors", func(mt *mtest.T) {
		// The driver tries again once.
		network := mtest.CreateCommandErrorResponse(mtest.CommandError{Message: "connection reset", Labels: []string{"NetworkError"}})
		mt.AddMockResponses(network, network)
		require.ErrorContains(mt, checkChangeStreamsEnabled(ctx, mt.Client, bindings), "connection reset")

		mt.ClearMockResponses()
		mt.AddMockResponses(unauthorized, network, network)
		require.ErrorContains(mt, checkChangeStreamsEnabled(ctx, mt.Client, bindings), "connection reset")
	})

	mt.Run("opens no streams on other servers", func(mt *mtest.T) {
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 40324, Message: "Unrecognized pipeline stage name: '$listChangeStreams'"}))
		require.NoError(mt, checkChangeStreamsEnabled(ctx, mt.Client, bindings))
		require.Len(mt, mt.GetAllStartedEvents(), 1)
	})
}

// MongoDB has no switch for change streams, whatever the user may do.
func TestMustEnableChangeStreamsMongoDB(t *testing.T) {
	ctx := context.Background()
	admin, cfg := testClient(t)

	ok, err := mustEnableChangeStreams(ctx, admin)
	require.NoError(t, err)
	require.False(t, ok)

	db := admin.Database("admin")
	dropUser := func() { db.RunCommand(ctx, bson.D{{Key: "dropUser", Value: "readsOneDatabase"}}) }
	dropUser()
	t.Cleanup(dropUser)
	require.NoError(t, db.RunCommand(ctx, bson.D{
		{Key: "createUser", Value: "readsOneDatabase"},
		{Key: "pwd", Value: "secret"},
		{Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: "read"}, {Key: "db", Value: cfg.Database}}}},
	}).Err())

	cfg.User, cfg.Password = "readsOneDatabase", "secret"
	client, err := (&driver{}).Connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { client.Disconnect(ctx) })

	ok, err = mustEnableChangeStreams(ctx, client)
	require.NoError(t, err)
	require.False(t, ok)
}
