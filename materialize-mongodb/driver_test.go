package connector

import (
	"context"
	"os/exec"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate/testutil"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// TestIsIntegerKeyType guards the eligibility filter that decides which key
// fields storeDocument attempts to restore. Only a solely-integer type (modulo
// null) qualifies: a polymorphic key isn't guaranteed to pack as int64, so
// restoring it unconditionally could flip its stored BSON type inconsistently
// across documents.
func TestIsIntegerKeyType(t *testing.T) {
	cases := []struct {
		name  string
		types []string
		want  bool
	}{
		{"integer", []string{"integer"}, true},
		{"nullable integer", []string{"integer", "null"}, true},
		{"string", []string{"string"}, false},
		{"boolean", []string{"boolean"}, false},
		{"polymorphic integer or string", []string{"integer", "string"}, false},
		{"only null", []string{"null"}, false},
		{"empty", nil, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, isIntegerKeyType(c.types))
		})
	}
}

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	makeResourceFn := func(collection string, delta bool) resource {
		return resource{Collection: collection, DeltaUpdates: delta}
	}

	require.NoError(t, exec.Command("docker", "compose", "-f", "docker-compose.yaml", "up", "--wait").Run())
	t.Cleanup(func() {
		exec.Command("docker", "compose", "-f", "docker-compose.yaml", "down", "-v").Run()
	})

	t.Run("materialize", func(t *testing.T) {
		boilerplate.RunMaterializationTest(t, NewMaterializer, "testdata/materialize.flow.yaml", makeResourceFn, nil,
			boilerplate.RuntimeConfig{Shards: 1, Fidelity: m.FidelityExact})
	})

	t.Run("apply", func(t *testing.T) {
		boilerplate.RunApplyTest(t, &driver{}, NewMaterializer, "testdata/apply.flow.yaml", makeResourceFn, boilerplate.RuntimeConfig{})
	})

	t.Run("migrate", func(t *testing.T) {
		boilerplate.RunMigrationTest(t, NewMaterializer, "testdata/migrate.flow.yaml", makeResourceFn, nil, boilerplate.RuntimeConfig{})
	})

	t.Run("inferred-deletes", func(t *testing.T) {
		if boilerplate.RuntimeV1() {
			t.Skip("backfill signals require runtime-next")
		}
		boilerplate.RunTestAllTasks(t, "testdata/inferred-deletes.flow.yaml", func(t *testing.T, bundled []byte, taskName string, cfg config) {
			var ctx = context.Background()
			var task = boilerplate.PrepareTestTask(t, NewMaterializer, bundled, taskName, cfg, makeResourceFn, boilerplate.RuntimeConfig{})
			client, err := connect(ctx, cfg)
			require.NoError(t, err)
			defer client.Disconnect(ctx)
			var db = client.Database(cfg.Database)

			// Each collection starts with a document stored by a connector
			// version that predates the publication time field.
			for _, name := range []string{"inferred_deletes_standard", "inferred_deletes_delta"} {
				_, err = db.Collection(task.Resource(t, name)).InsertOne(ctx, bson.D{{Key: "id", Value: int64(99)}, {Key: "_meta", Value: bson.D{}}})
				require.NoError(t, err)
			}

			boilerplate.RunFlowctl(t, "raw", "preview-next",
				"--name", task.Name,
				"--source", task.SourcePath,
				"--fixture", "testdata/inferred-deletes.fixture.json",
				"--shards", "1",
				"--timeout", "5m",
			)

			// The fixture stores ids 1-3, then re-stores only id 1 during a
			// backfill. Only the standard-updates collection loses the
			// documents published before the backfill, including the one
			// without a publication time.
			for name, want := range map[string][]int64{
				"inferred_deletes_standard": {1},
				"inferred_deletes_delta":    {1, 1, 2, 3, 99},
			} {
				cur, err := db.Collection(task.Resource(t, name)).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "id", Value: 1}}))
				require.NoError(t, err)
				var docs []struct {
					ID int64 `bson:"id"`
				}
				require.NoError(t, cur.All(ctx, &docs))
				var ids []int64
				for _, d := range docs {
					ids = append(ids, d.ID)
				}
				require.Equal(t, want, ids, name)
			}
		})
	})
}
