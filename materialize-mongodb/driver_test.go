package connector

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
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
			client, err := connect(ctx, cfg)
			require.NoError(t, err)
			defer client.Disconnect(ctx)
			var db = client.Database(cfg.Database)

			// The fixture stores ids 1-3, then twice re-stores only id 1
			// during a backfill. Only the standard-updates collection applies
			// inferred deletes to the documents published before the
			// backfill, including the ones without a publication time. Hard
			// deletes remove them, and soft deletes mark them with _meta/op
			// 'd', except id 98, whose null _meta can't hold an op.
			for _, tc := range []struct {
				hardDelete bool
				want       map[string][]string
			}{
				{
					hardDelete: true,
					want: map[string][]string{
						"inferred_deletes_standard": {"1"},
						"inferred_deletes_delta":    {"1", "1", "1", "2", "3", "98", "99"},
					},
				},
				{
					hardDelete: false,
					want: map[string][]string{
						"inferred_deletes_standard": {"1", "2:d", "3:d", "98", "99:d"},
						"inferred_deletes_delta":    {"1", "1", "1", "2", "3", "98", "99"},
					},
				},
			} {
				t.Run(fmt.Sprintf("hardDelete=%t", tc.hardDelete), func(t *testing.T) {
					var task = boilerplate.PrepareTestTask(t, NewMaterializer, bundled, taskName, cfg, makeResourceFn,
						boilerplate.RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": tc.hardDelete}})

					// Each collection starts with documents stored by a
					// connector version that predates the publication time
					// field, one of them with a _meta that isn't an object.
					for name := range tc.want {
						_, err := db.Collection(task.Resource(t, name)).InsertMany(ctx, []any{
							bson.D{{Key: "id", Value: int64(98)}, {Key: "_meta", Value: nil}},
							bson.D{{Key: "id", Value: int64(99)}, {Key: "_meta", Value: bson.D{}}},
						})
						require.NoError(t, err)
					}

					boilerplate.RunFlowctl(t, "raw", "preview-next",
						"--name", task.Name,
						"--source", task.SourcePath,
						"--fixture", "testdata/inferred-deletes.fixture.json",
						"--shards", "1",
						"--timeout", "5m",
					)

					for name, want := range tc.want {
						cur, err := db.Collection(task.Resource(t, name)).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "id", Value: 1}}))
						require.NoError(t, err)
						var docs []struct {
							ID   int64 `bson:"id"`
							Meta struct {
								Op string `bson:"op"`
							} `bson:"_meta"`
						}
						require.NoError(t, cur.All(ctx, &docs))
						var got []string
						for _, d := range docs {
							var s = strconv.FormatInt(d.ID, 10)
							if d.Meta.Op == "d" {
								s += ":d"
							}
							got = append(got, s)
						}
						require.Equal(t, want, got, name)
					}
				})
			}
		})
	})
}
