package connector

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"testing"

	"cloud.google.com/go/bigtable"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate/testutil"
	"github.com/stretchr/testify/require"
)

// testAll controls whether integration tests run against a real Cloud
// Bigtable instance in addition to the local emulator. The real-instance
// path requires the encrypted `config.gcp.yaml` to decrypt and a live
// instance pre-provisioned per `testdata/README.md`, so by default we
// only exercise the emulator. Opt in to the full matrix by setting the
// `BIGTABLE_TEST_ALL` environment variable or passing
// `-bigtable.test-all` to `go test`.
var testAll = flag.Bool("bigtable.test-all", false, "run integration tests against a real Cloud Bigtable instance in addition to the local emulator")

func testConfig() *config {
	return &config{
		ProjectID:  "test-project",
		InstanceID: "test-instance",
		Advanced: advancedConfig{
			Endpoint: "localhost:8086",
		},
	}
}

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	makeResourceFn := func(table string, delta bool) resource {
		return resource{Table: table}
	}

	require.NoError(t, exec.Command("docker", "compose", "-f", "docker-compose.yaml", "up", "--wait").Run())
	t.Cleanup(func() {
		exec.Command("docker", "compose", "-f", "docker-compose.yaml", "down", "-v").Run()
	})

	all := *testAll || os.Getenv("BIGTABLE_TEST_ALL") != ""

	materializeSpec := "testdata/materialize-local.flow.yaml"
	applySpec := "testdata/apply-local.flow.yaml"
	if all {
		materializeSpec = "testdata/materialize.flow.yaml"
		applySpec = "testdata/apply.flow.yaml"
	}

	t.Run("materialize", func(t *testing.T) {
		boilerplate.RunMaterializationTest(t, NewMaterializer, materializeSpec, makeResourceFn, nil,
			boilerplate.RuntimeConfig{Shards: 1, Fidelity: m.FidelityTotal})
	})

	t.Run("inferred-deletes", func(t *testing.T) {
		boilerplate.SkipRuntimeV1(t)

		ctx := t.Context()
		cfg := *testConfig()
		client, err := cfg.dataClient(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { client.Close() })

		bundled := boilerplate.RunFlowctl(t, "raw", "bundle", "--source", "testdata/inferred-deletes.flow.yaml")

		// The fixture stores ids 1-3 with _meta/op 'c', then re-stores only id
		// 1 with 'u' during a backfill. Only inferred_deletes_standard has
		// both flow_published_at and _meta/op selected, so only it deletes,
		// or with soft deletes marks 'd', the ids the backfill didn't re-send.
		// Hard deletes don't need _meta/op, so inferred_deletes_no_meta_op
		// also loses those ids with them.
		for _, tc := range []struct {
			hardDelete bool
			want       map[string]map[int64]string
		}{
			{
				hardDelete: true,
				want: map[string]map[int64]string{
					"inferred_deletes_standard":        {1: "u"},
					"inferred_deletes_no_published_at": {1: "u", 2: "c", 3: "c"},
					"inferred_deletes_no_meta_op":      {1: ""},
				},
			},
			{
				hardDelete: false,
				want: map[string]map[int64]string{
					"inferred_deletes_standard":        {1: "u", 2: "d", 3: "d"},
					"inferred_deletes_no_published_at": {1: "u", 2: "c", 3: "c"},
					"inferred_deletes_no_meta_op":      {1: "", 2: "", 3: ""},
				},
			},
		} {
			t.Run(fmt.Sprintf("hardDelete=%t", tc.hardDelete), func(t *testing.T) {
				task := boilerplate.PrepareTestTask(t, NewMaterializer, bundled,
					"acmeCo/tests/materialize-bigtable-inferred-deletes", cfg, makeResourceFn,
					boilerplate.RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": tc.hardDelete}})

				boilerplate.RunFlowctl(t, "raw", "preview-next",
					"--name", task.Name,
					"--source", task.SourcePath,
					"--fixture", "testdata/inferred-deletes.fixture.json",
					"--shards", "1",
					"--timeout", "5m",
					"--network", "flow-test",
				)

				for table, want := range tc.want {
					ops, err := readOps(ctx, client, task.Resource(t, table))
					require.NoError(t, err)
					require.Equal(t, want, ops, table)
				}
			})
		}
	})

	t.Run("apply", func(t *testing.T) {
		boilerplate.RunApplyTest(t, &driver{}, NewMaterializer, applySpec, makeResourceFn, boilerplate.RuntimeConfig{})
	})
}

// readOps returns the latest _meta/op value of each id stored in table, or an
// empty string for a row without one.
func readOps(ctx context.Context, client *bigtable.Client, table string) (map[int64]string, error) {
	ops := make(map[int64]string)
	var readErr error
	filter := bigtable.ChainFilters(
		bigtable.FamilyFilter(columnFamily),
		bigtable.ColumnFilter(`id|_meta/op`),
		bigtable.LatestNFilter(1),
	)
	err := client.Open(table).ReadRows(ctx, bigtable.InfiniteRange(""), func(r bigtable.Row) bool {
		var id []byte
		var op string
		for _, cell := range r[columnFamily] {
			switch cell.Column {
			case columnFamily + ":id":
				id = cell.Value
			case columnFamily + ":_meta/op":
				op = string(cell.Value)
			}
		}
		if len(id) != 8 {
			readErr = fmt.Errorf("row %q has no 8-byte id cell: %v", r.Key(), r[columnFamily])
			return false
		}
		ops[int64(binary.BigEndian.Uint64(id))] = op
		return true
	}, bigtable.RowFilter(filter))
	if err != nil {
		return nil, fmt.Errorf("reading table %q: %w", table, err)
	} else if readErr != nil {
		return nil, readErr
	}

	return ops, nil
}
