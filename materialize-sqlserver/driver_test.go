package connector

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"github.com/estuary/connectors/go/common"
	"os/exec"
	"strings"
	"testing"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/stretchr/testify/require"

	_ "github.com/microsoft/go-mssqldb"
)

func testConfig() config {
	return config{
		Address:  "localhost:1433",
		User:     "sa",
		Password: "!Flow1234",
		Database: "master",
		Advanced: advancedConfig{
			NoFlowDocument: true,
			FeatureFlags:   "allow_existing_tables_for_new_bindings",
		},
	}
}

// startDatabase runs the local SQL Server for the duration of t, and skips t
// in short mode.
func startDatabase(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}
	require.NoError(t, exec.Command("docker", "compose", "-f", "docker-compose.yaml", "up", "--wait").Run())
	t.Cleanup(func() {
		exec.Command("docker", "compose", "-f", "docker-compose.yaml", "down", "-v").Run()
	})
}

func TestIntegration(t *testing.T) {
	startDatabase(t)

	makeResourceFn := func(table string, delta bool) tableConfig {
		return tableConfig{
			Table: table,
			Delta: delta,
		}
	}

	t.Run("materialize", func(t *testing.T) {
		sql.RunMaterializationTest(t, NewDriver(), "testdata/materialize.flow.yaml", makeResourceFn, nil,
			sql.RuntimeConfig{Shards: 1, Fidelity: m.FidelityTotal})
	})

	t.Run("materialize-no-flow-document", func(t *testing.T) {
		sql.RunMaterializationTest(t, NewDriver(), "testdata/materialize.flow.yaml", makeResourceFn, nil,
			sql.RuntimeConfig{Shards: 1, Fidelity: m.FidelityTotal,
				ConfigOverrides: map[string]any{"advanced.no_flow_document": true}})
	})

	t.Run("inferred-deletes", func(t *testing.T) {
		if testutil.RuntimeV1() {
			t.Skip("backfill signals require runtime-next")
		}
		testutil.RunTestAllTasks(t, "testdata/inferred-deletes.flow.yaml", func(t *testing.T, bundled []byte, taskName string, cfg config) {
			for _, hardDelete := range []bool{true, false} {
				t.Run(fmt.Sprintf("hardDelete=%t", hardDelete), func(t *testing.T) {
					var ctx = context.Background()
					var task = sql.PrepareTestTask(t, NewDriver(), bundled, taskName, cfg, makeResourceFn,
						sql.RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": hardDelete}})
					connector, err := cfg.ToSQLConnector(ctx)
					require.NoError(t, err)
					var db = stdsql.OpenDB(connector)
					defer db.Close()

					testutil.RunFlowctl(t, "raw", "preview-next",
						"--name", task.Name,
						"--source", task.SourcePath,
						"--fixture", "testdata/inferred-deletes.fixture.json",
						"--shards", "1",
						"--timeout", "5m",
						"--network", "flow-test",
					)

					// The fixture stores ids 1-3, then re-stores only id 1 during a
					// backfill. Only a standard table with a flow_published_at column
					// loses the rows published before the backfill, or with soft
					// deletes has them marked deleted ("d").
					var standard = []string{"1"}
					if !hardDelete {
						standard = []string{"1", "2d", "3d"}
					}
					for table, want := range map[string][]string{
						"inferred_deletes_standard":        standard,
						"inferred_deletes_delta":           {"1", "1", "2", "3"},
						"inferred_deletes_no_published_at": {"1", "2", "3"},
					} {
						var rows, err = db.QueryContext(ctx, "SELECT id, [_meta/op] FROM "+task.Resource(t, table)+" ORDER BY id;")
						require.NoError(t, err)
						var got []string
						for rows.Next() {
							var id int64
							var op *string
							require.NoError(t, rows.Scan(&id, &op))
							if op != nil && *op == "d" {
								got = append(got, fmt.Sprint(id)+"d")
							} else {
								got = append(got, fmt.Sprint(id))
							}
						}
						require.NoError(t, rows.Err())
						require.NoError(t, rows.Close())
						require.Equal(t, want, got, table)
					}
				})
			}
		})
	})

	t.Run("apply", func(t *testing.T) {
		sql.RunApplyTest(t, NewDriver(), "testdata/apply.flow.yaml", makeResourceFn)
	})

	t.Run("migrate", func(t *testing.T) {
		sql.RunMigrationTest(t, NewDriver(), "testdata/migrate.flow.yaml", makeResourceFn, nil)
	})

	t.Run("fence", func(t *testing.T) {
		var templates = renderTemplates(testDialect)
		sql.RunFencingTest(
			t,
			NewDriver(),
			"testdata/fence.flow.yaml",
			makeResourceFn,
			templates.createTargetTable,
			func(ctx context.Context, client sql.Client, fence sql.Fence) error {
				var fenceUpdate strings.Builder
				if err := templates.updateFence.Execute(&fenceUpdate, fence); err != nil {
					return fmt.Errorf("evaluating fence template: %w", err)
				}
				return client.ExecStatements(ctx, []string{fenceUpdate.String()})
			},
		)
	})
}

func TestPrereqs(t *testing.T) {
	startDatabase(t)

	cfg := testConfig()

	tests := []struct {
		name string
		cfg  func(config) config
		want []string
	}{
		{
			name: "valid",
			cfg:  func(cfg config) config { return cfg },
			want: nil,
		},
		{
			name: "wrong username",
			cfg: func(cfg config) config {
				cfg.User = "wrong" + cfg.User
				return cfg
			},
			want: []string{"Login failed for user 'wrongsa'"},
		},
		{
			name: "wrong password",
			cfg: func(cfg config) config {
				cfg.Password = "wrong" + cfg.Password
				return cfg
			},
			want: []string{"Login failed for user 'sa'"},
		},
		{
			name: "wrong database",
			cfg: func(cfg config) config {
				cfg.Database = "wrong" + cfg.Database
				return cfg
			},
			want: []string{"Cannot open database \"wrongmaster\" that was requested by the login."},
		},
	}

	ctx := context.Background()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var actual = preReqs(ctx, tt.cfg(cfg), common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{})).Unwrap()

			require.Equal(t, len(tt.want), len(actual))
			for i := 0; i < len(tt.want); i++ {
				require.ErrorContains(t, actual[i], tt.want[i])
			}
		})
	}
}

// NewEndpoint runs before the prerequisite checks, so a login failure must be
// reported as a connection failure rather than as the first query it runs.
func TestNewEndpointConnectError(t *testing.T) {
	startDatabase(t)

	cfg := testConfig()
	cfg.Password = "wrong" + cfg.Password

	_, err := NewDriver().NewEndpoint(context.Background(), cfg, common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{}))
	require.ErrorContains(t, err, "unable to connect to database: ")
	require.ErrorContains(t, err, "Login failed for user 'sa'")

	var userErr *cerrors.UserError
	require.ErrorAs(t, err, &userErr)
}
