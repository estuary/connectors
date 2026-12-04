package connector

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"github.com/estuary/connectors/go/common"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate/testutil"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/stretchr/testify/require"

	_ "github.com/go-sql-driver/mysql"
)

func testConfig() config {
	return config{
		Address:  "localhost:3306",
		User:     "flow",
		Password: "flow",
		Database: "flow",
		Timezone: "UTC",
		Advanced: advancedConfig{
			NoFlowDocument: true,
			FeatureFlags:   "allow_existing_tables_for_new_bindings",
		},
	}
}

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	makeResourceFn := func(table string, delta bool) tableConfig {
		return tableConfig{
			Table: table,
			Delta: delta,
		}
	}

	require.NoError(t, exec.Command("docker", "compose", "-f", "docker-compose.yaml", "up", "--wait").Run())
	t.Cleanup(func() {
		exec.Command("docker", "compose", "-f", "docker-compose.yaml", "down", "-v").Run()
	})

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
		if boilerplate.RuntimeV1() {
			t.Skip("backfill signals require runtime-next")
		}
		boilerplate.RunTestAllTasks(t, "testdata/inferred-deletes.flow.yaml", func(t *testing.T, bundled []byte, taskName string, cfg config) {
			for _, hardDelete := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/hardDelete=%t", taskName, hardDelete), func(t *testing.T) {
					var ctx = context.Background()
					var task = sql.PrepareTestTask(t, NewDriver(), bundled, taskName, cfg, makeResourceFn,
						sql.RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": hardDelete}})
					db, err := stdsql.Open("mysql", cfg.ToURI())
					require.NoError(t, err)
					defer db.Close()

					boilerplate.RunFlowctl(t, "raw", "preview-next",
						"--name", task.Name,
						"--source", task.SourcePath,
						"--fixture", "testdata/inferred-deletes.fixture.json",
						"--shards", "1",
						"--timeout", "5m",
						"--network", "flow-test",
					)

					// The fixture stores ids 1-3, then re-stores only id 1 during a
					// backfill. Only a standard table with a flow_published_at
					// column loses the rows published before the backfill, or with
					// soft deletes has them marked deleted ("d").
					var standard = []string{"1"}
					if !hardDelete {
						standard = []string{"1", "2d", "3d"}
					}
					for table, want := range map[string][]string{
						"inferred_deletes_standard":        standard,
						"inferred_deletes_delta":           {"1", "1", "2", "3"},
						"inferred_deletes_no_published_at": {"1", "2", "3"},
					} {
						var rows, err = db.QueryContext(ctx, "SELECT id, `_meta/op` FROM "+task.Resource(t, table)+" ORDER BY id;")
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
		var templates = renderTemplates(testDialect, "mysql")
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

	t.Run("additional table create sql", func(t *testing.T) {
		boilerplate.SkipRuntimeV1(t)
		ctx := context.Background()
		cfg := testConfig()

		db, err := stdsql.Open("mysql", cfg.ToURI())
		require.NoError(t, err)
		defer db.Close()

		c := &client{db: db}

		tableName := "test_additional_sql"
		indexName := "idx_extra"

		cleanup := func() { db.ExecContext(ctx, fmt.Sprintf("DROP TABLE %s;", testDialect.Identifier(tableName))) }
		cleanup()
		t.Cleanup(cleanup)

		tc := sql.TableCreate{
			Table: sql.Table{Identifier: testDialect.Identifier(tableName)},
			TableCreateSql: fmt.Sprintf(
				"CREATE TABLE %s (id INT NOT NULL, val VARCHAR(64) NOT NULL);",
				testDialect.Identifier(tableName),
			),
			Resource: tableConfig{
				Table: tableName,
				AdditionalSql: fmt.Sprintf(
					"CREATE INDEX %s ON %s (val); ALTER TABLE %s COMMENT = 'extra';",
					indexName,
					testDialect.Identifier(tableName),
					testDialect.Identifier(tableName),
				),
			},
		}

		require.NoError(t, c.CreateTable(ctx, tc))

		var indexCount int
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema = ? AND table_name = ? AND index_name = ?",
			cfg.Database, tableName, indexName,
		).Scan(&indexCount))
		require.Equal(t, 1, indexCount, "expected index created by AdditionalSql")

		var tableComment string
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT table_comment FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
			cfg.Database, tableName,
		).Scan(&tableComment))
		require.Equal(t, "extra", tableComment, "expected comment set by AdditionalSql")
	})

	t.Run("literals", func(t *testing.T) {
		for _, variant := range []string{"mysql", "mariadb", "singlestore"} {
			t.Run(variant, func(t *testing.T) {
				raw, err := boilerplate.ReadConfigFile("testdata/config." + variant + ".yaml")
				require.NoError(t, err)
				var cfg config
				require.NoError(t, json.Unmarshal(raw, &cfg))

				db, err := stdsql.Open("mysql", cfg.ToURI())
				require.NoError(t, err)
				defer db.Close()

				for _, want := range literalRoundTripValues {
					var got string
					require.NoError(t, db.QueryRow("SELECT "+testDialect.Literal(want)).Scan(&got), want)
					require.Equal(t, want, got)
				}
			})
		}
	})

	t.Run("apply changes", func(t *testing.T) {
		boilerplate.SkipRuntimeV1(t)
		boilerplate.RunTestAllTasks(t, "testdata/apply-changes.flow.yaml", func(t *testing.T, _ []byte, taskName string, cfg config) {
			t.Run(taskName, func(t *testing.T) {
				ctx := context.Background()

				db, err := stdsql.Open("mysql", cfg.ToURI())
				require.NoError(t, err)
				defer db.Close()

				tableName := "testing"

				cleanup := func() { db.ExecContext(ctx, fmt.Sprintf("DROP TABLE %s;", testDialect.Identifier(tableName))) }
				cleanup()
				t.Cleanup(cleanup)

				// These data types are somewhat interesting as test-cases to make sure
				// we don't lose anything about them when dropping nullability
				// constraints, since we must re-state the column definition when doing
				// that.
				q := fmt.Sprintf(`
			CREATE TABLE %s(
				vc123 VARCHAR(123) NOT NULL,
				vc256 VARCHAR(256) NOT NULL,
				t TEXT NOT NULL,
				lt LONGTEXT NOT NULL,
				n60 NUMERIC(65,0) NOT NULL,
				d DECIMAL NOT NULL,
				n NUMERIC NOT NULL,
				mn NUMERIC(30,5) NOT NULL,
				b123 BINARY(123) NOT NULL,
				vb123 VARBINARY(123) NOT NULL
			);
			`,
					testDialect.Identifier(tableName),
				)

				_, err = db.ExecContext(ctx, q)
				require.NoError(t, err)

				// Initial snapshot of the table, as created.
				original, err := snapshotTable(ctx, db, "def", cfg.Database, tableName)
				require.NoError(t, err)

				// Apply the spec, which will drop the nullability constraints because
				// none of the fields are in the materialized collection.
				boilerplate.RunFlowctl(
					t,
					"raw", "preview-next",
					"--name", taskName,
					"--source", "testdata/apply-changes.flow.yaml",
					"--fixture", "testdata/fixture.empty.json",
					"--network", "flow-test",
				)

				// Snapshot of the table after our apply.
				new, err := snapshotTable(ctx, db, "def", cfg.Database, tableName)
				require.NoError(t, err)

				var snap strings.Builder
				snap.WriteString("Pre-Apply Table Schema:\n")
				snap.WriteString(original)
				snap.WriteString("\nPost-Apply Table Schema:\n")
				snap.WriteString(new)
				cupaloy.SnapshotT(t, snap.String())
			})
		})
	})
}

func TestPrereqs(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}

	t.Skip("todo: fix pre-reqs tests")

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
			want: []string{"incorrect username or password (1045): Access denied for user 'wrongflow'"},
		},
		{
			name: "wrong password",
			cfg: func(cfg config) config {
				cfg.Password = "wrong" + cfg.Password
				return cfg
			},
			want: []string{"incorrect username or password (1045): Access denied for user 'flow'"},
		},
		{
			name: "wrong database",
			cfg: func(cfg config) config {
				cfg.Database = "wrong" + cfg.Database
				return cfg
			},
			want: []string{"database \"wrongflow\" cannot be accessed, it might not exist or you do not have permission to access it ("},
		},
		{
			name: "wrong address",
			cfg: func(cfg config) config {
				cfg.Address = cfg.Address + ".wrong"
				return cfg
			},
			want: []string{fmt.Sprintf("host at address %q cannot be found", cfg.Address+".wrong")},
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

func snapshotTable(ctx context.Context, db *stdsql.DB, catalog string, schema string, name string) (string, error) {
	q := fmt.Sprintf(`
	select column_name, is_nullable, data_type, column_type
	from information_schema.columns
	where 
		table_catalog = '%s' 
		and table_schema = '%s'
		and table_name = '%s';
`,
		catalog,
		schema,
		name,
	)

	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return "", err
	}
	defer rows.Close()

	type foundColumn struct {
		Name       string
		Nullable   string
		Type       string
		ColumnType string
	}

	cols := []foundColumn{}
	for rows.Next() {
		var c foundColumn
		if err := rows.Scan(&c.Name, &c.Nullable, &c.Type, &c.ColumnType); err != nil {
			return "", err
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}

	slices.SortFunc(cols, func(a, b foundColumn) int {
		return strings.Compare(a.Name, b.Name)
	})

	var out strings.Builder
	enc := json.NewEncoder(&out)
	for _, c := range cols {
		if err := enc.Encode(c); err != nil {
			return "", err
		}
	}

	return out.String(), nil
}
