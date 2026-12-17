package connector

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/databricks/databricks-sql-go/driverctx"

	m "github.com/estuary/connectors/go/materialize"
	testutil "github.com/estuary/connectors/materialize-boilerplate/testutil"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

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

	sanitizers := []func(string) string{
		func(s string) string {
			return regexp.MustCompile(`[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}`).
				ReplaceAllString(s, "<uuid>")
		},
	}

	// Databricks supports runtime-v2 scale-out, so its integration test always
	// runs with two shards.
	t.Run("materialize", func(t *testing.T) {
		sql.RunMaterializationTest(t, NewDriver(), "testdata/materialize.flow.yaml", makeResourceFn, sanitizers,
			sql.RuntimeConfig{Shards: 2, Fidelity: m.FidelityExact})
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
					uri, err := cfg.ToURI(taskName)
					require.NoError(t, err)
					db, err := stdsql.Open("databricks", uri)
					require.NoError(t, err)
					defer db.Close()

					// Two shards, so that the primary applies the inferred deletes
					// after applying a peer's staged stores.
					testutil.RunFlowctl(t, "raw", "preview-next",
						"--name", task.Name,
						"--source", task.SourcePath,
						"--fixture", "testdata/inferred-deletes.fixture.json",
						"--shards", "2",
						"--timeout", "10m",
					)

					// The fixture stores ids 1-3, then re-stores only id 1 during
					// a backfill. Only a standard table with a flow_published_at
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
						var identifier = fmt.Sprintf("`%s`.`%s`.`%s`", cfg.CatalogName, cfg.SchemaName, task.Resource(t, table))
						rows, err := db.QueryContext(ctx, "SELECT id, "+testDialect.Identifier("_meta/op")+" FROM "+identifier+" ORDER BY id;")
						require.NoError(t, err)
						require.Equal(t, want, sql.ScanInferredDeletesRows(t, rows), table)
					}
				})
			}
		})
	})

	t.Run("apply", func(t *testing.T) {
		sql.RunApplyTest(t, NewDriver(), "testdata/apply.flow.yaml", makeResourceFn)
	})
	t.Run("apply-drain", func(t *testing.T) {
		testutil.RunTestAllTasks(t, "testdata/apply.flow.yaml", func(t *testing.T, bundled []byte, taskName string, cfg config) {
			tableName := fmt.Sprintf("applydrain%s_flow_test_%d", uuid.NewString()[:8], time.Now().Unix())
			res := makeResourceFn(tableName, false).WithDefaults(cfg)

			seedPending := func(t *testing.T, appliedSpec *pf.MaterializationSpec) json.RawMessage {
				// A staged transaction is a directory of files in the staging
				// volume, named by an entry persisted in the connector state
				// under the binding's state key and the staging shard's key
				// range.
				var b = appliedSpec.Bindings[0]
				var dir = "applydrain-" + uuid.NewString()
				stageDrainSeed(t, cfg, b, dir)

				state, err := json.Marshal(map[string]any{
					b.StateKey: map[string]any{
						"00000000-ffffffff": map[string]any{"Directory": dir},
					},
				})
				require.NoError(t, err)
				return state
			}

			verifyDrained := func(t *testing.T, _ *pf.MaterializationSpec, _ []string, rows [][]any) {
				require.Len(t, rows, 1, "the staged transaction's row must have been committed")
			}

			sql.RunApplyDrainTest(t, NewDriver(), cfg, res, seedPending, verifyDrained)
		})
	})
	t.Run("no-flow-document-rebuilt-document", func(t *testing.T) {
		testutil.RunTestAllTasks(t, "testdata/apply.flow.yaml", func(t *testing.T, _ []byte, taskName string, cfg config) {
			testRebuiltDocument(t, cfg, taskName)
		})
	})
	t.Run("migrate", func(t *testing.T) {
		sql.RunMigrationTest(t, NewDriver(), "testdata/migrate.flow.yaml", makeResourceFn, sanitizers)
	})
	t.Run("key-change-migrate", func(t *testing.T) {
		sql.RunKeyChangeMigrationTest(t, NewDriver(), "testdata/key-change.flow.yaml", makeResourceFn, sanitizers)
	})
}

// stageDrainSeed uploads a staged file holding one row of the testutil drain
// fixture's binding to dir in the binding's staging volume.
func stageDrainSeed(t *testing.T, cfg config, b *pf.MaterializationSpec_Binding, dir string) {
	t.Helper()
	var ctx = context.Background()

	var values = map[string]any{
		"key":                  "k1",
		"flow_published_at":    time.Now().UTC().Format(time.RFC3339),
		"_meta/flow_truncated": false,
		"optionalBoolean":      true,
		"requiredBoolean":      true,
		"optionalInteger":      2,
		"requiredInteger":      1,
		"optionalString":       "opt",
		"requiredString":       "req",
		"optionalObject":       "{}",
		"requiredObject":       "{}",
		"second_root":          "{}",
		"flow_document":        "{}",
	}
	var fields = append(append([]string{}, b.FieldSelection.Keys...), b.FieldSelection.Values...)
	if b.FieldSelection.Document != "" {
		fields = append(fields, b.FieldSelection.Document)
	}
	var row = map[string]any{"_flow_delete": false}
	for _, f := range fields {
		var v, ok = values[f]
		require.True(t, ok, "no seed value for selected field %q", f)
		row[translateFlowField(f)] = v
	}
	rowJSON, err := json.Marshal(row)
	require.NoError(t, err)

	var local = t.TempDir()
	var file = filepath.Join(local, "seed.json")
	require.NoError(t, os.WriteFile(file, rowJSON, 0o600))

	uri, err := cfg.ToURI("apply-drain-seed")
	require.NoError(t, err)
	db, err := stdsql.Open("databricks", uri)
	require.NoError(t, err)
	defer db.Close()

	var schema = b.ResourcePath[0]
	_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE VOLUME IF NOT EXISTS `%s`.`%s`.`%s`", cfg.CatalogName, schema, volumeName))
	require.NoError(t, err)

	var remote = fmt.Sprintf("/Volumes/%s/%s/%s/flow_temp_tables/%s/seed.json", cfg.CatalogName, schema, volumeName, dir)
	_, err = db.ExecContext(driverctx.NewContextWithStagingInfo(ctx, []string{local}),
		fmt.Sprintf("PUT %s INTO %s OVERWRITE", quoteLiteral(file), quoteLiteral(remote)))
	require.NoError(t, err)
}

// testRebuiltDocument snapshots the values of columns as they're stored and as
// they appear in a document rebuilt by to_json from their uncast values, as a
// no_flow_document Load rebuilds it.
func testRebuiltDocument(t *testing.T, cfg config, taskName string) {
	t.Helper()

	var columns = []struct {
		field  string
		types  []string
		stored any
	}{
		{"object", []string{"object"}, `{"nested":{"deep":"value"},"quoted":"say \"hi\"\\n"}`},
		{"array", []string{"array"}, `[1,"two",{"three":[3]}]`},
		{"multipleString", []string{"string", "integer"}, `"text"`},
		{"multipleObject", []string{"object", "integer"}, `{"a":true}`},
		{"multipleNull", []string{"object", "integer"}, nil},
		// An unquoted date-time, as a timestamp column migrated to STRING
		// holds, isn't JSON and stays a string.
		{"notJSON", []string{"string", "integer"}, `2024-02-29T12:00:00.000000000Z`},
	}

	var shape = sql.TableShape{
		Path:    sql.TablePath{cfg.SchemaName, "rebuilt_document"},
		Binding: 0,
		Keys: []sql.Projection{{Projection: pf.Projection{
			Field:     "id",
			Ptr:       "/id",
			Inference: pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST},
		}}},
	}
	for _, c := range columns {
		shape.Values = append(shape.Values, sql.Projection{Projection: pf.Projection{
			Field:     c.field,
			Ptr:       "/" + c.field,
			Inference: pf.Inference{Types: c.types, Exists: pf.Inference_MAY},
		}})
	}
	table, err := sql.ResolveTable(shape, testDialect)
	require.NoError(t, err)

	var uncast = testTemplates.loadQueryNoFlowDocument.Lookup("uncast")
	var values, aliases, fields []string
	for i, col := range table.Values {
		var rendered strings.Builder
		require.NoError(t, uncast.Execute(&rendered, sql.ColumnWithAlias{Column: col, Alias: "t"}))
		fields = append(fields, rendered.String()+" AS "+quoteIdentifier(col.RootProperty()))
		aliases = append(aliases, col.Identifier)
		if stored := columns[i].stored; stored == nil {
			values = append(values, "CAST(NULL AS "+col.BareDDL+")")
		} else {
			values = append(values, testDialect.Literal(stored))
		}
	}

	var query = fmt.Sprintf("SELECT to_json(struct(%s)) FROM VALUES (%s) AS t(%s)",
		strings.Join(fields, ", "), strings.Join(values, ", "), strings.Join(aliases, ", "))

	uri, err := cfg.ToURI(taskName)
	require.NoError(t, err)
	db, err := stdsql.Open("databricks", uri)
	require.NoError(t, err)
	defer db.Close()

	var doc string
	require.NoError(t, db.QueryRowContext(context.Background(), query).Scan(&doc), query)

	var rebuilt map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(doc), &rebuilt), doc)

	var snap strings.Builder
	for i, col := range table.Values {
		var stored, value = "NULL", "(absent)"
		if s := columns[i].stored; s != nil {
			stored = s.(string)
		}
		if v, ok := rebuilt[col.RootProperty()]; ok {
			value = string(v)
		}
		fmt.Fprintf(&snap, "%s %s\n  stored:  %s\n  rebuilt: %s\n", col.Field, col.DDL, stored, value)
	}
	cupaloy.SnapshotT(t, snap.String())
}
