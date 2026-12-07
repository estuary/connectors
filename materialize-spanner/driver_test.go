package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	"github.com/estuary/connectors/go/common"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	makeResourceFn := func(table string, delta bool) tableConfig {
		return tableConfig{Table: table}
	}

	t.Run("materialize", func(t *testing.T) {
		sql.RunMaterializationTest(t, sqlDriver, "testdata/materialize.flow.yaml", makeResourceFn, nil,
			sql.RuntimeConfig{Shards: 1, Fidelity: m.FidelityTotal})
	})

	t.Run("inferred-deletes", func(t *testing.T) {
		if testutil.RuntimeV1() {
			t.Skip("backfill signals require runtime-next")
		}
		testutil.RunTestAllTasks(t, "testdata/inferred-deletes.flow.yaml", func(t *testing.T, bundled []byte, taskName string, cfg config) {
			for _, hardDelete := range []bool{true, false} {
				t.Run(fmt.Sprintf("hardDelete=%t", hardDelete), func(t *testing.T) {
					var ctx = context.Background()
					var task = sql.PrepareTestTask(t, sqlDriver, bundled, taskName, cfg, makeResourceFn,
						sql.RuntimeConfig{ConfigOverrides: map[string]any{"hardDelete": hardDelete}})

					clients, err := newSpannerClients(ctx, cfg)
					require.NoError(t, err)
					defer clients.Close()

					testutil.RunFlowctl(t, "raw", "preview-next",
						"--name", task.Name,
						"--source", task.SourcePath,
						"--fixture", "testdata/inferred-deletes.fixture.json",
						"--shards", "1",
						"--timeout", "5m",
						"--network", "flow-test",
					)

					// The fixture stores ids 1-3, then re-stores only id 1 during a
					// backfill. Only a table with a flow_published_at column loses the
					// rows published before the backfill, or with soft deletes has them
					// marked deleted ("d").
					var standard = []string{"1"}
					if !hardDelete {
						standard = []string{"1", "2d", "3d"}
					}
					var op = createSpannerDialect(common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{})).Identifier("_meta/op")
					for table, want := range map[string][]string{
						"inferred_deletes_standard":        standard,
						"inferred_deletes_no_published_at": {"1", "2", "3"},
					} {
						iter := clients.dataClient.Single().Query(ctx, spanner.Statement{SQL: "SELECT id, " + op + " FROM " + task.Resource(t, table) + " ORDER BY id"})
						var got []string
						require.NoError(t, iter.Do(func(row *spanner.Row) error {
							var id int64
							var op spanner.NullString
							if err := row.Columns(&id, &op); err != nil {
								return err
							}
							var opStr *string
							if op.Valid {
								opStr = &op.StringVal
							}
							got = append(got, sql.InferredDeletesRow(id, opStr))
							return nil
						}))
						require.Equal(t, want, got, table)
					}
				})
			}
		})
	})

	t.Run("materialize-indirect", func(t *testing.T) {
		sql.RunMaterializationTest(t, sqlDriver, "testdata/materialize-indirect.flow.yaml", makeResourceFn, nil,
			sql.RuntimeConfig{Shards: 1, Fidelity: m.FidelityTotal, IndirectSpecs: true})
	})

	t.Run("apply", func(t *testing.T) {
		sql.RunApplyTest(t, sqlDriver, "testdata/apply.flow.yaml", makeResourceFn)
	})

	t.Run("migrate", func(t *testing.T) {
		sql.RunMigrationTest(t, sqlDriver, "testdata/migrate.flow.yaml", makeResourceFn, nil)
	})

	t.Run("fence", func(t *testing.T) {
		var testDialect = createSpannerDialect(common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{}))
		var testTemplates = renderTemplates(testDialect, false)

		sql.RunFencingTest(
			t,
			sqlDriver,
			"testdata/fence.flow.yaml",
			makeResourceFn,
			testTemplates.createTargetTable,
			func(ctx context.Context, sqlClient sql.Client, fence sql.Fence) error {
				var fenceUpdate strings.Builder
				if err := testTemplates.updateFence.Execute(&fenceUpdate, fence); err != nil {
					return fmt.Errorf("evaluating fence template: %w", err)
				}
				spannerClient := sqlClient.(*client).dataClient
				_, err := spannerClient.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
					_, err := txn.Update(ctx, spanner.Statement{SQL: fenceUpdate.String()})
					return err
				})
				return err
			},
		)
	})
}

// A schema name is matched as a value, whatever characters it contains.
func TestPopulateInfoSchemaSchemaNames(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	var ctx = context.Background()
	var cfg = config{ProjectID: testProjectID, InstanceID: testInstanceID, Database: testDatabase}

	ep, err := sqlDriver.NewEndpoint(ctx, cfg, nil)
	require.NoError(t, err)
	c, err := newClient(ctx, "", ep)
	require.NoError(t, err)
	defer c.Close()

	for _, schema := range []string{`it's`, `back\slash`, `a\'b`, `a\`} {
		var is = boilerplate.InitInfoSchema(boilerplate.MaterializeCfg{})
		require.NoError(t, c.PopulateInfoSchema(ctx, is, [][]string{{schema, "some_table"}}), schema)
		require.Empty(t, is.Resources(), schema)
	}
}

// Changing disable_key_distribution_optimization makes every key field of every
// binding INCOMPATIBLE.
func TestValidateKeyDistributionChange(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	var ctx = context.Background()

	t.Run("inline request", func(t *testing.T) {
		resp, err := NewDriver().Validate(ctx, keyDistributionChangedReq(t))
		require.NoError(t, err)
		require.Len(t, resp.Bindings, 1)
		requireKeyFieldsIncompatible(t, resp, 0)
	})

	t.Run("indirect request", func(t *testing.T) {
		resp, err := NewDriver().Validate(ctx, testutil.IndirectValidateReq(t, keyDistributionChangedReq(t), mustMarshal(t, tableConfig{Table: "key_distribution_change_b"})))
		require.NoError(t, err)
		require.Len(t, resp.Bindings, 2)
		for i := range resp.Bindings {
			requireKeyFieldsIncompatible(t, resp, i)
		}
	})
}

// keyDistributionChangedReq returns a single-binding inline Validate request on
// the shared boilerplate test collection, whose endpoint config disables key
// distribution optimization and whose last materialization enabled it.
func keyDistributionChangedReq(t *testing.T) *pm.Request_Validate {
	t.Helper()

	specBytes, err := os.ReadFile("../materialize-boilerplate/testdata/validate_apply_test_cases/generated_specs/base.flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(specBytes))

	var lastCfg = config{ProjectID: testProjectID, InstanceID: testInstanceID, Database: testDatabase}
	var nextCfg = lastCfg
	nextCfg.Advanced.DisableKeyDistributionOptimization = true

	return &pm.Request_Validate{
		Name:          spec.Name,
		ConnectorType: pf.MaterializationSpec_IMAGE,
		ConfigJson:    mustMarshal(t, nextCfg),
		LastMaterialization: &pf.MaterializationSpec{
			Name:       spec.Name,
			ConfigJson: mustMarshal(t, map[string]any{"config": lastCfg}),
		},
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: mustMarshal(t, tableConfig{Table: "key_distribution_change"}),
			Collection:         spec.Bindings[0].Collection,
		}},
	}
}

// requireKeyFieldsIncompatible requires that the response's binding at index i
// marks exactly the shared test collection's key field INCOMPATIBLE.
func requireKeyFieldsIncompatible(t *testing.T, resp *pm.Response_Validated, i int) {
	t.Helper()
	var incompatible []string
	for _, pc := range resp.Bindings[i].ProjectionConstraints {
		if pc.Constraint.Type == pm.Response_Validated_Constraint_INCOMPATIBLE {
			require.Contains(t, pc.Constraint.Reason, "disable_key_distribution_optimization", "binding %d", i)
			incompatible = append(incompatible, pc.Field)
		}
	}
	require.Equal(t, []string{"key"}, incompatible, "binding %d", i)
}

func mustMarshal(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	return raw
}
