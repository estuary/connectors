package connector

import (
	"fmt"
	"strings"
	"testing"
	"text/template"
	"time"

	realBoilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/segmentio/encoding/json"
	"github.com/stretchr/testify/require"
)

// TestPartitionColumnMigration migrates the type of a column that the table's
// default partition spec is built on. It pins that the migration moves the
// spec onto the migrated column, whether the spec came from partition_by or
// from outside the connector, keeps the replaced column for the specs that use
// it, and that afterwards the table, its metadata tables, its snapshots from
// before the migration and its maintenance procedures work and merges
// succeed. It also pins that a migration the spec cannot follow is refused
// before the table changes, and that a spec an interrupted migration left on
// its temporary column returns to the column once no migration is needed.
func TestPartitionColumnMigration(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, configName string, cfg config) {
		ctx := t.Context()
		h, err := newPartitionHarness(ctx, cfg, "acmeCo/tests/partition-column-migration")
		require.NoError(t, err)
		suffix := fmt.Sprintf("_flow_test_%d", time.Now().Unix())

		query := func(t *testing.T, q string) [][]any {
			rows, err := h.query(ctx, q)
			require.NoError(t, err, q)
			return rows
		}
		rows := func(from, to int) []partitionRow {
			var out []partitionRow
			for i := from; i < to; i++ {
				out = append(out, partitionRow{id: fmt.Sprintf("k%02d", i), n: int64(i % 3)})
			}
			return out
		}
		// migrateWith applies, through m, a migration of column n from long to
		// the type of a field of types.
		migrateWith := func(t *testing.T, m *materialization, mb partitionBinding, path []string, types ...string) (partitionBinding, error) {
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			next := mb
			next.Values = append([]realBoilerplate.MappedProjection[mapped]{}, mb.Values...)
			next.Values[0] = h.project("n", "/n", types, false)
			_, apply, err := m.UpdateResource(ctx, path, realBoilerplate.ExistingResource{Meta: tbl.Metadata}, realBoilerplate.BindingUpdate[config, resource, mapped]{
				Binding:         next,
				FieldsToMigrate: []realBoilerplate.MigrateField[mapped]{{From: realBoilerplate.ExistingField{Name: "n", Type: "long"}, To: next.Values[0]}},
			})
			if err != nil {
				return next, err
			}
			return next, apply(ctx)
		}
		migrate := func(t *testing.T, mb partitionBinding, path []string, types ...string) (partitionBinding, error) {
			return migrateWith(t, h.mat, mb, path, types...)
		}
		// requireMigrated checks that the default spec has one field, of the
		// transform, on the current n column of type typ, that the table's
		// data files were written under it (or, if mor, that some were, since
		// merge-on-read leaves earlier files in place), and that the table
		// holds want.
		requireMigrated := func(t *testing.T, path []string, transform, typ string, mor bool, want []partitionRow) {
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			md := tbl.Metadata
			n, ok := md.CurrentSchema().FindFieldByName("n")
			require.True(t, ok)
			require.Equal(t, typ, n.Type.String())
			spec := md.PartitionSpec()
			require.Equal(t, 1, spec.NumFields())
			require.Equal(t, n.ID, spec.Field(0).SourceIDs[0])
			require.Equal(t, transform, spec.Field(0).Transform.String())

			defaultSpec := fmt.Sprintf("%d", md.DefaultPartitionSpec())
			files := query(t, fmt.Sprintf("SELECT spec_id FROM %s.data_files", fqn(path)))
			require.NotEmpty(t, files)
			underDefault := 0
			for _, f := range files {
				if string(f[0].(json.RawMessage)) == defaultSpec {
					underDefault++
				}
			}
			if mor {
				require.Positive(t, underDefault, "no data file was written under the default spec")
			} else {
				require.Equal(t, len(files), underDefault, "a data file was written under an earlier spec")
			}
			// Every spec's partitions read, including those of specs whose
			// column the migration retired.
			query(t, fmt.Sprintf("SELECT * FROM %s.partitions", fqn(path)))
			query(t, fmt.Sprintf("SELECT * FROM %s.all_data_files", fqn(path)))

			got := query(t, fmt.Sprintf("SELECT `id`, CAST(`n` AS STRING) FROM %s ORDER BY `id`", fqn(path)))
			require.Len(t, got, len(want))
			for i, r := range got {
				require.JSONEq(t, fmt.Sprintf("%q", want[i].id), string(r[0].(json.RawMessage)))
				var n string
				require.NoError(t, json.Unmarshal(r[1].(json.RawMessage), &n))
				require.Equal(t, fmt.Sprint(want[i].n), strings.TrimSuffix(n, ".0"))
			}
		}
		currentSnapshot := func(t *testing.T, path []string) int64 {
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			return tbl.Metadata.CurrentSnapshot().SnapshotID
		}

		for _, tc := range []struct {
			name string
			// partitionBy partitions the table at creation, or alter adds
			// a partition field after it.
			partitionBy, alter string
			// mor makes the table merge-on-read before its first merge.
			mor   bool
			types []string
			// transform and typ are of the migrated column's partition
			// field and type, or err is the migration's error.
			transform, typ, err string
		}{
			{name: "bucket", partitionBy: "bucket(4, n)", types: []string{"string"}, transform: "bucket[4]", typ: "string"},
			{name: "altered bucket", alter: "bucket(4, `n`)", types: []string{"string"}, transform: "bucket[4]", typ: "string"},
			{name: "identity", partitionBy: "n", types: []string{"number"}, transform: "identity", typ: "double"},
			{name: "merge-on-read bucket", partitionBy: "bucket(4, n)", mor: true, types: []string{"string"}, transform: "bucket[4]", typ: "string"},
			{name: "truncate", partitionBy: "truncate(10, n)", types: []string{"string"}, transform: "truncate[10]", typ: "string"},
			{name: "altered identity", alter: "`n`", types: []string{"number"}, err: `partition field "n" is named after it`},
			{name: "transform refuses the new type", partitionBy: "bucket(4, n)", types: []string{"number"}, err: "cannot apply bucket[4]"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := strings.ReplaceAll(tc.name, " ", "_") + suffix
				mb, path := createPartitionTableBy(t, h, table, tc.partitionBy)
				if tc.mor {
					// Merge-on-read merges need Iceberg 1.10 or later.
					if configName != "rest-local-spark4" {
						t.Skip("merge-on-read needs the Spark 4 set")
					}
					require.NoError(t, h.exec(ctx, fmt.Sprintf("ALTER TABLE %s SET TBLPROPERTIES ('write.merge.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.delete.mode'='merge-on-read')", fqn(path))))
				}
				if tc.alter != "" {
					require.NoError(t, h.exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PARTITION FIELD %s", fqn(path), tc.alter)))
				}
				// Two merges, so that the snapshot before the migration
				// isn't the table's only one.
				require.NoError(t, h.merge(ctx, mb, rows(0, 10)))
				require.NoError(t, h.merge(ctx, mb, rows(10, 20)))
				before := currentSnapshot(t, path)

				if tc.err != "" {
					_, err := migrate(t, mb, path, tc.types...)
					require.ErrorContains(t, err, tc.err)
					require.Equal(t, before, currentSnapshot(t, path))
					tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
					require.NoError(t, err)
					n, _ := tbl.Metadata.CurrentSchema().FindFieldByName("n")
					require.Equal(t, "long", n.Type.String(), "the refused migration changed the schema")
					return
				}

				mb, err := migrate(t, mb, path, tc.types...)
				require.NoError(t, err)
				requireMigrated(t, path, tc.transform, tc.typ, tc.mor, rows(0, 20))

				// The replaced column is kept, under a new name, for the
				// specs that use it.
				tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
				require.NoError(t, err)
				var retired []string
				for _, f := range tbl.Metadata.CurrentSchema().Fields() {
					if strings.HasPrefix(f.Name, "n_flow_retired_") {
						retired = append(retired, f.Type.String())
					}
				}
				require.Equal(t, []string{"long"}, retired)

				// The snapshot from before the migration still reads.
				require.Len(t, query(t, fmt.Sprintf("SELECT `id` FROM %s VERSION AS OF %d", fqn(path), before)), 20)

				require.NoError(t, h.merge(ctx, mb, rows(15, 30)))
				requireMigrated(t, path, tc.transform, tc.typ, tc.mor, rows(0, 30))

				// Table maintenance works across the specs.
				require.NoError(t, h.exec(ctx, fmt.Sprintf("CALL estuary.system.rewrite_data_files(table => '%s.%s', options => map('rewrite-all', 'true'))", path[0], path[1])))
				require.NoError(t, h.exec(ctx, fmt.Sprintf("CALL estuary.system.expire_snapshots(table => '%s.%s', retain_last => 1, older_than => TIMESTAMP '2100-01-01 00:00:00')", path[0], path[1])))
				requireMigrated(t, path, tc.transform, tc.typ, tc.mor, rows(0, 30))
			})
		}

		// The first update of the migration moves the spec onto the temporary
		// column, and the migration then stops before its job runs. The field
		// is back at the column's type by the next apply, which therefore
		// migrates nothing.
		t.Run("interrupted migration reverted", func(t *testing.T) {
			mb, path := createPartitionTableBy(t, h, "interrupted"+suffix, "bucket(4, n)")
			require.NoError(t, h.merge(ctx, mb, rows(0, 10)))

			stopped := *h.mat
			stopped.templates.migrateQuery = template.Must(template.New("stop").Parse("{{.Stop}}"))
			_, err := migrateWith(t, &stopped, mb, path, "string")
			require.Error(t, err)
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			tmp, ok := tbl.Metadata.CurrentSchema().FindFieldByName("n" + migrateFieldSuffix)
			require.True(t, ok)
			spec := tbl.Metadata.PartitionSpec()
			require.Equal(t, tmp.ID, spec.Field(0).SourceIDs[0], "the interrupted migration left the spec where it was")

			_, apply, err := h.mat.UpdateResource(ctx, path, realBoilerplate.ExistingResource{Meta: tbl.Metadata}, realBoilerplate.BindingUpdate[config, resource, mapped]{Binding: mb})
			require.NoError(t, err)
			require.NotNil(t, apply, "the apply left the spec on the temporary column")
			require.NoError(t, apply(ctx))
			require.NoError(t, h.merge(ctx, mb, rows(10, 20)))
			requireMigrated(t, path, "bucket[4]", "long", false, rows(0, 20))
		})
	})
}
