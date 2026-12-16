package connector

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	realBoilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/segmentio/encoding/json"
	"github.com/stretchr/testify/require"
)

// TestPartitionByEvolution changes the partition_by of a binding whose table
// holds data. It pins that each change makes a spec of the new fields the
// table's default, that merges write under the default spec while files they
// do not touch keep theirs, that the table and loads read correctly across
// specs, that a spec the table had before is made the default again rather
// than added twice, and that a change applied against stale table metadata
// fails.
func TestPartitionByEvolution(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, _ string, cfg config) {
		ctx := t.Context()
		h, err := newPartitionHarness(ctx, cfg, "acmeCo/tests/partition-evolution")
		require.NoError(t, err)
		mb, path := createPartitionTable(t, h, fmt.Sprintf("evolution_flow_test_%d", time.Now().Unix()), h.projectTimestamp("ts", "/ts"))

		metadata := func() table.Metadata {
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			return tbl.Metadata
		}
		repartition := func(partitionBy string) {
			mb, err = h.repartition(ctx, mb, metadata(), partitionBy)
			require.NoError(t, err, partitionBy)
		}
		// requireDefault checks the default spec's ID and its fields, as
		// "field ID: name: transform(column)".
		requireDefault := func(specID int, fields ...string) {
			md := metadata()
			require.Equal(t, specID, md.DefaultPartitionSpec())
			sch := md.CurrentSchema()
			spec := md.PartitionSpec()
			got := []string{}
			for _, f := range spec.Fields() {
				col, _ := sch.FindColumnName(f.SourceIDs[0])
				got = append(got, fmt.Sprintf("%d: %s: %s(%s)", f.FieldID, f.Name, f.Transform, col))
			}
			require.Equal(t, append([]string{}, fields...), got)
		}
		// filesBySpec counts the table's data files by the spec they were
		// written under.
		filesBySpec := func() map[int]int {
			got := map[int]int{}
			rows, err := h.query(ctx, fmt.Sprintf("SELECT spec_id FROM %s.files", fqn(path)))
			require.NoError(t, err)
			for _, r := range rows {
				var id int
				require.NoError(t, json.Unmarshal(r[0].(json.RawMessage), &id))
				got[id]++
			}
			return got
		}
		want := map[string]int64{}
		merge := func(rows []partitionRow) {
			require.NoError(t, h.merge(ctx, mb, rows))
			for _, r := range rows {
				want[r.id] = r.n
			}
			rows2, err := h.query(ctx, fmt.Sprintf("SELECT `id`, `n` FROM %s", fqn(path)))
			require.NoError(t, err)
			got := map[string]int64{}
			for _, r := range rows2 {
				var id string
				var n int64
				require.NoError(t, json.Unmarshal(r[0].(json.RawMessage), &id))
				require.NoError(t, json.Unmarshal(r[1].(json.RawMessage), &n))
				got[id] = n
			}
			require.Equal(t, want, got)
		}
		rowsOf := func(from, to int, n int64) []partitionRow {
			base := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
			var out []partitionRow
			for i := from; i < to; i++ {
				out = append(out, partitionRow{id: fmt.Sprintf("k%02d", i), n: n + int64(i), ts: base.Add(time.Duration(i) * 7 * time.Hour)})
			}
			return out
		}

		// Two merges into the unpartitioned table write two files of disjoint
		// keys, so a later merge can touch one and leave the other.
		merge(rowsOf(0, 15, 0))
		merge(rowsOf(15, 30, 0))
		require.Equal(t, map[int]int{0: 2}, filesBySpec())

		repartition("days(ts)")
		requireDefault(1, "1000: ts_day: day(ts)")
		require.Equal(t, "days(ts)", metadata().Properties()[partitionByProperty])

		// New keys and updates of the first file's keys are written under the
		// day spec, and the second file is left as it was.
		merge(append(rowsOf(30, 45, 0), rowsOf(0, 5, 100)...))
		files := filesBySpec()
		require.Equal(t, 1, files[0], "the untouched file should keep the unpartitioned spec")
		require.Greater(t, files[1], 1)

		loaded, err := h.load(ctx, mb, []string{"k02", "k20", "k40"})
		require.NoError(t, err)
		require.Equal(t, map[string]int64{"k02": 102, "k20": 20, "k40": 40}, loaded)

		// A field kept from the day spec keeps its ID.
		repartition("days(ts), bucket(4, id)")
		requireDefault(2, "1000: ts_day: day(ts)", "1001: id_bucket_4: bucket[4](id)")
		merge(rowsOf(15, 20, 200))
		require.Greater(t, filesBySpec()[2], 0)

		// Returning to an earlier partition_by makes its spec the default
		// again, and clearing it returns to the unpartitioned spec.
		repartition("days(ts)")
		requireDefault(1, "1000: ts_day: day(ts)")
		repartition("")
		requireDefault(0)
		require.NotContains(t, metadata().Properties(), partitionByProperty)
		require.Len(t, metadata().PartitionSpecs(), 3)
		merge(rowsOf(40, 50, 300))

		// A change computed from metadata that another writer has since
		// changed fails rather than overwrite it.
		stale := metadata()
		require.NoError(t, h.exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PARTITION FIELD hour(`ts`)", fqn(path))))
		_, err = h.repartition(ctx, mb, stale, "bucket(4, id)")
		require.Error(t, err)
		requireDefault(3, "1002: ts_hour: hour(ts)")
	})
}

// TestPartitionByExistingTable applies a binding to a table that has a
// partition spec the connector didn't set, as a table adopted by a new binding
// does. It pins that a binding without a partition_by leaves the spec alone,
// and that setting a partition_by replaces it.
func TestPartitionByExistingTable(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, _ string, cfg config) {
		ctx := t.Context()
		h, err := newPartitionHarness(ctx, cfg, "acmeCo/tests/partition-existing")
		require.NoError(t, err)
		mb, path := createPartitionTable(t, h, fmt.Sprintf("existing_flow_test_%d", time.Now().Unix()), h.projectTimestamp("ts", "/ts"))
		require.NoError(t, h.exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PARTITION FIELD bucket(2, `id`)", fqn(path))))

		metadata := func() table.Metadata {
			tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
			require.NoError(t, err)
			return tbl.Metadata
		}
		defaultSpec := func() string {
			spec := metadata().PartitionSpec()
			return spec.String()
		}
		external := defaultSpec()
		require.Contains(t, external, "bucket[2]")

		mb, err = h.repartition(ctx, mb, metadata(), "")
		require.NoError(t, err)
		require.Equal(t, external, defaultSpec(), "a binding without a partition_by changed the spec")

		mb, err = h.repartition(ctx, mb, metadata(), "days(ts)")
		require.NoError(t, err)
		md := metadata()
		spec := md.PartitionSpec()
		require.Equal(t, 1, spec.NumFields())
		ts, _ := md.CurrentSchema().FindFieldByName("ts")
		require.Equal(t, ts.ID, spec.Field(0).SourceIDs[0])
		require.Equal(t, "day", spec.Field(0).Transform.String())
	})
}

// TestColumnNamedLikePartitionField adds a column whose name a partition
// field of the table already uses, and pins that the connector refuses it
// before the table changes.
func TestColumnNamedLikePartitionField(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, _ string, cfg config) {
		ctx := t.Context()
		h, err := newPartitionHarness(ctx, cfg, "acmeCo/tests/partition-named-column")
		require.NoError(t, err)
		mb, path := createPartitionTableBy(t, h, fmt.Sprintf("named_column_flow_test_%d", time.Now().Unix()), "days(ts)", h.projectTimestamp("ts", "/ts"))

		before, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
		require.NoError(t, err)
		_, _, err = h.mat.UpdateResource(ctx, path, realBoilerplate.ExistingResource{Meta: before.Metadata}, realBoilerplate.BindingUpdate[config, resource, mapped]{
			Binding:        mb,
			NewProjections: []realBoilerplate.MappedProjection[mapped]{h.project("ts_day", "/ts_day", []string{"string"}, false)},
		})
		require.ErrorContains(t, err, "a partition field of the table has that name")
		after, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
		require.NoError(t, err)
		require.Equal(t, before.Metadata.CurrentSchema().ID, after.Metadata.CurrentSchema().ID)
	})
}

// TestRefuseFormatV1 checks that Validate's format version check refuses a
// format version 1 table and passes a later version or a missing table.
func TestRefuseFormatV1(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, _ string, cfg config) {
		ctx := t.Context()
		h, err := newPartitionHarness(ctx, cfg, "acmeCo/tests/partition-format-v1")
		require.NoError(t, err)
		suffix := fmt.Sprintf("_flow_test_%d", time.Now().Unix())

		_, v2 := createPartitionTable(t, h, "v2"+suffix)
		v1 := []string{v2[0], "v1" + suffix}
		require.NoError(t, h.exec(ctx, fmt.Sprintf("CREATE TABLE %s (`id` string) USING iceberg TBLPROPERTIES ('format-version'='1')", fqn(v1))))
		t.Cleanup(func() { _ = h.exec(context.Background(), fmt.Sprintf("DROP TABLE %s", fqn(v1))) })

		require.NoError(t, refuseFormatV1(ctx, h.mat.catalog, [][]string{v2, {v2[0], "missing" + suffix}}))
		require.ErrorContains(t, refuseFormatV1(ctx, h.mat.catalog, [][]string{v2, v1}), "format version 1 table")
	})
}
