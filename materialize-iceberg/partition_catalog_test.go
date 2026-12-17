package connector

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/estuary/connectors/go/common"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate/testutil"
	"github.com/stretchr/testify/require"
)

// TestPartitionByCatalogs creates a table with a partition_by through each
// catalog of the test matrix, evolves its spec by changing the partition_by,
// and checks the specs the catalog stored. It
// runs no compute jobs, so it reaches every catalog without Spark.
func TestPartitionByCatalogs(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping test in short mode.")
	}
	ensureDockerUp(t)

	spec := "testdata/apply-rest-local.flow.yaml"
	if *testAll || os.Getenv("ICEBERG_TEST_ALL") != "" {
		spec = "testdata/apply.flow.yaml"
	}

	boilerplate.RunTestAllTasks(t, spec, func(t *testing.T, _ []byte, taskName string, cfg config) {
		t.Run(taskName, func(t *testing.T) {
			ctx := t.Context()
			flags := common.ResolveFlags(cfg.Advanced.FeatureFlags, featureFlagDefaults, common.CreatedAt{})
			mat, err := NewMaterializer(ctx, taskName, cfg, flags)
			require.NoError(t, err)
			h := &partitionHarness{cfg: cfg, mat: mat.(*materialization)}

			name := fmt.Sprintf("partition_by_flow_test_%d", time.Now().UnixNano())
			mb, path, err := h.createTable(ctx, resource{Table: name, PartitionBy: "days(ts), bucket(4, id)"}, h.projectTimestamp("ts", "/ts"))
			require.NoError(t, err)
			t.Cleanup(func() {
				ctx := context.Background()
				_, del, err := h.mat.DeleteResource(ctx, path)
				require.NoError(t, err)
				_ = del(ctx)
			})

			// The column names follow the config's field_name_case.
			ts, id := mb.Values[1].Mapped.Name, mb.Keys[0].Mapped.Name
			requireDefault := func(specID int, want ...string) table.Metadata {
				tbl, err := h.mat.catalog.GetTable(ctx, path[0], path[1])
				require.NoError(t, err)
				md := tbl.Metadata
				require.Equal(t, specID, md.DefaultPartitionSpec())
				sch := md.CurrentSchema()
				spec := md.PartitionSpec()
				var got []string
				for _, f := range spec.Fields() {
					require.Len(t, f.SourceIDs, 1, f.Name)
					col, ok := sch.FindColumnName(f.SourceIDs[0])
					require.True(t, ok, "partition field %s has no source column", f.Name)
					got = append(got, fmt.Sprintf("%d: %s: %s(%s)", f.FieldID, f.Name, f.Transform, col))
				}
				require.Equal(t, want, got)
				return md
			}
			day := fmt.Sprintf("1000: %s_day: day(%s)", ts, ts)
			bucket := fmt.Sprintf("1001: %s_bucket_4: bucket[4](%s)", id, id)

			md := requireDefault(0, day, bucket)

			// Evolving the spec adds one that keeps the bucket field's ID,
			// and returning to the first makes it the default again.
			mb, err = h.repartition(ctx, mb, md, "bucket(4, id), hours(ts)")
			require.NoError(t, err)
			md = requireDefault(1, bucket, fmt.Sprintf("1002: %s_hour: hour(%s)", ts, ts))
			mb, err = h.repartition(ctx, mb, md, "days(ts), bucket(4, id)")
			require.NoError(t, err)
			requireDefault(0, day, bucket)
		})
	})
}
