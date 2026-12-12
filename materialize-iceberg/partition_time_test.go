package connector

import (
	"fmt"
	"slices"
	"testing"
	"time"

	realBoilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/segmentio/encoding/json"
	"github.com/stretchr/testify/require"
)

// timePartitionCase is a partition spec of time transforms, with the
// partition each timestamp belongs in.
type timePartitionCase struct {
	name string
	// transforms are added with ALTER TABLE, one statement each.
	transforms []string
	// partitionBy is the same spec as a binding's partition_by.
	partitionBy string
	partition   func(ts time.Time) int64
}

func yearOf(ts time.Time) int64  { return int64(ts.Year()) }
func monthOf(ts time.Time) int64 { return int64(ts.Year()*12 + int(ts.Month())) }
func dayOf(ts time.Time) int64   { return ts.Unix() / 86400 }

// timePartitionCases are common time layouts. Iceberg has no N-hour
// transform, so 3-hour blocks truncate a column of whole hours since the
// epoch.
var timePartitionCases = []timePartitionCase{
	{"year", []string{"year(`ts`)"}, "years(ts)", yearOf},
	{"month", []string{"month(`ts`)"}, "months(ts)", monthOf},
	{"day", []string{"day(`ts`)"}, "days(ts)", dayOf},
	{"year_month", []string{"year(`ts`)", "month(`ts`)"}, "years(ts), months(ts)", monthOf},
	{"year_month_day", []string{"year(`ts`)", "month(`ts`)", "day(`ts`)"}, "years(ts), months(ts), days(ts)", dayOf},
	{"hour", []string{"hour(`ts`)"}, "hours(ts)", func(ts time.Time) int64 { return ts.Unix() / 3600 }},
	{"three_hours", []string{"truncate(3, `hr`)"}, "truncate(3, hr)", func(ts time.Time) int64 { return ts.Unix() / 3600 / 3 }},
}

// TestTimePartitionedTable runs the connector's merge and load against
// tables whose partition spec is made of time transforms, either set through
// the binding's partition_by or added in Spark after the connector created
// the table. It pins that merges write every row into
// the partition of its timestamp, that an update moving a row's timestamp
// moves the row to its new partition without leaving the old copy, and that
// loads return the right documents.
func TestTimePartitionedTable(t *testing.T) {
	forEachLocalConfig(t, func(t *testing.T, _ string, cfg config) {
		h, err := newPartitionHarness(t.Context(), cfg, "acmeCo/tests/time-partitioned")
		require.NoError(t, err)
		suffix := fmt.Sprintf("_flow_test_%d", time.Now().Unix())

		for _, tc := range timePartitionCases {
			t.Run(tc.name+"/altered", func(t *testing.T) {
				runTimePartitionedTable(t, h, tc, false, tc.name+"_altered"+suffix)
			})
			t.Run(tc.name+"/created", func(t *testing.T) {
				runTimePartitionedTable(t, h, tc, true, tc.name+"_created"+suffix)
			})
		}
	})
}

func runTimePartitionedTable(t *testing.T, h *partitionHarness, tc timePartitionCase, created bool, table string) {
	ctx := t.Context()
	query := func(q string) [][]any {
		rows, err := h.query(ctx, q)
		require.NoError(t, err, q)
		return rows
	}
	str := func(v any) string {
		var s string
		require.NoError(t, json.Unmarshal(v.(json.RawMessage), &s))
		return s
	}

	extra := []realBoilerplate.MappedProjection[mapped]{
		h.projectTimestamp("ts", "/ts"),
		h.project("hr", "/hr", []string{"integer"}, false),
	}
	var mb partitionBinding
	var path []string
	var specID string
	if created {
		mb, path = createPartitionTableBy(t, h, table, tc.partitionBy, extra...)
		specID = "0"
	} else {
		mb, path = createPartitionTable(t, h, table, extra...)
		// Each ALTER commits a new spec, so the last one has this ID.
		for _, transform := range tc.transforms {
			require.NoError(t, h.exec(ctx, fmt.Sprintf("ALTER TABLE %s ADD PARTITION FIELD %s", fqn(path), transform)))
		}
		specID = fmt.Sprintf("%d", len(tc.transforms))
	}

	// Sixty rows 47 minutes apart, from 2024-12-31T00:20Z, cross a year, a
	// month and a day boundary, and share hours and 3-hour blocks.
	base := time.Date(2024, 12, 31, 0, 20, 0, 0, time.UTC)
	var rows []partitionRow
	for i := range 60 {
		rows = append(rows, partitionRow{id: fmt.Sprintf("k%02d", i), n: int64(i), ts: base.Add(time.Duration(i) * 47 * time.Minute)})
	}

	// requirePartitioned checks that the table holds exactly want, that every
	// data file belongs to the time spec, and that rows share a partition if
	// and only if tc puts their timestamps in the same partition.
	requirePartitioned := func(want []partitionRow) {
		partitionOfFile := map[string]string{}
		for _, f := range query(fmt.Sprintf("SELECT file_path, spec_id, partition FROM %s.files", fqn(path))) {
			require.JSONEq(t, specID, string(f[1].(json.RawMessage)), "data file written under an earlier spec")
			require.NotNil(t, f[2], "data file without a partition value")
			partitionOfFile[str(f[0])] = string(f[2].(json.RawMessage))
		}

		byID := map[string]partitionRow{}
		for _, r := range want {
			byID[r.id] = r
		}
		got := query(fmt.Sprintf("SELECT `id`, `n`, `ts`, _file FROM %s", fqn(path)))
		require.Len(t, got, len(want))

		toPartition := map[int64]string{}
		fromPartition := map[string]int64{}
		for _, row := range got {
			id := str(row[0])
			r, ok := byID[id]
			require.True(t, ok, "unexpected row %s", id)
			require.JSONEq(t, fmt.Sprintf("%d", r.n), string(row[1].(json.RawMessage)), id)

			var ts time.Time
			require.NoError(t, json.Unmarshal(row[2].(json.RawMessage), &ts), id)
			require.True(t, r.ts.Equal(ts), "%s: ts %s, want %s", id, ts, r.ts)

			p, ok := partitionOfFile[str(row[3])]
			require.True(t, ok, "%s is in a file the files table does not list", id)
			want := tc.partition(r.ts)
			if prev, ok := toPartition[want]; ok {
				require.Equal(t, prev, p, "%s: rows of one %s partition are split", id, tc.name)
			}
			if prev, ok := fromPartition[p]; ok {
				require.Equal(t, prev, want, "%s: rows of different %s partitions share %s", id, tc.name, p)
			}
			toPartition[want] = p
			fromPartition[p] = want
		}
		t.Logf("%d rows in %d partitions", len(got), len(fromPartition))
	}

	require.NoError(t, h.merge(ctx, mb, rows))
	requirePartitioned(rows)

	// A load of three keys returns exactly those documents.
	loaded, err := h.load(ctx, mb, []string{"k03", "k17", "k42"})
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"k03": 3, "k17": 17, "k42": 42}, loaded)

	// Updating every third row 400 days later moves it to a different
	// partition under every case, so the copy-on-write merge has to remove
	// the old copy from its partition and write the new one elsewhere.
	updated := slices.Clone(rows)
	var batch []partitionRow
	for i := range updated {
		if i%3 == 0 {
			updated[i].n += 1000
			updated[i].ts = updated[i].ts.Add(400 * 24 * time.Hour)
			batch = append(batch, updated[i])
		}
	}
	require.NoError(t, h.merge(ctx, mb, batch))
	requirePartitioned(updated)
}
