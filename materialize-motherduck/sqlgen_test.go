package connector

import (
	"testing"
	"text/template"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/common"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/stretchr/testify/require"
)

var testDialect = createDuckDialect(common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{}), false)
var testTemplates = renderTemplates(testDialect)

func flagsWithoutNativeBinary() map[string]bool {
	out := common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{})
	out["native_binary_column_type"] = false
	return out
}

func TestSQLGeneration(t *testing.T) {
	runSQLGen(t, testDialect, testTemplates)
}

func TestSQLGeneration_NoNativeBinaryColumnType(t *testing.T) {
	dialect := createDuckDialect(flagsWithoutNativeBinary(), false)
	tpls := renderTemplates(dialect)
	runSQLGen(t, dialect, tpls)
}

func runSQLGen(t *testing.T, testDialect sql.Dialect, testTemplates *templates) {
	snap, tables := sql.RunSqlGenTests(
		t,
		testDialect,
		func(table string) []string {
			return []string{"db", "a-schema", table}
		},
		sql.TestTemplates{
			TableTemplates: []*template.Template{
				testTemplates.createTargetTable,
			},
			TplUpdateFence: testTemplates.updateFence,
		},
	)

	for _, tpl := range []*template.Template{
		testTemplates.loadQuery,
		testTemplates.loadQueryNoFlowDocument,
		testTemplates.storeDeleteQuery,
		testTemplates.storeQuery,
	} {
		// Standard updates cases, which use merge bounds for load and merge
		// queries.
		tbl := tables[0]
		require.False(t, tbl.DeltaUpdates)
		var testcase = tbl.Identifier + " " + tpl.Name()

		bounds := []sql.MergeBound{
			{
				Column:       tbl.Keys[0],
				LiteralLower: testDialect.Literal(int64(10)),
				LiteralUpper: testDialect.Literal(int64(100)),
			},
			{
				Column: tbl.Keys[1],
				// No bounds - as would be the case for a boolean key, which
				// would be a very weird key, but technically allowed.
			},
			{
				Column:       tbl.Keys[2],
				LiteralLower: testDialect.Literal("a"),
				LiteralUpper: testDialect.Literal("z"),
				Ranges: []sql.MergeRange{
					{LiteralLower: testDialect.Literal("a"), LiteralUpper: testDialect.Literal("b")},
					{LiteralLower: testDialect.Literal("y"), LiteralUpper: testDialect.Literal("z")},
				},
			},
		}

		snap.WriteString("--- Begin " + testcase + " ---")
		require.NoError(t, tpl.Execute(snap, &queryParams{
			Table:  tbl,
			Bounds: bounds,
			Files:  []string{"s3://bucket/file1", "s3://bucket/file2"},
		}))
		snap.WriteString("--- End " + testcase + " ---\n\n")
	}

	{
		// Delta updates only run stores, never loads or merges.
		tpl := testTemplates.storeQuery
		tbl := tables[1]
		require.True(t, tbl.DeltaUpdates)
		var testcase = tbl.Identifier + " " + tpl.Name()

		snap.WriteString("--- Begin " + testcase + " ---")
		require.NoError(t, tpl.Execute(snap, &queryParams{
			Table: tbl,
			Files: []string{"s3://bucket/file1", "s3://bucket/file2"},
		}))
		snap.WriteString("--- End " + testcase + " ---\n\n")
	}

	cupaloy.SnapshotT(t, snap.String())
}

func TestNormalizeTimeString(t *testing.T) {
	for in, want := range map[string]any{
		"14:30:00z":           "14:30:00Z",
		"03:55:23.123456789z": "03:55:23.123456789Z",
		"14:30:00Z":           "14:30:00Z",
		"14:30:00+02:30":      "14:30:00+02:30",
		"23:59:59.999-01:15":  "23:59:59.999-01:15",
		"14:30:00":            "14:30:00",
	} {
		got, err := normalizeTimeString(in)
		require.NoError(t, err)
		require.Equal(t, want, got, in)
	}

	got, err := normalizeTimeString(nil)
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestMergeBoundRangeColumns(t *testing.T) {
	col := func(ddl string) sql.Column {
		return sql.Column{MappedType: sql.MappedType{BareDDL: ddl}}
	}

	require.True(t, isTimestampColumn(col("TIMESTAMP WITH TIME ZONE")))
	require.False(t, isTimestampColumn(col("VARCHAR")))

	for ddl, want := range map[string]bool{
		"VARCHAR": true,
		"DATE":    true,
		"UUID":    false,
		"TIME":    false,
	} {
		require.Equal(t, want, isByteOrderedColumn(col(ddl)), ddl)
	}
}
