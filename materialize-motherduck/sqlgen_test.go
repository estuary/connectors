package connector

import (
	"testing"
	"text/template"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/common"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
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
		"UUID":    true,
		"TIME":    false,
	} {
		require.Equal(t, want, isByteOrderedColumn(col(ddl)), ddl)
	}
}

func TestMergeBoundsOfUUIDAndTimeKeys(t *testing.T) {
	key := func(ddl, format string) sql.Column {
		return sql.Column{
			Identifier: "k",
			MappedType: sql.MappedType{BareDDL: ddl},
			Projection: sql.Projection{Projection: pf.Projection{Inference: pf.Inference{
				Types:   []string{"string"},
				String_: &pf.Inference_String{Format: format},
			}}},
		}
	}
	build := func(col sql.Column, keys ...string) sql.MergeBound {
		b := newMergeBoundsBuilder(sql.Table{Keys: []sql.Column{col}}, testDialect.Literal)
		for _, k := range keys {
			require.NoError(t, b.NextKey([]any{k}))
		}
		return b.Build()[0]
	}

	t.Run("a UUID key is bounded by its lowercase text", func(t *testing.T) {
		got := build(key("UUID", "uuid"),
			"B0000000-0000-0000-0000-000000000000",
			"a0000000-0000-0000-0000-000000000000",
			"A0000000-0000-0000-0000-00000000FFFF",
		)
		require.Equal(t, "'a0000000-0000-0000-0000-000000000000'", got.LiteralLower)
		require.Equal(t, "'b0000000-0000-0000-0000-000000000000'", got.LiteralUpper)
		require.Equal(t, []sql.MergeRange{
			{LiteralLower: "'a0000000-0000-0000-0000-000000000000'", LiteralUpper: "'a0000000-0000-0000-0000-000000000000'"},
			{LiteralLower: "'a0000000-0000-0000-0000-00000000ffff'", LiteralUpper: "'a0000000-0000-0000-0000-00000000ffff'"},
			{LiteralLower: "'b0000000-0000-0000-0000-000000000000'", LiteralUpper: "'b0000000-0000-0000-0000-000000000000'"},
		}, got.Ranges)
	})

	t.Run("a TIME key has no bound", func(t *testing.T) {
		got := build(key("TIME", "time"), "09:00:00.5Z", "09:00:00Z")
		require.Empty(t, got.LiteralLower)
		require.Empty(t, got.LiteralUpper)
		require.Nil(t, got.Ranges)
	})

	t.Run("a VARCHAR key is bounded as it is observed", func(t *testing.T) {
		got := build(key("VARCHAR", ""), "B", "a")
		require.Equal(t, "'B'", got.LiteralLower)
		require.Equal(t, "'a'", got.LiteralUpper)
	})
}
