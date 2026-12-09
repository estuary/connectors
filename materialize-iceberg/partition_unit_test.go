package connector

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	"github.com/stretchr/testify/require"
)

func TestParsePartitionBy(t *testing.T) {
	for _, tt := range []struct {
		expr string
		want string
	}{
		{"", ""},
		{"  ", ""},
		{"region", "region"},
		{"days(created_at)", "days(created_at)"},
		{"DAY(created_at)", "days(created_at)"},
		{"years(ts), months(ts), days(ts)", "years(ts), months(ts), days(ts)"},
		{"hours( ts )", "hours(ts)"},
		{"bucket(16, id), truncate(4,name)", "bucket(16, id), truncate(4, name)"},
		{"_meta/op", "_meta/op"},
		{"`plain`", "plain"},
		{"days(`event time`)", "days(`event time`)"},
		{"`a,b`, `x``y`", "`a,b`, `x``y`"},
	} {
		t.Run(tt.expr, func(t *testing.T) {
			spec, err := parsePartitionBy(tt.expr)
			require.NoError(t, err)
			require.Equal(t, tt.want, spec.String())
			again, err := parsePartitionBy(spec.String())
			require.NoError(t, err)
			require.Equal(t, spec, again)
		})
	}

	for _, expr := range []string{
		"days(ts",
		"days(ts))",
		"days()",
		"days(a, b)",
		"bucket(id)",
		"bucket(0, id)",
		"bucket(x, id)",
		"bucket(`16`, id)",
		"truncate(4 id)",
		"week(ts)",
		"a,",
		",a",
		"a b",
		"`unterminated",
		"``",
		"days(ts), days(ts)",
		// A quoted name is never a transform, so its '(' is out of place.
		"`days`(ts)",
	} {
		t.Run("invalid "+expr, func(t *testing.T) {
			_, err := parsePartitionBy(expr)
			require.Error(t, err)
		})
	}
}

func TestBuildPartitionFields(t *testing.T) {
	sch := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.StringType{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "created_at", Type: iceberg.TimestampTzType{}, Required: true},
		iceberg.NestedField{ID: 3, Name: "day", Type: iceberg.DateType{}},
		iceberg.NestedField{ID: 4, Name: "score", Type: iceberg.Float64Type{}},
		iceberg.NestedField{ID: 5, Name: "doc", Type: iceberg.VariantType{}},
	)
	// The Flow field names differ from the column names, as under a
	// field_name_case setting.
	columnOf := func(field string) (string, bool) {
		cols := map[string]string{"ID": "id", "CreatedAt": "created_at", "Day": "day", "Score": "score", "Doc": "doc"}
		c, ok := cols[field]
		return c, ok
	}

	spec, err := parsePartitionBy("days(CreatedAt), bucket(16, ID), Day, truncate(4, ID)")
	require.NoError(t, err)
	got, err := buildPartitionFields(spec, sch, columnOf)
	require.NoError(t, err)
	require.Equal(t, []catalog.PartitionField{
		{Name: "created_at_day", Transform: "day", SourceID: 2, FieldID: 1000},
		{Name: "id_bucket_16", Transform: "bucket[16]", SourceID: 1, FieldID: 1001},
		{Name: "day_identity", Transform: "identity", SourceID: 3, FieldID: 1002},
		{Name: "id_trunc_4", Transform: "truncate[4]", SourceID: 1, FieldID: 1003},
	}, got)

	// A field whose name is a column's takes its field ID as a suffix.
	withColumn := iceberg.NewSchema(0, append(sch.Fields(), iceberg.NestedField{ID: 6, Name: "created_at_day", Type: iceberg.DateType{}})...)
	spec, err = parsePartitionBy("days(CreatedAt)")
	require.NoError(t, err)
	got, err = buildPartitionFields(spec, withColumn, func(field string) (string, bool) { return map[string]string{"CreatedAt": "created_at"}[field], true })
	require.NoError(t, err)
	require.Equal(t, []catalog.PartitionField{{Name: "created_at_day_1000", Transform: "day", SourceID: 2, FieldID: 1000}}, got)

	for expr, msg := range map[string]string{
		"days(Missing)":          "not a selected field",
		"hours(Day)":             "cannot apply hour",
		"truncate(2, Day)":       "cannot apply truncate[2]",
		"days(ID)":               "cannot apply day",
		"bucket(4, Score)":       "cannot apply bucket[4]",
		"Doc":                    "cannot apply identity",
		"truncate(3, CreatedAt)": "cannot apply truncate[3]",
	} {
		spec, err := parsePartitionBy(expr)
		require.NoError(t, err)
		_, err = buildPartitionFields(spec, sch, columnOf)
		require.ErrorContains(t, err, msg, expr)
	}
}
