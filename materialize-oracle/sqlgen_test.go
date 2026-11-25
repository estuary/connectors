package connector

import (
	"encoding/base64"
	"math"
	"strings"
	"testing"
	"text/template"

	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

var testDialect = newOracleDialect("FLOW")
var testTemplates = renderTemplates(testDialect, defaultTempTablePrefix)

func TestSQLGeneration(t *testing.T) {
	snap, _ := sql.RunSqlGenTests(
		t,
		testDialect,
		func(table string) []string { return []string{table} },
		sql.TestTemplates{
			TableTemplates: []*template.Template{
				testTemplates.createTargetTable,
				testTemplates.createLoadTable,
				testTemplates.loadInsert,
				testTemplates.loadQuery,
				testTemplates.storeInsert,
				testTemplates.storeUpdate,
				testTemplates.deleteQuery,
			},
			TplAddColumns:    testTemplates.alterTableColumns,
			TplDropNotNulls:  testTemplates.alterTableColumns,
			TplCombinedAlter: testTemplates.alterTableColumns,
			TplUpdateFence:   testTemplates.updateFence,
		},
	)

	cupaloy.SnapshotT(t, snap.String())
}

func TestIdentifiers(t *testing.T) {
	for _, tc := range []struct {
		in, quoted, stored string
	}{
		{"simple", "simple", "SIMPLE"},
		{"MixedCase", "MixedCase", "MIXEDCASE"},
		{"with space", `"with space"`, "with space"},
		{"_leading", `"_leading"`, "_leading"},
		{"123", `"123"`, "123"},
		{"date", `"date"`, "date"},
		{`a"b`, `"a_b"`, "a_b"},
		{"dollar$", `"dollar$"`, "dollar$"},
		{"except", `"except"`, "except"},
	} {
		require.Equal(t, tc.quoted, testDialect.Identifier(tc.in), tc.in)
		require.Equal(t, tc.stored, testDialect.ColumnLocator(tc.in), tc.in)
	}
}

func TestConverters(t *testing.T) {
	for _, tc := range []struct {
		conv sql.ElementConverter
		in   any
		want any
	}{
		{numberConverter, int64(-12), "-12"},
		{numberConverter, uint64(math.MaxUint64), "18446744073709551615"},
		{numberConverter, "123.000", "123"},
		{numberConverter, nil, nil},
		{floatConverter, 1.5, "1.5"},
		{floatConverter, 1e300, "1e+300"},
		{floatConverter, "NaN", "NaN"},
		{floatConverter, "Infinity", "Inf"},
		{floatConverter, "-Infinity", "-Inf"},
		{floatConverter, int64(3), "3"},
		{timestampConverter, "2024-01-02T03:04:05.1+01:00", "2024-01-02T02:04:05.100000000+00:00"},
		{timestampConverter, "2024-01-02T03:04:05z", "2024-01-02T03:04:05.000000000+00:00"},
		{timestampConverter, "0000-01-01T00:00:00Z", "0001-01-01T00:00:00.000000000+00:00"},
		{timestampConverter, "0001-01-01T00:30:00+01:00", "0001-01-01T00:00:00.000000000+00:00"},
		{timestampConverter, "9999-12-31T23:30:00-01:00", "9999-12-31T23:59:59.999999999+00:00"},
	} {
		got, err := tc.conv(tc.in)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "%v", tc.in)
	}

	_, err := floatConverter("abc")
	require.Error(t, err)
}

func TestBinaryColumns(t *testing.T) {
	// Oracle stores an empty binary value as NULL, so even a required one is
	// nullable.
	var binary = testDialect.MapType(&sql.Projection{Projection: pf.Projection{Inference: pf.Inference{
		Types:   []string{"string"},
		String_: &pf.Inference_String{ContentEncoding: "base64"},
		Exists:  pf.Inference_MUST,
	}}}, sql.FieldConfig{})
	require.Equal(t, "RAW(2000)", binary.DDL)
}

func TestIntegerCompatibility(t *testing.T) {
	var integer = testDialect.MapType(&sql.Projection{Projection: pf.Projection{
		Inference: pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST},
	}}, sql.FieldConfig{})
	require.Equal(t, "NUMBER(38,0)", integer.BareDDL)

	for existing, want := range map[string]bool{
		"NUMBER(38,0)": true,
		"NUMBER(*,0)":  true,
		"NUMBER(10,0)": false,
		"NUMBER":       false,
	} {
		require.Equal(t, want, integer.Compatible(boilerplate.ExistingField{Type: existing}), existing)
	}
}

func TestVarcharLength(t *testing.T) {
	_, _, conv := varcharMapping(3, nil)

	got, err := conv("ab𐀀")
	require.NoError(t, err)
	require.Equal(t, "ab𐀀", got)

	got, err = conv(nil)
	require.NoError(t, err)
	require.Nil(t, got)

	_, err = conv("abcd")
	require.EqualError(t, err, "a value of 4 characters is longer than the column's VARCHAR2(3 CHAR)")

	_, _, conv = varcharMapping(2, sql.ToStr)
	_, err = conv(int64(123))
	require.Error(t, err)

	// A VARCHAR2 holds at most 4000 bytes, whatever its length in characters.
	_, _, conv = varcharMapping(maxVarcharBytes, nil)
	_, err = conv(strings.Repeat("x", 4000))
	require.NoError(t, err)
	_, err = conv(strings.Repeat("é", 2001))
	require.EqualError(t, err, "a value of 4002 bytes is longer than the 4000 bytes of a VARCHAR2")
}

func TestRawLength(t *testing.T) {
	got, err := rawConverter(base64.StdEncoding.EncodeToString(make([]byte, maxRawBytes)))
	require.NoError(t, err)
	require.Len(t, got, maxRawBytes)

	_, err = rawConverter(base64.StdEncoding.EncodeToString(make([]byte, maxRawBytes+1)))
	require.EqualError(t, err, "a value of 2001 bytes is longer than the column's RAW(2000)")

	got, err = rawConverter(nil)
	require.NoError(t, err)
	require.Nil(t, got)
}
