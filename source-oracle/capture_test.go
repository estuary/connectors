package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	"github.com/estuary/connectors/sqlcapture"
	"github.com/estuary/connectors/sqlcapture/tests"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func TestViewDiscovery(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var tableName = tb.CreateTable(ctx, t, unique, "(id INTEGER PRIMARY KEY, grp INTEGER, data VARCHAR(2000))")

	var view = strings.ToUpper(fmt.Sprintf(`"t%s"`, unique+"_simpleview"))
	tb.Query(ctx, t, false, fmt.Sprintf(`DROP VIEW "%s".%s`, tb.config.User, view))
	tb.Query(ctx, t, true, fmt.Sprintf(`CREATE VIEW "%s".%s AS SELECT * FROM %s`, tb.config.User, view, tableName))
	t.Cleanup(func() {
		logrus.WithField("view", view).Debug("dropping view")
		tb.Query(ctx, t, false, fmt.Sprintf(`DROP VIEW %s`, view))
	})

	var bindings = tb.CaptureSpec(ctx, t).Discover(ctx, t, regexp.MustCompile(regexp.QuoteMeta(strings.TrimPrefix(tableName, "test."))))
	for _, binding := range bindings {
		logrus.WithField("name", binding.RecommendedName).Debug("discovered stream")
		if strings.Contains(string(binding.RecommendedName), "_simpleview") {
			t.Errorf("view returned by catalog discovery")
		}
		if strings.Contains(string(binding.RecommendedName), "_matview") {
			t.Errorf("materialized view returned by catalog discovery")
		}
	}
}

// A partitioned table stores its rows in one segment per partition, so its
// own row in ALL_OBJECTS has a NULL DATA_OBJECT_ID. Discovery has to succeed
// with one in a captured schema.
func TestPartitionedTableDiscovery(t *testing.T) {
	var unique = "27450913"
	var tb, ctx = oracleTestBackend(t), context.Background()
	tb.CreateTable(ctx, t, unique, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	tb.CreateTable(ctx, t, unique+"_partitioned", "(id INTEGER PRIMARY KEY, data VARCHAR(2000)) PARTITION BY HASH (id) PARTITIONS 2")

	tb.CaptureSpec(ctx, t).Discover(ctx, t, regexp.MustCompile(unique))
}

func TestAllTypes(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var typesAndValues = [][]any{
		{"nvchar2", "NVARCHAR2(2000)", "nvarchar2 value with unicode characters ❤️ \\ 🔥️'')"},
		{"vcahr2", "VARCHAR2(2000)", "varchar2 value"},
		{"single_nchar", "NCHAR", "a"},
		{"vchar", "VARCHAR(2000)", "varchar value"},
		{"num", "NUMBER(38, 9)", 123456789.123456789},
		{"num19", "NUMBER(19, 0)", 1234567891234567891},
		{"num15", "NUMBER(15, 0)", 123456789123456},
		{"defaultnum", "NUMBER", NewRawTupleValue("123456789123456.123456789")},
		{"small_int", "SMALLINT", 123456789.123456789},
		{"integ", "INTEGER", NewRawTupleValue("18446744073709551615")},
		{"double_precision", "DOUBLE PRECISION", 123456789.123456789},
		{"float_126", "FLOAT(126)", 123456789.123456789},
		{"real_num", "REAL", 123456789.123456789},
		{"dateonly", "DATE", NewRawTupleValue("DATE '2022-01-01'")},
		{"datetime", "DATE", NewRawTupleValue("TO_DATE('1998-JAN-01 13:00:00', 'YYYY-MON-DD HH24:MI:SS', 'NLS_DATE_LANGUAGE=AMERICAN')")},
		{"ts", "TIMESTAMP", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00'")},
		{"ts_nine", "TIMESTAMP(9)", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00.123456789'")},
		{"ts_tz", "TIMESTAMP WITH TIME ZONE", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00 +01:00'")},
		{"ts_tz_nine", "TIMESTAMP(9) WITH TIME ZONE", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00.123456789 +01:00'")},
		{"ts_local_tz", "TIMESTAMP WITH LOCAL TIME ZONE", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00 +02:00'")},
		{"ts_local_tz_nine", "TIMESTAMP(9) WITH LOCAL TIME ZONE", NewRawTupleValue("TIMESTAMP '2022-01-01 13:00:00 +02:00'")},
		{"interval_year", "INTERVAL YEAR(4) TO MONTH", NewRawTupleValue("INTERVAL '1234-5' YEAR(4) TO MONTH")},
		{"interval_day", "INTERVAL DAY TO SECOND", NewRawTupleValue("INTERVAL '1 2:3:4.567' DAY TO SECOND(3)")},
		{"r", "RAW(1000)", NewRawTupleValue("UTL_RAW.CAST_To_RAW('testing raw value')")},
		{"nonnull", "INTEGER NOT NULL", 123456789},
	}

	var columnDefs = "("
	var vals []any
	for idx, tv := range typesAndValues {
		if idx > 0 {
			columnDefs += ", "
		}
		columnDefs += fmt.Sprintf("%s %s", tv[0].(string), tv[1].(string))
		vals = append(vals, tv[2])
	}
	columnDefs += ")"
	var tableName = tb.CreateTable(ctx, t, unique, columnDefs)

	tb.Insert(ctx, t, tableName, [][]any{vals})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{vals})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestIntegerKey(t *testing.T) {
	var unique = "12319541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var typesAndValues = [][]any{
		{"num18", "NUMBER(18, 0) PRIMARY KEY", 999999999999999999},
	}

	var columnDefs = "("
	var vals []any
	for idx, tv := range typesAndValues {
		if idx > 0 {
			columnDefs += ", "
		}
		columnDefs += fmt.Sprintf("%s %s", tv[0].(string), tv[1].(string))
		vals = append(vals, tv[2])
	}
	columnDefs += ")"
	var tableName = tb.CreateTable(ctx, t, unique, columnDefs)

	tb.Insert(ctx, t, tableName, [][]any{vals})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{{vals[0].(int) - 1}})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestBareNumberKey(t *testing.T) {
	var unique = "98744120"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var tableName = tb.CreateTable(ctx, t, unique, "(id NUMBER PRIMARY KEY)")

	tb.Insert(ctx, t, tableName, [][]any{{99}, {100}, {9999}, {10000}})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{{12345}})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestNullValues(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var typesAndValues = [][]any{
		{"nvchar2", "NVARCHAR2(2000)", NewRawTupleValue("NULL")},
		{"vcahr2", "VARCHAR2(2000)", NewRawTupleValue("NULL")},
		{"single_nchar", "NCHAR", NewRawTupleValue("NULL")},
		{"vchar", "VARCHAR(2000)", NewRawTupleValue("NULL")},
		{"num", "NUMBER(38, 9)", NewRawTupleValue("NULL")},
		{"num19", "NUMBER(19, 0)", NewRawTupleValue("NULL")},
		{"num15", "NUMBER(15, 0)", NewRawTupleValue("NULL")},
		{"small_int", "SMALLINT", NewRawTupleValue("NULL")},
		{"integ", "INTEGER", NewRawTupleValue("NULL")},
		{"double_precision", "DOUBLE PRECISION", NewRawTupleValue("NULL")},
		{"float_126", "FLOAT(126)", NewRawTupleValue("NULL")},
		{"real_num", "REAL", NewRawTupleValue("NULL")},
		{"dateonly", "DATE", NewRawTupleValue("NULL")},
		{"datetime", "DATE", NewRawTupleValue("NULL")},
		{"ts", "TIMESTAMP", NewRawTupleValue("NULL")},
		{"ts_nine", "TIMESTAMP(9)", NewRawTupleValue("NULL")},
		{"ts_tz", "TIMESTAMP WITH TIME ZONE", NewRawTupleValue("NULL")},
		{"ts_tz_nine", "TIMESTAMP(9) WITH TIME ZONE", NewRawTupleValue("NULL")},
		{"ts_local_tz", "TIMESTAMP WITH LOCAL TIME ZONE", NewRawTupleValue("NULL")},
		{"ts_local_tz_nine", "TIMESTAMP(9) WITH LOCAL TIME ZONE", NewRawTupleValue("NULL")},
		{"interval_year", "INTERVAL YEAR(4) TO MONTH", NewRawTupleValue("NULL")},
		{"interval_day", "INTERVAL DAY TO SECOND", NewRawTupleValue("NULL")},
		{"r", "RAW(1000)", NewRawTupleValue("NULL")},
	}

	var columnDefs = "("
	var vals []any
	for idx, tv := range typesAndValues {
		if idx > 0 {
			columnDefs += ", "
		}
		columnDefs += fmt.Sprintf("%s %s", tv[0].(string), tv[1].(string))
		vals = append(vals, tv[2])
	}
	columnDefs += ")"
	var tableName = tb.CreateTable(ctx, t, unique, columnDefs)

	tb.Insert(ctx, t, tableName, [][]any{vals})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{vals})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestUnsupportedTypes(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var typesAndValues = [][]any{
		{"nvchar2", "NVARCHAR2(2000)", "nvarchar2 value with unicode characters ❤️ \\ 🔥️'')"},
		{"anycol", "ANYDATA", NewRawTupleValue("NULL")},
	}

	var columnDefs = "("
	var vals []any
	for idx, tv := range typesAndValues {
		if idx > 0 {
			columnDefs += ", "
		}
		columnDefs += fmt.Sprintf("%s %s", tv[0].(string), tv[1].(string))
		vals = append(vals, tv[2])
	}
	columnDefs += ")"
	var tableName = tb.CreateTable(ctx, t, unique, columnDefs)

	tb.Insert(ctx, t, tableName, [][]any{vals})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{vals})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestStringKey(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	// Integer keys are output as string, format: integer by default
	var tableName = tb.CreateTable(ctx, t, unique, "(id integer)")

	tb.Insert(ctx, t, tableName, [][]any{{"1"}, {"2"}, {"9"}, {"10"}})
	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(unique))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{{"3"}, {"4"}, {"5"}, {"99"}, {"11"}, {"101"}})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

// TestDateTimeBackfillKeys backfills a table keyed on each date and time type,
// two rows per chunk, so each backfill resumes from keys of that type.
func TestDateTimeBackfillKeys(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	for _, tc := range []struct {
		name     string
		uniqueID string
		keyType  string
		keyValue string
	}{
		{"date", "40917101", "DATE", "DATE '2026-01-01' + LEVEL / 24"},
		{"timestamp", "40917102", "TIMESTAMP(6)", "TIMESTAMP '2026-01-01 00:00:00' + NUMTODSINTERVAL(LEVEL / 1000000, 'SECOND')"},
		{"timestamp_tz", "40917103", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP '2026-01-01 00:00:00 America/New_York' + NUMTODSINTERVAL(LEVEL / 1000000, 'SECOND')"},
		{"timestamp_ltz", "40917104", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "TIMESTAMP '2026-01-01 00:00:00 America/New_York' + NUMTODSINTERVAL(LEVEL / 1000000, 'SECOND')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tableName = tb.CreateTable(ctx, t, tc.uniqueID, fmt.Sprintf("(k %s NOT NULL, v INTEGER)", tc.keyType))
			tb.Query(ctx, t, true, fmt.Sprintf("INSERT INTO %s SELECT %s, LEVEL FROM dual CONNECT BY LEVEL <= 5", tableName, tc.keyValue))

			var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(tc.uniqueID))
			cs.EndpointSpec.(*Config).Advanced.BackfillChunkSize = 2

			// Oracle doesn't allow a TIMESTAMP WITH TIME ZONE column in a primary key,
			// so the binding sets the key.
			var res sqlcapture.Resource
			require.NoError(t, json.Unmarshal(cs.Bindings[0].ResourceConfigJson, &res))
			res.Mode = sqlcapture.BackfillModeNormal
			res.PrimaryKey = []string{"K"}
			resJSON, err := json.Marshal(res)
			require.NoError(t, err)
			cs.Bindings[0].ResourceConfigJson = resJSON
			cs.Bindings[0].Collection.Key = res.PrimaryKey

			tests.VerifiedCapture(ctx, t, cs)
		})
	}
}

func TestLongStrings(t *testing.T) {
	var unique = "18110541"
	var tb, ctx = oracleTestBackend(t), context.Background()
	var fire, ice, normalString string
	for i := 0; i < 250; i++ {
		fire += "🔥️"
		ice += "🧊"
		normalString += fmt.Sprintf("%x%x", i, i)
	}
	var unicode = NewRawTupleValue(fmt.Sprintf("'%s' || '%s'", fire, ice))
	var unicode2 = NewRawTupleValue(fmt.Sprintf("'%s' || '%s'", ice, fire))
	var normal = NewRawTupleValue(fmt.Sprintf("'%s' || '%s'", normalString, normalString))
	var mixed = NewRawTupleValue(fmt.Sprintf("'%s' || '%s'", fire, normalString))
	var tableName = tb.CreateTable(ctx, t, unique, "(UNISTR NVARCHAR2(2000), s NVARCHAR2(2000), UNISTR2 NVARCHAR2(2000), s3 NVARCHAR2(2000), mixed NVARCHAR2(2000))")

	tb.Insert(ctx, t, tableName, [][]any{{unicode, normal, unicode2, normal, mixed}})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(unique))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableName, [][]any{{unicode, normal, unicode2, normal, mixed}})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestSkipBackfills(t *testing.T) {
	// Set up three tables with some data in them, a catalog which captures all three,
	// but a configuration which specifies that tables A and C should skip backfilling
	// and only capture new changes.
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueA, uniqueB, uniqueC = "18110541", "24310805", "38410024"
	var tableA = tb.CreateTable(ctx, t, uniqueA, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	var tableB = tb.CreateTable(ctx, t, uniqueB, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	var tableC = tb.CreateTable(ctx, t, uniqueC, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")

	tb.config.Advanced.SkipBackfills = fmt.Sprintf("%s,%s", strings.ReplaceAll(tableA, "\"", ""), strings.ReplaceAll(tableC, "\"", ""))
	tb.Insert(ctx, t, tableA, [][]any{{1, "one"}, {2, "two"}, {3, "three"}})
	tb.Insert(ctx, t, tableB, [][]any{{4, "four"}, {5, "five"}, {6, "six"}})
	tb.Insert(ctx, t, tableC, [][]any{{7, "seven"}, {8, "eight"}, {9, "nine"}})

	// Run an initial capture, which should capture all three tables but only backfill events from table B
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueA), regexp.MustCompile(uniqueB), regexp.MustCompile(uniqueC))
	t.Run("init", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Insert additional data and verify that all three tables report new events
	tb.Insert(ctx, t, tableA, [][]any{{10, "ten"}, {11, "eleven"}, {12, "twelve"}})
	tb.Insert(ctx, t, tableB, [][]any{{13, "thirteen"}, {14, "fourteen"}, {15, "fifteen"}})
	tb.Insert(ctx, t, tableC, [][]any{{16, "sixteen"}, {17, "seventeen"}, {18, "eighteen"}})
	t.Run("main", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestTruncatedTables(t *testing.T) {
	// Set up two tables with some data in them
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueA, uniqueB = "14026504", "29415894"
	var tableA = tb.CreateTable(ctx, t, uniqueA, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	var tableB = tb.CreateTable(ctx, t, uniqueB, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	tb.Insert(ctx, t, tableA, [][]any{{1, "one"}, {2, "two"}, {3, "three"}})
	tb.Insert(ctx, t, tableB, [][]any{{4, "four"}, {5, "five"}, {6, "six"}})

	// Set up and run a capture of Table A only
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueA))
	t.Run("init", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add data to table A and truncate table B. Captures should still succeed because we
	// don't care about truncates to non-active tables.
	tb.Insert(ctx, t, tableA, [][]any{{7, "seven"}, {8, "eight"}, {9, "nine"}})
	tb.Query(ctx, t, true, fmt.Sprintf("TRUNCATE TABLE %s", tableB))
	t.Run("capture1", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Truncating table A will cause the capture to fail though, as it should.
	tb.Query(ctx, t, true, fmt.Sprintf("TRUNCATE TABLE %s", tableA))
	tb.Insert(ctx, t, tableA, [][]any{{10, "ten"}, {11, "eleven"}, {12, "twelve"}})
	t.Run("capture2", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestTrickyColumnNames(t *testing.T) {
	// Create a table with some 'difficult' column names (a reserved word, a capitalized
	// name, and one containing special characters which also happens to be the primary key).
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueA, uniqueB = "39256824", "42531495"
	var tableA = tb.CreateTable(ctx, t, uniqueA, `("`+"`"+`Meta/'wtf'~ID`+"`"+`" INTEGER PRIMARY KEY, data VARCHAR(2000))`)
	var tableB = tb.CreateTable(ctx, t, uniqueB, `("table" INTEGER PRIMARY KEY, data VARCHAR(2000))`)
	tb.Insert(ctx, t, tableA, [][]any{{1, "aaa"}, {2, "bbb"}})
	tb.Insert(ctx, t, tableB, [][]any{{3, "ccc"}, {4, "ddd"}})

	// Discover the catalog and verify that the table schemas looks correct
	t.Run("discover", func(t *testing.T) {
		tb.CaptureSpec(ctx, t).VerifyDiscover(ctx, t, regexp.MustCompile(uniqueA), regexp.MustCompile(uniqueB))
	})

	// Perform an initial backfill
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueA), regexp.MustCompile(uniqueB))
	t.Run("backfill", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Add more data and read it via replication
	tb.Insert(ctx, t, tableA, [][]any{{5, "eee"}, {6, "fff"}})
	tb.Insert(ctx, t, tableB, [][]any{{7, "ggg"}, {8, "hhh"}})
	t.Run("replication", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

// TestCursorResume sets up a capture with a (string, int) primary key and
// and repeatedly restarts it after each row of capture output.
func TestCursorResume(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "95911555"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(epoch VARCHAR(8), count INTEGER, data VARCHAR(2000), PRIMARY KEY (epoch, count))")
	tb.Insert(ctx, t, tableName, [][]any{
		{"aaa", 1, "bvzf"}, {"aaa", 2, "ukwh"}, {"aaa", 3, "lntg"}, {"bbb", -100, "bycz"},
		{"bbb", 2, "ajgp"}, {"bbb", 333, "zljj"}, {"bbb", 4096, "lhnw"}, {"bbb", 800000, "iask"},
		{"ccc", 1234, "bikh"}, {"ddd", -10000, "dhqc"}, {"x", 1, "djsf"}, {"y", 1, "iwnx"},
		{"z", 1, "qmjp"}, {".", 0, "xakg"}, {".", -1, "kvxr"}, {"   ", 3, "gboj"},
	})
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))

	// Reduce the backfill chunk size to 1 row. Since the capture will be killed and
	// restarted after each scan key update, this means we'll advance over the keys
	// one by one.
	cs.EndpointSpec.(*Config).Advanced.BackfillChunkSize = 1
	var summary, _ = tests.RestartingBackfillCapture(ctx, t, cs)
	cupaloy.SnapshotT(t, summary)
}

func TestCaptureCapitalization(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()

	var uniqueA, uniqueB = "69943814", "73423348"
	var tablePrefix = "test"
	var tableA = tablePrefix + "_AaAaA_" + uniqueA                  // Name containing capital letters
	var tableB = strings.ToUpper(tablePrefix + "_BbBbB_" + uniqueB) // Name which is all uppercase (like all our other test table names)

	cleanup := func() {
		tb.Query(ctx, t, false, fmt.Sprintf(`DROP TABLE "%s"."%s"`, tb.config.User, tableA))
		tb.Query(ctx, t, false, fmt.Sprintf(`DROP TABLE "%s"."%s"`, tb.config.User, tableB))
	}
	cleanup()
	t.Cleanup(cleanup)

	tb.Query(ctx, t, true, fmt.Sprintf(`CREATE TABLE "%s"."%s" (id INTEGER PRIMARY KEY, data VARCHAR(2000))`, tb.config.User, tableA))
	tb.Query(ctx, t, true, fmt.Sprintf(`CREATE TABLE "%s"."%s" (id INTEGER PRIMARY KEY, data VARCHAR(2000))`, tb.config.User, tableB))

	tb.Query(ctx, t, true, fmt.Sprintf(`INSERT INTO "%s"."%s" VALUES (0, 'hello')`, tb.config.User, tableA))
	tb.Query(ctx, t, true, fmt.Sprintf(`INSERT INTO "%s"."%s" VALUES (1, 'asdf')`, tb.config.User, tableA))
	tb.Query(ctx, t, true, fmt.Sprintf(`INSERT INTO "%s"."%s" VALUES (2, 'world')`, tb.config.User, tableB))
	tb.Query(ctx, t, true, fmt.Sprintf(`INSERT INTO "%s"."%s" VALUES (3, 'fdsa')`, tb.config.User, tableB))

	tests.VerifiedCapture(ctx, t, tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueA), regexp.MustCompile(uniqueB)))
}

func TestSchemaChangesExtract(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	tb.config.Advanced.DictionaryMode = DictionaryModeExtract
	var uniqueID = "83287013"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(year INTEGER, state VARCHAR(2000), fullname VARCHAR(2000), population INTEGER, PRIMARY KEY (year, state))")
	tb.Insert(ctx, t, tableName, [][]any{{1900, "AA", "No Such State", 20000}})
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))

	t.Run("init", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	tb.Insert(ctx, t, tableName, [][]any{{1930, "BB", "No Such State", 10000}})

	tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s DROP COLUMN population", tableName))
	t.Run("insert-before", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET fullname = 'New ' || fullname WHERE year=1930", tableName))
	t.Run("update", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	tb.Query(ctx, t, true, fmt.Sprintf("DELETE FROM %s WHERE year = 1930", tableName))
	t.Run("delete", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	tb.Insert(ctx, t, tableName, [][]any{{1940, "CC", "No Such State"}})
	t.Run("insert-after", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

type doc struct {
	Year       string `json:"YEAR"`
	State      string `json:"STATE"`
	Fullname   string `json:"FULLNAME"`
	Population string `json:"POPULATION,omitempty"`
}

func TestSchemaChangesSmartMultiple(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	tb.config.Advanced.DictionaryMode = DictionaryModeSmart
	var uniqueID1 = "47287013"
	var uniqueID2 = "94367083"
	var tableName1 = tb.CreateTable(ctx, t, uniqueID1, "(year INTEGER, state VARCHAR(2000), fullname VARCHAR(2000), population INTEGER, PRIMARY KEY (year, state))")
	var tableName2 = tb.CreateTable(ctx, t, uniqueID2, "(year INTEGER, state VARCHAR(2000), fullname VARCHAR(2000), population INTEGER, PRIMARY KEY (year, state))")
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID1), regexp.MustCompile(uniqueID2))

	// Smart mode's switch to extract mode needs a dictionary in the redo logs
	// from before the changes it decodes, and a fresh database has none. A real
	// capture on a database without an earlier dictionary build could fail the
	// same way.
	tb.Query(ctx, t, true, "BEGIN SYS.DBMS_LOGMNR_D.BUILD(options => DBMS_LOGMNR_D.STORE_IN_REDO_LOGS); END;")

	var captureCtx, cancelCapture = context.WithCancel(ctx)

	tb.Insert(ctx, t, tableName1, [][]any{{1900, "AA", "No Such State", 20000}})
	tb.Insert(ctx, t, tableName2, [][]any{{1910, "AA", "No Such State", 20000}})

	var step = 0
	var backfilledYears = make(map[string]bool)
	cs.Capture(captureCtx, t, func(data json.RawMessage) {
		if !strings.Contains(string(data), "bindingStateV1") {
			var d doc
			err := json.Unmarshal(data, &d)
			require.NoError(t, err)

			// The capture backfills the two tables in random order. Waiting for
			// both rows keeps the 1920 row out of table 1's backfill.
			if step == 0 {
				backfilledYears[d.Year] = true
			}

			if step == 0 && backfilledYears["1900"] && backfilledYears["1910"] {
				time.Sleep(1 * time.Second)

				tb.Insert(ctx, t, tableName1, [][]any{{1920, "BB", "No Such State", 10000}})

				tb.Insert(ctx, t, tableName2, [][]any{{1930, "BB", "No Such State", 10000}})

				tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s DROP COLUMN population", tableName2))

				step = 1
			} else if d.Year == "1930" && step == 1 {

				tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET year=1940 WHERE year=1920", tableName1))
				tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET year=1950 WHERE year=1930", tableName2))

				tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s DROP COLUMN population", tableName1))

				tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET year=1960 WHERE year=1940", tableName1))
				tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET year=1970 WHERE year=1950", tableName2))

				tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s ADD population INTEGER", tableName2))
				tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s DROP COLUMN population", tableName2))

				step = 3
			} else if d.Year == "1970" && step == 3 {
				tb.Insert(ctx, t, tableName1, [][]any{{1980, "CC", "No Such State"}})
				tb.Insert(ctx, t, tableName2, [][]any{{1990, "CC", "No Such State"}})
				step = 4
			} else if d.Year == "1990" && step == 4 {
				tb.Query(ctx, t, true, fmt.Sprintf("DELETE FROM %s", tableName1))
				tb.Query(ctx, t, true, fmt.Sprintf("DELETE FROM %s", tableName2))
				step = 5
			} else if d.Year == "1990" && step == 5 {
				cancelCapture()
			}
		}
	})

	cupaloy.SnapshotT(t, cs.Summary())
}

func TestSchemaChangesOnline(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "23135019"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(year INTEGER, state VARCHAR(2000), fullname VARCHAR(2000), population INTEGER, PRIMARY KEY (year, state))")
	tb.Insert(ctx, t, tableName, [][]any{{1900, "AA", "No Such State", 20000}})
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))

	cs.EndpointSpec.(*Config).Advanced.DictionaryMode = "online"

	t.Run("init", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	tb.Insert(ctx, t, tableName, [][]any{{1930, "BB", "No Such State", 10000}})

	tb.Query(ctx, t, true, fmt.Sprintf("ALTER TABLE %s DROP COLUMN population", tableName))

	tb.Query(ctx, t, true, fmt.Sprintf("UPDATE %s SET fullname = 'New ' || fullname WHERE state IN ('NJ', 'NY')", tableName))
	tb.Query(ctx, t, true, fmt.Sprintf("DELETE FROM %s WHERE state = 'XX' AND year = 1970", tableName))

	tb.Insert(ctx, t, tableName, [][]any{{1940, "CC", "No Such State"}})

	t.Run("main", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}

func TestCrossSCNTransactions(t *testing.T) {
	t.Skip("hangs because the capture never emits the test's update (#5878)")
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "23135019"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(year INTEGER, state VARCHAR(2000), fullname VARCHAR(2000), population INTEGER, PRIMARY KEY (year, state))")
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))

	var captureCtx, cancelCapture = context.WithCancel(ctx)

	cs.EndpointSpec.(*Config).Advanced.DictionaryMode = "online"

	tb.Insert(ctx, t, tableName, [][]any{{1930, "BB", "No Such State", 10000}})

	cs.Capture(captureCtx, t, func(data json.RawMessage) {
		if !strings.Contains(string(data), "bindingStateV1") {
			var d doc
			err := json.Unmarshal(data, &d)
			require.NoError(t, err)

			if d.Year == "1930" {
				var tx, err = tb.control.BeginTx(ctx, nil)
				if err != nil {
					t.Fatalf("unable to begin transaction query: %v", err)
				}
				logrus.Info("starting tx")
				if _, err := tx.ExecContext(ctx, fmt.Sprintf("UPDATE %s SET year = '1950'", tableName)); err != nil {
					t.Fatalf("unable to update transaction query: %v", err)
				}
				time.Sleep(5 * time.Second)
				logrus.Info("committing tx")
				if err := tx.Commit(); err != nil {
					t.Fatalf("unable to commit transaction query: %v", err)
				}
			} else if d.Year == "1950" {
				cancelCapture()
			}
		}
	})

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestSourceTag verifies the output of a capture with /advanced/source_tag set
func TestSourceTag(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "66567212"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(id INTEGER PRIMARY KEY, data VARCHAR2(2000))")
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))
	cs.EndpointSpec.(*Config).Advanced.SourceTag = "example_source_tag_1234"
	sqlcapture.TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = false })
	tb.Insert(ctx, t, tableName, [][]any{{0, "zero"}, {1, "one"}})
	cs.Capture(ctx, t, nil)
	tb.Insert(ctx, t, tableName, [][]any{{2, "two"}, {3, "three"}})
	cs.Capture(ctx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

// TestPrimaryKeyUpdate verifies that an UPDATE which changes the primary key is
// captured as a delete of the old key followed by an insert of the new key.
func TestPrimaryKeyUpdate(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "63510878"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(id INTEGER PRIMARY KEY, data VARCHAR(32))")

	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))
	cs.Validator = &st.OrderedCaptureValidator{}
	sqlcapture.TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = false })

	// Initial backfill
	tb.Insert(ctx, t, tableName, [][]any{{0, "zero"}, {1, "one"}, {2, "two"}})
	cs.Capture(ctx, t, nil)

	// Some replication
	tb.Insert(ctx, t, tableName, [][]any{{3, "three"}, {4, "four"}, {5, "five"}})
	cs.Capture(ctx, t, nil)

	// Primary key updates
	tb.Update(ctx, t, tableName, "id", 1, "id", 6)
	tb.Update(ctx, t, tableName, "id", 4, "id", 7)
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestPrimaryKeyUpdateOfOnlyChangesBinding verifies that key-changing updates are
// captured as delete/insert pairs when the binding skips its backfill.
func TestPrimaryKeyUpdateOfOnlyChangesBinding(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "51329336"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(id INTEGER PRIMARY KEY, data VARCHAR(32))")

	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))
	cs.Validator = &st.OrderedCaptureValidator{}
	sqlcapture.TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = false })

	// Set backfill mode to 'Only Changes'
	var res sqlcapture.Resource
	require.NoError(t, json.Unmarshal(cs.Bindings[0].ResourceConfigJson, &res))
	res.Mode = sqlcapture.BackfillModeOnlyChanges
	resJSON, err := json.Marshal(res)
	require.NoError(t, err)
	cs.Bindings[0].ResourceConfigJson = resJSON

	// Initial backfill
	tb.Insert(ctx, t, tableName, [][]any{{0, "zero"}, {1, "one"}, {2, "two"}})
	cs.Capture(ctx, t, nil)

	// Some replication
	tb.Insert(ctx, t, tableName, [][]any{{3, "three"}, {4, "four"}, {5, "five"}})
	cs.Capture(ctx, t, nil)

	// Primary key updates
	tb.Update(ctx, t, tableName, "id", 1, "id", 6)
	tb.Update(ctx, t, tableName, "id", 4, "id", 7)
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestPrimaryKeyUpdateFromNull verifies that an UPDATE which changes a
// nullable, user-overridden key column from NULL to a value is not mistaken
// for a delete of some other row. Oracle's undo SQL cannot express the NULL
// old value in a way we can trust, so the before-state must omit the column
// and no key-change delete is emitted.
//
// The stale row at (north, NULL) is tolerated; deleting (north, X7) would not
// be.
func TestPrimaryKeyUpdateFromNull(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "40172655"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(region VARCHAR(32) NOT NULL, code VARCHAR(32), status VARCHAR(16) NOT NULL)")

	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))
	cs.Validator = &st.OrderedCaptureValidator{}
	sqlcapture.TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = false })

	// Force a key which includes the nullable column
	var res sqlcapture.Resource
	require.NoError(t, json.Unmarshal(cs.Bindings[0].ResourceConfigJson, &res))
	res.PrimaryKey = []string{"REGION", "CODE"}
	resJSON, err := json.Marshal(res)
	require.NoError(t, err)
	cs.Bindings[0].ResourceConfigJson = resJSON
	cs.Bindings[0].Collection.Key = res.PrimaryKey

	// Initial backfill
	tb.Insert(ctx, t, tableName, [][]any{{"north", "X7", "open"}, {"north", nil, "open"}, {"south", "Q1", "closed"}})
	cs.Capture(ctx, t, nil)

	// Move (north, NULL) to (south, X7). The old row's CODE was NULL, which the
	// undo SQL cannot convey, so this must not be captured as a delete of (north, X7).
	tb.Query(ctx, t, true, fmt.Sprintf(`UPDATE %s SET region = 'south', code = 'X7' WHERE region = 'north' AND code IS NULL`, tableName))
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestPrimaryKeyUpdateOfKeylessBinding verifies that key-changing updates are
// captured as delete/insert pairs when a table without a primary key is
// backfilled in `Without Primary Key` mode into a collection with its own key.
func TestPrimaryKeyUpdateOfKeylessBinding(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "82046113"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(id INTEGER, data VARCHAR(32))")

	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))
	cs.Validator = &st.OrderedCaptureValidator{}
	sqlcapture.TestShutdownAfterCaughtUp = true
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = false })

	// Discovery suggests `Without Primary Key` mode, which the binding keeps.
	cs.Bindings[0].Collection.Key = []string{"/ID"}

	// Initial backfill
	tb.Insert(ctx, t, tableName, [][]any{{0, "zero"}, {1, "one"}, {2, "two"}})
	cs.Capture(ctx, t, nil)

	// Key updates
	tb.Update(ctx, t, tableName, "id", 1, "id", 6)
	tb.Update(ctx, t, tableName, "id", 2, "id", 7)
	cs.Capture(ctx, t, nil)

	cupaloy.SnapshotT(t, cs.Summary())
}

// TestLogArchivedOnlyToAnotherDestination verifies that the connector can read a
// redo log whose only archived copy is in destination 2 after Oracle has reused
// the log's online file.
func TestLogArchivedOnlyToAnotherDestination(t *testing.T) {
	var tb, ctx = oracleTestBackend(t), context.Background()
	var uniqueID = "73192048"
	var tableName = tb.CreateTable(ctx, t, uniqueID, "(id INTEGER PRIMARY KEY, data VARCHAR(2000))")
	var cs = tb.CaptureSpec(ctx, t, regexp.MustCompile(uniqueID))

	tb.Insert(ctx, t, tableName, [][]any{{1, "one"}})
	t.Run("init", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })

	// Setting only LOG_ARCHIVE_DEST_2 would turn off the default destination,
	// which is destination 1.
	var dest1 string
	require.NoError(t, tb.control.QueryRowContext(ctx, "SELECT DESTINATION FROM V$ARCHIVE_DEST_STATUS WHERE DEST_ID = 1").Scan(&dest1))
	tb.Query(ctx, t, true, fmt.Sprintf("ALTER SYSTEM SET LOG_ARCHIVE_DEST_1='LOCATION=%s' SCOPE=MEMORY", dest1))
	tb.Query(ctx, t, true, "ALTER SYSTEM SET LOG_ARCHIVE_DEST_2='LOCATION=/tmp' SCOPE=MEMORY")
	t.Cleanup(func() {
		tb.Query(ctx, t, false, "ALTER SYSTEM SET LOG_ARCHIVE_DEST_STATE_1=ENABLE SCOPE=MEMORY")
		tb.Query(ctx, t, false, "ALTER SYSTEM SET LOG_ARCHIVE_DEST_2='' SCOPE=MEMORY")
		// Oracle never copies the paused log to destination 1, so destination 1's
		// archived logs have a gap. A newer dictionary build keeps extract-mode
		// captures from reading back past it.
		tb.Query(ctx, t, false, "BEGIN SYS.DBMS_LOGMNR_D.BUILD(options => DBMS_LOGMNR_D.STORE_IN_REDO_LOGS); END;")
		tb.Query(ctx, t, false, "ALTER SYSTEM ARCHIVE LOG CURRENT")
	})

	// Archive the log holding row 2 while destination 1 is paused, so that log's
	// only copy is in destination 2.
	tb.Insert(ctx, t, tableName, [][]any{{2, "two"}})
	tb.Query(ctx, t, true, "ALTER SYSTEM SET LOG_ARCHIVE_DEST_STATE_1=DEFER SCOPE=MEMORY")
	tb.Query(ctx, t, true, "ALTER SYSTEM ARCHIVE LOG CURRENT")
	tb.Query(ctx, t, true, "ALTER SYSTEM SET LOG_ARCHIVE_DEST_STATE_1=ENABLE SCOPE=MEMORY")
	tb.Insert(ctx, t, tableName, [][]any{{3, "three"}})

	// Switch logs once per online log group, so Oracle reuses the paused log's
	// online file. The connector then has to read the copy in destination 2.
	var groups int
	require.NoError(t, tb.control.QueryRowContext(ctx, "SELECT COUNT(*) FROM V$LOG WHERE THREAD# = 1").Scan(&groups))
	for range groups {
		tb.Query(ctx, t, true, "ALTER SYSTEM ARCHIVE LOG CURRENT")
	}
	t.Run("main", func(t *testing.T) { tests.VerifiedCapture(ctx, t, cs) })
}
