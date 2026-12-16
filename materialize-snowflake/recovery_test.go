package connector

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/estuary/connectors/go/common"
	m "github.com/estuary/connectors/go/materialize"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/google/uuid"
	sf "github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/require"
)

// TestRecoveryAwaitsAnEarlierAttempt applies a staged-file entry while a query
// of an earlier attempt to apply it still runs, as it does after the client
// that issued it went away. Every staged row must be loaded exactly once.
func TestRecoveryAwaitsAnEarlierAttempt(t *testing.T) {
	var cfg = mustGetCfg(t)
	const materializationName = "tests/recovery-awaits-an-earlier-attempt"
	// rows is enough rows that loading them outlasts the recovery's start on a
	// small warehouse.
	const rows = 20_000_000

	dsn, err := cfg.toURI(true, materializationName)
	require.NoError(t, err)
	db, err := stdsql.Open("snowflake", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	var flags = common.ResolveFlagDefaults(featureFlagDefaults, common.CreatedAt{})
	var dialect = snowflakeDialect(cfg.Schema, timestampTypeLTZ, flags)
	var templates = renderTemplates(dialect)

	for _, tt := range []struct {
		name  string
		merge bool
	}{
		{name: "merge", merge: true},
		{name: "copy", merge: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var ctx = t.Context()
			var suffix = strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
			var table = "RECOVERY_AWAITS_" + strings.ToUpper(suffix)
			var dir = "@flow_v1/recovery_awaits_" + suffix

			t.Cleanup(func() {
				var ctx = context.Background()
				db.ExecContext(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", table))
				db.ExecContext(ctx, fmt.Sprintf("REMOVE %s", dir))
			})
			for _, q := range []string{
				createStageSQL,
				fmt.Sprintf("CREATE TABLE %s (K NUMBER(38,0) NOT NULL, V STRING, PRIMARY KEY (K))", table),
				fmt.Sprintf(`COPY INTO %s/ FROM (SELECT ARRAY_CONSTRUCT(SEQ8(), RANDSTR(20, RANDOM()), FALSE) FROM TABLE(GENERATOR(ROWCOUNT => %d)))
					FILE_FORMAT = (TYPE = JSON COMPRESSION = GZIP) MAX_FILE_SIZE = 20000000`, dir, rows),
			} {
				_, err := db.ExecContext(ctx, q)
				require.NoError(t, err, q)
			}

			var key = sql.Column{Identifier: "K", MappedType: sql.MappedType{DDL: "NUMBER(38,0) NOT NULL", BareDDL: "NUMBER(38,0)"}}
			var target = sql.Table{
				TableShape: sql.TableShape{Path: []string{table}},
				Identifier: table,
				Keys:       []sql.Column{key},
				Values:     []sql.Column{{Identifier: "V", MappedType: sql.MappedType{DDL: "STRING", BareDDL: "STRING"}}},
				StateKey:   "recovery.v1",
			}
			var query string
			if tt.merge {
				query, err = renderBoundedQueryTemplate(templates.mergeInto, target, dir, []sql.MergeBound{{
					Column:       key,
					LiteralLower: dialect.Literal(int64(0)),
					LiteralUpper: dialect.Literal(int64(rows - 1)),
				}})
			} else {
				query, err = renderTableAndFileTemplate(target, dir, templates.copyInto)
			}
			require.NoError(t, err)
			var item = &stateStagedFile{Table: table, Query: query, StagedDir: dir, Rows: rows}
			var tag = storeQueryTag(materializationName, fullRangeKey)

			// The earlier attempt submits the query and goes away without
			// awaiting its result.
			earlier, err := stdsql.Open("snowflake", dsn)
			require.NoError(t, err)
			_, err = earlier.QueryContext(sf.WithAsyncMode(sf.WithQueryTag(ctx, tag)), query)
			require.NoError(t, err)
			require.NoError(t, earlier.Close())
			require.Eventually(t, func() bool { return len(unfinishedTaggedQueries(t, db, tag)) == 1 },
				30*time.Second, 200*time.Millisecond, "the earlier attempt's query must be running when the recovery starts")

			var d = &transactor{
				materializationName: materializationName,
				ep:                  &sql.Endpoint[config]{Dialect: dialect},
				templates:           templates,
				db:                  db,
				be:                  m.NewBindingEvents(),
				rangeKey:            fullRangeKey,
				primary:             true,
				bindings:            []*binding{{target: target}},
			}
			d.profiler = newQueryProfiler(db, d.bindings)
			d.commitProfile = d.profiler.NewProfile()
			d.state.StagedFile.put(target.StateKey, fullRangeKey, item)

			_, err = d.Acknowledge(ctx, nil, []string{target.StateKey})
			require.NoError(t, err)

			require.Eventually(t, func() bool { return len(unfinishedTaggedQueries(t, db, tag)) == 0 },
				10*time.Minute, 2*time.Second)

			var total, distinct int64
			require.NoError(t, db.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*), COUNT(DISTINCT K) FROM %s", table)).Scan(&total, &distinct))
			require.Equal(t, int64(rows), distinct, "every staged key is loaded")
			require.Equal(t, int64(rows), total, "no staged key is loaded twice")
		})
	}
}

// unfinishedTaggedQueries returns the IDs of the queries tagged with tag that
// have not finished.
func unfinishedTaggedQueries(t *testing.T, db *stdsql.DB, tag string) []string {
	t.Helper()
	rows, err := db.Query(`
SELECT QUERY_ID FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(
	USER_NAME => CURRENT_USER(), END_TIME_RANGE_START => DATEADD('minute', -10, CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000))
WHERE QUERY_TAG = ? AND EXECUTION_STATUS NOT IN ('SUCCESS', 'FAILED_WITH_ERROR', 'FAILED_WITH_INCIDENT')`, tag)
	require.NoError(t, err)
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}
