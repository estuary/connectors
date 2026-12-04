package connector

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	log "github.com/sirupsen/logrus"
)

// profileInterval is how often the history of awaiting queries is fetched.
// The system views take seconds to read, so awaiting queries are batched.
const profileInterval = 30 * time.Second

// queryHistory reads the warehouse's query history: time spent queued,
// waiting on locks, planning, compiling and executing, the blocks a query's
// steps read and spilled, and what a COPY loaded.
type queryHistory struct {
	uri string
}

func newQueryProfiler(cfg config, bindings []*binding) *boilerplate.QueryProfiler {
	var paths = make([][]string, len(bindings))
	var locations = make([]sql.InfoTableLocation, len(bindings))
	for i, b := range bindings {
		paths[i] = b.target.Path
		locations[i] = b.target.InfoLocation
	}
	var uri = cfg.toURI()
	return boilerplate.NewQueryProfiler(&queryHistory{uri: uri}, profileInterval, nil, paths, newTableContext(uri, locations))
}

// execTraced runs a statement of the binding in the transaction, profiled as
// the binding's.
func (d *transactor) execTraced(ctx context.Context, txn pgx.Tx, binding int, query string, args ...any) (pgconn.CommandTag, error) {
	var _, trace = d.profiler.Trace(ctx, binding, boilerplate.StatementKind(query))
	tag, err := txn.Exec(ctx, query, args...)
	if err == nil {
		setQueryID(ctx, txn, trace)
	}
	trace.Finish(err)
	return tag, err
}

// setQueryID asks for the ID of the query the transaction just ran, if it was
// slow. Only use it after a query that reads or writes table data:
// pg_last_query_id() ignores queries that run on the leader node alone, and
// would return the ID of an earlier query instead.
func setQueryID(ctx context.Context, txn pgx.Tx, trace *boilerplate.QueryTrace) {
	if !trace.Slow() {
		return
	}
	var id int64
	if err := txn.QueryRow(ctx, "SELECT pg_last_query_id()").Scan(&id); err == nil && id > 0 {
		trace.SetID(strconv.FormatInt(id, 10))
	}
}

func (h *queryHistory) Fetch(ctx context.Context, ids []string) (map[string]log.Fields, error) {
	conn, err := pgx.Connect(ctx, h.uri)
	if err != nil {
		return nil, fmt.Errorf("connecting: %w", err)
	}
	defer conn.Close(ctx)

	var placeholders = make([]string, len(ids))
	var args = make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		if args[i], err = strconv.ParseInt(id, 10, 64); err != nil {
			return nil, fmt.Errorf("query id %q: %w", id, err)
		}
	}

	// each runs a query of a system view for the IDs, and calls row with
	// each of its rows scanned into dest.
	var each = func(view, query string, dest []any, row func()) error {
		rows, err := conn.Query(ctx, fmt.Sprintf(query, strings.Join(placeholders, ", ")), args...)
		if err != nil {
			return historyErr("querying "+view, err)
		}
		if _, err := pgx.ForEachRow(rows, dest, func() error { row(); return nil }); err != nil {
			return historyErr("reading "+view, err)
		}
		return nil
	}

	var out = make(map[string]log.Fields)
	var id int64
	var status, computeType string
	var elapsed, queue, execution, compile, planning, lockWait, returnedRows, returnedBytes *int64
	var cacheHit *bool
	if err := each("history", `
SELECT query_id, TRIM(status), elapsed_time, queue_time, execution_time, compile_time,
	planning_time, lock_wait_time, returned_rows, returned_bytes, result_cache_hit, TRIM(compute_type)
FROM sys_query_history
WHERE query_id IN (%s) AND TRIM(status) IN ('success', 'failed', 'canceled')`,
		[]any{&id, &status, &elapsed, &queue, &execution, &compile, &planning, &lockWait, &returnedRows, &returnedBytes, &cacheHit, &computeType},
		func() {
			var fields = log.Fields{
				"status":        status,
				"totalMs":       micros(elapsed),
				"executionMs":   micros(execution),
				"compilationMs": micros(compile),
				"planningMs":    micros(planning),
				"rowsProduced":  deref(returnedRows),
				"bytesProduced": deref(returnedBytes),
			}
			if queued := micros(queue); queued > 0 {
				fields["queuedMs"] = queued
			}
			if blocked := micros(lockWait); blocked > 0 {
				fields["blockedMs"] = blocked
			}
			if cacheHit != nil && *cacheHit {
				fields["resultCacheHit"] = true
			}
			// A query not on the primary compute ran on concurrency scaling.
			if computeType != "" && computeType != "primary" {
				fields["computeType"] = computeType
			}
			out[strconv.FormatInt(id, 10)] = fields
		},
	); err != nil || len(out) == 0 {
		return out, err
	}

	// The views below also list queries whose history isn't final yet.
	var final = func() log.Fields { return out[strconv.FormatInt(id, 10)] }

	// Each step's scan reads rows and blocks of a table, and its other
	// operators may spill to disk.
	var rowsScanned, blocksRead, localReadIO, remoteReadIO, spilledLocal, spilledRemote *int64
	if err := each("query detail", `
SELECT query_id,
	SUM(CASE WHEN TRIM(step_name) = 'scan' THEN input_rows ELSE 0 END),
	SUM(blocks_read), SUM(local_read_io), SUM(remote_read_io),
	SUM(spilled_block_local_disk), SUM(spilled_block_remote_disk)
FROM sys_query_detail
WHERE query_id IN (%s) AND TRIM(metrics_level) = 'step'
GROUP BY query_id`,
		[]any{&id, &rowsScanned, &blocksRead, &localReadIO, &remoteReadIO, &spilledLocal, &spilledRemote},
		func() {
			if fields := final(); fields != nil {
				fields["rowsScanned"] = deref(rowsScanned)
				fields["blocksRead"] = deref(blocksRead)
				fields["localReadIO"] = deref(localReadIO)
				fields["remoteReadIO"] = deref(remoteReadIO)
				fields["spillLocalBlocks"] = deref(spilledLocal)
				fields["spillRemoteBlocks"] = deref(spilledRemote)
			}
		},
	); err != nil {
		return nil, err
	}

	// Alerts flag what the planner or executor found wrong with a step, such
	// as missing statistics or a nested loop join.
	var alert string
	if err := each("query alerts", `
SELECT DISTINCT query_id, TRIM(alert) FROM sys_query_detail
WHERE query_id IN (%s) AND TRIM(alert) <> ''`,
		[]any{&id, &alert},
		func() {
			if fields := final(); fields != nil {
				alerts, _ := fields["alerts"].([]string)
				fields["alerts"] = append(alerts, alert)
			}
		},
	); err != nil {
		return nil, err
	}

	var loadedRows, loadedBytes, sourceFiles, sourceFileBytes *int64
	if err := each("load history", `
SELECT query_id, SUM(loaded_rows), SUM(loaded_bytes), SUM(source_file_count), SUM(source_file_bytes)
FROM sys_load_history
WHERE query_id IN (%s)
GROUP BY query_id`,
		[]any{&id, &loadedRows, &loadedBytes, &sourceFiles, &sourceFileBytes},
		func() {
			if fields := final(); fields != nil {
				fields["loadedRows"] = deref(loadedRows)
				fields["loadedBytes"] = deref(loadedBytes)
				fields["sourceFiles"] = deref(sourceFiles)
				fields["sourceFileBytes"] = deref(sourceFileBytes)
			}
		},
	); err != nil {
		return nil, err
	}

	return out, nil
}

// historyErr checks if the user is not permitted to read the system views, and if so
// marks the error with a human-friendly message.
func historyErr(doing string, err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "42501" {
		return fmt.Errorf("%s: %w: %w", doing, boilerplate.ErrQueryHistoryDenied, err)
	}
	return fmt.Errorf("%s: %w", doing, err)
}

// micros converts a duration in microseconds to milliseconds.
func micros(v *int64) int64 { return deref(v) / 1000 }

func deref(v *int64) int64 {
	if v == nil {
		return 0
	}
	return *v
}

// newTableContext reads a table's distribution, sort key and how much of it
// is unsorted or lacks statistics, and the warehouse's version and capacity.
func newTableContext(uri string, locations []sql.InfoTableLocation) boilerplate.TableContext {
	return func(ctx context.Context, binding int) (log.Fields, error) {
		conn, err := pgx.Connect(ctx, uri)
		if err != nil {
			return nil, fmt.Errorf("connecting: %w", err)
		}
		defer conn.Close(ctx)

		table, tableErr := describeTable(ctx, conn, locations[binding])
		warehouse, warehouseErr := describeWarehouse(ctx, conn)
		return boilerplate.TableContextFields(table, warehouse), errors.Join(tableErr, warehouseErr)
	}
}

// describeTable reads the table's row of SVV_TABLE_INFO, which only shows
// tables that have rows.
func describeTable(ctx context.Context, conn *pgx.Conn, loc sql.InfoTableLocation) (log.Fields, error) {
	var distStyle, sortKey, encoded *string
	var sortKeys, size, rows, visibleRows *int64
	var pctUsed, unsorted, statsOff, skewRows, sortBenefit *float64
	if err := conn.QueryRow(ctx, `
SELECT TRIM(diststyle), TRIM(sortkey1), sortkey_num::bigint, TRIM(encoded), size::bigint, tbl_rows::bigint,
	estimated_visible_rows::bigint, pct_used::float8, unsorted::float8, stats_off::float8, skew_rows::float8, vacuum_sort_benefit::float8
FROM svv_table_info
WHERE database = current_database() AND LOWER("schema") = LOWER($1) AND LOWER("table") = LOWER($2)`,
		loc.TableSchema, loc.TableName,
	).Scan(&distStyle, &sortKey, &sortKeys, &encoded, &size, &rows, &visibleRows, &pctUsed, &unsorted, &statsOff, &skewRows, &sortBenefit); errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("svv_table_info: %w", err)
	}

	var out = make(log.Fields)
	for name, v := range map[string]*string{"distStyle": distStyle, "sortKey": sortKey, "encoded": encoded} {
		if v != nil {
			out[name] = *v
		}
	}
	// size is in 1 MB blocks. rows counts those deleted but not yet vacuumed,
	// which scans still read.
	for name, v := range map[string]*int64{"sortKeys": sortKeys, "sizeMB": size, "rows": rows, "visibleRows": visibleRows} {
		if v != nil {
			out[name] = *v
		}
	}
	for name, v := range map[string]*float64{
		"pctUsed": pctUsed, "unsortedPct": unsorted, "statsOffPct": statsOff, "skewRows": skewRows, "vacuumSortBenefit": sortBenefit,
	} {
		if v != nil {
			out[name] = *v
		}
	}
	return out, nil
}

var redshiftVersionRe = regexp.MustCompile(`Redshift ([0-9.]+)`)

// describeWarehouse reads the warehouse's version, and the capacity of a
// serverless workgroup or the nodes of a provisioned cluster, whichever the
// warehouse has a view of.
func describeWarehouse(ctx context.Context, conn *pgx.Conn) (log.Fields, error) {
	var out = make(log.Fields)
	var errs []error

	var version string
	if err := conn.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
		errs = append(errs, fmt.Errorf("version: %w", err))
	} else if m := redshiftVersionRe.FindStringSubmatch(version); m != nil {
		out["version"] = m[1]
	}

	var rpus *float64
	var nodes *int64
	if err := conn.QueryRow(ctx, "SELECT compute_capacity::float8 FROM sys_serverless_usage ORDER BY start_time DESC LIMIT 1").Scan(&rpus); err == nil {
		if rpus != nil {
			out["serverlessRPUs"] = *rpus
		}
	} else if err := conn.QueryRow(ctx, "SELECT COUNT(DISTINCT node) FROM stv_slices").Scan(&nodes); err == nil {
		if nodes != nil {
			out["nodes"] = *nodes
		}
	} else {
		errs = append(errs, fmt.Errorf("warehouse capacity: %w", err))
	}

	return out, errors.Join(errs...)
}
