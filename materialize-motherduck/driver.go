package connector

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/estuary/connectors/go/blob"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/connectors/go/writer"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/google/uuid"
	"github.com/klauspost/compress/gzip"
	"github.com/segmentio/encoding/json"
	log "github.com/sirupsen/logrus"
)

func NewDriver() *sql.Driver[config, tableConfig] {
	return &sql.Driver[config, tableConfig]{
		DocumentationURL: "https://go.estuary.dev/materialize-motherduck",
		StartTunnel:      func(ctx context.Context, cfg config) error { return nil },
		NewEndpoint: func(ctx context.Context, cfg config, featureFlags map[string]bool) (*sql.Endpoint[config], error) {
			log.WithFields(log.Fields{
				"database": cfg.Database,
			}).Info("opening database")

			isDuckLake, err := cfg.isDuckLake(ctx)
			if err != nil {
				return nil, err
			}

			dialect := createDuckDialect(featureFlags, isDuckLake)
			templates := renderTemplates(dialect)

			return &sql.Endpoint[config]{
				Config:              cfg,
				Dialect:             dialect,
				MetaCheckpoints:     sql.FlowCheckpointsTable([]string{cfg.Database, cfg.Schema}),
				NewClient:           newClient,
				CreateTableTemplate: templates.createTargetTable,
				NewTransactor:       newTransactor,
				ConcurrentApply:     false,
				NoFlowDocument:      cfg.Advanced.NoFlowDocument,
				KeyChangeInPlace:    true,
				Options: m.MaterializeOptions{
					ExtendedLogging: true,
					AckSchedule: &m.AckScheduleOption{
						Config: cfg.Schedule,
						Jitter: []byte(cfg.Token),
					},
				},
			}, nil
		},
		PreReqs: preReqs,
	}
}

type transactor struct {
	cfg config

	fence      sql.Fence
	conn       *stdsql.Conn
	bucket     blob.Bucket
	bucketPath string

	storeFiles *boilerplate.StagedFiles
	loadFiles  *boilerplate.StagedFiles
	bindings   []*binding
	be         *m.BindingEvents
	templates  *templates
	profiler   *boilerplate.QueryProfiler

	// inferredDeletesEnabled permits deleting the rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for deletion in this transaction's commit.
	inferredDeletes map[int]time.Time
}

var _ m.Transactor = (*transactor)(nil)

func (t *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return t.fence.Checkpoint, nil
}

func newTransactor(
	ctx context.Context,
	materializationName string,
	featureFlags map[string]bool,
	ep *sql.Endpoint[config],
	fence sql.Fence,
	bindings []sql.Table,
	open pm.Request_Open,
	is *boilerplate.InfoSchema,
	be *m.BindingEvents,
) (_ m.Transactor, err error) {
	if err := boilerplate.RequireSingleShard(open); err != nil {
		return nil, err
	}

	var cfg = ep.Config

	db, err := cfg.db(ctx)
	if err != nil {
		return nil, err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating connection: %w", err)
	}

	bucket, bucketPath, err := cfg.toBucketAndPath(ctx)
	if err != nil {
		return nil, err
	}

	t := &transactor{
		cfg:        cfg,
		conn:       conn,
		bucket:     bucket,
		bucketPath: bucketPath,
		fence:      fence,
		be:         be,
		loadFiles:  boilerplate.NewStagedFiles(stagedFileClient{}, bucket, writer.DefaultJsonFileSizeLimit, bucketPath, false, false),
		storeFiles: boilerplate.NewStagedFiles(stagedFileClient{}, bucket, writer.DefaultJsonFileSizeLimit, bucketPath, true, false),
		templates:  renderTemplates(ep.Dialect),

		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}

	for idx, target := range bindings {
		t.loadFiles.AddBinding(idx, target.KeyNames())
		t.storeFiles.AddBinding(idx, append(target.ColumnNames(), "_flow_delete"))
		b := &binding{
			target:           target,
			loadMergeBounds:  sql.NewMergeBoundsBuilder(target.Keys, ep.Dialect.Literal),
			storeMergeBounds: sql.NewMergeBoundsBuilder(target.Keys, ep.Dialect.Literal),
		}
		if cfg.Advanced.NoFlowDocument {
			b.nullFieldsToStrip = target.NullablePropertiesToStrip()
		}
		b.inferredDeletesSQL, b.inferredDeletesReason = setupInferredDeletes(target, is, cfg.HardDelete)
		t.bindings = append(t.bindings, b)
	}
	t.profiler = newQueryProfiler(db, ep.Dialect.Literal(cfg.Database), t.bindings)

	return t, nil
}

type binding struct {
	target            sql.Table
	nullFieldsToStrip []string
	mustMerge         bool
	expectedInserts   int
	// updates is the number of stored documents that replace an existing
	// row, for the transaction health report.
	updates          int64
	loadMergeBounds  *sql.MergeBoundsBuilder
	storeMergeBounds *sql.MergeBoundsBuilder

	// inferredDeletesSQL deletes the rows published before a boundary, or with
	// soft deletes marks them deleted. It is empty when inferredDeletesReason
	// states why inferred deletes cannot be applied to the table.
	inferredDeletesSQL    string
	inferredDeletesReason error
}

// setupInferredDeletes returns the statement that removes the rows of target
// published before the boundary bound as ?: deleting them, or with soft
// deletes setting their _meta/op to 'd'. Rows already marked 'd' are left
// alone, so they aren't rewritten or counted again by later backfills. If
// target can't apply inferred deletes, it returns the reason instead, as a
// clause suited for an operator.
func setupInferredDeletes(target sql.Table, is *boilerplate.InfoSchema, hardDelete bool) (string, error) {
	published, err := target.PublishedAtColumn()
	if err != nil {
		return "", err
	}
	var res = is.GetResource(target.Path)
	if res == nil {
		return "", fmt.Errorf("table %s was not found in the database", target.Identifier)
	}
	var existing = res.GetField(published.Field)
	if existing == nil {
		return "", fmt.Errorf("column %s was not found in the table", published.Identifier)
	} else if !strings.EqualFold(existing.Type, "timestamp with time zone") {
		return "", fmt.Errorf("column %s is not a TIMESTAMP WITH TIME ZONE", published.Identifier)
	}

	// Stored values reach the column by a cast of their RFC3339 string to
	// TIMESTAMP WITH TIME ZONE, so the boundary takes the same cast.
	var where = fmt.Sprintf("%s < CAST(? AS TIMESTAMP WITH TIME ZONE)", published.Identifier)
	if hardDelete {
		return fmt.Sprintf("DELETE FROM %s WHERE %s;", target.Identifier, where), nil
	}
	op, err := target.MetaOpColumn()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s AND %s IS DISTINCT FROM 'd';",
		target.Identifier, op.Identifier, where, op.Identifier), nil
}

func (t *transactor) UnmarshalState(state json.RawMessage) error { return nil }

func (t *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	t.inferredDeletes = make(map[int]time.Time, len(completes))
	for binding, boundary := range completes {
		var b = t.bindings[binding]
		if b.target.DeltaUpdates {
			continue
		} else if !t.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"table":    b.target.Identifier,
				"boundary": boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		}
		if b.inferredDeletesSQL == "" {
			t.be.Warn(b.target.Identifier, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", b.target.Identifier, b.inferredDeletesReason))
			continue
		}
		t.inferredDeletes[binding] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (d *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) (returnErr error) {
	var ctx = it.Context()

	var profile = d.profiler.NewProfile()
	for it.Next() {
		b := d.bindings[it.Binding]
		profile.AddKeys(it.Binding, 1)

		if converted, err := b.target.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else if err = d.loadFiles.WriteRow(ctx, it.Binding, converted); err != nil {
			return fmt.Errorf("writing Load key to scratch file: %w", err)
		} else if err := b.loadMergeBounds.NextKey(converted); err != nil {
			return fmt.Errorf("tracking Load key bounds for resource %s: %w", b.target.Path, err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	defer d.loadFiles.CleanupCurrentTransaction(ctx)

	var subqueries []string
	for idx, b := range d.bindings {
		var loadQuery strings.Builder

		if !d.loadFiles.Started(idx) {
			continue
		} else if uris, err := d.loadFiles.Flush(idx); err != nil {
			return fmt.Errorf("flushing load file: %w", err)
		} else {
			// Choose appropriate load query template based on configuration
			var loadTemplate = d.templates.loadQuery
			if d.cfg.Advanced.NoFlowDocument {
				loadTemplate = d.templates.loadQueryNoFlowDocument
			}

			var bounds = b.loadMergeBounds.Build()
			profile.SetBounds(idx, bounds)
			if err := loadTemplate.Execute(&loadQuery, &queryParams{
				Table:  b.target,
				Bounds: bounds,
				Files:  uris,
			}); err != nil {
				return fmt.Errorf("rendering load query: %w", err)
			}
		}

		subqueries = append(subqueries, loadQuery.String())
	}

	if len(subqueries) == 0 {
		return nil // Nothing to load.
	}
	loadAllSql := strings.Join(subqueries, "\nUNION ALL\n")

	// The results of the load query will be written to an S3 object, which
	// we'll then read directly from S3. This is done instead of running the
	// query in-process to avoid blowing out the memory usage of the connector,
	// since iterating over the returned rows directly results in the entire
	// query being materialized in-memory.
	loadResKey := path.Join(d.bucketPath, "loaded_"+uuid.NewString()+".json.gz")
	loadResURI := d.bucket.URI(loadResKey)

	// TODO(whb): In the future it may be useful to persist the load query
	// results in the driver checkpoint via the `Flushed` response and use them
	// for re-application of transactions. This will require idempotent runtime
	// transactions though.
	defer func() {
		if err := d.bucket.Delete(ctx, []string{loadResURI}); err != nil {
			log.WithError(err).Warn("failed to delete load results file")
		}
	}()

	d.be.StartedEvaluatingLoads()
	// TODO(whb): Motherduck has occasional issues where queries hang forever,
	// never completing but also never erroring out. A 4 hour timeout is quite
	// generous but should allow the connector to restart rather than getting
	// stuck indefinitely, while still allowing any reasonable query to
	// complete. Hopefully MD will fix this eventually and we can remove this
	// timeout.
	queryCtx, cancel := context.WithTimeout(ctx, 4*time.Hour)
	defer cancel()
	var _, trace = profile.TraceAll(queryCtx, "load")
	defer func() { trace.Finish(returnErr) }()
	rows, err := d.conn.QueryContext(queryCtx, fmt.Sprintf("COPY (%s) to '%s';", loadAllSql, loadResURI))
	if err != nil {
		setQueryID(ctx, d.conn, trace)
		return fmt.Errorf("querying Load documents: %w", err)
	}
	defer rows.Close()
	d.be.FinishedEvaluatingLoads()

	var loadQueryCount int
	for rows.Next() {
		if err := rows.Scan(&loadQueryCount); err != nil {
			return fmt.Errorf("scanning loadQueryCount: %w", err)
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads: %w", err)
	}
	trace.Executed()
	setQueryID(ctx, d.conn, trace)

	// Now read these results back from the s3 file.
	//
	// If this file does not exist, then it is likely the COPY query was unable
	// to write to the bucket.
	r, err := d.bucket.NewReader(ctx, loadResKey)
	if err != nil {
		return fmt.Errorf("get load results object reader: %w", err)
	}

	gzr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("get gzip reader for load results: %w", err)
	}

	type bindingDoc struct {
		Binding int
		Doc     json.RawMessage
	}

	dec := json.NewDecoder(gzr)
	loadedCount := 0
	for {
		var doc bindingDoc
		if err := dec.Decode(&doc); err != nil {
			if err == io.EOF {
				break
			}
			return fmt.Errorf("scanning loaded document from file: %w", err)
		}
		loadDoc := doc.Doc
		trace.AddDocument(len(loadDoc))
		if b := d.bindings[doc.Binding]; len(b.nullFieldsToStrip) > 0 {
			var err error
			if loadDoc, err = sql.StripNullFields(loadDoc, b.nullFieldsToStrip); err != nil {
				return fmt.Errorf("stripping null fields: %w", err)
			}
		}
		if err = loaded(doc.Binding, loadDoc); err != nil {
			return fmt.Errorf("sending loaded document: %w", err)
		}
		loadedCount += 1
	}

	// These counts should always be equal.
	if loadedCount != loadQueryCount {
		return fmt.Errorf("mismatched loadedCount vs loadQueryCount: %d vs %d", loadedCount, loadQueryCount)
	} else if err := gzr.Close(); err != nil {
		return fmt.Errorf("closing gzip reader: %w", err)
	} else if err := r.Close(); err != nil {
		return fmt.Errorf("closing reader: %w", err)
	} else if err := d.loadFiles.CleanupCurrentTransaction(ctx); err != nil {
		return fmt.Errorf("cleaning up load files: %w", err)
	}

	return nil
}

func (d *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(d.cfg.HardDelete) {
		var b = d.bindings[it.Binding]

		flowDelete := d.cfg.HardDelete && it.Delete

		if it.Exists {
			b.mustMerge = true
			if !flowDelete {
				b.updates++
			}
		}
		if !flowDelete {
			b.expectedInserts++
		}

		if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
			return nil, fmt.Errorf("converting store parameters: %w", err)
		} else if err := d.storeFiles.WriteRow(ctx, it.Binding, append(converted, flowDelete)); err != nil {
			return nil, fmt.Errorf("writing row for store: %w", err)
		} else if err := b.storeMergeBounds.NextKey(converted[:len(b.target.Keys)]); err != nil {
			return nil, fmt.Errorf("tracking Store key bounds for resource %s: %w", b.target.Path, err)
		}
	}
	if it.Err() != nil {
		return nil, it.Err()
	}

	round := it.Round
	var inferredDeletes = d.inferredDeletes

	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		var err error
		if d.fence.Checkpoint, err = runtimeCheckpoint.Marshal(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("marshalling checkpoint: %w", err))
		}

		var fenceUpdate strings.Builder
		if err := d.templates.updateFence.Execute(&fenceUpdate, d.fence); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("evaluating fence template: %w", err))
		}

		if err := d.commit(ctx, fenceUpdate.String(), round, inferredDeletes); err != nil {
			return nil, m.FinishedOperation(err)
		}

		return nil, nil
	}, nil
}

type bindingCommit struct {
	binding int
	path    []string
	queries []string
	// expectedInserts is the number of rows we expect the final query
	// (the INSERT) to affect. Verified after execution to catch silent
	// row drops in the read_json → INSERT pipeline.
	expectedInserts int
	updates         int64
	// inferredDeletesSQL, when set, follows the queries and deletes the rows
	// published before inferredDeletesBefore.
	inferredDeletesSQL    string
	inferredDeletesBefore string
}

func (d *transactor) commit(ctx context.Context, fenceUpdate string, round int, inferredDeletes map[int]time.Time) error {
	defer d.storeFiles.CleanupCurrentTransaction(ctx)

	var profile = d.profiler.NewProfile()
	var commits []bindingCommit
	for idx, b := range d.bindings {
		var commit = bindingCommit{binding: idx, path: b.target.Path}
		if boundary, ok := inferredDeletes[idx]; ok {
			// The boundary is floored to microsecond precision to match
			// DuckDB type TIMESTAMP WITH TIME ZONE.
			commit.inferredDeletesSQL = b.inferredDeletesSQL
			commit.inferredDeletesBefore = boundary.Truncate(time.Microsecond).UTC().Format(time.RFC3339Nano)
		}
		if !d.storeFiles.Started(idx) {
			if commit.inferredDeletesSQL != "" {
				commits = append(commits, commit)
			}
			continue
		}

		uris, err := d.storeFiles.Flush(idx)
		if err != nil {
			return fmt.Errorf("flushing store file for %s: %w", b.target.Path, err)
		}

		var queries []string
		var bounds = b.storeMergeBounds.Build()
		params := &queryParams{Table: b.target, Files: uris, Bounds: bounds}

		if b.mustMerge {
			profile.SetBounds(idx, bounds)
			// In-place updates are accomplished by deleting the
			// existing row and inserting the updated row.
			var storeDeleteQuery strings.Builder
			if err := d.templates.storeDeleteQuery.Execute(&storeDeleteQuery, params); err != nil {
				return err
			}
			queries = append(queries, storeDeleteQuery.String())
		}

		var storeQuery strings.Builder
		if err := d.templates.storeQuery.Execute(&storeQuery, params); err != nil {
			return err
		}
		commit.queries = append(queries, storeQuery.String())
		commit.expectedInserts = b.expectedInserts
		commit.updates = b.updates
		commits = append(commits, commit)

		// Reset for next round.
		b.mustMerge = false
		b.expectedInserts = 0
		b.updates = 0
	}

	if err := commitRetry.Do(ctx, "store commit", func(ctx context.Context) error {
		return d.commitBindings(ctx, profile, commits, fenceUpdate, round)
	}); err != nil {
		return err
	}

	if err := d.storeFiles.CleanupCurrentTransaction(ctx); err != nil {
		return fmt.Errorf("cleaning up store files: %w", err)
	}

	return nil
}

func (d *transactor) commitBindings(ctx context.Context, profile *boilerplate.QueryProfile, bindings []bindingCommit, fenceUpdate string, round int) error {
	// TODO(whb): Motherduck has occasional issues where queries hang forever,
	// never completing but also never erroring out. A 4 hour timeout is quite
	// generous but should allow the connector to restart rather than getting
	// stuck indefinitely, while still allowing any reasonable query to
	// complete. Hopefully MD will fix this eventually and we can remove this
	// timeout.
	txnCtx, cancel := context.WithTimeout(ctx, 4*time.Hour)
	defer cancel()

	txn, err := d.conn.BeginTx(txnCtx, nil)
	if err != nil {
		return fmt.Errorf("store BeginTx: %w", err)
	}
	defer txn.Rollback()

	// Target rows affected per binding, reported only once the transaction
	// commits so that a retried attempt is not counted twice.
	affected := make([]int64, len(bindings))
	inferredDeleted := make([]int64, len(bindings))
	for idx, b := range bindings {
		d.be.StartedResourceCommit(b.path)
		for i, query := range b.queries {
			res, err := execTraced(txnCtx, txn, profile, b.binding, query)
			if err != nil {
				return fmt.Errorf("executing store query for %s: %w", b.path, err)
			}
			rows, err := res.RowsAffected()
			if err == nil {
				affected[idx] += rows
			}
			// The final query is always the INSERT (storeQuery). Verify
			// it affected exactly the expected number of rows so a silent
			// drop between the staged JSON file and the INSERT (e.g., a
			// row filtered by `WHERE NOT _flow_delete` due to a NULL or
			// missing field) surfaces as an error rather than data loss.
			if i != len(b.queries)-1 {
				continue
			}
			if err != nil {
				return fmt.Errorf("getting rows affected for %s: %w", b.path, err)
			}
			if rows != int64(b.expectedInserts) {
				return fmt.Errorf("expected %d rows inserted for %s, got %d", b.expectedInserts, b.path, rows)
			}
		}

		// The inferred deletes follow the binding's stores, so they remove only
		// the rows the stores did not rewrite.
		if b.inferredDeletesSQL != "" {
			if res, err := execTraced(txnCtx, txn, d.profiler.NewProfile(), b.binding, b.inferredDeletesSQL, b.inferredDeletesBefore); err != nil {
				return fmt.Errorf("applying inferred deletes to %s: %w", b.path, err)
			} else if inferredDeleted[idx], err = res.RowsAffected(); err != nil {
				return fmt.Errorf("applying inferred deletes to %s (rows affected): %w", b.path, err)
			}
		}
		d.be.FinishedResourceCommit(b.path)
	}

	if res, err := txn.ExecContext(txnCtx, fenceUpdate); err != nil {
		return fmt.Errorf("updating checkpoints: %w", err)
	} else if rows, err := res.RowsAffected(); err != nil {
		return fmt.Errorf("getting fence update rows affected: %w", err)
	} else if rows != 1 {
		return fmt.Errorf("this instance was fenced off by another")
	} else if err := commitTraced(txnCtx, txn, d.profiler); err != nil {
		return fmt.Errorf("committing store transaction: %w", &commitError{err})
	}

	for idx, b := range bindings {
		// An update is a DELETE of the old row plus an INSERT of the new one,
		// so it counts twice; subtract it once so the total counts documents.
		var stats = m.TotalRowStats(affected[idx] - b.updates)
		if b.inferredDeletesSQL != "" {
			stats = stats.WithTruncated(inferredDeleted[idx])
			boilerplate.LogInferredDeletes(map[string]any{
				"table":  b.path,
				"before": b.inferredDeletesBefore,
			}, inferredDeleted[idx], d.cfg.HardDelete)
		}
		d.be.ReportRowStats(round, b.path, stats)
	}

	return nil
}

func (d *transactor) Destroy() {
	d.profiler.Stop()
}
