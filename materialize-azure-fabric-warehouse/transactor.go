package connector

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"text/template"
	"time"

	"github.com/estuary/connectors/go/blob"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/segmentio/encoding/json"
	log "github.com/sirupsen/logrus"
)

type binding struct {
	target            sql.Table
	nullFieldsToStrip []string
	hasBinaryColumns  bool

	// publishedAtColumn is the column that holds each document's publication
	// time, used to delete rows published before a completed backfill. Nil
	// if the binding excludes flow_published_at.
	publishedAtColumn *sql.Column

	load struct {
		mergeBounds *sql.MergeBoundsBuilder
	}

	store struct {
		mustMerge bool
		// updates is the number of stored documents that replace an existing
		// row, for the transaction health report.
		updates     int64
		mergeBounds *sql.MergeBoundsBuilder
	}
}

type transactor struct {
	cfg       config
	templates *templates

	fence sql.Fence

	storeFiles *boilerplate.StagedFiles
	loadFiles  *boilerplate.StagedFiles
	bindings   []*binding
	be         *m.BindingEvents
	profiler   *boilerplate.QueryProfiler

	// inferredDeletesEnabled permits deleting rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for deletion in this transaction's commit.
	inferredDeletes map[int]time.Time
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
) (m.Transactor, error) {
	if err := boilerplate.RequireSingleShard(open); err != nil {
		return nil, err
	}

	var cfg = ep.Config
	bucket, err := blob.NewAzureBlobBucket(
		ctx,
		cfg.ContainerName,
		cfg.StorageAccountName,
		blob.WithAzureStorageAccountKey(cfg.StorageAccountKey),
	)
	if err != nil {
		return nil, fmt.Errorf("creating azure blob bucket: %w", err)
	}

	templates := renderTemplates(ep.Dialect)

	t := &transactor{
		cfg:                    cfg,
		templates:              templates,
		fence:                  fence,
		be:                     be,
		loadFiles:              boilerplate.NewStagedFiles(stagedFileClient{}, bucket, fileSizeLimit, cfg.Directory, false, false),
		storeFiles:             boilerplate.NewStagedFiles(stagedFileClient{}, bucket, fileSizeLimit, cfg.Directory, true, false),
		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}

	for idx, target := range bindings {
		t.loadFiles.AddBinding(idx, target.KeyNames())
		t.storeFiles.AddBinding(idx, append(target.ColumnNames(), "_flow_delete"))

		hasBinaryColumns := false
		for _, col := range target.Columns() {
			if col.DDL == "VARBINARY(MAX)" {
				hasBinaryColumns = true
			}
		}

		b := &binding{
			target:           target,
			hasBinaryColumns: hasBinaryColumns,
		}
		if col, err := target.PublishedAtColumn(); err == nil {
			b.publishedAtColumn = col
		}
		if ep.Config.Advanced.NoFlowDocument {
			b.nullFieldsToStrip = target.NullablePropertiesToStrip()
		}
		b.load.mergeBounds = sql.NewMergeBoundsBuilder(target.Keys, ep.Dialect.Literal)
		b.store.mergeBounds = sql.NewMergeBoundsBuilder(target.Keys, ep.Dialect.Literal)
		t.bindings = append(t.bindings, b)
	}
	t.profiler = newQueryProfiler(cfg, t.bindings)

	return t, nil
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
		if b.publishedAtColumn == nil {
			var _, reason = b.target.PublishedAtColumn()
			t.be.Warn(b.target.Identifier, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", b.target.Identifier, reason))
			continue
		}
		t.inferredDeletes[binding] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return t.fence.Checkpoint, nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) (returnErr error) {
	var ctx = it.Context()

	hadLoads := false
	var profile = t.profiler.NewProfile()
	for it.Next() {
		hadLoads = true
		profile.AddKeys(it.Binding, 1)
		b := t.bindings[it.Binding]

		if converted, err := b.target.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else if err = t.loadFiles.WriteRow(ctx, it.Binding, converted); err != nil {
			return fmt.Errorf("writing Load key: %w", err)
		} else if err := b.load.mergeBounds.NextKey(converted); err != nil {
			return fmt.Errorf("tracking Load key bounds for resource %s: %w", b.target.Path, err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	if !hadLoads {
		return nil
	}

	defer t.loadFiles.CleanupCurrentTransaction(ctx)

	t.be.StartedEvaluatingLoads()
	db, err := t.cfg.db()
	if err != nil {
		return fmt.Errorf("creating db: %w", err)
	}
	defer db.Close()

	txn, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("load BeginTx: %w", err)
	}
	defer txn.Rollback()

	var unionQueries []string
	var dropQueries []string
	for idx, b := range t.bindings {
		if !t.loadFiles.Started(idx) {
			continue
		}

		uris, err := t.loadFiles.Flush(idx)
		if err != nil {
			return fmt.Errorf("flushing store file: %w", err)
		}

		var bounds = b.load.mergeBounds.Build()
		profile.SetBounds(idx, bounds)
		params := &queryParams{
			Table:             b.target,
			URIs:              uris,
			StorageAccountKey: t.cfg.StorageAccountKey,
			Bounds:            bounds,
		}

		var createQuery strings.Builder
		if err := t.templates.createLoadTable.Execute(&createQuery, params); err != nil {
			return fmt.Errorf("rendering create load table: %w", err)
		} else if _, err := execTraced(ctx, txn, profile, idx, "copy", createQuery.String()); err != nil {
			log.WithField(
				"query", redactedQuery(createQuery, t.cfg.StorageAccountKey),
			).Error("create load table query failed")
			return fmt.Errorf("creating load table: %w", err)
		}

		// Choose appropriate load query template based on configuration
		var loadTemplate = t.templates.loadQuery
		if t.cfg.Advanced.NoFlowDocument {
			loadTemplate = t.templates.loadQueryNoFlowDocument
		}

		var loadQuery strings.Builder
		if err := loadTemplate.Execute(&loadQuery, params); err != nil {
			return fmt.Errorf("rendering load query: %w", err)
		}
		unionQueries = append(unionQueries, loadQuery.String())

		dropQuery, err := sql.RenderTableTemplate(b.target, t.templates.dropLoadTable)
		if err != nil {
			return fmt.Errorf("rendering drop load table: %w", err)
		}
		dropQueries = append(dropQueries, dropQuery)
	}

	q := strings.Join(unionQueries, "\nUNION ALL\n")
	var _, trace = profile.TraceAll(ctx, "load")
	defer func() { trace.Finish(returnErr) }()
	rows, err := txn.QueryContext(ctx, labelQuery(trace, q))
	if err != nil {
		log.WithField("query", q).Error("load query failed")
		return fmt.Errorf("querying load documents: %w", err)
	}
	defer rows.Close()
	trace.Executed()
	t.be.FinishedEvaluatingLoads()

	for rows.Next() {
		var binding int
		var document string

		if err = rows.Scan(&binding, &document); err != nil {
			return fmt.Errorf("scanning load document: %w", err)
		}

		doc := json.RawMessage(document)
		trace.AddDocument(len(doc))
		if b := t.bindings[binding]; len(b.nullFieldsToStrip) > 0 {
			if doc, err = sql.StripNullFields(doc, b.nullFieldsToStrip); err != nil {
				return fmt.Errorf("stripping null fields: %w", err)
			}
		}
		if err = loaded(binding, doc); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads: %w", err)
	}

	for _, q := range dropQueries {
		if _, err := txn.ExecContext(ctx, q); err != nil {
			log.WithField("query", q).Error("drop load table query failed")
			return fmt.Errorf("dropping load table: %w", err)
		}
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("closing connection: %w", err)
	} else if err := db.Close(); err != nil {
		return fmt.Errorf("closing db: %w", err)
	} else if err := t.loadFiles.CleanupCurrentTransaction(ctx); err != nil {
		return fmt.Errorf("cleaning up temporary object files: %w", err)
	}

	return nil
}

func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(t.cfg.HardDelete) {
		var b = t.bindings[it.Binding]

		flowDelete := t.cfg.HardDelete && it.Delete

		if it.Exists {
			b.store.mustMerge = true
			if !flowDelete {
				b.store.updates++
			}
		}

		if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
			return nil, fmt.Errorf("converting store parameters: %w", err)
		} else if err := t.storeFiles.WriteRow(ctx, it.Binding, append(converted, flowDelete)); err != nil {
			return nil, fmt.Errorf("writing row for store: %w", err)
		} else if err := b.store.mergeBounds.NextKey(converted[:len(b.target.Keys)]); err != nil {
			return nil, fmt.Errorf("tracking Store key bounds for resource %s: %w", b.target.Path, err)
		}
	}
	if it.Err() != nil {
		return nil, it.Err()
	}

	round := it.Round

	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		var err error
		if t.fence.Checkpoint, err = runtimeCheckpoint.Marshal(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("marshalling checkpoint: %w", err))
		}

		var fenceUpdate strings.Builder
		if err := t.templates.updateFence.Execute(&fenceUpdate, t.fence); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("evaluating fence template: %w", err))
		}

		defer t.storeFiles.CleanupCurrentTransaction(ctx)

		db, err := t.cfg.db()
		if err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("creating db: %w", err))
		}
		defer db.Close()

		// A deadlock or snapshot-isolation conflict rolls the whole
		// transaction back, and the retry below reruns it from the start.
		// Only the transaction is retried: the staged files and merge bounds
		// it loads from are prepared once, here.
		parameters := make([]*queryParams, len(t.bindings))
		for idx, b := range t.bindings {
			if !t.storeFiles.Started(idx) {
				continue
			}
			uris, err := t.storeFiles.Flush(idx)
			if err != nil {
				return nil, m.FinishedOperation(fmt.Errorf("flushing store file for binding[%d]: %w", idx, err))
			}
			parameters[idx] = &queryParams{
				Table:             b.target,
				URIs:              uris,
				StorageAccountKey: t.cfg.StorageAccountKey,
				Bounds:            b.store.mergeBounds.Build(),
			}
		}

		// affected and inferredDeleted accumulate each binding's row counts
		// for the attempt that ultimately commits; row stats are only
		// reported once, after that attempt, since a rolled-back attempt is
		// redone from scratch.
		affected := make([]int64, len(t.bindings))
		inferredDeleted := make(map[int]int64, len(t.inferredDeletes))

		var profile = t.profiler.NewProfile()
		for idx, b := range t.bindings {
			if parameters[idx] != nil && b.store.mustMerge {
				profile.SetBounds(idx, sql.MergeBounds(parameters[idx].Bounds))
			}
		}

		if err := commitRetry.Do(ctx, "committing store transaction", func(ctx context.Context) error {
			txn, err := db.BeginTx(ctx, nil)
			if err != nil {
				return fmt.Errorf("store BeginTx: %w", err)
			}
			defer txn.Rollback()

			for idx, b := range t.bindings {
				params := parameters[idx]
				if params == nil {
					continue
				}

				// Statements run one per Exec: go-mssqldb sums the row counts of
				// every statement in a batch, which would fold the staging load
				// into the count of target rows affected.
				exec := func(tpl *template.Template, name, kind string) (int64, error) {
					var query strings.Builder
					if err := tpl.Execute(&query, params); err != nil {
						return 0, err
					}
					res, err := execTraced(ctx, txn, profile, idx, kind, query.String())
					if err != nil {
						log.WithField(
							"query", redactedQuery(query, t.cfg.StorageAccountKey),
						).Error(name + " query failed")
						return 0, fmt.Errorf("executing store %s query for binding[%d]: %w", name, idx, err)
					}
					rows, _ := res.RowsAffected()
					return rows, nil
				}

				t.be.StartedResourceCommit(b.target.Path)
				var bindingAffected int64
				if !b.store.mustMerge && !b.hasBinaryColumns {
					// All values are new and need no conversion, so the data can
					// be loaded directly into the target table.
					if n, err := exec(t.templates.storeCopyIntoDirectQuery, "copy into", "copy"); err != nil {
						return err
					} else {
						bindingAffected += n
					}
				} else {
					if _, err := exec(t.templates.createStoreTable, "create store table", "copy"); err != nil {
						return err
					}
					if b.store.mustMerge {
						if n, err := exec(t.templates.storeDeleteQuery, "delete", "delete"); err != nil {
							return err
						} else {
							bindingAffected += n
						}
					}
					if n, err := exec(t.templates.storeInsertQuery, "insert", "insert"); err != nil {
						return err
					} else {
						bindingAffected += n
					}

					// A DROP TABLE can't be labelled, so it isn't profiled.
					var dropQuery strings.Builder
					if err := t.templates.dropStoreTable.Execute(&dropQuery, params); err != nil {
						return err
					} else if _, err := txn.ExecContext(ctx, dropQuery.String()); err != nil {
						return fmt.Errorf("executing store drop store table query for binding[%d]: %w", idx, err)
					}
				}
				t.be.FinishedResourceCommit(b.target.Path)
				affected[idx] = bindingAffected
			}

			// Inferred deletes run after the stores, because a store of an
			// existing row is a DELETE-then-INSERT that would match nothing if
			// its old row were already deleted.
			for binding, boundary := range t.inferredDeletes {
				b := t.bindings[binding]

				var query strings.Builder
				if err := t.templates.inferredDeletesQuery.Execute(&query, inferredDeletesParams{
					Table:             b.target,
					PublishedAtColumn: b.publishedAtColumn.Identifier,
					Boundary:          boundary.UTC().Format("2006-01-02T15:04:05.999999"),
				}); err != nil {
					return fmt.Errorf("evaluating inferred deletes query for %s: %w", b.target.Identifier, err)
				}
				res, err := execTraced(ctx, txn, t.profiler.NewProfile(), binding, "delete", query.String())
				if err != nil {
					log.WithField("query", redactedQuery(query, t.cfg.StorageAccountKey)).Error("inferred deletes query failed")
					return fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err)
				}
				deleted, _ := res.RowsAffected()
				inferredDeleted[binding] = deleted
			}

			if res, err := txn.ExecContext(ctx, fenceUpdate.String()); err != nil {
				return fmt.Errorf("updating checkpoints: %w", err)
			} else if rows, err := res.RowsAffected(); err != nil {
				return fmt.Errorf("getting fence update rows affected: %w", err)
			} else if rows != 1 {
				return fmt.Errorf("this instance was fenced off by another")
			} else if err := commitTraced(ctx, txn, t.profiler); err != nil {
				return fmt.Errorf("committing store transaction: %w", err)
			}

			return nil
		}); err != nil {
			return nil, m.FinishedOperation(err)
		}

		for idx, b := range t.bindings {
			if parameters[idx] == nil {
				continue
			}
			// An update is a DELETE of the old row plus an INSERT of the new
			// one, so it counts twice; subtract it once so the total counts
			// documents.
			t.be.ReportRowStats(round, b.target.Path, m.TotalRowStats(affected[idx]-b.store.updates))
			b.store.mustMerge, b.store.updates = false, 0
		}

		for binding, boundary := range t.inferredDeletes {
			b := t.bindings[binding]
			deleted := inferredDeleted[binding]
			log.WithFields(log.Fields{
				"table":    b.target.Identifier,
				"boundary": boundary,
				"deleted":  deleted,
			}).Info("applied inferred deletes")
			t.be.ReportRowStats(round, b.target.Path, m.TotalRowStats(0).WithTruncated(deleted))
		}

		if err := t.storeFiles.CleanupCurrentTransaction(ctx); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("cleaning up temporary object files: %w", err))
		}

		return nil, nil
	}, nil
}

func (t *transactor) Destroy() {
	t.profiler.Stop()
}

// commitTraced commits the transaction, profiled as a query of no binding.
// Query insights can't be asked for it: a COMMIT takes no label.
func commitTraced(ctx context.Context, txn *stdsql.Tx, profiler *boilerplate.QueryProfiler) error {
	var _, trace = profiler.Trace(ctx, -1, "commit")
	var err = txn.Commit()
	trace.Finish(err)
	return err
}

// execTraced runs a query of the binding in the transaction, profiled as the
// binding's.
func execTraced(ctx context.Context, txn *stdsql.Tx, profile *boilerplate.QueryProfile, binding int, kind, query string) (stdsql.Result, error) {
	var _, trace = profile.Trace(ctx, binding, kind)
	res, err := txn.ExecContext(ctx, labelQuery(trace, query))
	trace.Finish(err)
	return res, err
}

func redactedQuery(query strings.Builder, storageAccountKey string) string {
	return strings.ReplaceAll(query.String(), storageAccountKey, "REDACTED")
}
