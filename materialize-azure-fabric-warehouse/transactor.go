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

	// publishedAtColumn and opColumn are the columns that inferred deletes
	// use. opColumn is nil when the rows are deleted rather than marked
	// deleted. Both are nil when inferredDeletesReason states why inferred
	// deletes cannot be applied to the table.
	publishedAtColumn     *sql.Column
	opColumn              *sql.Column
	inferredDeletesReason error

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
		b.publishedAtColumn, b.opColumn, b.inferredDeletesReason = setupInferredDeletes(target, cfg.HardDelete)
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

// setupInferredDeletes returns the columns that inferred deletes of target
// use: flow_published_at, plus _meta/op unless hardDelete is set. If target
// can't apply inferred deletes, it returns the reason instead.
func setupInferredDeletes(target sql.Table, hardDelete bool) (published, op *sql.Column, err error) {
	if published, err = target.PublishedAtColumn(); err != nil {
		return nil, nil, err
	}
	if hardDelete {
		return published, nil, nil
	}
	if op, err = target.MetaOpColumn(); err != nil {
		return nil, nil, err
	}
	return published, op, nil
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
		if b.inferredDeletesReason != nil {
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

	db, err := t.cfg.db()
	if err != nil {
		return fmt.Errorf("creating db: %w", err)
	}
	defer db.Close()

	var loads []int
	for idx := range t.bindings {
		if t.loadFiles.Started(idx) {
			loads = append(loads, idx)
		}
	}
	// Each binding loads in a transaction of its own.
	if err := m.EvaluateLoadsConcurrently(it, t.be, maxConcurrentLoads, loads, loaded, func(ctx context.Context, idx int, loaded func(int, json.RawMessage) error) error {
		var b = t.bindings[idx]
		txn, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("load BeginTx: %w", err)
		}
		defer txn.Rollback()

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
		} else if _, err := execTraced(ctx, txn, profile, idx, createQuery.String()); err != nil {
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

		dropQuery, err := sql.RenderTableTemplate(b.target, t.templates.dropLoadTable)
		if err != nil {
			return fmt.Errorf("rendering drop load table: %w", err)
		}
		return t.loadDocuments(ctx, txn, profile, idx, loadQuery.String(), dropQuery, loaded)
	}); err != nil {
		return err
	} else if err := db.Close(); err != nil {
		return fmt.Errorf("closing db: %w", err)
	} else if err := t.loadFiles.CleanupCurrentTransaction(ctx); err != nil {
		return fmt.Errorf("cleaning up temporary object files: %w", err)
	}
	return nil
}

// maxConcurrentLoads is how many bindings' load queries run at once.
const maxConcurrentLoads = 4

// loadDocuments passes the documents matching the binding's load keys to
// loaded, drops its load table and commits txn.
func (t *transactor) loadDocuments(ctx context.Context, txn *stdsql.Tx, profile *boilerplate.QueryProfile, idx int, q string, dropQuery string, loaded func(int, json.RawMessage) error) (returnErr error) {
	var _, trace = profile.Trace(ctx, idx, "load")
	defer func() { trace.Finish(returnErr) }()
	rows, err := txn.QueryContext(ctx, labelQuery(trace, q))
	if err != nil {
		log.WithField("query", q).Error("load query failed")
		return fmt.Errorf("querying load documents: %w", err)
	}
	defer rows.Close()
	trace.Executed()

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

	if _, err := txn.ExecContext(ctx, dropQuery); err != nil {
		log.WithField("query", dropQuery).Error("drop load table query failed")
		return fmt.Errorf("dropping load table: %w", err)
	}

	if err := txn.Commit(); err != nil {
		return fmt.Errorf("closing connection: %w", err)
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
				exec := func(tpl *template.Template, name string) (int64, error) {
					var query strings.Builder
					if err := tpl.Execute(&query, params); err != nil {
						return 0, err
					}
					res, err := execTraced(ctx, txn, profile, idx, query.String())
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
					if n, err := exec(t.templates.storeCopyIntoDirectQuery, "copy into"); err != nil {
						return err
					} else {
						bindingAffected += n
					}
				} else {
					if _, err := exec(t.templates.createStoreTable, "create store table"); err != nil {
						return err
					}
					if b.store.mustMerge {
						if n, err := exec(t.templates.storeDeleteQuery, "delete"); err != nil {
							return err
						} else {
							bindingAffected += n
						}
					}
					if n, err := exec(t.templates.storeInsertQuery, "insert"); err != nil {
						return err
					} else if _, err := exec(t.templates.dropStoreTable, "drop store table"); err != nil {
						return err
					} else {
						bindingAffected += n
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
					PublishedAtColumn: b.publishedAtColumn,
					OpColumn:          b.opColumn,
					Boundary:          boundary.UTC().Format("2006-01-02T15:04:05.999999"),
				}); err != nil {
					return fmt.Errorf("evaluating inferred deletes query for %s: %w", b.target.Identifier, err)
				}
				res, err := execTraced(ctx, txn, t.profiler.NewProfile(), binding, query.String())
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
			boilerplate.LogInferredDeletes(map[string]any{
				"table":    b.target.Identifier,
				"boundary": boundary,
			}, deleted, t.cfg.HardDelete)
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

func redactedQuery(query strings.Builder, storageAccountKey string) string {
	return strings.ReplaceAll(query.String(), storageAccountKey, "REDACTED")
}
