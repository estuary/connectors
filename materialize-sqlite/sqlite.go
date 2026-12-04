package main

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"

	_ "github.com/mattn/go-sqlite3"
)

const databasePath = "/tmp/sqlite.db"

// publishedAtLayout is the form of flow_published_at values, which are stored
// as TEXT. It is fixed-width at nanosecond precision, so values in this form
// compare lexicographically in temporal order.
const publishedAtLayout = "2006-01-02T15:04:05.000000000Z"

var featureFlagDefaults = map[string]common.FlagDefault{
	"inferred_deletes": common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

type config struct {
	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	path string
}

type advancedConfig struct {
	FeatureFlags string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (c config) Validate() error {
	return nil
}

func (c config) DefaultNamespace() string {
	return ""
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

type tableConfig struct {
	Table string `json:"table" jsonschema_extras:"x-collection-name=true"`
}

func (c tableConfig) Validate() error {
	if c.Table == "" {
		return fmt.Errorf("expected SQLite database configuration `table`")
	}
	return nil
}

func (c tableConfig) WithDefaults(cfg config) tableConfig {
	return c
}

func (c tableConfig) Parameters() ([]string, bool, error) {
	// SQLite doesn't support delta updates. We probably _could_ support it
	// though.
	return []string{c.Table}, false, nil
}

// NewSQLiteDriver creates a new Driver for sqlite.
func NewSQLiteDriver() *sql.Driver[config, tableConfig] {
	return &sql.Driver[config, tableConfig]{
		DocumentationURL: "https://go.estuary.dev/materialize-sqlite",
		StartTunnel:      func(ctx context.Context, cfg config) error { return nil },
		NewEndpoint: func(ctx context.Context, cfg config, featureFlags map[string]bool) (*sql.Endpoint[config], error) {
			var path = databasePath

			// SQLite / go-sqlite3 is a bit fickle about raced opens of a newly created database,
			// often returning "database is locked" errors. We can resolve by ensuring one sql.Open
			// completes before the next starts. This is only required for SQLite, not other drivers.
			sqliteOpenMu.Lock()
			db, err := stdsql.Open("sqlite3", path)
			if err == nil {
				err = db.PingContext(ctx)
			}
			sqliteOpenMu.Unlock()

			if err != nil {
				return nil, fmt.Errorf("opening SQLite database %q: %w", path, err)
			}

			return &sql.Endpoint[config]{
				Config:              config{path: path},
				Dialect:             sqliteDialect,
				SerPolicy:           boilerplate.SerPolicyStd,
				MetaCheckpoints:     nil,
				NewClient:           newClient,
				CreateTableTemplate: tplCreateTargetTable,
				NewTransactor:       newTransactor,
				ConcurrentApply:     false,
			}, nil
		},
		PreReqs: func(context.Context, config, map[string]bool) *cerrors.PrereqErr { return &cerrors.PrereqErr{} },
	}
}

type client struct {
	db *stdsql.DB
}

func newClient(ctx context.Context, materializationName string, ep *sql.Endpoint[config]) (sql.Client, error) {
	db, err := stdsql.Open("sqlite3", databasePath)
	if err != nil {
		return nil, err
	}

	return &client{db: db}, nil
}

func (c *client) PopulateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, resourcePaths [][]string) error {
	return nil
}

func (c *client) AlterTable(ctx context.Context, ta sql.TableAlter) (string, boilerplate.ActionApplyFn, error) {
	return "", nil, nil
}

func (c *client) CreateTable(ctx context.Context, tc sql.TableCreate) error {
	_, err := c.db.ExecContext(ctx, tc.TableCreateSql)
	return err
}

func (c *client) DeleteTable(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	return "", nil, nil
}

func (c *client) TruncateTable(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	return "", nil, nil
}

func (c *client) ExecStatements(ctx context.Context, statements []string) error {
	return sql.StdSQLExecStatements(ctx, c.db, statements)
}

// We don't need a fence since there is only going to be a single sqlite
// materialization instance writing to the file, and it's ephemeral
func (c *client) InstallFence(ctx context.Context, checkpoints sql.Table, fence sql.Fence) (sql.Fence, error) {
	return sql.Fence{}, nil
}

func (c *client) ListCheckpointsEntries(ctx context.Context) ([]string, error) {
	return nil, nil
}

func (c *client) DeleteCheckpointsEntry(ctx context.Context, taskName string) error {
	return nil
}

func (c *client) SnapshotTestTable(ctx context.Context, path []string) (columnNames []string, rows [][]any, _ error) {
	return nil, nil, nil
}

func (c *client) MustRecreateResource(req *pm.Request_Apply, lastBinding, newBinding *pf.MaterializationSpec_Binding) (bool, error) {
	return false, nil
}

func (c *client) Close() {
	c.db.Close()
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

	var d = &transactor{
		dialect:                &sqliteDialect,
		be:                     be,
		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}
	d.store.fence = &fence

	var cfg = ep.Config

	// Establish connections.
	if db, err := stdsql.Open("sqlite3", cfg.path); err != nil {
		return nil, fmt.Errorf("load DB.Open: %w", err)
	} else if d.load.conn, err = db.Conn(ctx); err != nil {
		return nil, fmt.Errorf("load DB.Conn: %w", err)
	}
	if db, err := stdsql.Open("sqlite3", cfg.path); err != nil {
		return nil, fmt.Errorf("store DB.Open: %w", err)
	} else if d.store.conn, err = db.Conn(ctx); err != nil {
		return nil, fmt.Errorf("store DB.Conn: %w", err)
	}

	// Attach temporary DB used for staging keys to load.
	if _, err := d.load.conn.ExecContext(ctx, attachSQL); err != nil {
		return nil, fmt.Errorf("Exec(%s): %w", attachSQL, err)
	}

	for _, binding := range bindings {
		if err := d.addBinding(ctx, binding); err != nil {
			return nil, fmt.Errorf("adding binding: %w", err)
		}
	}

	// Since sqlite is ephemeral, we have to re-create tables before transactions
	for _, table := range bindings {
		if statement, err := sql.RenderTableTemplate(table, ep.CreateTableTemplate); err != nil {
			return nil, err
		} else {
			if _, err := d.store.conn.ExecContext(ctx, statement); err != nil {
				return nil, fmt.Errorf("applying schema updates: %w", err)
			}
		}
	}

	// Build a query which unions the results of each load subquery.
	var subqueries []string
	for _, b := range d.bindings {
		subqueries = append(subqueries, b.load.querySQL)
	}
	d.unionSQL = strings.Join(subqueries, "\nUNION ALL\n") + ";"

	return d, nil
}

var _ m.Transactor = (*transactor)(nil)

type transactor struct {
	dialect *sql.Dialect

	unionSQL string

	// Variables exclusively used by Load.
	load struct {
		conn *stdsql.Conn
		stmt *stdsql.Stmt
	}
	// Variables exclusively used by Store.
	store struct {
		conn  *stdsql.Conn
		fence *sql.Fence
	}
	bindings []*binding
	be       *m.BindingEvents
	// inferredDeletesEnabled permits deleting the rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for deletion in this transaction's commit.
	inferredDeletes map[int]time.Time
}

type binding struct {
	target sql.Table
	// Variables exclusively used by Load.
	load struct {
		insertSQL   string
		querySQL    string
		truncateSQL string
	}
	// Variables accessed by Prepare, Store, and Commit.
	store struct {
		insertSQL string
		updateSQL string
		// inferredDeletesSQL marks the rows published before a boundary
		// deleted. It is empty when inferredDeletesReason states why inferred
		// deletes cannot be applied to the table.
		inferredDeletesSQL    string
		inferredDeletesReason error
	}
}

func (t *transactor) addBinding(ctx context.Context, target sql.Table) error {
	var err error
	var b = new(binding)
	b.target = target

	// Build all SQL statements and parameter converters.
	var keyCreateSQL string
	if keyCreateSQL, err = sql.RenderTableTemplate(target, tplCreateLoadTable); err != nil {
		return fmt.Errorf("createLoadTable template: %w", err)
	}
	if b.load.insertSQL, err = sql.RenderTableTemplate(target, tplLoadInsert); err != nil {
		return fmt.Errorf("loadInsert template: %w", err)
	}
	if b.load.querySQL, err = sql.RenderTableTemplate(target, tplLoadQuery); err != nil {
		return fmt.Errorf("loadQuery template: %w", err)
	}
	if b.load.truncateSQL, err = sql.RenderTableTemplate(target, tplLoadTruncate); err != nil {
		return fmt.Errorf("loadTruncate template: %w", err)
	}

	if b.store.insertSQL, err = sql.RenderTableTemplate(target, tplStoreInsert); err != nil {
		return fmt.Errorf("storeInsert template: %w", err)
	}

	if b.store.updateSQL, err = sql.RenderTableTemplate(target, tplStoreUpdate); err != nil {
		return fmt.Errorf("storeUpdate template: %w", err)
	}

	b.store.inferredDeletesSQL, b.store.inferredDeletesReason = setupInferredDeletes(target)

	// Create a binding-scoped temporary table for staged keys to load.
	if _, err = t.load.conn.ExecContext(ctx, keyCreateSQL); err != nil {
		return fmt.Errorf("Exec(%s): %w", keyCreateSQL, err)
	}

	t.bindings = append(t.bindings, b)
	return nil
}

// setupInferredDeletes returns the statement that sets _meta/op to 'd' on the
// rows of target published before the boundary bound as ?1. Deletions are
// always stored as rows marked 'd', so inferred deletes mark rows the same
// way. Rows already marked 'd' are left alone, so they aren't rewritten or
// counted again by later backfills. If target can't apply inferred deletes,
// it returns the reason instead.
func setupInferredDeletes(target sql.Table) (string, error) {
	published, err := target.PublishedAtColumn()
	if err != nil {
		return "", err
	}
	op, err := target.MetaOpColumn()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s < ?1 AND %s IS NOT 'd';",
		target.Identifier, op.Identifier, published.Identifier, op.Identifier), nil
}

func (t *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	if t.store.fence != nil {
		return t.store.fence.Checkpoint, nil
	}
	return nil, nil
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
		if b.store.inferredDeletesSQL == "" {
			t.be.Warn(b.target.Identifier, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", b.target.Identifier, b.store.inferredDeletesReason))
			continue
		}
		t.inferredDeletes[binding] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (d *transactor) Load(
	it *m.LoadIterator,
	loaded func(int, json.RawMessage) error,
) error {

	var ctx = context.Background()
	// Remove rows left over from the last transaction.
	for _, b := range d.bindings {
		if _, err := d.load.conn.ExecContext(ctx, b.load.truncateSQL); err != nil {
			return fmt.Errorf("truncating Loads: %w", err)
		}
	}

	for it.Next() {
		var b = d.bindings[it.Binding]

		if converted, err := b.target.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else if _, err = d.load.conn.ExecContext(ctx, b.load.insertSQL, converted...); err != nil {
			return fmt.Errorf("inserting Load key: %w", err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	// Issue a union join of the target tables and their (now staged) load keys,
	// and send results to the |loaded| callback.
	rows, err := d.load.conn.QueryContext(ctx, d.unionSQL)
	if err != nil {
		return fmt.Errorf("querying Load documents: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var binding int
		var document stdsql.RawBytes

		if err = rows.Scan(&binding, &document); err != nil {
			return fmt.Errorf("scanning Load document: %w", err)
		} else if err = loaded(binding, json.RawMessage(document)); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads: %w", err)
	}

	return nil
}

func (d *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	if err := checkDatabaseSize(); err != nil {
		return nil, err
	}

	var txn, err = d.store.conn.BeginTx(it.Context(), nil)
	if err != nil {
		return nil, fmt.Errorf("conn.BeginTx: %w", err)
	}

	var round = it.Round
	var inferredDeletes = d.inferredDeletes
	var rowsAffected = make([]int64, len(d.bindings))
	var stored = make([]bool, len(d.bindings))

	for it.Next(false) {
		var ctx = it.Context()
		var b = d.bindings[it.Binding]
		stored[it.Binding] = true

		var res stdsql.Result
		if it.Exists {
			if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
				return nil, fmt.Errorf("converting update store key: %w", err)
			} else if res, err = txn.ExecContext(ctx, b.store.updateSQL, converted...); err != nil {
				return nil, fmt.Errorf("updating store: %w", err)
			}
		} else {
			if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
				return nil, fmt.Errorf("converting update store key: %w", err)
			} else if res, err = txn.ExecContext(ctx, b.store.insertSQL, converted...); err != nil {
				return nil, fmt.Errorf("updating store: %w", err)
			}
		}
		if n, err := res.RowsAffected(); err == nil {
			rowsAffected[it.Binding] += n
		}
	}

	// Inferred deletes run after the stores, so they mark only the rows the
	// stores did not rewrite.
	var inferredDeleted = make(map[int]int64, len(inferredDeletes))
	for binding, boundary := range inferredDeletes {
		var b = d.bindings[binding]
		var res, err = txn.ExecContext(it.Context(), b.store.inferredDeletesSQL, boundary.UTC().Format(publishedAtLayout))
		if err != nil {
			return nil, fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err)
		}
		var n, _ = res.RowsAffected()
		inferredDeleted[binding] = n
		log.WithFields(log.Fields{
			"table":    b.target.Identifier,
			"boundary": boundary,
			"deleted":  n,
		}).Info("applied inferred deletes")
	}

	if err := txn.Commit(); err != nil {
		return nil, fmt.Errorf("commit transaction: %w", err)
	}

	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		for i, b := range d.bindings {
			var stats = m.TotalRowStats(rowsAffected[i])
			if n, ok := inferredDeleted[i]; ok {
				stats = stats.WithTruncated(n)
			} else if !stored[i] {
				continue
			}
			d.be.ReportRowStats(round, b.target.Path, stats)
		}
		return nil, nil
	}, nil
}

const maximumDatabaseSize = 500 * 1024 * 1024 // 500 megabytes
const maximumDatabaseSizeText = "500mb"

func checkDatabaseSize() error {
	if file, err := os.Open(databasePath); err != nil {
		return fmt.Errorf("cannot open database file to check for size: %w", err)
	} else if stat, err := file.Stat(); err != nil {
		return fmt.Errorf("cannot stat file to check for size: %w", err)
	} else if stat.Size() > maximumDatabaseSize {
		return fmt.Errorf("sqlite database has exceeded maximum size %s", maximumDatabaseSizeText)
	}

	return nil
}

// RuntimeCommitted is a no-op since the SQLite database is authoritative.
func (d *transactor) RuntimeCommitted(context.Context) error { return nil }

func (d *transactor) Destroy() {
	if err := d.load.conn.Close(); err != nil {
		log.WithField("err", err).Error("failed to close load connection")
	}
	if err := d.store.conn.Close(); err != nil {
		log.WithField("err", err).Error("failed to close store connection")
	}
}

func main() {
	boilerplate.RunMain(NewSQLiteDriver())
}

var sqliteOpenMu sync.Mutex
