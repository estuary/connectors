package connector

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cespare/xxhash/v2"
	snowflake_auth "github.com/estuary/connectors/go/auth/snowflake"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/connectors/go/writer"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/jmoiron/sqlx"
	log "github.com/sirupsen/logrus"
	sf "github.com/snowflakedb/gosnowflake/v2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

type tableConfig struct {
	Table      string `json:"table" jsonschema_extras:"x-collection-name=true"`
	Schema     string `json:"schema,omitempty" jsonschema:"title=Alternative Schema,description=Alternative schema for this table (optional)" jsonschema_extras:"x-schema-name=true"`
	Delta      bool   `json:"delta_updates,omitempty" jsonschema:"title=Delta Updates,description=Use Private Key authentication to enable Snowpipe Streaming for Delta Update bindings" jsonschema_extras:"x-delta-updates=true,nonsensitive=true"`
	Clustering string `json:"clustering,omitempty" jsonschema:"title=Clustering Keys,description=Comma-separated list of column names to use as the clustering key for Snowflake Automatic Clustering. Leave empty to disable clustering. Recommended only for large tables queried with selective filters on the chosen columns. Consumes additional Snowflake credits." jsonschema_extras:"advanced=true,nonsensitive=true"`

	// If the endpoint schema is the same as the resource schema, the resource path will be only the
	// table name. This is to provide compatibility for materializations that were created prior to
	// the resource-level schema setting existing, which always had a resource path of only the
	// table name.
	endpointSchema string
}

func (c tableConfig) WithDefaults(cfg config) tableConfig {
	if c.Schema == "" {
		c.Schema = cfg.Schema
	}
	c.endpointSchema = cfg.Schema

	return c
}

func (c tableConfig) Validate() error {
	if c.Table == "" {
		return fmt.Errorf("expected table")
	}
	return nil
}

// ClusteringColumns parses the comma-separated clustering column list, trimming
// whitespace and ignoring empty entries.
func (c tableConfig) ClusteringColumns() []string {
	if c.Clustering == "" {
		return nil
	}
	parts := strings.Split(c.Clustering, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func schemasEqual(s1 string, s2 string) bool {
	// Both are unquoted: Do a case insensitive match, since Snowflake uppercases everything that
	// isn't quoted. For example, "Public" is the same as "public", which is the same as "PUBLIC"
	// etc.
	if isSimpleIdentifier(s1) && isSimpleIdentifier(s2) {
		return strings.EqualFold(s1, s2)
	}

	return s1 == s2
}

func (c tableConfig) Parameters() ([]string, bool, error) {
	// This is here for backward compatibility purposes. There was a time when binding resources could not
	// have schema configuration. If we change this for all bindings to be a two-part resource path, that will
	// lead to a re-backfilling of the bindings which did not previously have a schema as part of their resource path
	var path []string
	if c.Schema == "" || schemasEqual(c.Schema, c.endpointSchema) {
		path = []string{c.Table}
	} else {
		path = []string{c.Schema, c.Table}
	}

	return path, c.Delta, nil
}

// NewDriver creates a new Driver for Snowflake, and is this connector's entry
// point: an importing caller is handed the assembled driver rather than its
// pieces.
func NewDriver() *sql.Driver[config, tableConfig] {
	// gosnowflake also uses logrus for logging and the logs it produces may be
	// confusing when intermixed with our connector logs. We disable the
	// gosnowflake logger here and log as needed when handling errors from the
	// sql driver. Its logger is a package-level global of the SDK, so this is
	// done here to apply to every user of the driver rather than only when
	// running as a connector.
	sf.GetLogger().SetLogLevel("OFF")

	return &sql.Driver[config, tableConfig]{
		DocumentationURL: "https://go.estuary.dev/materialize-snowflake",
		StartTunnel:      func(ctx context.Context, cfg config) error { return nil },
		NewEndpoint: func(ctx context.Context, cfg config, featureFlags map[string]bool) (*sql.Endpoint[config], error) {
			log.WithFields(log.Fields{
				"host":     cfg.Host,
				"database": cfg.Database,
				"schema":   cfg.Schema,
			}).Info("opening Snowflake")

			dsn, err := cfg.toURI(false, "")
			if err != nil {
				return nil, fmt.Errorf("building snowflake dsn: %w", err)
			}

			db, err := stdsql.Open("snowflake", dsn)
			if err != nil {
				return nil, fmt.Errorf("newSnowflakeDriver stdsql.Open: %w", err)
			}
			defer db.Close()

			// sql.Open does not connect. db.Conn logs in without running a query,
			// so a failure here is a connection failure. Closing it returns the
			// connection to the pool for the queries below.
			conn, err := db.Conn(ctx)
			if err != nil {
				return nil, cerrors.NewUserError(err, "unable to connect to database: "+connectError(err, cfg).Error())
			}
			conn.Close()

			timestampTypeMapping, isExplicit, err := getTimestampTypeMapping(ctx, db)
			if err != nil {
				return nil, fmt.Errorf("querying TIMESTAMP_TYPE_MAPPING: %w", err)
			}

			// Apply backward compatibility logic for missing timestamp_type field
			if cfg.TimestampType == "" {
				// If not set, infer from warehouse TIMESTAMP_TYPE_MAPPING
				switch timestampTypeMapping {
				case timestampTZ:
					cfg.TimestampType = timestampTypeTZ
				case timestampLTZ:
					cfg.TimestampType = timestampTypeLTZ
				case timestampNTZ:
					// Default to "discard TZ" variant for backward compatibility
					cfg.TimestampType = timestampTypeNTZDiscard
				default:
					cfg.TimestampType = timestampTypeLTZ
				}
				log.WithField("inferred_timestamp_type", cfg.TimestampType).Info("timestamp type not configured, inferred from warehouse")
			} else if isExplicit {
				// Only validate consistency when warehouse has an explicit TIMESTAMP_TYPE_MAPPING
				if !cfg.TimestampType.isCompatibleWith(timestampTypeMapping) {
					return nil, fmt.Errorf(
						"your warehouse session has an explicit TIMESTAMP_TYPE_MAPPING of %s configured, which doesn't match the Snowflake Timestamp Type setting of %s. "+
							"To eliminate the chance of confusion, we require that these settings are aligned. "+
							"You can resolve this error by removing or changing the explicit TIMESTAMP_TYPE_MAPPING setting within your warehouse, "+
							"or by selecting a Snowflake Timestamp Type that matches your warehouse's setting",
						timestampTypeMapping, cfg.TimestampType,
					)
				}
			}

			var dialect = snowflakeDialect(cfg.Schema, cfg.TimestampType, featureFlags)
			var templates = renderTemplates(dialect)

			// Snowflake allows for 128 MiB VARIANT columns so we don't need to
			// truncate objects or arrays. The default maximum size of a VARCHAR
			// column is 16 MiB, so those technically do need to be truncated to
			// guarantee they always fit.
			serPolicy := &pf.SerPolicy{
				StrTruncateAfter:       16 * 1024 * 1024, // 16 MiB
				NestedObjTruncateAfter: 0,
				ArrayTruncateAfter:     0,
			}

			if cfg.Advanced.DisableFieldTruncation {
				serPolicy = boilerplate.SerPolicyDisabled
			}

			var newClientWithFlags = func(ctx context.Context, materializationName string, ep *sql.Endpoint[config]) (sql.Client, error) {
				return newClient(ctx, materializationName, ep, featureFlags)
			}

			return &sql.Endpoint[config]{
				Config:              cfg,
				Dialect:             dialect,
				SerPolicy:           serPolicy,
				NewClient:           newClientWithFlags,
				CreateTableTemplate: templates.createTargetTable,
				NewTransactor:       newTransactor,
				ConcurrentApply:     true,
				NoFlowDocument:      cfg.Advanced.NoFlowDocument,
				KeyChangeInPlace:    true,
				MultiShard:          true,
				Options: m.MaterializeOptions{
					ExtendedLogging: true,
					AckSchedule: &m.AckScheduleOption{
						Config: cfg.Schedule,
						Jitter: []byte(cfg.Host + cfg.Warehouse),
					},
					DBTJobTrigger: &cfg.DBTJobTrigger,
				},
			}, nil
		},
		PreReqs: preReqs,
	}
}

func getTimestampTypeMapping(ctx context.Context, db *stdsql.DB) (timestampTypeMapping, bool, error) {
	var xdb = sqlx.NewDb(db, "snowflake").Unsafe()

	type paramRow struct {
		Value string `db:"value"`
		Level string `db:"level"`
	}

	got := paramRow{}
	if err := xdb.GetContext(ctx, &got, "SHOW PARAMETERS LIKE 'TIMESTAMP_TYPE_MAPPING';"); err != nil {
		return "", false, err
	}

	m := timestampTypeMapping(got.Value)
	if !m.valid() {
		return "", false, fmt.Errorf("invalid timestamp type mapping: %s", got.Value)
	}

	log.WithFields(log.Fields{"value": got.Value, "level": got.Level}).Debug("queried TIMESTAMP_TYPE_MAPPING")

	isExplicit := got.Level != ""

	if m == timestampNTZ && !isExplicit {
		// Default to LTZ if the TIMESTAMP_TYPE_MAPPING parameter is using the
		// default and has not been explicitly set to use TIMESTAMP_NTZ.
		m = timestampLTZ
	}

	return m, isExplicit, nil
}

var _ m.Transactor = (*transactor)(nil)

type transactor struct {
	runtimeCheckpoint   m.RuntimeCheckpoint
	cfg                 config
	featureFlags        map[string]bool
	ep                  *sql.Endpoint[config]
	db                  *stdsql.DB
	snowpipeStreaming   *streamManager
	snowpipeStreamingV2 *streamV2Manager
	pipeClient          *PipeClient

	// Variables exclusively used by Load.
	load struct {
		conn *stdsql.Conn
	}
	// Variables exclusively used by Store.
	store struct {
		conn *stdsql.Conn
	}
	templates templates
	bindings  []*binding
	uploads   *semaphore.Weighted
	be        *m.BindingEvents
	state     connectorState
	// stateKeys are the state keys of the bindings of the task's spec.
	stateKeys map[string]bool
	// legacyState holds the items of a recovered flat-layout state, until a
	// state update moves them into the sections.
	//
	// TODO(#5681): remove with the flat layout's readers.
	legacyState map[string]*legacyStateItem
	// rangeKey names this shard's range in the state's pending work.
	rangeKey string
	// streamV2Left are the state keys of bindings that left the streaming v2
	// write path at open while their channel state was still recorded.
	streamV2Left []string
	profiler     *boilerplate.QueryProfiler
	// commitProfile is the profile of the commit queries of the state
	// last built, which Acknowledge runs.
	commitProfile *boilerplate.QueryProfile

	materializationName string

	// this shard's range spec and version, used to key pipes so they don't collide
	_range  *pf.RangeSpec
	version string

	// If this is still the recovery (first after startup) commit, where special
	// handling may be needed for registering streaming files.
	didRecovery bool

	// inferredDeletesEnabled permits deleting the rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a backfill that
	// completed in the current transaction, for staging into the connector state.
	inferredDeletes map[int]time.Time
}

func (d *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return d.runtimeCheckpoint, nil
}

func (d *transactor) UnmarshalState(state json.RawMessage) error {
	var err error
	d.state, d.legacyState, err = decodeState(state, streamV2Range{keyBegin: d._range.KeyBegin, keyEnd: d._range.KeyEnd},
		func(stateKey string) bool { return d.stateKeys[stateKey] })
	return err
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

	dsn, err := cfg.toURI(true, materializationName)
	if err != nil {
		return nil, fmt.Errorf("building snowflake dsn: %w", err)
	}

	db, err := stdsql.Open("snowflake", dsn)
	if err != nil {
		return nil, fmt.Errorf("newTransactor stdsql.Open: %w", err)
	}

	var sm *streamManager
	var sv2 *streamV2Manager
	var pipeClient *PipeClient
	if cfg.Credentials.AuthType == snowflake_auth.JWT {
		var accountName string
		if err := db.QueryRowContext(ctx, "SELECT CURRENT_ACCOUNT()").Scan(&accountName); err != nil {
			return nil, fmt.Errorf("fetching current account name: %w", err)
		} else if sm, err = newStreamManager(&cfg, open.Materialization.TaskName(), accountName, open.Range.KeyBegin); err != nil {
			return nil, fmt.Errorf("newStreamManager: %w", err)
		} else if pipeClient, err = NewPipeClient(&cfg, accountName, materializationName); err != nil {
			return nil, fmt.Errorf("NewPipeClient: %w", err)
		} else if sv2, err = newStreamV2Manager(&cfg, db, ep.Dialect, sm, open.Materialization.TaskName(), accountName, open.Range); err != nil {
			return nil, fmt.Errorf("newStreamV2Manager: %w", err)
		}
	}

	var d = &transactor{
		runtimeCheckpoint:   fence.Checkpoint,
		cfg:                 cfg,
		featureFlags:        featureFlags,
		ep:                  ep,
		templates:           renderTemplates(ep.Dialect),
		db:                  db,
		snowpipeStreaming:   sm,
		snowpipeStreamingV2: sv2,
		pipeClient:          pipeClient,
		materializationName: materializationName,
		_range:              open.Range,
		version:             open.Version,
		be:                  be,
		rangeKey:            stateRangeKey(open.Range.KeyBegin, open.Range.KeyEnd),
		uploads:             newUploadLimiter(),

		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}
	d.stateKeys = make(map[string]bool, len(open.Materialization.Bindings))
	for _, b := range open.Materialization.Bindings {
		d.stateKeys[b.StateKey] = true
	}

	if len(open.StateJson) > 0 {
		if err := d.UnmarshalState(open.StateJson); err != nil {
			return nil, fmt.Errorf("unmarshalling connector state: %w", err)
		}
	}

	if db, err := stdsql.Open("snowflake", dsn); err != nil {
		return nil, fmt.Errorf("load stdsql.Open: %w", err)
	} else if d.load.conn, err = db.Conn(ctx); err != nil {
		return nil, fmt.Errorf("load db.Conn: %w", err)
	}

	if db, err := stdsql.Open("snowflake", dsn); err != nil {
		return nil, fmt.Errorf("store stdsql.Open: %w", err)
	} else if d.store.conn, err = db.Conn(ctx); err != nil {
		return nil, fmt.Errorf("store db.Conn: %w", err)
	}

	// Create stage for file-based transfers.
	if _, err = d.load.conn.ExecContext(ctx, createStageSQL); err != nil {
		return nil, fmt.Errorf("creating transfer stage: %w", err)
	}

	for _, binding := range bindings {
		if err = d.addBinding(ctx, binding, is); err != nil {
			return nil, fmt.Errorf("adding binding for %s: %w", binding.Path, err)
		}
	}

	if err := requireMultiShardCapable(open.Range, d.bindings); err != nil {
		return nil, err
	}

	if err := d.syncClustering(ctx, bindings, open); err != nil {
		return nil, fmt.Errorf("syncing clustering keys: %w", err)
	}

	go func() {
		d.logAllClusteringInfo(ctx)
	}()
	d.profiler = newQueryProfiler(db, d.bindings)
	d.commitProfile = d.profiler.NewProfile()

	return d, nil
}

type binding struct {
	target sql.Table

	streaming   bool
	streamingV2 bool
	pipeName    string
	// clusteringExpr is the parenthesized CLUSTER BY expression for this
	// binding, or empty if clustering is not configured.
	clusteringExpr string
	// inferredDeletesSQL deletes the rows published before a backfill's
	// boundary, or with soft deletes marks them deleted. It binds the boundary
	// as an RFC3339 string. It is empty when inferredDeletesReason says why
	// the binding can't apply inferred deletes.
	inferredDeletesSQL    string
	inferredDeletesReason error
	// Variables exclusively used by Load.
	load struct {
		loadQuery   string
		stage       *stagedFile
		mergeBounds *sql.MergeBoundsBuilder
	}
	nullFieldsToStrip []string
	// Variables accessed by Prepare, Store, and Commit.
	store struct {
		// mergeStage holds the round's stores of rows that already exist in
		// the table, which a MERGE applies.
		mergeStage *stagedFile
		// copyStage holds the round's stores of new rows, which a COPY or a
		// pipe appends.
		copyStage *stagedFile
		mergeInto string
		copyInto  string
		// mergeBounds bounds the keys of mergeStage's rows.
		mergeBounds *sql.MergeBoundsBuilder
		rows        int64
	}
}

// existingColumn is what Snowflake reports of an existing column beyond its
// type.
type existingColumn struct {
	// Collation is the column's collation specification, or empty if it has
	// none.
	Collation string
}

// mergeBoundsOptions are the options of the merge bounds of target, whose
// existing table is described by is. Integer keys get ranges. String keys get
// them only if every key column is known to have no collation, because
// Snowflake compares such a column byte by byte.
func mergeBoundsOptions(target sql.Table, is *boilerplate.InfoSchema) []sql.MergeBoundsOption {
	var opts = []sql.MergeBoundsOption{sql.WithIntegerRanges()}
	if is == nil {
		return opts
	}
	var existing = is.GetResource(target.Path)
	if existing == nil {
		return opts
	}
	for _, key := range target.Keys {
		var field = existing.GetField(key.Field)
		if field == nil {
			return opts
		} else if col, ok := field.Meta.(existingColumn); !ok || col.Collation != "" {
			return opts
		}
	}
	return append(opts, sql.WithStringRanges())
}

func (d *transactor) addBinding(ctx context.Context, target sql.Table, is *boilerplate.InfoSchema) error {
	var b = new(binding)
	b.target = target
	b.inferredDeletesSQL, b.inferredDeletesReason = setupInferredDeletes(target, d.cfg.HardDelete)
	b.nullFieldsToStrip = target.NullablePropertiesToStrip()
	var boundsOpts = mergeBoundsOptions(target, is)
	b.load.mergeBounds = sql.NewMergeBoundsBuilder(target.Keys, d.ep.Dialect.Literal, boundsOpts...)
	b.store.mergeBounds = sql.NewMergeBoundsBuilder(target.Keys, d.ep.Dialect.Literal, boundsOpts...)
	var loc = d.ep.Dialect.TableLocator(b.target.Path)

	var pendingBlobs int
	for _, e := range d.state.StreamingLegacy[target.StateKey] {
		pendingBlobs += len(e.StreamBlobs)
	}
	var streamV2 = d.state.Streaming.channels(target.StateKey)

	if d.cfg.isStreamsV2(b.target.DeltaUpdates, d.featureFlags) {
		if pendingBlobs > 0 {
			// We're upgrading from streams v1, and the v1 path left behind some
			// blobs that only it can drain.

			if err := d.snowpipeStreaming.addBinding(ctx, d.ep.Identifier(loc.TableSchema), d.ep.Identifier(loc.TableName), b.target); err != nil {
				return fmt.Errorf(
					"opening the snowpipe_streaming channel on %s to finish %d staged blob(s): %w. Restore the snowpipe_streaming write path for one transaction before moving the binding onto snowpipe_streaming_v2, or backfill the binding, which discards those blobs and materializes their documents again",
					b.target.Identifier, pendingBlobs, err)
			}

			log.WithFields(log.Fields{
				"table": b.target.Identifier,
				"blobs": pendingBlobs,
			}).Info("opened a snowpipe_streaming channel to finish the blobs that path staged")
		}

		d.snowpipeStreamingV2.addBinding(d.cfg.Database, loc.TableSchema, d.ep.Identifier(loc.TableName), b.target, streamV2)
		b.streamingV2 = true
		d.bindings = append(d.bindings, b)
		return nil
	}

	if len(streamV2.channelNames()) > 0 {
		// We're switching away from streams v2, and the v2 path left behind
		// some channels that only it can clean up.

		if err := d.snowpipeStreamingV2.sweep(ctx, d.cfg.Database, loc.TableSchema, d.ep.Identifier(loc.TableName), nil); err != nil {
			return fmt.Errorf("dropping the snowpipe_streaming_v2 channels of %s: %w", b.target.Identifier, err)
		}
		log.WithFields(log.Fields{
			"table":    b.target.Identifier,
			"channels": streamV2.channelNames(),
		}).Warn("this binding is leaving the snowpipe_streaming_v2 write path; documents its channels committed beyond the connector state will be materialized again; with delta updates these duplicates would be permanent")
	}
	if len(streamV2) > 0 {
		d.streamV2Left = append(d.streamV2Left, target.StateKey)
	}

	if d.cfg.isStreamsV1(b.target.DeltaUpdates, d.featureFlags) {
		if err := d.snowpipeStreaming.addBinding(ctx, d.ep.Identifier(loc.TableSchema), d.ep.Identifier(loc.TableName), b.target); err != nil {
			if apiError, ok := errors.AsType[*streamingApiError](err); ok && (apiError.Code == 6 || apiError.Code == 55) {
				// Streaming API errors with code 6 or 55  come from tables that
				// don't support streaming at all, so we will fall back to a
				// non-streaming strategy for them if they are encountered.
			} else if _, ok := errors.AsType[*unhandledColError](err); ok {
				// This column type is something that we haven't yet implemented
				// Snowpipe Streaming support for, although we could at some
				// point.
			} else {
				return fmt.Errorf("adding binding to stream manager: %w", err)
			}
			log.WithError(err).WithField("table", b.target.Path).Info("not using Snowpipe Streaming for table")
		} else {
			b.streaming = true
			d.bindings = append(d.bindings, b)
			return nil
		}
	}

	b.load.stage = newStagedFile(os.TempDir(), d.uploads, writer.WithJsonCompressionBlockSize(loadStageBlockSize))
	b.store.mergeStage = newStagedFile(os.TempDir(), d.uploads)
	b.store.copyStage = newStagedFile(os.TempDir(), d.uploads)

	if b.target.DeltaUpdates && d.cfg.Credentials.AuthType == snowflake_auth.JWT {
		var keyBegin = fmt.Sprintf("%08x", d._range.KeyBegin)
		var tableName = b.target.Path[len(b.target.Path)-1]
		parts := pipeParts{
			Catalog:   d.cfg.Database,
			Schema:    d.cfg.Schema,
			Binding:   fmt.Sprintf("%d", b.target.Binding),
			KeyBegin:  keyBegin,
			Version:   d.version,
			TableName: sanitizeAndAppendHash(tableName),
		}
		b.pipeName = parts.toQualifiedName()
	}

	d.bindings = append(d.bindings, b)
	return nil
}

// setupInferredDeletes returns the statement that removes the rows of target
// published before the boundary bound as its parameter: deleting them, or with
// soft deletes setting their _meta/op to 'd'. Rows already marked 'd' are left
// alone, so they aren't rewritten or counted again by later backfills or by a
// re-applied commit. If target can't apply inferred deletes, it returns the
// reason instead.
func setupInferredDeletes(target sql.Table, hardDelete bool) (string, error) {
	published, err := target.PublishedAtColumn()
	if err != nil {
		return "", err
	}
	if hardDelete {
		return fmt.Sprintf("DELETE FROM %s WHERE %s < ?;", target.Identifier, published.Identifier), nil
	}
	op, err := target.MetaOpColumn()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s < ? AND %s IS DISTINCT FROM 'd';",
		target.Identifier, op.Identifier, published.Identifier, op.Identifier), nil
}

const MaxConcurrentQueries = 5

// loadStageBlockSize is the compression block size of Load key files, and so the
// size of the buffer each open file holds. Load keeps the file of every binding
// that receives a key open until the last key, so the buffer is held once per
// binding, and the 1 MiB default would exceed the container's memory with a
// thousand bindings.
const loadStageBlockSize = 64 << 10

// bindingLoad is a binding's load query.
type bindingLoad struct {
	binding int
	query   string
}

func (d *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) (returnErr error) {
	var ctx = it.Context()

	var profile = d.profiler.NewProfile()
	for it.Next() {
		var b = d.bindings[it.Binding]
		profile.AddKeys(it.Binding, 1)

		if err := b.load.stage.start(ctx, d.db); err != nil {
			return err
		} else if converted, err := b.target.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else if err = b.load.stage.writeRow(converted); err != nil {
			return fmt.Errorf("writing Load key to scratch file: %w", err)
		} else if err := b.load.mergeBounds.NextKey(converted); err != nil {
			return fmt.Errorf("tracking Load key bounds for resource %s: %w", b.target.Path, err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	var loads []bindingLoad
	var filesToCleanup []string
	for i, b := range d.bindings {
		if b.streaming || b.streamingV2 || !b.load.stage.started {
			// Streaming bindings have no load stage at all, so they must be
			// excluded before the stage is dereferenced.
			continue
		}

		if dir, err := b.load.stage.wait(); err != nil {
			return fmt.Errorf("load.stage(): %w", err)
		} else {
			// Choose appropriate load query template based on configuration
			var loadTemplate = d.templates.loadQuery
			if d.cfg.Advanced.NoFlowDocument {
				loadTemplate = d.templates.loadQueryNoFlowDocument
			}

			var bounds = b.load.mergeBounds.Build()
			profile.SetBounds(i, bounds)
			if query, err := renderBoundedQueryTemplate(loadTemplate, b.target, dir, bounds); err != nil {
				return fmt.Errorf("loadQuery template: %w", err)
			} else {
				loads = append(loads, bindingLoad{binding: i, query: query})
				filesToCleanup = append(filesToCleanup, dir)
			}
		}
	}
	defer func() {
		// If there was an error during processing, report that as the final
		// error and log any error from deleting the temporary files.
		if deleteErr := d.deleteFiles(ctx, filesToCleanup); deleteErr != nil && returnErr == nil {
			returnErr = deleteErr
		} else if deleteErr != nil {
			log.WithError(deleteErr).Error("failed to delete temporary files")
		}
	}()

	// Each binding's join of its target table and (now staged) load keys runs
	// as its own query, on a connection of its own.
	//
	// NB: The queries don't use the context of EvaluateLoadsConcurrently, since
	// the Go Snowflake driver retains contexts internally and that one is
	// cancelled once the loads return.
	return m.EvaluateLoadsConcurrently(it, d.be, MaxConcurrentQueries, loads, func(binding int, doc json.RawMessage) error {
		// A failure here is the one EvaluateLoadsConcurrently returns.
		if err := loaded(binding, doc); err != nil {
			return fmt.Errorf("sending loaded document for table %q: %w", d.bindings[binding].target.Identifier, err)
		}
		return nil
	}, func(_ context.Context, load bindingLoad, loaded func(int, json.RawMessage) error) error {
		return d.loadBinding(ctx, profile, load, loaded)
	})
}

// loadBinding runs the binding's load query and passes the documents it
// matches to loaded.
func (d *transactor) loadBinding(ctx context.Context, profile *boilerplate.QueryProfile, load bindingLoad, loaded func(int, json.RawMessage) error) (err error) {
	log.WithFields(log.Fields{
		"query": load.query,
	}).Debug("querying Load documents")
	start := time.Now()

	var queryCtx, trace = profile.Trace(ctx, load.binding, "load")
	defer func() { trace.Finish(err) }()

	rows, err := d.db.QueryContext(queryCtx, load.query)
	trace.Executed()
	if err != nil {
		return fmt.Errorf("querying Load documents: %w", err)
	}
	defer rows.Close()

	var binding int
	var document stdsql.RawBytes

	log.WithFields(log.Fields{
		"query":           load.query,
		"requestDuration": time.Since(start).String(),
	}).Debug("sending Loaded documents from query")

	rowsProcessed := 0
	for rows.Next() {
		if err = rows.Scan(&binding, &document); err != nil {
			return fmt.Errorf("scanning Load document(%d): %w", rowsProcessed, err)
		}
		rowsProcessed += 1

		var doc = json.RawMessage(slices.Clone(document))
		trace.AddDocument(len(doc))

		if b := d.bindings[binding]; len(b.nullFieldsToStrip) > 0 {
			if doc, err = sql.StripNullFields(doc, b.nullFieldsToStrip); err != nil {
				return fmt.Errorf("stripping null fields: %w", err)
			}
		}
		if err = loaded(binding, doc); err != nil {
			return fmt.Errorf("sending loaded document for table %q: %w", d.bindings[binding].target.Identifier, err)
		}
	}

	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads(%d): %w", rowsProcessed, err)
	}

	return nil
}

func (d *transactor) pipeExists(ctx context.Context, pipeName string) (bool, error) {
	// We use SHOW PIPES to avoid waking up the warehouse. SELECT from INFORMATION_SCHEMA.PIPES wakes up the warehouse.
	var parts = pipeNameToParts(pipeName)
	var query = fmt.Sprintf("SHOW PIPES LIKE %s;", showLikeLiteral(parts.toPipeName()))
	rows, err := d.db.QueryContext(ctx, query)
	if err != nil {
		return false, fmt.Errorf("finding pipe %q: %w", pipeName, err)
	}
	defer rows.Close()
	return rows.Next(), nil
}

func (d *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	var ctx = it.Context()
	var round = it.Round

	var lastBinding = -1
	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(d.cfg.HardDelete) {
		var b = d.bindings[it.Binding]

		// Store requests are ordered by binding, so the previous binding has received all of
		// its rows and its staged files can be finished now rather than held open until commit.
		if lastBinding != -1 && lastBinding != it.Binding {
			if last := d.bindings[lastBinding]; !last.streaming && !last.streamingV2 {
				for _, stage := range []*stagedFile{last.store.mergeStage, last.store.copyStage} {
					if !stage.started {
						continue
					} else if err := stage.finish(); err != nil {
						return nil, fmt.Errorf("finishing staged file for %s: %w", last.target.Path, err)
					}
				}
			}
		}
		lastBinding = it.Binding

		var stage = b.store.copyStage
		if it.Exists {
			stage = b.store.mergeStage
		}
		if !b.streaming && !b.streamingV2 {
			if err := stage.start(ctx, d.db); err != nil {
				return nil, err
			}
		}
		if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
			return nil, fmt.Errorf("converting Store: %w", err)
		} else if b.streamingV2 {
			if err := d.snowpipeStreamingV2.writeRow(ctx, it.Binding, it.PackedKey, converted); err != nil {
				return nil, fmt.Errorf("appending Store to stream for resource %s: %w", b.target.Path, err)
			}
		} else if b.streaming {
			if err := d.snowpipeStreaming.writeRow(ctx, it.Binding, converted); err != nil {
				return nil, fmt.Errorf("encoding Store to stream for resource %s: %w", b.target.Path, err)
			}
		} else if err = stage.writeRow(append(converted, d.cfg.HardDelete && it.Delete)); err != nil {
			return nil, fmt.Errorf("writing Store to scratch file: %w", err)
		} else if it.Exists {
			if err = b.store.mergeBounds.NextKey(converted[:len(b.target.Keys)]); err != nil {
				return nil, fmt.Errorf("tracking Store key bounds for resource %s: %w", b.target.Path, err)
			}
		}
		b.store.rows++
	}
	if it.Err() != nil {
		return nil, it.Err()
	}

	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		var stateJSON, err = d.buildState(ctx, runtimeCheckpoint, round)
		if err != nil {
			return nil, pf.FinishedOperation(err)
		}

		return &pf.ConnectorState{UpdatedJson: stateJSON, MergePatch: true}, nil
	}, nil
}

func (d *transactor) buildState(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint, round int) (json.RawMessage, error) {
	d.commitProfile = d.profiler.NewProfile()
	streamBlobs := make(map[int][]*blobMetadata)
	keys := make(map[int]string)
	if d.snowpipeStreaming != nil {
		// The "base token" only really needs to be sufficiently random that it
		// doesn't collide with the prior or next transaction's value. Deriving
		// it from the runtime checkpoint is not absolutely necessary, but it's
		// convenient to make testing outputs consistent.
		if mcp, err := runtimeCheckpoint.Marshal(); err != nil {
			return nil, fmt.Errorf("marshalling runtime checkpoint: %w", err)
		} else if streamBlobs, keys, err = d.snowpipeStreaming.flush(fmt.Sprintf("%016x", xxhash.Sum64(mcp))); err != nil {
			return nil, fmt.Errorf("flushing stream manager: %w", err)
		}
	}

	streamV2Entries := make(map[int]streamV2State)
	if d.snowpipeStreamingV2 != nil {
		var err error
		if streamV2Entries, err = d.snowpipeStreamingV2.flush(ctx); err != nil {
			return nil, fmt.Errorf("committing stream v2 rows: %w", err)
		}
	}

	// patch holds only this transaction's entries, because the state already
	// holds every earlier one that is still pending.
	var patch connectorState
	for _, stateKey := range d.streamV2Left {
		for rangeKey := range d.state.Streaming[stateKey] {
			if rangeKey == legacyRangeKey {
				continue
			}
			if patch.Streaming == nil {
				patch.Streaming = make(streamingSection)
			}
			if patch.Streaming[stateKey] == nil {
				patch.Streaming[stateKey] = make(map[string]streamV2State)
			}
			patch.Streaming[stateKey][rangeKey] = nil
		}
		delete(d.state.Streaming, stateKey)
	}
	d.streamV2Left = nil

	for idx, b := range d.bindings {
		var stateKey = b.target.StateKey
		if b.streamingV2 {
			if entries, ok := streamV2Entries[idx]; ok {
				d.state.putStreaming(&patch, stateKey, d.rangeKey, entries)
			}
			continue
		}

		rows := b.store.rows
		b.store.rows = 0

		if b.streaming {
			if blobs, ok := streamBlobs[idx]; ok {
				var e = &stateStreamingLegacy{
					StreamBlobs:   blobs,
					EncryptionKey: keys[idx],
					Round:         round,
					Rows:          rows,
				}
				patch.StreamingLegacy.put(stateKey, d.rangeKey, e)
				d.state.StreamingLegacy.put(stateKey, d.rangeKey, e)
			}
			continue
		}

		var item *stateStagedFile
		if b.store.mergeStage.started {
			dir, err := b.store.mergeStage.wait()
			if err != nil {
				return nil, err
			}
			var bounds = b.store.mergeBounds.Build()
			mergeIntoQuery, err := renderBoundedQueryTemplate(d.templates.mergeInto, b.target, dir, bounds)
			if err != nil {
				return nil, fmt.Errorf("mergeInto template: %w", err)
			}
			item = &stateStagedFile{
				Table:     b.target.Identifier,
				Query:     mergeIntoQuery,
				StagedDir: dir,
				Version:   d.version,
				Round:     round,
				Rows:      rows,
			}
			patch.StagedFile.put(stateKey, d.rangeKey, item)
			d.state.StagedFile.put(stateKey, d.rangeKey, item)
			d.commitProfile.SetBounds(idx, bounds)
		}

		if !b.store.copyStage.started {
			continue
		}
		dir, err := b.store.copyStage.wait()
		if err != nil {
			return nil, err
		}

		if b.pipeName != "" && item == nil {
			// Check to see if a pipe for this version already exists
			exists, err := d.pipeExists(ctx, b.pipeName)
			if err != nil {
				return nil, err
			}

			// Only create the pipe if it doesn't exist. Since the pipe name is versioned by the spec
			// it means if the spec has been updated, we will end up creating a new pipe
			if !exists {
				log.WithField("name", b.pipeName).Info("store: creating pipe")
				if createPipe, err := renderTablePipeTemplate(b.target, b.pipeName, d.templates.createPipe); err != nil {
					return nil, fmt.Errorf("createPipe template: %w", err)
				} else if _, err := d.db.ExecContext(ctx, createPipe); err != nil {
					return nil, fmt.Errorf("creating pipe for table %q: %w", b.target.Path, err)
				}
			}

			// Our understanding is that CREATE PIPE is _eventually consistent_, and so we
			// wait until we can make sure the pipe exists before continuing
			if !exists {
				if err := pipeVisibleRetry.Do(ctx, "waiting for pipe "+b.pipeName, func(ctx context.Context) error {
					if exists, err := d.pipeExists(ctx, b.pipeName); err != nil {
						return err
					} else if !exists {
						return errPipeNotVisible
					}
					return nil
				}); err != nil {
					return nil, fmt.Errorf("waiting for created pipe %q: %w", b.pipeName, err)
				}
			}

			var e = &stateSnowpipeClassic{
				Table:     b.target.Identifier,
				PipeName:  b.pipeName,
				StagedDir: dir,
				PipeFiles: b.store.copyStage.uploaded,
				Round:     round,
				Rows:      rows,
			}
			patch.SnowpipeClassic.put(stateKey, d.rangeKey, e)
			d.state.SnowpipeClassic.put(stateKey, d.rangeKey, e)
			continue
		}

		if copyIntoQuery, err := renderTableAndFileTemplate(b.target, dir, d.templates.copyInto); err != nil {
			return nil, fmt.Errorf("copyInto template: %w", err)
		} else if item != nil {
			item.CopyQuery = copyIntoQuery
			item.CopyStagedDir = dir
		} else {
			var e = &stateStagedFile{
				Table:     b.target.Identifier,
				Query:     copyIntoQuery,
				StagedDir: dir,
				Version:   d.version,
				Round:     round,
				Rows:      rows,
			}
			patch.StagedFile.put(stateKey, d.rangeKey, e)
			d.state.StagedFile.put(stateKey, d.rangeKey, e)
		}
	}

	for idx, boundary := range d.inferredDeletes {
		var b = d.bindings[idx]
		var item = patch.StagedFile[b.target.StateKey][d.rangeKey]
		if item == nil {
			item = &stateStagedFile{Table: b.target.Identifier, Round: round}
			patch.StagedFile.put(b.target.StateKey, d.rangeKey, item)
			d.state.StagedFile.put(b.target.StateKey, d.rangeKey, item)
		}
		item.InferredDeletesBefore = &boundary
	}
	d.inferredDeletes = nil

	var stateJSON, err = encodeStatePatch(patch, d.migrateLegacyState(&patch))
	if err != nil {
		return nil, fmt.Errorf("creating connector state json: %w", err)
	}

	return stateJSON, nil
}

// migrateLegacyState adds the move of this shard's part of a recovered
// flat-layout state to patch, and returns the patch of the flat-layout fields
// it clears. It runs once.
//
// TODO(#5681): remove with the flat layout's readers.
func (d *transactor) migrateLegacyState(patch *connectorState) map[string]map[string]any {
	if d.legacyState == nil {
		return nil
	}
	var clears = d.state.migrateLegacy(d.legacyState, streamV2Range{keyBegin: d._range.KeyBegin, keyEnd: d._range.KeyEnd}, patch)
	d.legacyState = nil
	return clears
}

type pipeRecord struct {
	files     []fileRecord
	dir       string
	tableName string
	path      []string
	round     int
	rows      int64 // rows staged
	loaded    int64 // rows Snowpipe reports having loaded
}

// finished reports the pipe's row stats once all of its files have loaded.
func (pipe *pipeRecord) finished(be *m.BindingEvents) {
	stats := m.ExactRowStats(pipe.loaded, 0, 0)
	if pipe.rows > 0 {
		stats = stats.WithStaged(pipe.rows)
	}
	be.ReportRowStats(pipe.round, pipe.path, stats)
}

// When a file has been successfully loaded, we remove it from the pipe record
func (pipe *pipeRecord) fileLoaded(file string) bool {
	for i, f := range pipe.files {
		if f.Path == file {
			pipe.files = append(pipe.files[:i], pipe.files[i+1:]...)
			return true
		}
	}

	return false
}

type copyHistoryRow struct {
	fileName          string
	status            string
	firstErrorMessage string
	rowCount          int64
}

func (d *transactor) copyHistory(ctx context.Context, tableName string, fileNames []string) ([]copyHistoryRow, error) {
	query, err := renderCopyHistoryTemplate(tableName, fileNames, d.templates.copyHistory)
	if err != nil {
		return nil, fmt.Errorf("snowpipe: rendering copy history: %w", err)
	}

	rows, err := d.store.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("snowpipe: fetching copy history: %w", err)
	}
	defer rows.Close()

	var items []copyHistoryRow

	var (
		fileName                  string
		status                    string
		firstErrorMessage         string
		firstErrorMessageNullable stdsql.NullString
		rowCount                  stdsql.NullInt64
	)

	for rows.Next() {
		if err := rows.Scan(&fileName, &status, &firstErrorMessageNullable, &rowCount); err != nil {
			return nil, fmt.Errorf("scanning copy history row: %w", err)
		}

		if firstErrorMessageNullable.Valid {
			firstErrorMessage = firstErrorMessageNullable.String
		}
		log.WithFields(log.Fields{
			"fileName":          fileName,
			"status":            status,
			"firstErrorMessage": firstErrorMessage,
			"tableName":         tableName,
		}).Info("snowpipe: copy history row")

		items = append(items, copyHistoryRow{
			fileName:          fileName,
			status:            status,
			firstErrorMessage: firstErrorMessage,
			rowCount:          rowCount.Int64,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("snowpipe: reading copy history: %w", err)
	}

	return items, nil
}

func (d *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	d.inferredDeletes = make(map[int]time.Time, len(completes))

	for idx, boundary := range completes {
		var b = d.bindings[idx]
		if b.target.DeltaUpdates {
			continue
		} else if !d.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"table":    b.target.Identifier,
				"boundary": boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		} else if b.inferredDeletesSQL == "" {
			d.be.Warn(b.target.Identifier, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", b.target.Identifier, b.inferredDeletesReason))
			continue
		}
		d.inferredDeletes[idx] = boundary
	}
	return nil
}

// Acknowledge merges data from temporary table to main table
func (d *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	defer func() {
		d.didRecovery = true
	}()

	// Run store queries concurrently, as each independently operates on a separate table.
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(MaxConcurrentQueries)

	shouldProcess := m.StateKeyFilter(stateKeys)

	// cleared is the merge patch of the entries this Acknowledge drains. An
	// entry whose state key has no binding stays pending, so that a binding
	// disabled right after a failed attempt to apply its work can apply it once
	// it is enabled again. A classic Snowpipe entry of an earlier version of a
	// binding's state key is cleared once its pipe is dropped.
	var cleared connectorState
	var pipes = make(map[string]*pipeRecord)
	var bindingToApply = func(stateKey string) int {
		if !shouldProcess(stateKey) {
			return -1
		}
		return d.bindingForStateKey(stateKey)
	}

	// The waits run before any query carries a range's tag, so that they never
	// find the queries of this attempt.
	if !d.didRecovery {
		var ranges = make(map[string]bool)
		for stateKey, entries := range d.state.StagedFile {
			if bindingToApply(stateKey) < 0 {
				continue
			}
			for rangeKey, item := range entries {
				if len(item.Query) > 0 || item.InferredDeletesBefore != nil {
					ranges[rangeKey] = true
				}
			}
		}
		for rangeKey := range ranges {
			if err := d.awaitStoreQueries(ctx, storeQueryTag(d.materializationName, rangeKey)); err != nil {
				return nil, err
			}
		}
	}

	for stateKey, entries := range d.state.StagedFile {
		var idx = bindingToApply(stateKey)
		if idx < 0 {
			continue
		}
		var path = d.bindings[idx].target.Path
		for rangeKey, item := range entries {
			cleared.StagedFile.put(stateKey, rangeKey, nil)
			if len(item.Query) == 0 && item.InferredDeletesBefore == nil {
				continue
			}
			group.Go(func() error {
				d.be.StartedResourceCommit(path)
				// NB: Not using groupTx here since the Go Snowflake driver
				// retains contexts internally, and groupCtx is cancelled after
				// group.Wait() returns.
				var ctx = sf.WithQueryTag(ctx, storeQueryTag(d.materializationName, rangeKey))
				if len(item.Query) > 0 {
					if err := d.runStoreQuery(ctx, item, item.Query, item.Rows, idx, path); err != nil {
						return err
					}
				}
				// The COPY runs after the MERGE so that the MERGE doesn't scan
				// the rows the COPY appends.
				if len(item.CopyQuery) > 0 {
					if err := d.runStoreQuery(ctx, item, item.CopyQuery, 0, idx, path); err != nil {
						return err
					}
				}
				// The inferred deletes run after the stores, so that they keep
				// the rows the stores just wrote, which were published after the
				// boundary.
				if item.InferredDeletesBefore != nil {
					if err := d.applyInferredDeletes(ctx, item, idx, path); err != nil {
						return err
					}
				}
				d.be.FinishedResourceCommit(path)

				for _, dir := range []string{item.StagedDir, item.CopyStagedDir} {
					if dir == "" {
						continue
					} else if err := d.deleteFiles(groupCtx, []string{dir}); err != nil {
						return fmt.Errorf("cleaning up files: %w", err)
					}
				}

				return nil
			})
		}
	}

	for stateKey, entries := range d.state.StreamingLegacy {
		var idx = bindingToApply(stateKey)
		if idx < 0 {
			continue
		}
		var path = d.bindings[idx].target.Path
		for rangeKey, item := range entries {
			cleared.StreamingLegacy.put(stateKey, rangeKey, nil)
			if len(item.StreamBlobs) == 0 {
				continue
			}
			group.Go(func() error {
				d.be.StartedResourceCommit(path)
				if err := d.snowpipeStreaming.write(groupCtx, item.StreamBlobs, item.EncryptionKey, !d.didRecovery); err != nil {
					return fmt.Errorf("writing streaming blobs for %s: %w", path, err)
				}
				d.be.FinishedResourceCommit(path)

				// Snowpipe Streaming gives no row counts back.
				stats := m.RowStats{}
				if item.Rows > 0 {
					stats = stats.WithStaged(item.Rows)
				}
				d.be.ReportRowStats(item.Round, path, stats)

				return nil
			})
		}
	}

	for stateKey, entries := range d.state.SnowpipeClassic {
		var idx = bindingToApply(stateKey)
		if idx < 0 {
			continue
		}
		var path = d.bindings[idx].target.Path
		for rangeKey, item := range entries {
			cleared.SnowpipeClassic.put(stateKey, rangeKey, nil)
			if len(item.PipeFiles) == 0 {
				continue
			}
			log.WithField("table", item.Table).Info("store: starting pipe requests")
			var fileRequests = make([]FileRequest, len(item.PipeFiles))
			for i, f := range item.PipeFiles {
				fileRequests[i] = FileRequest(f)
			}

			if resp, err := d.pipeClient.InsertFiles(item.PipeName, fileRequests); err != nil {
				if insertErr, ok := errors.AsType[InsertFilesError](err); ok && insertErr.Code == "390404" && strings.Contains(insertErr.Message, "Pipe not found") {
					// This error can happen if either the pipe was not found, or we are not authorized to use it
					// It is possible to not be authorized to use the pipe even though we have created it. When creating the pipe
					// we specify the role by which to create the pipe, but when using Snowpipe, we can't specify a role. Rather, the
					// default role of the user must have access to use the pipe. So here we make an additional check to make sure
					// the user has access to the pipe directly, or it has a default role which has access, otherwise
					// we advise the user to set a default role.
					if exists, err := d.pipeExists(ctx, item.PipeName); err != nil {
						return nil, fmt.Errorf("checking pipe existence %q: %w", item.PipeName, err)
					} else if exists {
						return nil, fmt.Errorf("pipe exists %q but Snowpipe cannot access it. This is most likely because the user does not have access to pipes through its default role. Try setting the default role of the user:\nALTER USER %s SET DEFAULT_ROLE=%s", item.PipeName, d.cfg.Credentials.User, d.cfg.Role)
					}

					// Pipe was not found for this state item. We take this to mean that this item has already
					// been processed and the pipe has been cleaned up by us in a prior Acknowledge
					log.WithField("pipeName", item.PipeName).Info("pipe does not exist, skipping this state item")
					continue
				}
				return nil, fmt.Errorf("snowpipe insertFiles: %w", err)
			} else {
				log.WithField("response", resp).Debug("insertFiles successful")
			}

			pipes[item.PipeName] = &pipeRecord{
				files:     item.PipeFiles,
				dir:       item.StagedDir,
				tableName: item.Table,
				path:      path,
				round:     item.Round,
				rows:      item.Rows,
			}
		}
	}

	if err := group.Wait(); err != nil {
		return nil, fmt.Errorf("executing concurrent store query: %w", err)
	}

	// Keep asking for a report on the files that have been submitted for processing
	// until they have all been successful, or an error has been thrown

	// If we see no results from the REST API for 10 minutes, then we fallback to asking the `COPY_HISTORY` table
	var retryDelay = 500 * time.Millisecond
	var maxTryTime = time.Now().Add(10 * time.Minute)

	// Try to get file status from the COPY_HISTORY for at least this long,
	// even if no results are listed.
	var minTryTime = time.Now().Add(30 * time.Minute)

	var wait = func() error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(retryDelay):
			return nil
		}
	}

	for len(pipes) > 0 {
		for pipeName, pipe := range pipes {
			// if the pipe has no files to begin with, just skip it
			// we might have processed all files of this pipe previously
			if len(pipe.files) == 0 {
				delete(pipes, pipeName)
				continue
			}

			// We first try to check the status of pipes using the REST API's insertReport
			// The REST API does not wake up the warehouse, hence our preference
			// however this API is limited to 10,000 results and the last 10 minutes only
			report, err := d.pipeClient.InsertReport(pipeName)
			if err != nil {
				return nil, fmt.Errorf("snowpipe: insertReports: %w", err)
			}

			// If the files have already been loaded, when we submit a request to
			// load those files again, our request will not show up in reports.
			// Moreover, insertReport only retains events for 10 minutes.
			// One way to find out whether files were successfully loaded is to check
			// the COPY_HISTORY table to make sure they are there. The COPY_HISTORY is much more
			// reliable. If they are not there, then something is wrong.
			if len(report.Files) == 0 {
				if time.Now().Before(maxTryTime) {
					if err := wait(); err != nil {
						return nil, err
					}
					continue
				}

				log.WithFields(log.Fields{
					"pipe": pipeName,
				}).Info("snowpipe: no files in report, fetching copy history from warehouse")

				var fileNames = make([]string, len(pipe.files))
				for i, f := range pipe.files {
					fileNames[i] = f.Path
				}

				rows, err := d.copyHistory(ctx, pipe.tableName, fileNames)
				if err != nil {
					return nil, err
				}

				// If there are items still in progress, we continue retrying until those items
				// resolve to another status
				var hasItemsInProgress = false

				for _, row := range rows {
					if row.status == "Loaded" {
						if pipe.fileLoaded(row.fileName) {
							pipe.loaded += row.rowCount
						}
					} else if row.status == "Load in progress" {
						hasItemsInProgress = true
					} else {
						return nil, fmt.Errorf("unexpected status %q for files in pipe %q: %s", row.status, pipeName, row.firstErrorMessage)
					}
				}

				// If items are still in progress, we continue trying to fetch their results
				if hasItemsInProgress {
					maxTryTime = time.Now().Add(1 * time.Minute)
					if err := wait(); err != nil {
						return nil, err
					}
					continue
				}

				if len(pipe.files) > 0 {
					if time.Now().Before(minTryTime) {
						maxTryTime = time.Now().Add(1 * time.Minute)
						if err := wait(); err != nil {
							return nil, err
						}
						continue
					}
					return nil, fmt.Errorf("snowpipe: could not find reports of successful processing for all files of pipe %v", pipe)
				}

				// All files have been processed for this pipe, we can skip to the next pipe
				if err := d.deleteFiles(ctx, []string{pipe.dir}); err != nil {
					return nil, fmt.Errorf("cleaning up files: %w", err)
				}
				pipe.finished(d.be)
				delete(pipes, pipeName)
				continue
			}

			for _, reportFile := range report.Files {
				if reportFile.Status == "LOADED" {
					if pipe.fileLoaded(reportFile.Path) {
						pipe.loaded += int64(reportFile.RowsInserted)
					}
				} else if reportFile.Status == "LOAD_FAILED" || reportFile.Status == "PARTIALLY_LOADED" {
					return nil, fmt.Errorf("failed to load files in pipe %q: %s, %s", pipeName, reportFile.FirstError, reportFile.SystemError)
				} else if reportFile.Status == "LOAD_IN_PROGRESS" {
					continue
				}
			}

			// All files have been loaded for this pipe
			if len(pipe.files) == 0 {
				if err := d.deleteFiles(ctx, []string{pipe.dir}); err != nil {
					return nil, fmt.Errorf("cleaning up files: %w", err)
				}
				pipe.finished(d.be)
				delete(pipes, pipeName)
			}

			if err := wait(); err != nil {
				return nil, err
			}
		}
	}

	// Clean up pipes except for the ones still in use by state items
	// this avoids deleting pipes for disabled pipes which may still have pending queries
	// we also run this before cleaning up the state of active bindings to avoid
	// deleting pipes which may be used for the next transaction of the same active bindings
	droppedPipes, currentPipeNames, err := dropPreviousVersionPipes(d.state.SnowpipeClassic, d.bindings, shouldProcess,
		func(pipeName string) error { return d.dropPipe(ctx, pipeName) })
	if err != nil {
		return nil, err
	}
	for stateKey, entries := range droppedPipes {
		for rangeKey := range entries {
			cleared.SnowpipeClassic.put(stateKey, rangeKey, nil)
		}
	}
	if len(currentPipeNames) > 0 {
		if err := d.cleanupPipes(ctx, currentPipeNames); err != nil {
			return nil, fmt.Errorf("cleaning up pipes: %w", err)
		}
	}

	if len(cleared.StagedFile)+len(cleared.StreamingLegacy)+len(cleared.SnowpipeClassic) == 0 {
		return nil, nil
	}

	// The clearing patch is best-effort, so a restart before it is committed
	// applies the same entries again.
	for stateKey, entries := range cleared.StagedFile {
		for rangeKey := range entries {
			d.state.StagedFile.remove(stateKey, rangeKey)
		}
	}
	for stateKey, entries := range cleared.StreamingLegacy {
		for rangeKey := range entries {
			d.state.StreamingLegacy.remove(stateKey, rangeKey)
		}
	}
	for stateKey, entries := range cleared.SnowpipeClassic {
		for rangeKey := range entries {
			d.state.SnowpipeClassic.remove(stateKey, rangeKey)
		}
	}

	stateJSON, err := encodeStatePatch(cleared, d.migrateLegacyState(&cleared))
	if err != nil {
		return nil, fmt.Errorf("creating state clearing json: %w", err)
	}

	return &pf.ConnectorState{UpdatedJson: stateJSON, MergePatch: true}, nil
}

// storeQueryTag is the query tag of the queries that apply the staged-file
// entries of a key range, which names the materialization and the range.
func storeQueryTag(materializationName, rangeKey string) string {
	return "materialization_name:" + materializationName + " store:" + rangeKey
}

// storeQueryWaitLimit bounds the wait for the queries of an earlier attempt to
// apply staged-file entries. Reaching it fails the commit, because applying the
// entries while those queries may still run can lose or duplicate their rows.
const storeQueryWaitLimit = 3 * time.Hour

const storeQueryPollInterval = 5 * time.Second

// awaitStoreQueries waits until no query tagged with tag is unfinished. A query
// of an earlier attempt to apply a staged-file entry outlives the process that
// issued it, and applying the entry again while it runs can load the entry's
// rows twice or delete its staged files before they are loaded.
func (d *transactor) awaitStoreQueries(ctx context.Context, tag string) error {
	var deadline = time.Now().Add(storeQueryWaitLimit)
	var logged = false
	for {
		ids, err := d.unfinishedQueries(ctx, tag)
		if err != nil {
			return fmt.Errorf("finding the unfinished queries tagged %q of an earlier attempt to commit: %w", tag, err)
		} else if len(ids) == 0 {
			return nil
		} else if time.Now().After(deadline) {
			return fmt.Errorf("queries %s of an earlier attempt to commit are still running after %s: they must finish, or be cancelled with SYSTEM$CANCEL_QUERY, before the commit can be applied again",
				strings.Join(ids, ", "), storeQueryWaitLimit)
		} else if !logged {
			log.WithFields(log.Fields{"queryTag": tag, "queryIDs": ids}).
				Info("waiting for the queries of an earlier attempt to commit to finish")
			logged = true
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(storeQueryPollInterval):
		}
	}
}

// unfinishedQueries returns the IDs of the user's queries tagged with tag that
// have not finished.
func (d *transactor) unfinishedQueries(ctx context.Context, tag string) ([]string, error) {
	rows, err := d.db.QueryContext(ctx, `
SELECT QUERY_ID FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER(
	USER_NAME => CURRENT_USER(), END_TIME_RANGE_START => DATEADD('minute', -1, CURRENT_TIMESTAMP()), RESULT_LIMIT => 10000))
WHERE QUERY_TAG = ? AND EXECUTION_STATUS NOT IN ('SUCCESS', 'FAILED_WITH_ERROR', 'FAILED_WITH_INCIDENT')`, tag)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// runStoreQuery runs one of a state item's MERGE INTO or COPY INTO
// queries and reports the row counts from its result set, plus staged rows if
// staged is positive. A result that can't be read is logged and skipped; only
// the query itself can fail the commit.
func (d *transactor) runStoreQuery(ctx context.Context, item *stateStagedFile, query string, staged int64, binding int, path []string) error {
	isMerge := strings.HasPrefix(query, "\nMERGE INTO")

	var queryCtx, trace = d.commitProfile.Trace(ctx, binding, boilerplate.StatementKind(query))
	rows, err := d.db.QueryContext(queryCtx, query)
	trace.Finish(err)
	if err != nil {
		return fmt.Errorf("running ack query: %w", err)
	}

	stats, err := scanStoreResult(rows, isMerge)
	if err != nil {
		log.WithError(err).WithField("table", item.Table).Warn("could not read store query result")
		return nil
	}
	if staged > 0 {
		stats = stats.WithStaged(staged)
	}
	d.be.ReportRowStats(item.Round, path, stats)
	return nil
}

// applyInferredDeletes deletes the rows of the item's table published before
// its InferredDeletesBefore boundary, or with soft deletes marks them deleted,
// and reports how many it deleted or marked. It skips them when the binding no
// longer supports inferred deletes.
func (d *transactor) applyInferredDeletes(ctx context.Context, item *stateStagedFile, binding int, path []string) error {
	var b = d.bindings[binding]
	if b.inferredDeletesSQL == "" {
		log.WithFields(log.Fields{
			"table":    b.target.Identifier,
			"boundary": *item.InferredDeletesBefore,
			"reason":   b.inferredDeletesReason.Error(),
		}).Warn("skipping staged inferred deletes because the binding no longer supports them")
		return nil
	}

	var queryCtx, trace = d.profiler.Trace(ctx, binding, boilerplate.StatementKind(b.inferredDeletesSQL))
	result, err := d.db.ExecContext(queryCtx, b.inferredDeletesSQL, item.InferredDeletesBefore.UTC().Format(time.RFC3339Nano))
	trace.Finish(err)
	if err != nil {
		return fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("reading rows affected in %s by inferred deletes: %w", b.target.Identifier, err)
	}

	d.be.ReportRowStats(item.Round, path, m.ExactRowStats(0, 0, 0).WithTruncated(affected))
	boilerplate.LogInferredDeletes(map[string]any{
		"table":    b.target.Identifier,
		"boundary": *item.InferredDeletesBefore,
	}, affected, d.cfg.HardDelete)
	return nil
}

// scanStoreResult reads a MERGE INTO result ("number of rows inserted" /
// "updated" / "deleted") or a COPY INTO result (one row per file with
// "rows_loaded"; a lone "status" row when no files were processed).
func scanStoreResult(rows *stdsql.Rows, isMerge bool) (m.RowStats, error) {
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return m.RowStats{}, err
	}
	colIdx := make(map[string]int, len(cols))
	for i, c := range cols {
		colIdx[strings.ToLower(c)] = i
	}

	vals := make([]stdsql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	col := func(name string) (int64, bool) {
		i, ok := colIdx[name]
		if !ok || !vals[i].Valid {
			return 0, false
		}
		n, err := strconv.ParseInt(vals[i].String, 10, 64)
		return n, err == nil
	}

	var inserted, updated, deleted, loaded int64
	var seen bool
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return m.RowStats{}, err
		}
		if isMerge {
			i, okI := col("number of rows inserted")
			u, okU := col("number of rows updated")
			d, okD := col("number of rows deleted")
			if !okI && !okU && !okD {
				return m.RowStats{}, fmt.Errorf("unexpected MERGE result columns %v", cols)
			}
			inserted, updated, deleted = inserted+i, updated+u, deleted+d
		} else if n, ok := col("rows_loaded"); ok {
			loaded += n
		}
		seen = true
	}
	if err := rows.Err(); err != nil {
		return m.RowStats{}, err
	} else if !seen {
		return m.RowStats{}, fmt.Errorf("store query returned no result rows")
	}

	if isMerge {
		return m.ExactRowStats(inserted, updated, deleted), nil
	}
	return m.ExactRowStats(loaded, 0, 0), nil
}

// bindingForStateKey is the index of the binding with the state key, or -1 if
// there's none.
func (d *transactor) bindingForStateKey(stateKey string) int {
	return slices.IndexFunc(d.bindings, func(b *binding) bool { return b.target.StateKey == stateKey })
}

// stateKeyVersion matches the version suffix of a state key.
var stateKeyVersion = regexp.MustCompile(`\.v[0-9]+$`)

// unversionedStateKey is stateKey without its version suffix, so that it is the
// same for every version of one binding's state key.
func unversionedStateKey(stateKey string) string {
	return stateKeyVersion.ReplaceAllString(stateKey, "")
}

// dropPreviousVersionPipes drops the pipe of each classic Snowpipe entry under
// a version of a binding's state key whose pipe is not the binding's, skipping
// the state keys that shouldProcess rejects. It returns the dropped entries,
// which are spent because a dropped pipe can never load their files, and the
// pipes of the entries no binding's state key matches, which are current.
func dropPreviousVersionPipes(
	entries shardedEntries[stateSnowpipeClassic],
	bindings []*binding,
	shouldProcess func(stateKey string) bool,
	drop func(pipeName string) error,
) (dropped shardedEntries[stateSnowpipeClassic], currentPipeNames []string, err error) {
	for stateKey, ranges := range entries {
		for rangeKey, item := range ranges {
			// Delete old pipe names of this binding which may not be detected by cleanupPipes due to different
			// formatting.
			var idx = slices.IndexFunc(bindings, func(b *binding) bool {
				return unversionedStateKey(b.target.StateKey) == unversionedStateKey(stateKey) && item.PipeName != b.pipeName
			})
			if idx < 0 {
				currentPipeNames = append(currentPipeNames, item.PipeName)
				continue
			} else if !shouldProcess(stateKey) {
				continue
			}

			log.WithFields(log.Fields{
				"cpPipeName":      item.PipeName,
				"previousVersion": stateKey,
				"bindingPipeName": bindings[idx].pipeName,
				"newVersion":      bindings[idx].target.StateKey,
			}).Info("dropping previous-version pipe")
			if err := drop(item.PipeName); err != nil {
				return nil, nil, err
			}
			dropped.put(stateKey, rangeKey, nil)
		}
	}
	return dropped, currentPipeNames, nil
}

// maxConcurrentRemoves bounds the REMOVE statements of deleteFiles in flight
// at once. REMOVE runs on no warehouse.
const maxConcurrentRemoves = 16

func (d *transactor) deleteFiles(ctx context.Context, files []string) error {
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(maxConcurrentRemoves)
	for _, f := range files {
		group.Go(func() error {
			_, err := d.db.ExecContext(groupCtx, fmt.Sprintf("REMOVE %s", f))
			return err
		})
	}
	return group.Wait()
}

// dropPipe counts a pipe in a database or schema the role cannot see as
// dropped, because Snowflake reports a missing object and a hidden one with the
// same error.
func (d *transactor) dropPipe(ctx context.Context, pipeName string) error {
	_, err := d.db.ExecContext(ctx, fmt.Sprintf("DROP PIPE IF EXISTS %s", pipeIdentifier(pipeName)))
	if sfErr, ok := errors.AsType[*sf.SnowflakeError](err); ok && sfErr.Number == errObjectNotExistOrAuthorized {
		log.WithField("pipeName", pipeName).WithError(err).Info("pipe's database or schema is missing or not visible")
		return nil
	} else if err != nil {
		return fmt.Errorf("dropping pipe %q: %w", pipeName, err)
	}
	return nil
}

// Clean up any pipes that have a matching table name and keyBegin, but a different version
// Binding number match is not considered as binding ordering may change and we may need to cleanup
// pipes after such a change as well
func (d *transactor) cleanupPipes(ctx context.Context, currentPipeNames []string) error {
	var keyBegin = fmt.Sprintf("%08x", d._range.KeyBegin)

	var currentPipes []pipeParts
	for _, pipeName := range currentPipeNames {
		currentPipes = append(currentPipes, pipeNameToParts(pipeName))
	}

	// Find all FLOW_PIPEs with a matching KeyBegin
	// We use SHOW PIPES to avoid waking up the warehouse. SELECT from INFORMATION_SCHEMA.PIPES wakes up the warehouse.
	var query = fmt.Sprintf("SHOW PIPES LIKE 'FLOW\\\\_PIPE\\\\_%%\\\\_%s\\\\_%%\\\\_%%';", keyBegin)

	type pipeRow struct {
		Name   string `db:"name"`
		DB     string `db:"database_name"`
		Schema string `db:"schema_name"`
	}

	// Use sqlx to scan SHOW results by column name via `pipeRow`, since
	// Snowflake may change the number of columns returned across releases.
	var pipeRows []pipeRow
	xdb := sqlx.NewDb(d.db, "snowflake").Unsafe()
	if err := xdb.SelectContext(ctx, &pipeRows, query); err != nil {
		return fmt.Errorf("listing pipes: %w", err)
	}

	var toDelete []string
	for _, row := range pipeRows {
		fullName := fmt.Sprintf("%s.%s.%s", row.DB, row.Schema, row.Name)
		parts := pipeNameToParts(fullName)

		for _, pipe := range currentPipes {
			if pipe.Catalog == row.DB && pipe.Schema == row.Schema && pipe.TableName == parts.TableName && pipe.Version != parts.Version {
				log.WithFields(log.Fields{
					"pipeName":        fullName,
					"currentVersion":  pipe.Version,
					"previousVersion": parts.Version,
				}).Info("snowpipe: cleaning up leftover pipe")
				toDelete = append(toDelete, fullName)
				break
			}
		}
	}

	for _, pipeName := range toDelete {
		if err := d.dropPipe(ctx, pipeName); err != nil {
			return err
		}
	}

	return nil
}

func (d *transactor) Destroy() {
	d.profiler.Stop()
	d.load.conn.Close()
	d.store.conn.Close()
	d.db.Close()
}

func logClusteringInfo(ctx context.Context, db *stdsql.DB, table string, keyExpr string) {
	if !log.IsLevelEnabled(log.DebugLevel) {
		return
	}

	var result stdsql.NullString
	query := fmt.Sprintf("SELECT SYSTEM$CLUSTERING_INFORMATION(%s, %s)", quoteLiteral(table), quoteLiteral(keyExpr))
	if err := db.QueryRowContext(ctx, query).Scan(&result); err != nil {
		log.WithFields(log.Fields{
			"table":          table,
			"clustering_key": keyExpr,
		}).WithError(err).Warn("could not fetch clustering information")
		return
	}

	if !result.Valid {
		return
	}

	var info struct {
		AverageDepth    float64 `json:"average_depth"`
		AverageOverlaps float64 `json:"average_overlaps"`
		TotalPartitions int64   `json:"total_partition_count"`
	}
	if err := json.Unmarshal([]byte(result.String), &info); err != nil {
		log.WithFields(log.Fields{
			"table": table,
			"raw":   result.String,
		}).WithError(err).Warn("could not parse clustering information")
		return
	}

	log.WithFields(log.Fields{
		"table":            table,
		"clustering_key":   keyExpr,
		"average_depth":    info.AverageDepth,
		"average_overlaps": info.AverageOverlaps,
		"total_partitions": info.TotalPartitions,
	}).Debug("clustering information")
}

// clusteringKeyExpr builds a Snowflake CLUSTER BY expression from the given
// collection field names by resolving each one to its quoted column identifier
// in the table.
func clusteringKeyExpr(table sql.Table, fieldNames []string) (string, error) {
	parts := make([]string, len(fieldNames))
	for i, name := range fieldNames {
		var ident string
		for _, col := range table.Columns() {
			if col.Field == name {
				ident = col.Identifier
				break
			}
		}
		if ident == "" {
			return "", fmt.Errorf("clustering column %q not found in materialized fields of %s", name, table.Identifier)
		}
		parts[i] = ident
	}
	return "(" + strings.Join(parts, ", ") + ")", nil
}

// queryCurrentClusterBy returns the current CLUSTER BY expression for a table,
// or an empty string if the table has no clustering key.
func queryCurrentClusterBy(ctx context.Context, db *stdsql.DB, schema, table string) (string, error) {
	// The pattern is escaped so that `_` and `%` in the table name match
	// literally, and the returned name is still compared exactly because
	// LIKE matches case-insensitively.
	var query = fmt.Sprintf("SHOW TABLES LIKE %s IN SCHEMA %s;", showLikeLiteral(table), quoteIdentifier(schema))

	type tableRow struct {
		Name      string            `db:"name"`
		ClusterBy stdsql.NullString `db:"cluster_by"`
	}

	var tableRows []tableRow
	var xdb = sqlx.NewDb(db, "snowflake").Unsafe()
	if err := xdb.SelectContext(ctx, &tableRows, query); err != nil {
		return "", fmt.Errorf("querying table clustering state: %w", err)
	}

	for _, row := range tableRows {
		if row.Name == table {
			return row.ClusterBy.String, nil
		}
	}
	return "", nil
}

// showLikeLiteral renders a name as the string literal of a SHOW ... LIKE
// pattern that matches only that name. Snowflake unescapes the literal before
// LIKE sees it, so the backslash that escapes a wildcard is itself escaped.
func showLikeLiteral(name string) string {
	return quoteLiteral(strings.NewReplacer(
		`\`, `\\`,
		`_`, `\_`,
		`%`, `\%`,
	).Replace(name))
}

func (d *transactor) syncClustering(ctx context.Context, bindings []sql.Table, open pm.Request_Open) error {
	for i, table := range bindings {
		var rc tableConfig
		if err := json.Unmarshal(open.Materialization.Bindings[i].ResourceConfigJson, &rc); err != nil {
			return fmt.Errorf("parsing resource config for %s: %w", table.Identifier, err)
		}

		fields := rc.ClusteringColumns()
		if len(fields) > 0 {
			keyExpr, err := clusteringKeyExpr(table, fields)
			if err != nil {
				return err
			}
			stmt := fmt.Sprintf("ALTER TABLE %s CLUSTER BY %s;", table.Identifier, keyExpr)
			if _, err := d.db.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("enabling clustering on %s: %w", table.Identifier, err)
			}
			log.WithFields(log.Fields{
				"table":          table.Identifier,
				"clustering_key": keyExpr,
			}).Info("enabled automatic clustering")
			d.bindings[i].clusteringExpr = keyExpr
		} else {
			loc := d.ep.Dialect.TableLocator(table.Path)
			currentClusterBy, err := queryCurrentClusterBy(ctx, d.db, loc.TableSchema, loc.TableName)
			if err != nil {
				log.WithFields(log.Fields{
					"table": table.Identifier,
				}).WithError(err).Warn("could not check current clustering state")
				continue
			}
			if currentClusterBy != "" {
				stmt := fmt.Sprintf("ALTER TABLE %s DROP CLUSTERING KEY;", table.Identifier)
				if _, err := d.db.ExecContext(ctx, stmt); err != nil {
					return fmt.Errorf("dropping clustering key on %s: %w", table.Identifier, err)
				}
				log.WithFields(log.Fields{
					"table":               table.Identifier,
					"previous_cluster_by": currentClusterBy,
				}).Info("dropped clustering key")
			}
		}
	}
	return nil
}

func (d *transactor) logAllClusteringInfo(ctx context.Context) {
	for _, b := range d.bindings {
		if b.clusteringExpr == "" {
			continue
		}
		logClusteringInfo(ctx, d.db, b.target.Identifier, b.clusteringExpr)
	}
}
