package connector

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	iam "github.com/estuary/connectors/go/auth/iam"
	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	"github.com/estuary/connectors/go/dbt"
	m "github.com/estuary/connectors/go/materialize"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/invopop/jsonschema"
	"github.com/jackc/pgx/v5"
	log "github.com/sirupsen/logrus"

	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	// As a very rough approximation, this will limit the amount of memory used for accumulating
	// batches of keys to load or documents to store based on the size of their packed tuples. As an
	// example, if documents average 2kb then a 10mb batch size will allow for ~5000 documents per
	// batch.
	batchBytesLimit = 10 * 1024 * 1024 // Bytes

	// Limit the maximum number of documents in a buffered batch as well since
	// very small documents (particularly keys to load) have a much higher ratio
	// of "overhead" to actual data size, and the batchBytesLimit alone may
	// result in excessive memory use.
	batchSizeLimit = 5000

	// Prevent queries from hanging forever, which we have commonly seen if the
	// destination database disk is full.
	queryTimeout = 1 * time.Hour
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"datetime_keys_as_string":          common.FlagEnabled,
	"retain_existing_data_on_backfill": common.FlagDisabled,
	"native_binary_column_type":        common.FlagEnabled,
	"enum":                             common.FlagEnabled,
	"jsonb":                            common.FlagEnabled,
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

func ctxWithQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, queryTimeout, errors.New("1 hour query timeout exceeded (is the database disk full?)"))
}

// ctxWithIdleQueryTimeout is ctxWithQueryTimeout for a query that streams its
// results: calling touch restarts the timeout, so a query that is slow but still
// returning rows is never cancelled.
func ctxWithIdleQueryTimeout(ctx context.Context, timeout time.Duration) (_ context.Context, touch func(), cancel func()) {
	ctx, cancelCause := context.WithCancelCause(ctx)
	var timer = time.AfterFunc(timeout, func() {
		cancelCause(fmt.Errorf("no query results for %s", timeout))
	})
	return ctx, func() { timer.Reset(timeout) }, func() { timer.Stop(); cancelCause(context.Canceled) }
}

// config represents the endpoint configuration for postgres.
type authType string

const (
	UserPassword authType = "UserPassword"
	GCPIAM       authType = "GCPIAM"
	AWSIAM       authType = "AWSIAM"
	AzureIAM     authType = "AzureIAM"
)

type userPassword struct {
	Password string `json:"password" jsonschema:"title=Password,description=Password for the specified database user." jsonschema_extras:"secret=true"`
}

type credentialConfig struct {
	AuthType authType `json:"auth_type"`

	userPassword
	iam.IAMConfig
}

func (credentialConfig) JSONSchema() *jsonschema.Schema {
	subSchemas := []schemagen.OneOfSubSchemaT{
		schemagen.OneOfSubSchema("Password", userPassword{}, string(UserPassword)),
	}
	subSchemas = append(subSchemas, (iam.IAMConfig{}).OneOfSubSchemas()...)

	schema := schemagen.OneOfSchema("Authentication", "", "auth_type", string(UserPassword), subSchemas...)

	return schema
}

type config struct {
	Address    string `json:"address" jsonschema:"title=Address,description=Host and port of the database (in the form of host[:port]). Port 5432 is used as the default if no specific port is provided." jsonschema_extras:"order=0"`
	User       string `json:"user" jsonschema:"title=User,description=Database user to connect as." jsonschema_extras:"order=1"`
	Password   string `json:"password,omitempty" jsonschema:"-"`
	Database   string `json:"database,omitempty" jsonschema:"title=Database,description=Name of the logical database to materialize to." jsonschema_extras:"order=2"`
	Schema     string `json:"schema,omitempty" jsonschema:"title=Database Schema,default=public,description=Database schema for bound collection tables (unless overridden within the binding resource configuration) as well as the flow_checkpoints_v1 metadata table" jsonschema_extras:"order=3"`
	HardDelete bool   `json:"hardDelete,omitempty" jsonschema:"title=Hard Delete,description=If this option is enabled items deleted in the source will also be deleted from the destination. By default is disabled and _meta/op in the destination will signify whether rows have been deleted (soft-delete).,default=false" jsonschema_extras:"order=4,nonsensitive=true"`

	Credentials *credentialConfig `json:"credentials" jsonschema_extras:"x-iam-auth=true,x-iam-azure-scope=https://ossrdbms-aad.database.windows.net/.default,order=5"`

	DBTJobTrigger dbt.JobConfig `json:"dbt_job_trigger,omitempty" jsonschema:"title=dbt Cloud Job Trigger,description=Trigger a dbt Job when new data is available"`

	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	NetworkTunnel *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your system through an SSH server that acts as a bastion host for your network."`
}

type advancedConfig struct {
	SSLMode        string `json:"sslmode,omitempty" jsonschema:"title=SSL Mode,description=Overrides SSL connection behavior by setting the 'sslmode' parameter.,enum=disable,enum=allow,enum=prefer,enum=require,enum=verify-ca,enum=verify-full"`
	NoFlowDocument bool   `json:"no_flow_document,omitempty" jsonschema:"title=Exclude Flow Document,description=When enabled the root document will not be required for standard updates.,default=false" jsonschema_extras:"nonsensitive=true"`
	FeatureFlags   string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (c config) DefaultNamespace() string {
	return c.Schema
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

// Validate the configuration.
func (c config) Validate() error {
	if c.Address == "" {
		return fmt.Errorf("missing 'address'")
	}
	if c.User == "" {
		return fmt.Errorf("missing 'user'")
	}

	if c.Credentials != nil {
		switch c.Credentials.AuthType {
		case UserPassword:
			if c.Credentials.Password == "" {
				return errors.New("missing 'password'")
			}
		default:
			if err := c.Credentials.ValidateIAM(); err != nil {
				return err
			}
		}
	} else {
		// Legacy validation for basic auth when credentials is not used
		if c.Password == "" {
			return fmt.Errorf("missing 'password'")
		}
	}

	if c.Advanced.SSLMode != "" {
		if !slices.Contains([]string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}, c.Advanced.SSLMode) {
			return fmt.Errorf("invalid 'sslmode' configuration: unknown setting %q", c.Advanced.SSLMode)
		}
	}

	if err := c.DBTJobTrigger.Validate(); err != nil {
		return err
	}

	// Connection poolers cause all sorts of problems with the materialization's
	// use of temporary tables and prepared statements, so the most common
	// addresses that use connection poolers are not allowed.
	if strings.HasSuffix(c.Address, ".pooler.supabase.com:6543") || strings.HasSuffix(c.Address, ".pooler.supabase.com") {
		return cerrors.NewUserError(nil, fmt.Sprintf("address must be a direct connection: address %q is using the Supabase connection pooler, consult go.estuary.dev/supabase-direct-address for details", c.Address))
	}

	return nil
}

// ToURI converts the Config to a DSN string.
func (c config) ToURI(ctx context.Context) (string, error) {
	var address = c.Address
	// If SSH Tunnel is configured, we are going to create a tunnel from localhost:5432
	// to address through the bastion server, so we use the tunnel's address
	if c.NetworkTunnel.InUse() {
		address = "localhost:5432"
	}

	address = ensurePort(address)

	var user = c.User
	var pass = c.Password
	if c.Credentials != nil {
		switch c.Credentials.AuthType {
		case UserPassword:
			pass = c.Credentials.Password
		case AWSIAM:
			credProvider, err := c.Credentials.AWSCredentialsProvider()
			if err != nil {
				return "", err
			}
			pass, err = auth.BuildAuthToken(
				ctx,
				ensurePort(c.Address),
				c.Credentials.AWSRegion,
				user,
				credProvider,
			)
			if err != nil {
				return "", fmt.Errorf("building AWS auth token: %w", err)
			}
		case GCPIAM:
			pass = c.Credentials.GoogleToken()
		case AzureIAM:
			pass = c.Credentials.AzureToken()
		}
	}

	var uri = url.URL{
		Scheme: "postgres",
		Host:   address,
		User:   url.UserPassword(user, pass),
	}
	if c.Database != "" {
		uri.Path = "/" + c.Database
	}
	var params = make(url.Values)
	// Set SSL mode - user configuration takes precedence, then cloud IAM defaults
	if c.Advanced.SSLMode != "" {
		params.Set("sslmode", c.Advanced.SSLMode)
	} else if c.Credentials != nil && (c.Credentials.AuthType == GCPIAM || c.Credentials.AuthType == AzureIAM) {
		// Enable SSL for cloud provider IAM connections by default when not explicitly set
		params.Set("sslmode", "require")
	}

	// Set a short keepalive interval to detect half-open connections more
	// quickly.  The default is OS specific, but is over 2 hours on many
	// systems.  This will detect within 120 + (30 * 6) = 5 minutes
	params.Set("tcp_keepalives_idle", "120")
	params.Set("tcp_keepalives_interval", "30")
	params.Set("tcp_keepalives_count", "6")
	uri.RawQuery = params.Encode()

	return uri.String(), nil
}

func ensurePort(addr string) string {
	// If the user did not specify a port, default to 5432 since that is almost always what is
	// desired. pgx ends up doing this anyway, and we also need it for cases where a network tunnel
	// is being used and the port is not set.
	if !strings.Contains(addr, ":") {
		addr = addr + ":5432"
	}

	return addr
}

type tableConfig struct {
	Table         string `json:"table" jsonschema:"title=Table,description=Name of the database table" jsonschema_extras:"x-collection-name=true"`
	Schema        string `json:"schema,omitempty" jsonschema:"title=Alternative Schema,description=Alternative schema for this table (optional)" jsonschema_extras:"x-schema-name=true"`
	AdditionalSql string `json:"additional_table_create_sql,omitempty" jsonschema:"title=Additional Table Create SQL,description=Additional SQL statement(s) to be run in the same transaction that creates the table." jsonschema_extras:"multiline=true"`
	Delta         bool   `json:"delta_updates,omitempty" jsonschema:"default=false,title=Delta Update,description=Should updates to this table be done via delta updates. Default is false." jsonschema_extras:"x-delta-updates=true,nonsensitive=true"`
}

func (c tableConfig) WithDefaults(cfg config) tableConfig {
	if c.Schema == "" {
		c.Schema = cfg.Schema
	}
	return c
}

// Validate the resource configuration.
func (r tableConfig) Validate() error {
	if r.Table == "" {
		return fmt.Errorf("missing table")
	}
	return nil
}

func (c tableConfig) Parameters() ([]string, bool, error) {
	var path []string
	if c.Schema != "" {
		path = []string{c.Schema, c.Table}
	} else {
		path = []string{c.Table}
	}
	return path, c.Delta, nil
}

func NewDriver() *sql.Driver[config, tableConfig] {
	return &sql.Driver[config, tableConfig]{
		DocumentationURL: "https://go.estuary.dev/materialize-postgresql",
		StartTunnel: func(ctx context.Context, cfg config) error {

			// If SSH Endpoint is configured, then try to start a tunnel before establishing connections
			if cfg.NetworkTunnel.InUse() {
				// FIXME/question: do we need to shut down the tunnel manually if it is a child process?
				// at the moment tunnel.Stop is not being called anywhere, but if the connector shuts down, the child process also shuts down.
				if _, err := cfg.NetworkTunnel.Start(ctx, ensurePort(cfg.Address), "5432"); err != nil {
					return err
				}
			}

			return nil
		},
		NewEndpoint: func(ctx context.Context, cfg config, featureFlags map[string]bool) (*sql.Endpoint[config], error) {
			log.WithFields(log.Fields{
				"database": cfg.Database,
				"address":  cfg.Address,
				"user":     cfg.User,
			}).Info("opening database")

			var metaBase sql.TablePath
			if cfg.Schema != "" {
				metaBase = append(metaBase, cfg.Schema)
			}

			// Create dialect with feature flags
			dialect := createPgDialect(featureFlags)
			templates := renderTemplates(dialect)

			return &sql.Endpoint[config]{
				Config:              cfg,
				Dialect:             dialect,
				MetaCheckpoints:     sql.FlowCheckpointsTable(metaBase),
				NewClient:           newClient,
				CreateTableTemplate: templates.createTargetTable,
				NewTransactor:       newTransactor,
				ConcurrentApply:     false,
				NoFlowDocument:      cfg.Advanced.NoFlowDocument,
				MultiShard:          false,
				Options: m.MaterializeOptions{
					DBTJobTrigger: &cfg.DBTJobTrigger,
				},
			}, nil
		},
		PreReqs: preReqs,
	}
}

var _ m.Transactor = (*transactor)(nil)

type transactor struct {
	cfg       config
	templates templates

	// Variables exclusively used by Load.
	load struct {
		// Each connection has every binding's temporary table.
		conns    []*pgx.Conn
		connOf   []int // The connection that each binding loads on.
		unionSQL string
		tableSQL []string // Creates each binding's temporary table.
	}
	// Variables exclusively used by Store.
	store struct {
		conn  *pgx.Conn
		fence sql.Fence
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

	// Create templates using the dialect from the endpoint (which already has feature flags)
	templates := renderTemplates(ep.Dialect)

	var d = &transactor{
		cfg:                    cfg,
		templates:              templates,
		be:                     be,
		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}
	d.store.fence = fence

	// Establish connections.
	var err error
	var uri string
	if uri, err = cfg.ToURI(ctx); err != nil {
		return nil, fmt.Errorf("building connection URI: %w", err)
	}
	var loadConns int
	loadConns, d.load.connOf = sql.LoadConnections(bindings, maxConcurrentLoads)
	for range loadConns {
		conn, err := pgx.Connect(ctx, uri)
		if err != nil {
			return nil, fmt.Errorf("load pgx.Connect: %w", err)
		} else if _, err := conn.Exec(ctx, "set statement_timeout = 0;"); err != nil {
			return nil, fmt.Errorf("load set statement_timeout: %w", err)
		}
		d.load.conns = append(d.load.conns, conn)
	}
	if d.store.conn, err = pgx.Connect(ctx, uri); err != nil {
		return nil, fmt.Errorf("store pgx.Connect: %w", err)
	}

	// Override statement_timeout with a session-level setting to never timeout
	// statements.
	if _, err := d.store.conn.Exec(ctx, "set statement_timeout = 0;"); err != nil {
		return nil, fmt.Errorf("store set statement_timeout: %w", err)
	}

	for _, binding := range bindings {
		if err = d.addBinding(ctx, binding, is); err != nil {
			return nil, fmt.Errorf("addBinding of %s: %w", binding.Path, err)
		}
	}

	// Build a query which unions the results of each load subquery.
	var subqueries []string
	for _, b := range d.bindings {
		subqueries = append(subqueries, b.loadQuerySQL)
	}
	d.load.unionSQL = strings.Join(subqueries, "\nUNION ALL\n") + ";"

	return d, nil
}

type binding struct {
	target            sql.Table
	nullFieldsToStrip []string
	loadInsertSQL     string
	storeUpdateSQL    string
	storeInsertSQL    string
	deleteQuerySQL    string
	loadQuerySQL      string
	// inferredDeletesSQL deletes the rows published before a boundary, or with
	// soft deletes marks them deleted. It is empty when inferredDeletesReason
	// says why the binding can't apply inferred deletes.
	inferredDeletesSQL    string
	inferredDeletesReason error
}

func (t *transactor) addBinding(ctx context.Context, target sql.Table, is *boilerplate.InfoSchema) error {
	var b = &binding{target: target}

	if t.cfg.Advanced.NoFlowDocument {
		b.nullFieldsToStrip = target.NullablePropertiesToStrip()
	}

	// Choose the appropriate load query template based on configuration
	var loadQueryTemplate *template.Template
	if t.cfg.Advanced.NoFlowDocument {
		loadQueryTemplate = t.templates.loadQueryNoFlowDocument
	} else {
		loadQueryTemplate = t.templates.loadQuery
	}

	for _, m := range []struct {
		sql *string
		tpl *template.Template
	}{
		{&b.loadInsertSQL, t.templates.loadInsert},
		{&b.storeInsertSQL, t.templates.storeInsert},
		{&b.storeUpdateSQL, t.templates.storeUpdate},
		{&b.deleteQuerySQL, t.templates.deleteQuery},
		{&b.loadQuerySQL, loadQueryTemplate},
	} {
		var err error
		if *m.sql, err = sql.RenderTableTemplate(target, m.tpl); err != nil {
			return err
		}
	}

	b.inferredDeletesSQL, b.inferredDeletesReason = setupInferredDeletes(target, t.cfg.HardDelete)

	t.bindings = append(t.bindings, b)

	// Create a binding-scoped temporary table for staged keys to load.
	input := loadTableColumns{Binding: b.target.Binding}
	for _, k := range b.target.Keys {
		existing := is.GetResource(target.Path).GetField(k.Field)
		input.Keys = append(input.Keys, loadTableKey{
			Identifier: k.Identifier,
			DDL:        existing.Type + " NOT NULL", // nullable key fields are not allowed
		})
	}

	var w strings.Builder
	if err := t.templates.createLoadTable.Execute(&w, &input); err != nil {
		return fmt.Errorf("executing createLoadTable template: %w", err)
	}
	for _, conn := range t.load.conns {
		if _, err := conn.Exec(ctx, w.String()); err != nil {
			return fmt.Errorf("Exec(%s): %w", w.String(), err)
		}
	}
	t.load.tableSQL = append(t.load.tableSQL, w.String())

	return nil
}

// setupInferredDeletes returns the statement that removes the rows of target
// published before the boundary bound as $1: deleting them, or with soft
// deletes setting their _meta/op to 'd'. Rows already marked 'd' are left
// alone, so they aren't rewritten or counted again by later backfills. If
// target can't apply inferred deletes, it returns the reason instead.
func setupInferredDeletes(target sql.Table, hardDelete bool) (string, error) {
	published, err := target.PublishedAtColumn()
	if err != nil {
		return "", err
	}
	// With castToString the column holds text.
	if published.BareDDL != timestampDDL {
		return "", fmt.Errorf("column %s is not a %s", published.Identifier, timestampDDL)
	}
	if hardDelete {
		return fmt.Sprintf("DELETE FROM %s WHERE %s < $1;", target.Identifier, published.Identifier), nil
	}
	op, err := target.MetaOpColumn()
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s < $1 AND %s IS DISTINCT FROM 'd';",
		target.Identifier, op.Identifier, published.Identifier, op.Identifier), nil
}

func (t *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return t.store.fence.Checkpoint, nil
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

func (d *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	var ctx = it.Context()

	// A postgres transaction is not initialized unless there are keys to load
	// for this Flow transaction.
	var txns = make([]pgx.Tx, len(d.load.conns))
	var batches = make([]pgx.Batch, len(d.load.conns))
	var batchBytes = make([]int, len(d.load.conns))
	for it.Next() {
		var i = d.load.connOf[it.Binding]
		if txns[i] == nil {
			// Use a read-only "load" transaction, which will automatically
			// truncate the temporary key staging tables on commit.
			if err := d.reconnect(ctx, &d.load.conns[i], d.load.tableSQL...); err != nil {
				return err
			}
			var err error
			txns[i], err = d.load.conns[i].BeginTx(ctx, pgx.TxOptions{})
			if err != nil {
				return fmt.Errorf("DB.BeginTx: %w", err)
			}
			defer txns[i].Rollback(ctx)
		}

		// This assumes that the length of the packed key is at least proportional to the amount of
		// memory it will occupy when populated buffered in a pgx.Batch.
		batchBytes[i] += len(it.PackedKey)

		var b = d.bindings[it.Binding]

		if converted, err := b.target.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else {
			batches[i].Queue(b.loadInsertSQL, converted...)
		}

		if batchBytes[i] >= batchBytesLimit || batches[i].Len() > batchSizeLimit {
			if _, err := sendBatch(ctx, txns[i], &batches[i]); err != nil {
				return fmt.Errorf("sending load batch: %w", err)
			}
			batchBytes[i] = 0
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	// Send any remaining keys for this load.
	var loads []pgx.Tx
	for i, txn := range txns {
		if txn == nil {
			continue // no keys to load
		} else if _, err := sendBatch(ctx, txn, &batches[i]); err != nil {
			return fmt.Errorf("sending final load batch: %w", err)
		}
		loads = append(loads, txn)
	}

	return m.EvaluateLoadsConcurrently(it, d.be, maxConcurrentLoads, loads, loaded, d.loadDocuments)
}

// maxConcurrentLoads is how many connections evaluate loads at once.
const maxConcurrentLoads = 4

// loadDocuments passes the documents matching the load keys staged in txn to
// loaded.
func (d *transactor) loadDocuments(ctx context.Context, txn pgx.Tx, loaded func(int, json.RawMessage) error) error {
	// Issue a union join of the target tables and their (now staged) load keys,
	// and send results to the |loaded| callback.
	loadCtx, touch, cancel := ctxWithIdleQueryTimeout(ctx, queryTimeout)
	defer cancel()

	rows, err := txn.Query(loadCtx, d.load.unionSQL)
	if err != nil {
		return fmt.Errorf("querying Load documents: %w", errors.Join(err, context.Cause(loadCtx)))
	}
	defer rows.Close()

	for rows.Next() {
		touch()
		var binding int
		var document json.RawMessage

		if err = rows.Scan(&binding, &document); err != nil {
			return fmt.Errorf("scanning Load document: %w", err)
		}

		doc := json.RawMessage(document)
		if b := d.bindings[binding]; len(b.nullFieldsToStrip) > 0 {
			if doc, err = sql.StripNullFields(doc, b.nullFieldsToStrip); err != nil {
				return fmt.Errorf("stripping null fields: %w", err)
			}
		}
		if err = loaded(binding, doc); err != nil {
			return err
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads: %w", errors.Join(err, context.Cause(loadCtx)))
	} else if err = txn.Commit(ctx); err != nil {
		return fmt.Errorf("committing Load transaction: %w", err)
	}

	return nil
}

// TxDefuser.MaybeRollback calls Rollback on a Tx, unless Defuse has previously
// been called.
type TxDefuser struct {
	defused bool
	txn     pgx.Tx
}

func NewTxDefuser(txn pgx.Tx) *TxDefuser {
	return &TxDefuser{
		defused: false,
		txn:     txn,
	}
}

func (t *TxDefuser) MaybeRollback() {
	if t.defused {
		return
	}
	t.txn.Rollback(context.Background())
}

func (t *TxDefuser) Defuse() {
	t.defused = true
}

func (d *transactor) Store(it *m.StoreIterator) (_ m.StartCommitFunc, err error) {
	ctx := it.Context()
	if err := d.reconnect(ctx, &d.store.conn); err != nil {
		return nil, err
	}
	txn, err := d.store.conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("DB.BeginTx: %w", err)
	}
	// All transactions must be complete before closing the database.  This
	// handles the case of both an error or a panic occurring.
	defuser := NewTxDefuser(txn)
	defer defuser.MaybeRollback()

	var batch pgx.Batch
	var batchBindings []int // Binding of each queued statement, parallel to batch.
	batchBytes := 0

	var round = it.Round
	var inferredDeletes = d.inferredDeletes
	var rowsAffected = make([]int64, len(d.bindings))
	var stored = make([]bool, len(d.bindings))
	countRows := func(rows []int64) {
		for i, n := range rows {
			rowsAffected[batchBindings[i]] += n
		}
		batchBindings = batchBindings[:0]
	}

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(d.cfg.HardDelete) {
		var b = d.bindings[it.Binding]
		batchBindings = append(batchBindings, it.Binding)
		stored[it.Binding] = true

		if it.Delete && d.cfg.HardDelete {
			if converted, err := b.target.ConvertKey(it.Key); err != nil {
				return nil, fmt.Errorf("converting delete keys: %w", err)
			} else {
				batch.Queue(b.deleteQuerySQL, converted...)
			}

			batchBytes += len(it.PackedKey)
		} else {
			// Similar to the accounting in (*transactor).Store, this assumes that lengths of packed
			// tuples & the document JSON are proportional to the size of the item in the batch.
			batchBytes += len(it.PackedKey) + len(it.PackedValues) + len(it.RawJSON)

			if converted, err := b.target.ConvertAll(it.Key, it.Values, it.RawJSON); err != nil {
				return nil, fmt.Errorf("converting store parameters: %w", err)
			} else if it.Exists {
				batch.Queue(b.storeUpdateSQL, converted...)
			} else {
				batch.Queue(b.storeInsertSQL, converted...)
			}
		}

		if batchBytes >= batchBytesLimit || batch.Len() > batchSizeLimit {
			if rows, err := sendBatch(ctx, txn, &batch); err != nil {
				return nil, fmt.Errorf("sending store batch: %w", err)
			} else {
				countRows(rows)
			}
			batchBytes = 0
		}
	}

	defuser.Defuse()
	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		defer txn.Rollback(ctx)

		var err error
		if d.store.fence.Checkpoint, err = runtimeCheckpoint.Marshal(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("marshalling checkpoint: %w", err))
		}

		var fenceUpdate strings.Builder
		if err := d.templates.updateFence.Execute(&fenceUpdate, d.store.fence); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("evaluating fence template: %w", err))
		}

		// Add the update to the fence as the last statement in the batch. It is
		// parameterized so that Postgres' pg_stat_statements collapses every
		// commit into a single normalized entry rather than one per checkpoint.
		batch.Queue(fenceUpdate.String(), fenceUpdateArgs(d.store.fence)...)

		results := txn.SendBatch(ctx, &batch)

		// Execute all remaining doc inserts & updates.
		for i := 0; i < batch.Len()-1; i++ {
			if tag, err := results.Exec(); err != nil {
				return nil, m.FinishedOperation(fmt.Errorf("store at index %d: %w", i, err))
			} else {
				rowsAffected[batchBindings[i]] += tag.RowsAffected()
			}
		}

		// The fence update is always the last operation in the batch. A single
		// affected row confirms this instance still owns the fence; anything
		// else means we were fenced off by another instance.
		if tag, err := results.Exec(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("updating flow checkpoint: %w", err))
		} else if tag.RowsAffected() != 1 {
			return nil, m.FinishedOperation(fmt.Errorf("this instance was fenced off by another"))
		} else if err = results.Close(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("results.Close(): %w", err))
		}

		// Inferred deletes run after the stores, because a store of an existing
		// row is an UPDATE that would match nothing if its row were already
		// deleted.
		var inferredDeleted = make(map[int]int64, len(inferredDeletes))
		for binding, boundary := range inferredDeletes {
			var b = d.bindings[binding]
			if tag, err := txn.Exec(ctx, b.inferredDeletesSQL, boundary); err != nil {
				return nil, m.FinishedOperation(fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err))
			} else {
				inferredDeleted[binding] = tag.RowsAffected()
				boilerplate.LogInferredDeletes(map[string]any{
					"table":    b.target.Identifier,
					"boundary": boundary,
				}, tag.RowsAffected(), d.cfg.HardDelete)
			}
		}

		for i, b := range d.bindings {
			var stats = m.TotalRowStats(rowsAffected[i])
			if n, ok := inferredDeleted[i]; ok {
				stats = stats.WithTruncated(n)
			} else if !stored[i] {
				continue
			}
			d.be.ReportRowStats(round, b.target.Path, stats)
		}

		commitCtx, cancel := ctxWithQueryTimeout(ctx)
		defer cancel()
		if err := txn.Commit(commitCtx); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("committing Store transaction: %w", err))
		}

		return nil, nil
	}, nil
}

// fenceUpdateArgs returns the positional bind parameters ($1..$5) for the
// parameterized updateFence statement, in the order the template references
// them. The checkpoint is stored as standard base64 text, matching how
// installFence writes it.
func fenceUpdateArgs(fence sql.Fence) []any {
	return []any{
		base64.StdEncoding.EncodeToString(fence.Checkpoint),
		fence.Materialization.String(),
		fence.KeyBegin,
		fence.KeyEnd,
		fence.Fence,
	}
}

// reconnect replaces *conn when the server no longer answers on it, and runs
// setup on the new connection.
func (d *transactor) reconnect(ctx context.Context, conn **pgx.Conn, setup ...string) error {
	var pingErr = (*conn).Ping(ctx)
	if pingErr == nil {
		return nil
	}
	log.WithError(pingErr).Info("reconnecting because the connection to the database was lost")

	// The URI is built anew because IAM tokens expire.
	uri, err := d.cfg.ToURI(ctx)
	if err != nil {
		return fmt.Errorf("building connection URI: %w", err)
	}
	newConn, err := pgx.Connect(ctx, uri)
	if err != nil {
		return fmt.Errorf("reconnecting after %q: %w", pingErr, err)
	}
	for _, stmt := range append([]string{"set statement_timeout = 0;"}, setup...) {
		if _, err := newConn.Exec(ctx, stmt); err != nil {
			newConn.Close(ctx)
			return fmt.Errorf("Exec(%s): %w", stmt, err)
		}
	}
	(*conn).Close(ctx)
	*conn = newConn
	return nil
}

func (d *transactor) Destroy() {
	for _, conn := range d.load.conns {
		conn.Close(context.Background())
	}
	d.store.conn.Close(context.Background())
}

// Send a single batch of queries with the given transaction, returning the rows affected by each
// statement in order. The batch is zero'd upon completion.
func sendBatch(ctx context.Context, txn pgx.Tx, batch *pgx.Batch) ([]int64, error) {
	ctx, cancel := ctxWithQueryTimeout(ctx)
	defer cancel()

	results := txn.SendBatch(ctx, batch)
	rows := make([]int64, 0, batch.Len())
	for i := range batch.Len() {
		if tag, err := results.Exec(); err != nil {
			return nil, fmt.Errorf("exec at index %d: %w", i, err)
		} else {
			rows = append(rows, tag.RowsAffected())
		}
	}
	if err := results.Close(); err != nil {
		return nil, fmt.Errorf("closing batch: %w", err)
	}

	var newBatch pgx.Batch
	*batch = newBatch

	return rows, nil
}
