package connector

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/estuary/connectors/go/common"
	"github.com/estuary/connectors/go/dbt"
	m "github.com/estuary/connectors/go/materialize"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	"github.com/estuary/connectors/go/schedule"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	mysql "github.com/go-sql-driver/mysql"
	log "github.com/sirupsen/logrus"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"datetime_keys_as_string":          common.FlagEnabled,
	"retain_existing_data_on_backfill": common.FlagDisabled,
	"native_binary_column_type":        common.FlagEnabled,
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

// config represents the endpoint configuration for mysql.
type config struct {
	Address    string `json:"address" jsonschema:"title=Address,description=Host and port of the database (in the form of host[:port]). Port 3306 is used as the default if no specific port is provided." jsonschema_extras:"order=0"`
	User       string `json:"user" jsonschema:"title=User,description=Database user to connect as." jsonschema_extras:"order=1"`
	Password   string `json:"password" jsonschema:"title=Password,description=Password for the specified database user." jsonschema_extras:"secret=true,order=2"`
	Database   string `json:"database" jsonschema:"title=Database,description=Name of the logical database to materialize to." jsonschema_extras:"order=3"`
	Timezone   string `json:"timezone,omitempty" jsonschema:"title=Timezone,description=Timezone to use when materializing datetime columns. Should normally be left blank to use the database's 'time_zone' system variable. Only required if the 'time_zone' system variable cannot be read. Must be a valid IANA time zone name or +HH:MM offset. Takes precedence over the 'time_zone' system variable if both are set." jsonschema_extras:"order=4,nonsensitive=true"`
	HardDelete bool   `json:"hardDelete,omitempty" jsonschema:"title=Hard Delete,description=If this option is enabled items deleted in the source will also be deleted from the destination. By default is disabled and _meta/op in the destination will signify whether rows have been deleted (soft-delete).,default=false" jsonschema_extras:"order=5,nonsensitive=true"`

	DBTJobTrigger dbt.JobConfig `json:"dbt_job_trigger,omitempty" jsonschema:"title=dbt Cloud Job Trigger,description=Trigger a dbt Job when new data is available"`

	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	NetworkTunnel *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your system through an SSH server that acts as a bastion host for your network."`
}

type advancedConfig struct {
	SSLMode string `json:"sslmode,omitempty" jsonschema:"title=SSL Mode,description=Overrides SSL connection behavior by setting the 'sslmode' parameter.,enum=disabled,enum=preferred,enum=required,enum=verify_ca,enum=verify_identity"`

	SSLServerCA   string `json:"ssl_server_ca,omitempty" jsonschema:"title=SSL Server CA,description=Optional server certificate authority to use when connecting with custom SSL mode." jsonschema_extras:"secret=true,multiline=true"`
	SSLClientCert string `json:"ssl_client_cert,omitempty" jsonschema:"title=SSL Client Certificate,description=Optional client certificate to use when connecting with custom SSL mode." jsonschema_extras:"secret=true,multiline=true"`
	SSLClientKey  string `json:"ssl_client_key,omitempty" jsonschema:"title=SSL Client Key,description=Optional client key to use when connecting with custom SSL mode." jsonschema_extras:"secret=true,multiline=true"`

	NoFlowDocument bool   `json:"no_flow_document,omitempty" jsonschema:"title=Exclude Flow Document,description=When enabled the root document will not be required for standard updates.,default=false" jsonschema_extras:"nonsensitive=true"`
	FeatureFlags   string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (c config) Validate() error {
	var requiredProperties = [][]string{
		{"address", c.Address},
		{"user", c.User},
		{"password", c.Password},
		{"database", c.Database},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if c.Timezone != "" {
		if _, err := schedule.ParseTimezone(c.Timezone); err != nil {
			return err
		}
	}

	if c.Advanced.SSLMode != "" {
		if !slices.Contains([]string{"disabled", "preferred", "required", "verify_ca", "verify_identity"}, c.Advanced.SSLMode) {
			return fmt.Errorf("invalid 'sslmode' configuration: unknown setting %q", c.Advanced.SSLMode)
		}
	}

	if (c.Advanced.SSLMode == "verify_ca" || c.Advanced.SSLMode == "verify_identity") && c.Advanced.SSLServerCA == "" {
		return fmt.Errorf("ssl_server_ca is required when using `verify_ca` and `verify_identity` modes")
	}

	if err := c.DBTJobTrigger.Validate(); err != nil {
		return err
	}

	return nil
}

func (c config) DefaultNamespace() string {
	return ""
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

const customSSLConfigName = "custom"

func registerCustomSSL(c config) error {
	// Use the provided Server CA to create a root cert pool
	var rootCertPool = x509.NewCertPool()
	var rawServerCert = []byte(c.Advanced.SSLServerCA)
	if ok := rootCertPool.AppendCertsFromPEM(rawServerCert); !ok {
		return fmt.Errorf("failed to append PEM, this usually means the PEM is not correctly formatted")
	}

	// By default, Go's tls implementation verifies both the validity of the
	// server certificate against the CA, and the hostname

	// In case of `verify_ca`, we want to verify the server certificate
	// against the given Server CA, but we do not want to verify the identity of
	// the server (the hostname). This is useful when connecting to an IP address
	// So we mark the request as `insecure`, and provide our own implementation
	// for verifying the server cert against the provided server CA
	var insecure = c.Advanced.SSLMode == "verify_ca"
	var customVerify func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error

	if c.Advanced.SSLMode == "verify_ca" {
		customVerify = func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
			opts := x509.VerifyOptions{
				Roots: rootCertPool,
			}
			for _, rawCert := range rawCerts {
				cert, _ := x509.ParseCertificate(rawCert)
				if _, err := cert.Verify(opts); err != nil {
					return err
				}
			}
			return nil
		}
	}

	var customClientCerts []tls.Certificate
	if c.Advanced.SSLClientCert != "" {
		var rawClientCert = []byte(c.Advanced.SSLClientCert)
		var rawClientKey = []byte(c.Advanced.SSLClientKey)
		certs, err := tls.X509KeyPair(rawClientCert, rawClientKey)
		if err != nil {
			return fmt.Errorf("creating certificate from provided input: %w", err)
		}

		customClientCerts = []tls.Certificate{certs}
	}

	mysql.RegisterTLSConfig(customSSLConfigName, &tls.Config{
		RootCAs:               rootCertPool,
		Certificates:          customClientCerts,
		InsecureSkipVerify:    insecure,
		VerifyPeerCertificate: customVerify,
	})

	return nil
}

// ToURI converts the Config to a DSN string.
func (c config) ToURI() string {
	var address = c.Address
	// If SSH Tunnel is configured, we are going to create a tunnel from localhost:3306
	// to address through the bastion server, so we use the tunnel's address
	if c.NetworkTunnel.InUse() {
		address = "localhost:3306"
	}

	// If the user did not specify a port (or no network tunnel is being used), default to port
	// 3306
	if !strings.Contains(address, ":") {
		address = address + ":3306"
	}

	mysqlCfg := mysql.NewConfig()
	mysqlCfg.Net = "tcp"
	mysqlCfg.Addr = address
	mysqlCfg.User = c.User
	mysqlCfg.Passwd = c.Password
	mysqlCfg.DBName = c.Database
	mysqlCfg.ClientFoundRows = true
	mysqlCfg.MultiStatements = true

	if c.Advanced.SSLMode != "" {
		// see https://pkg.go.dev/github.com/go-sql-driver/mysql#section-readme
		var tlsConfigMap = map[string]string{
			"required":        "skip-verify",
			"disabled":        "false",
			"preferred":       "preferred",
			"verify_ca":       "custom",
			"verify_identity": "custom",
		}

		mysqlCfg.TLSConfig = tlsConfigMap[c.Advanced.SSLMode]
	}

	mysqlCfg.ConnectionAttributes = "program_name:Estuary materialize-mysql"

	return mysqlCfg.FormatDSN()
}

type tableConfig struct {
	Table         string `json:"table" jsonschema:"title=Table,description=Name of the database table" jsonschema_extras:"x-collection-name=true"`
	AdditionalSql string `json:"additional_table_create_sql,omitempty" jsonschema:"title=Additional Table Create SQL,description=Additional SQL statement(s) to be run after the table is created." jsonschema_extras:"multiline=true"`
	Delta         bool   `json:"delta_updates,omitempty" jsonschema:"default=false,title=Delta Update,description=Should updates to this table be done via delta updates. Default is false." jsonschema_extras:"x-delta-updates=true,nonsensitive=true"`
}

func (r tableConfig) Validate() error {
	if r.Table == "" {
		return fmt.Errorf("missing table")
	}
	return nil
}

func (r tableConfig) WithDefaults(cfg config) tableConfig {
	return r
}

func (r tableConfig) Parameters() ([]string, bool, error) {
	return []string{translateFlowIdentifier(r.Table)}, r.Delta, nil
}

func NewDriver() *sql.Driver[config, tableConfig] {
	return &sql.Driver[config, tableConfig]{
		DocumentationURL: "https://go.estuary.dev/materialize-mysql",
		StartTunnel: func(ctx context.Context, cfg config) error {
			// If SSH Endpoint is configured, then try to start a tunnel before establishing connections
			if cfg.NetworkTunnel.InUse() {
				// FIXME/question: do we need to shut down the tunnel manually if it is a child process?
				// at the moment tunnel.Stop is not being called anywhere, but if the connector shuts down, the child process also shuts down.
				if _, err := cfg.NetworkTunnel.Start(ctx, cfg.Address, "3306"); err != nil {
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

			if cfg.Advanced.SSLMode == "verify_ca" || cfg.Advanced.SSLMode == "verify_identity" {
				if err := registerCustomSSL(cfg); err != nil {
					return nil, fmt.Errorf("error registering custom ssl: %w", err)
				}
			}

			db, err := stdsql.Open("mysql", cfg.ToURI())
			if err != nil {
				return nil, fmt.Errorf("opening database: %w", err)
			}

			conn, err := db.Conn(ctx)
			if err != nil {
				return nil, fmt.Errorf("could not create a connection to database %q at %q: %w", cfg.Database, cfg.Address, err)
			}

			var product string
			if product, err = queryDatabaseProduct(ctx, conn); err != nil {
				return nil, err
			}

			var tzLocation *time.Location
			if cfg.Timezone != "" {
				// The user-entered timezone value is verified to parse without error in (*Config).Validate,
				// so this parsing is not expected to fail.
				var err error
				tzLocation, err = schedule.ParseTimezone(cfg.Timezone)
				if err != nil {
					return nil, fmt.Errorf("invalid config timezone: %w", err)
				}
				log.WithFields(log.Fields{
					"tzName": cfg.Timezone,
					"loc":    tzLocation.String(),
				}).Debug("using datetime location from config")
			} else {
				// Infer the location in which captured DATETIME values will be interpreted from the system
				// variable 'time_zone' if it is set on the database.
				var tzName string
				if tzName, err = queryTimeZone(ctx, conn, product); err == nil {
					if tzLocation, err = schedule.ParseTimezone(tzName); err == nil {
						log.WithFields(log.Fields{
							"tzName": tzName,
							"loc":    tzLocation.String(),
						}).Debug("using datetime location queried from database")
					}
				}

				if tzLocation == nil {
					log.WithField("error", err).Error("could not determine database timezone")
					return nil, fmt.Errorf("unable to determine database timezone and no timezone in materialization configuration. A timezone is required for mysql materializations to avoid ambiguity about date-time and time fields")
				}
			}

			var dialect = mysqlDialect(tzLocation, cfg.Database, product, featureFlags)
			var templates = renderTemplates(dialect, product)

			return &sql.Endpoint[config]{
				Config:              cfg,
				Dialect:             dialect,
				MetaCheckpoints:     sql.FlowCheckpointsTable(nil),
				NewClient:           prepareNewClient(tzLocation),
				CreateTableTemplate: templates.createTargetTable,
				NewTransactor:       prepareNewTransactor(templates, product, tzLocation),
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

// queryDatabaseFlavor examines the server version string to figure out what product
// we're talking to
func queryDatabaseProduct(ctx context.Context, conn *stdsql.Conn) (string, error) {
	var rawVersionString string
	var rawVersionComment string
	var row = conn.QueryRowContext(ctx, `SELECT @@GLOBAL.version;`)
	if err := row.Err(); err != nil {
		return "", fmt.Errorf("unable to query database version: %w", err)
	} else if err := row.Scan(&rawVersionString); err != nil {
		return "", fmt.Errorf("unable to query database version: malformed response")
	}

	row = conn.QueryRowContext(ctx, `SELECT @@GLOBAL.version_comment;`)
	if err := row.Err(); err != nil {
		return "", fmt.Errorf("unable to query database version: %w", err)
	} else if err := row.Scan(&rawVersionComment); err != nil {
		return "", fmt.Errorf("unable to query database version: malformed response")
	}

	var product = "mysql"

	if strings.Contains(strings.ToLower(rawVersionString), "mariadb") {
		product = "mariadb"
	} else if strings.Contains(strings.ToLower(rawVersionComment), "singlestoredb") {
		product = "singlestore"
	}

	log.WithFields(log.Fields{
		"version": rawVersionString,
		"product": product,
	}).Info("queried database version")

	return product, nil
}

var errDatabaseTimezoneUnknown = errors.New("system variable 'time_zone' or timezone from capture configuration must contain a valid IANA time zone name or +HH:MM offset")

func queryTimeZone(ctx context.Context, conn *stdsql.Conn, product string) (string, error) {
	var row = conn.QueryRowContext(ctx, `SELECT @@GLOBAL.time_zone;`)
	var tzName string
	if err := row.Scan(&tzName); err != nil {
		return "", fmt.Errorf("error reading 'time_zone' system variable: %w", err)
	}

	if tzName == "SYSTEM" {
		if product == "singlestore" {
			row = conn.QueryRowContext(ctx, `SELECT @@SYSTEM_TIME_ZONE;`)
			if err := row.Scan(&tzName); err != nil {
				return "", fmt.Errorf("error reading 'time_zone' system variable: %w", err)
			}
		} else {
			return "", errDatabaseTimezoneUnknown
		}
	}

	log.WithField("time_zone", tzName).Debug("queried time_zone system variable")

	return tzName, nil
}

var _ m.Transactor = (*transactor)(nil)

type transactor struct {
	cfg config

	product string

	dialect   sql.Dialect
	templates templates
	// Variables exclusively used by Load.
	load struct {
		// Each connection has every binding's temporary table.
		conns    []*stdsql.Conn
		connOf   []int // The connection that each binding loads on.
		unionSQL string
		infile   *infile
	}
	// Variables exclusively used by Store.
	store struct {
		conn         *stdsql.Conn
		fence        sql.Fence
		insertInfile *infile
		updateInfile *infile
		deleteInfile *infile
	}
	bindings []*binding
	be       *m.BindingEvents
	// tzLocation is the zone of the wall-clock times stored in DATETIME
	// columns.
	tzLocation *time.Location
	// inferredDeletesEnabled permits deleting the rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for deletion in this transaction's commit.
	inferredDeletes map[int]time.Time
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

// inferredDeletesBefore returns the DATETIME literal below which a stored
// flow_published_at belongs to a document published before boundary. The
// literal is floored to the column's precision, because the column may round
// a stored value up to the next unit.
func inferredDeletesBefore(boundary time.Time, loc *time.Location, precision time.Duration) string {
	return boundary.Truncate(precision).In(loc).Format(datetimeLayout)
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func prepareNewTransactor(
	templates templates,
	product string,
	tzLocation *time.Location,
) func(context.Context, string, map[string]bool, *sql.Endpoint[config], sql.Fence, []sql.Table, pm.Request_Open, *boilerplate.InfoSchema, *m.BindingEvents) (m.Transactor, error) {
	return func(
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
		var d = &transactor{
			dialect:                ep.Dialect,
			templates:              templates,
			cfg:                    cfg,
			be:                     be,
			product:                product,
			tzLocation:             tzLocation,
			inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
		}
		d.store.fence = fence

		// Establish connections.
		db, err := stdsql.Open("mysql", cfg.ToURI())
		if err != nil {
			return nil, fmt.Errorf("load sql.Open: %w", err)
		}
		var loadConns int
		loadConns, d.load.connOf = sql.LoadConnections(bindings, maxConcurrentLoads)
		for range loadConns {
			conn, err := db.Conn(ctx)
			if err != nil {
				return nil, fmt.Errorf("load db.Conn: %w", err)
			}
			d.load.conns = append(d.load.conns, conn)
		}
		if db, err := stdsql.Open("mysql", cfg.ToURI()); err != nil {
			return nil, fmt.Errorf("store sql.Open: %w", err)
		} else if d.store.conn, err = db.Conn(ctx); err != nil {
			return nil, fmt.Errorf("store db.Conn: %w", err)
		}

		for _, binding := range bindings {
			if err := d.addBinding(ctx, binding, is); err != nil {
				return nil, fmt.Errorf("addBinding of %s: %w", binding.Path, err)
			}
		}

		d.load.infile = newInfile(loadInfileName)
		d.store.insertInfile = newInfile(insertInfileName)
		d.store.updateInfile = newInfile(updateInfileName)
		d.store.deleteInfile = newInfile(deleteInfileName)

		// Build a query which unions the results of each load subquery.
		var subqueries []string
		for _, b := range d.bindings {
			subqueries = append(subqueries, b.loadQuerySQL)
		}
		d.load.unionSQL = strings.Join(subqueries, "\nUNION ALL\n") + ";"

		return d, nil
	}
}

// varcharColumnMeta contains metadata about mysql varchar columns. Currently this is just the
// maximum length of the field as reported from the database, populated upon connector startup.
type varcharColumnMeta struct {
	identifier string
	maxLength  int
}

type binding struct {
	target            sql.Table
	nullFieldsToStrip []string

	varcharColumnMetas []varcharColumnMeta
	tempVarcharMetas   []varcharColumnMeta

	tempTableName string
	tempTruncate  string

	createLoadTableSQL   string
	createUpdateTableSQL string
	createDeleteTableSQL string

	loadLoadSQL       string
	storeInsertSQL    string
	loadQuerySQL      string
	storeUpdateSQL    string
	updateReplaceSQL  string
	updateTruncateSQL string

	deleteQuerySQL    string
	loadDeleteSQL     string
	deleteTruncateSQL string

	// inferredDeletesSQL deletes the rows published before a boundary, or with
	// soft deletes marks them deleted. It is empty when inferredDeletesReason
	// states why inferred deletes cannot be applied to the table.
	inferredDeletesSQL    string
	inferredDeletesReason error
	// inferredDeletesPrecision is the resolution of the flow_published_at
	// column.
	inferredDeletesPrecision time.Duration

	mustMerge  bool
	mustDelete bool

	// Per-round counts for the transaction health report: rows LOAD DATA
	// inserted straight into the target, and rows staged for REPLACE.
	hasData      bool
	insertRows   int64
	updateStaged int64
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
		{&b.createLoadTableSQL, t.templates.createLoadTable},
		{&b.createUpdateTableSQL, t.templates.createUpdateTable},
		{&b.createDeleteTableSQL, t.templates.createDeleteTable},
		{&b.loadLoadSQL, t.templates.loadLoad},
		{&b.loadQuerySQL, loadQueryTemplate},
		{&b.storeInsertSQL, t.templates.insertLoad},
		{&b.storeUpdateSQL, t.templates.updateLoad},
		{&b.updateReplaceSQL, t.templates.updateReplace},
		{&b.updateTruncateSQL, t.templates.updateTruncate},
		{&b.loadDeleteSQL, t.templates.deleteLoad},
		{&b.deleteQuerySQL, t.templates.deleteQuery},
		{&b.deleteTruncateSQL, t.templates.deleteTruncate},
		{&b.tempTableName, t.templates.tempTableName},
		{&b.tempTruncate, t.templates.tempTruncate},
	} {
		var err error
		if *m.sql, err = sql.RenderTableTemplate(target, m.tpl); err != nil {
			return err
		}
	}

	// Retain column metadata information for this binding as a snapshot of the table configuration
	// when the connector started, indexed in the same order as values will be received from the
	// runtime for Store requests. Only VARCHAR columns will have non-zero-valued varcharColumnMeta.
	allColumns := target.Columns()
	columnMetas := make([]varcharColumnMeta, len(allColumns))
	for idx, col := range allColumns {
		existingResource := is.GetResource(target.Path)
		if existingResource == nil {
			return fmt.Errorf("failed to find existing table for resource %q in info schema (possible permissions problem?)", target.Path)
		}

		existingField := existingResource.GetField(col.Field)
		if existingField.Type == "varchar" {
			columnMetas[idx] = varcharColumnMeta{
				identifier: col.Identifier,
				maxLength:  existingField.CharacterMaxLength,
			}

			log.WithFields(log.Fields{
				"table":            b.target.Identifier,
				"column":           col.Identifier,
				"varcharMaxLength": existingField.CharacterMaxLength,
				"collection":       b.target.Source.String(),
				"field":            col.Field,
			}).Debug("matched string collection field to table VARCHAR column")
		}
	}
	b.varcharColumnMetas = columnMetas

	b.inferredDeletesReason = setupInferredDeletes(b, is, t.cfg.HardDelete)

	t.bindings = append(t.bindings, b)

	// Create a binding-scoped temporary table for staged keys to load.
	for _, conn := range t.load.conns {
		if _, err := conn.ExecContext(ctx, b.createLoadTableSQL); err != nil {
			return fmt.Errorf("Exec(%s): %w", b.createLoadTableSQL, err)
		}
	}

	if _, err := t.store.conn.ExecContext(ctx, b.createUpdateTableSQL); err != nil {
		return fmt.Errorf("Exec(%s): %w", b.createUpdateTableSQL, err)
	}

	if _, err := t.store.conn.ExecContext(ctx, b.createDeleteTableSQL); err != nil {
		return fmt.Errorf("Exec(%s): %w", b.createDeleteTableSQL, err)
	}

	tempColumnMetas := make([]varcharColumnMeta, len(allColumns))
	for idx, key := range target.Keys {
		if strings.Contains(key.DDL, "VARCHAR(256)") {
			tempColumnMetas[idx] = varcharColumnMeta{
				identifier: key.Identifier,
				maxLength:  256,
			}
		}
	}

	b.tempVarcharMetas = tempColumnMetas

	return nil
}

// setupInferredDeletes prepares b to remove the rows published before a
// boundary, compared at the fractional-seconds precision that the published
// column has in the table: deleting them, or with soft deletes setting their
// _meta/op to 'd'. Rows already marked 'd' are left alone, so they aren't
// rewritten or counted again by later backfills. It returns why inferred
// deletes cannot be applied to b, as a clause suited for an operator.
func setupInferredDeletes(b *binding, is *boilerplate.InfoSchema, hardDelete bool) error {
	published, err := b.target.PublishedAtColumn()
	if err != nil {
		return err
	}
	var res = is.GetResource(b.target.Path)
	if res == nil {
		return fmt.Errorf("table %s was not found in the database", b.target.Identifier)
	}
	var existing = res.GetField(published.Field)
	if existing == nil {
		return fmt.Errorf("column %s was not found in the table", published.Identifier)
	}
	meta, ok := existing.Meta.(datetimeFieldMeta)
	if !ok {
		return fmt.Errorf("column %s is not a DATETIME", published.Identifier)
	}

	if hardDelete {
		b.inferredDeletesSQL = fmt.Sprintf("DELETE FROM %s WHERE %s < ?;", b.target.Identifier, published.Identifier)
	} else {
		op, err := b.target.MetaOpColumn()
		if err != nil {
			return err
		}
		b.inferredDeletesSQL = fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s < ? AND (%s IS NULL OR %s <> 'd');",
			b.target.Identifier, op.Identifier, published.Identifier, op.Identifier, op.Identifier)
	}
	b.inferredDeletesPrecision = time.Second
	for range meta.precision {
		b.inferredDeletesPrecision /= 10
	}
	return nil
}

func (d *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	var ctx = it.Context()

	var txns = make([]*stdsql.Tx, len(d.load.conns))
	var lastBinding = -1
	for it.Next() {
		if lastBinding == -1 {
			lastBinding = it.Binding
		}

		if lastBinding != it.Binding {
			var b = d.bindings[lastBinding]
			// Drain the prior binding as naturally-ordered key groupings are cycled through.
			if _, err := d.load.infile.drain(ctx, txns[d.load.connOf[lastBinding]], b.loadLoadSQL); err != nil {
				return fmt.Errorf("load infile drain on %q: %w", b.target.Identifier, err)
			}
			lastBinding = it.Binding
		}

		var b = d.bindings[it.Binding]
		var i = d.load.connOf[it.Binding]
		if txns[i] == nil {
			var err error
			if txns[i], err = d.load.conns[i].BeginTx(ctx, &stdsql.TxOptions{}); err != nil {
				return fmt.Errorf("DB.BeginTx: %w", err)
			}
			defer txns[i].Rollback()
		}

		converted, err := b.target.ConvertKey(it.Key)
		if err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		}

		// See if we need to increase any VARCHAR column lengths
		for idx, c := range converted {
			varcharMeta := b.tempVarcharMetas[idx]
			if varcharMeta.identifier != "" && c != nil {
				l := len(c.(string))

				if l > varcharMeta.maxLength {
					log.WithFields(log.Fields{
						"table":               b.target.Identifier,
						"column":              varcharMeta.identifier,
						"currentColumnLength": varcharMeta.maxLength,
						"stringValueLength":   l,
						"query":               fmt.Sprintf(varcharTableAlter, b.tempTableName, varcharMeta.identifier, l),
					}).Info("column will be altered to VARCHAR(stringLength) to accommodate large string value")
					b.tempVarcharMetas[idx].maxLength = l

					if _, err := d.load.conns[i].ExecContext(ctx, fmt.Sprintf(varcharTableAlter, b.tempTableName, varcharMeta.identifier, l)); err != nil {
						return fmt.Errorf("altering size for column %s of table %s: %w", varcharMeta.identifier, b.tempTableName, err)
					}
				}
			}
		}

		if _, err := d.load.infile.write(ctx, converted, txns[i], b.loadLoadSQL); err != nil {
			return fmt.Errorf("load writing to infile: %w", err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	// Drain the final binding if we processed any loads.
	if lastBinding != -1 {
		var b = d.bindings[lastBinding]
		if _, err := d.load.infile.drain(ctx, txns[d.load.connOf[lastBinding]], b.loadLoadSQL); err != nil {
			return fmt.Errorf("load infile drain on %q: %w", b.target.Identifier, err)
		}
	}

	var loads = slices.DeleteFunc(txns, func(txn *stdsql.Tx) bool { return txn == nil })
	return m.EvaluateLoadsConcurrently(it, d.be, maxConcurrentLoads, loads, loaded, d.loadDocuments)
}

// maxConcurrentLoads is how many connections evaluate loads at once.
const maxConcurrentLoads = 4

// loadDocuments passes the documents matching the load keys staged in txn to
// loaded.
func (d *transactor) loadDocuments(ctx context.Context, txn *stdsql.Tx, loaded func(int, json.RawMessage) error) error {
	// Issue a union join of the target tables and their (now staged) load keys,
	// and send results to the |loaded| callback.
	rows, err := txn.QueryContext(ctx, d.load.unionSQL)
	if err != nil {
		return fmt.Errorf("querying Load documents: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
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
		return fmt.Errorf("querying Loads: %w", err)
	}

	for _, b := range d.bindings {
		if _, err = txn.ExecContext(ctx, b.tempTruncate); err != nil {
			return fmt.Errorf("truncating load table: %w", err)
		}
	}

	if err = txn.Commit(); err != nil {
		return fmt.Errorf("committing Load transaction: %w", err)
	}

	return nil
}

func (d *transactor) Store(it *m.StoreIterator) (_ m.StartCommitFunc, err error) {
	ctx := it.Context()
	txn, err := d.store.conn.BeginTx(ctx, &stdsql.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("DB.BeginTx: %w", err)
	}

	// If a Tx is open and you attempt to close the connection, msqldb will
	// deadlock.  This handles the case of both an error or a panic occurring.
	defuser := sql.NewTxDefuser(txn)
	defer defuser.MaybeRollback()

	drainBinding := func(b *binding) error {
		n, err := d.store.insertInfile.drain(ctx, txn, b.storeInsertSQL)
		if err != nil {
			return fmt.Errorf("store writing to insert infile for %q: %w", b.target.Identifier, err)
		}
		b.insertRows += n
		if n, err = d.store.updateInfile.drain(ctx, txn, b.storeUpdateSQL); err != nil {
			return fmt.Errorf("store writing to update infile for %q: %w", b.target.Identifier, err)
		}
		b.updateStaged += n
		if _, err = d.store.deleteInfile.drain(ctx, txn, b.loadDeleteSQL); err != nil {
			return fmt.Errorf("store writing to delete infile for %q: %w", b.target.Identifier, err)
		}
		return nil
	}

	round := it.Round
	var inferredDeletes = d.inferredDeletes

	// The StoreIterator iterates over documents ordered by their binding, so we
	// can keep track of the last binding that we have seen, and if we have moved
	// on from a binding, we can drain its leftover batches to avoid unnecessary
	// memory use
	var lastBinding = -1

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(d.cfg.HardDelete) {
		if lastBinding == -1 {
			lastBinding = it.Binding
		}

		if lastBinding != it.Binding {
			// The last binding is fully processed for this RPC now, we can drain its remaining
			// data.
			if err := drainBinding(d.bindings[lastBinding]); err != nil {
				return nil, err
			}
			lastBinding = it.Binding
		}

		var b = d.bindings[it.Binding]

		var converted []any
		if it.Delete && d.cfg.HardDelete {
			converted, err = b.target.ConvertKey(it.Key)
			if err != nil {
				return nil, fmt.Errorf("converting delete parameters: %w", err)
			}
		} else {
			converted, err = b.target.ConvertAll(it.Key, it.Values, it.RawJSON)
			if err != nil {
				return nil, fmt.Errorf("converting store parameters: %w", err)
			}
		}

		// See if we need to increase any VARCHAR column lengths
		for idx, c := range converted {
			varcharMeta := b.varcharColumnMetas[idx]
			if varcharMeta.identifier != "" {
				if v, ok := c.(string); ok {
					l := len(v)

					if l > varcharMeta.maxLength {
						log.WithFields(log.Fields{
							"table":               b.target.Identifier,
							"column":              varcharMeta.identifier,
							"currentColumnLength": varcharMeta.maxLength,
							"stringValueLength":   l,
						}).Info("column will be altered to VARCHAR(stringLength) to accommodate large string value")
						b.varcharColumnMetas[idx].maxLength = l

						if _, err := d.store.conn.ExecContext(ctx, fmt.Sprintf(varcharTableAlter, b.target.Identifier, varcharMeta.identifier, l)); err != nil {
							return nil, fmt.Errorf("altering size for column %s of table %s: %w", varcharMeta.identifier, b.target.Identifier, err)
						}
					}
				}
			}
		}

		var inf *infile
		var drainQuery string
		var flushed *int64 // receives rows affected by a mid-store flush

		b.hasData = true
		if it.Delete && d.cfg.HardDelete {
			b.mustDelete = true
			inf = d.store.deleteInfile
			drainQuery = b.loadDeleteSQL
		} else if it.Exists {
			b.mustMerge = true
			inf = d.store.updateInfile
			drainQuery = b.storeUpdateSQL
			flushed = &b.updateStaged
		} else {
			inf = d.store.insertInfile
			drainQuery = b.storeInsertSQL
			flushed = &b.insertRows
		}

		if n, err := inf.write(ctx, converted, txn, drainQuery); err != nil {
			return nil, fmt.Errorf("store writing to infile for %q: %w", b.target.Identifier, err)
		} else if flushed != nil {
			*flushed += n
		}
	}

	// Drain the final binding.
	if lastBinding != -1 {
		if err := drainBinding(d.bindings[lastBinding]); err != nil {
			return nil, err
		}
	}

	defuser.Defuse()
	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		defer txn.Rollback()

		for i, b := range d.bindings {
			d.be.StartedResourceCommit(b.target.Path)
			// Target rows affected this round. LOAD DATA and DELETE report
			// one per row; REPLACE reports 2 per replaced row and 1 per row
			// that did not exist, so subtracting the staged rows leaves the
			// rows that were actually updated. None of these counts depend
			// on CLIENT_FOUND_ROWS (which the DSN sets regardless).
			affected := b.insertRows
			if b.mustDelete {
				// Apply any deletions
				if res, err := txn.ExecContext(ctx, b.deleteQuerySQL); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("running DELETE USING for %q: %w", b.target.Identifier, err))
				} else if n, err := res.RowsAffected(); err == nil {
					affected += n
				}
				if _, err := txn.ExecContext(ctx, b.deleteTruncateSQL); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("truncating delete table for %q: %w", b.target.Identifier, err))
				}

				b.mustDelete = false
			}

			if b.mustMerge {
				// Merge data from the temporary staging table into the target table, replacing keys
				// that already exist.
				if res, err := txn.ExecContext(ctx, b.updateReplaceSQL); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("running REPLACE INTO for %q: %w", b.target.Identifier, err))
				} else if n, err := res.RowsAffected(); err == nil {
					affected += n - b.updateStaged
				}
				if _, err := txn.ExecContext(ctx, b.updateTruncateSQL); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("truncating update table for %q: %w", b.target.Identifier, err))
				}

				// Reset for the next round.
				b.mustMerge = false
			}

			// The inferred deletes follow the binding's stores, so they remove
			// only the rows the stores did not rewrite.
			var stats = m.TotalRowStats(affected)
			var boundary, hasInferredDeletes = inferredDeletes[i]
			if hasInferredDeletes {
				var before = inferredDeletesBefore(boundary, d.tzLocation, b.inferredDeletesPrecision)
				var n int64
				if res, err := txn.ExecContext(ctx, b.inferredDeletesSQL, before); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err))
				} else if n, err = res.RowsAffected(); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("applying inferred deletes to %s (rows affected): %w", b.target.Identifier, err))
				}
				stats = stats.WithTruncated(n)
				boilerplate.LogInferredDeletes(map[string]any{
					"table":    b.target.Identifier,
					"boundary": boundary,
					"before":   before,
				}, n, d.cfg.HardDelete)
			}
			if b.hasData || hasInferredDeletes {
				d.be.ReportRowStats(round, b.target.Path, stats)
			}
			b.hasData, b.insertRows, b.updateStaged = false, 0, 0
			d.be.FinishedResourceCommit(b.target.Path)
		}

		var err error
		if d.store.fence.Checkpoint, err = runtimeCheckpoint.Marshal(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("marshalling checkpoint: %w", err))
		}

		var fenceUpdate strings.Builder
		if err := d.templates.updateFence.Execute(&fenceUpdate, d.store.fence); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("evaluating fence template: %w", err))
		}

		if results, err := txn.ExecContext(ctx, fenceUpdate.String()); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("updating flow checkpoint: %w", err))
		} else if rowsAffected, err := results.RowsAffected(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("updating flow checkpoint (rows affected): %w", err))
		} else if rowsAffected < 1 {
			return nil, m.FinishedOperation(fmt.Errorf("This instance was fenced off by another"))
		}

		if err := txn.Commit(); err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("committing Store transaction: %w", err))
		}

		return nil, nil
	}, nil
}

func (d *transactor) Destroy() {
	for _, conn := range d.load.conns {
		conn.Close()
	}
	d.store.conn.Close()
}
