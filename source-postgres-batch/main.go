package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/url"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/estuary/connectors/go/common"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	pgtls "github.com/estuary/connectors/go/postgres/tls"
	"github.com/estuary/connectors/go/schedule"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	log "github.com/sirupsen/logrus"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"
)

const (
	truncateColumnThreshold = 1 * 1024 * 1024

	infinityTimestamp         = "9999-12-31T23:59:59Z"
	negativeInfinityTimestamp = "0000-01-01T00:00:00Z"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	// When true, the fallback collection key for keyless source tables will be
	// ["/_meta/row_id"] instead of ["/_meta/polled", "/_meta/index"].
	"keyless_row_id": common.FlagEnabled,

	// When set, discovered collection schemas will be emitted as SourcedSchema messages
	// so that Flow can have access to 'official' schema information from the source DB.
	"emit_sourced_schemas": common.FlagEnabled,

	// When set, backfills certain to restate a binding's source in full are bracketed by
	// BackfillBegin and BackfillComplete messages. See shouldEmitBackfillSignals.
	"emit_backfill_signals": common.FlagEnabledForTasksCreatedAfter("2026-12-18"),

	// When set, backfill signals are sent even when the endpoint or resource configuration
	// means a backfill might not capture every row of the source, e.g. a query template
	// override.
	"ignore_config_for_backfill_signals": common.FlagDisabled,
}

// Config tells the connector how to connect to and interact with the source database.
type Config struct {
	Address  string         `json:"address" jsonschema:"title=Server Address,description=The host or host:port at which the database can be reached." jsonschema_extras:"order=0"`
	User     string         `json:"user" jsonschema:"default=flow_capture,description=The database user to authenticate as." jsonschema_extras:"order=1"`
	Password string         `json:"password" jsonschema:"description=Password for the specified database user." jsonschema_extras:"secret=true,order=2"`
	Database string         `json:"database" jsonschema:"default=postgres,description=Logical database name to capture from." jsonschema_extras:"order=3"`
	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	NetworkTunnel *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your system through an SSH server that acts as a bastion host for your network."`
}

type advancedConfig struct {
	DiscoverViews    bool     `json:"discover_views,omitempty" jsonschema:"title=Discover Views,description=When set views will be automatically discovered as resources. If unset only tables will be discovered." jsonschema_extras:"nonsensitive=true"`
	PollSchedule     string   `json:"poll,omitempty" jsonschema:"title=Default Polling Schedule,description=When and how often to execute fetch queries. Accepts a Go duration string like '5m' or '6h' for frequency-based polling or a string like 'daily at 12:34Z' to poll at a specific time (specified in UTC) every day. Defaults to '5m' if unset." jsonschema_extras:"pattern=^([+]?([0-9]+([.][0-9]+)?(h|m|s|ms))+|daily at [0-9][0-9]?:[0-9]{2}Z)$,nonsensitive=true"`
	DiscoverSchemas  []string `json:"discover_schemas,omitempty" jsonschema:"title=Discovery Schema Selection,description=If this is specified only tables in the selected schema(s) will be automatically discovered. Omit all entries to discover tables from all schemas." jsonschema_extras:"nonsensitive=true"`
	SSLMode          string   `json:"sslmode,omitempty" jsonschema:"title=SSL Mode,description=Overrides SSL connection behavior by setting the 'sslmode' parameter. 'verify-ca' and 'verify-full' trust public certificate authorities and the CAs of Amazon RDS and Google Cloud SQL (shared CA).,enum=disable,enum=allow,enum=prefer,enum=require,enum=verify-ca,enum=verify-full"`
	SourceTag        string   `json:"source_tag,omitempty" jsonschema:"title=Source Tag,description=When set the capture will add this value as the property 'tag' in the source metadata of each document." jsonschema_extras:"nonsensitive=true"`
	FeatureFlags     string   `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
	StatementTimeout string   `json:"statement_timeout,omitempty" jsonschema:"title=Statement Timeout,description=Overrides the default statement timeout for queries.,enum=,enum=30s,enum=1m,enum=5m,enum=30m,default=" jsonschema_extras:"nonsensitive=true"`

	parsedFeatureFlags map[string]bool // Parsed feature flags setting with defaults applied
}

// Validate checks that the configuration possesses all required properties.
func (c *Config) Validate() error {
	var requiredProperties = [][]string{
		{"address", c.Address},
		{"user", c.User},
		{"password", c.Password},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}
	if c.Advanced.PollSchedule != "" {
		if err := schedule.Validate(c.Advanced.PollSchedule); err != nil {
			return fmt.Errorf("invalid default polling schedule %q: %w", c.Advanced.PollSchedule, err)
		}
	}
	if c.Advanced.StatementTimeout != "" {
		if _, err := time.ParseDuration(c.Advanced.StatementTimeout); err != nil {
			return fmt.Errorf("invalid statement timeout %q: %w", c.Advanced.StatementTimeout, err)
		}
	}
	return nil
}

// resolveFeatureFlags resolves the feature flags of a task created on createdAt.
// It must be called before parsedFeatureFlags is read.
func (c *Config) resolveFeatureFlags(createdAt common.CreatedAt) {
	c.Advanced.parsedFeatureFlags = common.ResolveFlags(c.Advanced.FeatureFlags, featureFlagDefaults, createdAt)
	if c.Advanced.FeatureFlags != "" {
		log.WithField("flags", c.Advanced.parsedFeatureFlags).Info("parsed feature flags")
	}
}

// SetDefaults fills in the default values for unset optional parameters.
func (c *Config) SetDefaults() {
	// The address config property should accept a host or host:port
	// value, and if the port is unspecified it should be the PostgreSQL
	// default 5432.
	if !strings.Contains(c.Address, ":") {
		c.Address += ":5432"
	}

	if c.Advanced.PollSchedule == "" {
		c.Advanced.PollSchedule = "5m"
	}
}

// tlsServerHost returns the name that 'verify-full' checks the server
// certificate against, when pgx would check the wrong one. Through an SSH
// tunnel pgx dials localhost, so the configured host is returned instead.
// Without a tunnel it returns "", and pgx checks each host it parsed from the
// address against that host's own name.
func (c *Config) tlsServerHost() string {
	if !c.NetworkTunnel.InUse() {
		return ""
	}
	if host, _, err := net.SplitHostPort(c.Address); err == nil {
		return host
	}
	return c.Address
}

// ToURI converts the Config to a DSN string.
func (c *Config) ToURI() string {
	var address = c.Address
	if c.NetworkTunnel.InUse() {
		address = "localhost:5432"
	}
	var uri = url.URL{
		Scheme: "postgres",
		Host:   address,
		User:   url.UserPassword(c.User, c.Password),
	}
	if c.Database != "" {
		uri.Path = "/" + c.Database
	}
	var params = make(url.Values)
	if c.Advanced.SSLMode != "" {
		params.Set("sslmode", c.Advanced.SSLMode)
	}
	if c.Advanced.StatementTimeout != "" {
		if timeout, err := time.ParseDuration(c.Advanced.StatementTimeout); err == nil {
			params.Set("options", fmt.Sprintf("-c statement_timeout=%d", timeout.Milliseconds()))
		}
	}

	// Set a short keepalive interval to detect half-open connections more
	// quickly.  The default is OS specific, but is over 2 hours on many
	// systems.  This will detect within 120 + (30 * 6) = 5 minutes
	params.Set("tcp_keepalives_idle", "120")
	params.Set("tcp_keepalives_interval", "30")
	params.Set("tcp_keepalives_count", "6")
	uri.RawQuery = params.Encode()
	return uri.String()
}

func connectPostgres(ctx context.Context, cfg *Config) (*sql.DB, error) {
	log.WithFields(log.Fields{
		"address":  cfg.Address,
		"user":     cfg.User,
		"database": cfg.Database,
	}).Info("connecting to database")

	// If a network tunnel is configured, then try to start it before establishing connections.
	if cfg.NetworkTunnel.InUse() {
		if _, err := cfg.NetworkTunnel.Start(ctx, cfg.Address, "5432"); err != nil {
			return nil, err
		}
	}

	connConfig, err := pgx.ParseConfig(cfg.ToURI())
	if err != nil {
		return nil, fmt.Errorf("error parsing database uri: %w", err)
	}
	pgtls.Configure(&connConfig.Config, cfg.Advanced.SSLMode, cfg.tlsServerHost())

	var db = stdlib.OpenDB(*connConfig)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("error pinging database: %w", err)
	} else if _, err := db.ExecContext(ctx, "SELECT true;"); err != nil {
		return nil, fmt.Errorf("error executing no-op query: %w", err)
	}
	return db, nil
}

func selectQueryTemplate(res *Resource) (string, error) {
	if res.Template != "" {
		return res.Template, nil
	} else if isXMINCursor(res.Cursor) {
		return tableQueryTemplateXMIN, nil
	}
	return tableQueryTemplateCursor, nil
}

// isXMINCursor reports whether the cursor is the xmin system column, which
// tableQueryTemplateXMIN selects as txid.
func isXMINCursor(cursor []string) bool {
	return len(cursor) == 1 && cursor[0] == "txid"
}

// cursorNullsFirst reports which cursor columns tableQueryTemplateCursor has to
// sort with NULLS FIRST. Rows with a NULL cursor value must be captured before
// the first checkpoint, because a query which resumes from one never returns
// them, and PostgreSQL sorts NULL last by default.
//
// NULLS FIRST keeps PostgreSQL from reading an index on the cursor column in
// order, so it's left off where no NULL can be returned: the leading cursor
// column of a query after the first, and a column which is NOT NULL.
func cursorNullsFirst(ctx context.Context, db *sql.DB, res *Resource, state *streamState) ([]bool, error) {
	var isFirstQuery = len(state.CursorValues) == 0
	var nullsFirst = make([]bool, len(state.CursorNames))
	for i := range nullsFirst {
		nullsFirst[i] = isFirstQuery || i > 0
	}
	if res.Template != "" || isXMINCursor(res.Cursor) || !slices.Contains(nullsFirst, true) {
		return nullsFirst, nil // Nothing depends on which columns are NOT NULL
	}

	var notNull, err = notNullColumns(ctx, db, res.SchemaName, res.TableName)
	if err != nil {
		return nil, err
	}
	for i, cursorName := range state.CursorNames {
		if slices.Contains(notNull, cursorName) {
			nullsFirst[i] = false
		}
	}
	return nullsFirst, nil
}

// notNullColumnsQuery lists the columns of a table in which no row has a NULL.
// A NOT NULL constraint doesn't promise that in two cases, which are left out:
//   - The constraint is NOT VALID (PostgreSQL 18 and later), so rows older than
//     the constraint were never checked.
//   - The table has inheritance children. Before PostgreSQL 18 a child could
//     drop the constraint it inherited. Partitions never could.
const notNullColumnsQuery = `
SELECT a.attname
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2
  AND a.attnum > 0 AND NOT a.attisdropped AND a.attnotnull
  AND (c.relkind = 'p' OR NOT c.relhassubclass)
  AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_constraint k
    WHERE k.conrelid = a.attrelid AND k.contype = 'n'
      AND k.conkey = ARRAY[a.attnum] AND NOT k.convalidated
  );`

// notNullColumns returns the columns of a table which notNullColumnsQuery lists.
// Every other column might have a NULL, and so might every column of a view or
// of a table which isn't found.
func notNullColumns(ctx context.Context, db *sql.DB, schema, table string) ([]string, error) {
	var rows, err = db.QueryContext(ctx, notNullColumnsQuery, schema, table)
	if err != nil {
		return nil, fmt.Errorf("error executing query %q: %w", notNullColumnsQuery, err)
	}
	defer rows.Close()

	var columns []string
	for rows.Next() {
		var columnName string
		if err := rows.Scan(&columnName); err != nil {
			return nil, fmt.Errorf("error scanning result row: %w", err)
		}
		columns = append(columns, columnName)
	}
	return columns, rows.Err()
}

// A discussion on the use of XIDs as query cursors:
//
// XID values are 32-bit unsigned integers with implicit wraparound on overflow and underflow.
// The lowest 'normal' XID value is 3. The values 0-2 are reserved as sentinels, with 2 being
// the "Frozen XID" value.
//
// While Postgres has a comparison function `TransactionIdPrecedes()` internally, this is not
// exposed in the form of a comparison predicate or ordering method. So we have to cast XIDs
// to integers (by way of text) and then reimplement the desired ordering behavior ourselves.
//
// Given a particular "cursor" value obtained from a previous polling query execution, we can
// begin by assuming that there are fewer than 2^31 "live" XIDs greater than that cursor. The
// issue is that with XID wraparound some of these values may be numerically smaller. Given a
// wrapping uint32 wrapping subtraction operator the expression `xmin - cursor` would compute
// an orderable count of "how far past the previous cursor" a given row is.
//
// We can emulate wrapping uint32 subtraction using PostgreSQL int64 values by simply writing
// the expression `((x::bigint - y::bigint)<<32)>>32`.
//
// The xmin polling query below assumes that the source table is updated more frequently than
// the XID epoch wraps around. If this assumption is violated it would in principle be doable
// to `SELECT txid_current() as polled_txid, ...` and use "polled_txid" as the cursor value.
const tableQueryTemplateXMIN = `{{if .IsFirstQuery -}}
  SELECT xmin AS txid, * FROM {{quoteTableName .SchemaName .TableName}} ORDER BY xmin::text::bigint;
{{- else -}}
  SELECT xmin AS txid, * FROM {{quoteTableName .SchemaName .TableName}}
    WHERE (((xmin::text::bigint - $1::bigint)<<32)>>32) > 0 AND xmin::text::bigint >= 3
    ORDER BY (((xmin::text::bigint - $1::bigint)<<32)>>32);
{{- end}}`

const tableQueryTemplateCursor = `{{if .CursorFields -}}
  {{- if .IsFirstQuery -}}
    SELECT * FROM {{quoteTableName .SchemaName .TableName}}
  {{- else -}}
    SELECT * FROM {{quoteTableName .SchemaName .TableName}}
	{{- range $i, $k := $.CursorFields -}}
	  {{- if eq $i 0}} WHERE ({{else}}) OR ({{end -}}
      {{- range $j, $n := $.CursorFields -}}
		{{- if lt $j $i -}}
		  {{$n}} = ${{add $j 1}} AND {{end -}}
	  {{- end -}}
	  {{$k}} > ${{add $i 1}}
	{{- end -}}
	) 
  {{- end}} ORDER BY {{range $i, $k := $.CursorFields}}{{if gt $i 0}}, {{end}}{{$k}}{{if index $.CursorNullsFirst $i}} NULLS FIRST{{end}}{{end -}};
{{- else -}}
  SELECT * FROM {{quoteTableName .SchemaName .TableName}};
{{- end}}
`

func quoteTableName(schema, table string) string {
	return quoteIdentifier(schema) + "." + quoteIdentifier(table)
}

func quoteIdentifier(name string) string {
	// From https://www.postgresql.org/docs/14/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS:
	//
	//     Quoted identifiers can contain any character, except the character with code zero.
	//     (To include a double quote, write two double quotes.)
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

var templateFuncs = template.FuncMap{
	"add":             func(a, b int) int { return a + b },
	"quoteTableName":  quoteTableName,
	"quoteIdentifier": quoteIdentifier,
}

func generatePostgresResource(cfg *Config, resourceName, schemaName, tableName, tableType string) (*Resource, error) {
	if strings.EqualFold(tableType, "BASE TABLE") {
		return &Resource{
			Name:       resourceName,
			SchemaName: schemaName,
			TableName:  tableName,
			Cursor:     []string{"txid"},
		}, nil
	}
	if strings.EqualFold(tableType, "VIEW") && cfg.Advanced.DiscoverViews {
		return &Resource{
			Name:       resourceName,
			SchemaName: schemaName,
			TableName:  tableName,
		}, nil
	}
	return nil, fmt.Errorf("unsupported entity type %q", tableType)
}

func oversizePlaceholderJSON(orig []byte) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"flow_truncated":true,"original_size":%d}`, len(orig)))
}

func translatePostgresValue(val any, databaseTypeName string) (any, error) {
	switch strings.ToUpper(databaseTypeName) {
	case "CHAR", "BPCHAR", "TEXT", "VARCHAR":
		if str, ok := val.(string); ok {
			if len(str) > truncateColumnThreshold {
				return str[:truncateColumnThreshold], nil
			}
			return str, nil
		}
		return val, nil
	case "BYTEA":
		if bs, ok := val.([]byte); ok {
			if len(bs) > truncateColumnThreshold {
				return bs[:truncateColumnThreshold], nil
			}
			return bs, nil
		}
		return val, nil
	case "JSON", "JSONB":
		if bs, ok := val.([]byte); ok {
			if len(bs) > truncateColumnThreshold {
				return oversizePlaceholderJSON(bs), nil
			}
			return json.RawMessage(bs), nil
		}
		return val, nil
	case "XML":
		// The pgx database/sql adapter returns XML as bytes, but we've always captured it as a string.
		if bs, ok := val.([]byte); ok {
			return string(bs), nil
		}
		return val, nil
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		// The pgx database/sql adapter returns infinite dates and timestamps as the strings
		// "infinity" and "-infinity" instead of a time.Time. We map them to the same
		// sentinel values the CDC source-postgres connector uses to avoid schema violation
		// errors since "infinity" doesn't validate against `format: date-time`.
		switch val {
		case pgtype.Infinity.String():
			return infinityTimestamp, nil
		case pgtype.NegativeInfinity.String():
			return negativeInfinityTimestamp, nil
		}
	}

	if val, ok := val.(time.Time); ok {
		if val.Year() < 0 || val.Year() > 9999 {
			// We could in theory clamp excessively large years to positive infinity, but this
			// is of limited usefulness since these are never real dates, they're mostly just
			// dumb typos like `20221` and so we might as well normalize all errors consistently.
			return negativeInfinityTimestamp, nil
		}
		return val.Format(time.RFC3339Nano), nil
	}
	if val, ok := val.(float64); ok { // Both FLOAT4 and FLOAT8 columns are float64's here
		if math.IsNaN(val) {
			return "NaN", nil
		} else if math.IsInf(val, +1) {
			return "Infinity", nil
		} else if math.IsInf(val, -1) {
			return "-Infinity", nil
		}
		return val, nil
	}
	return val, nil
}

var postgresDriver = &BatchSQLDriver{
	DocumentationURL:    "https://go.estuary.dev/source-postgres-batch",
	ConfigSchema:        generateConfigSchema(),
	Connect:             connectPostgres,
	GenerateResource:    generatePostgresResource,
	TranslateValue:      translatePostgresValue,
	SelectQueryTemplate: selectQueryTemplate,
}

func generateConfigSchema() json.RawMessage {
	var configSchema, err = schemagen.GenerateSchema("Batch SQL", &Config{}).MarshalJSON()
	if err != nil {
		panic(fmt.Errorf("generating endpoint schema: %w", err))
	}
	return json.RawMessage(configSchema)
}

func main() {
	boilerplate.RunMain(postgresDriver)
}
