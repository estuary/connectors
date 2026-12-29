package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"slices"
	"strings"
	"text/template"
	"time"

	"github.com/estuary/connectors/go/common"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	"github.com/estuary/connectors/go/schedule"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	log "github.com/sirupsen/logrus"

	_ "github.com/sijms/go-ora/v2"
)

var featureFlagDefaults = map[string]common.FlagDefault{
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
	Database string         `json:"database" jsonschema:"default=ORCL,description=Logical database name to capture from." jsonschema_extras:"order=3"`
	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	NetworkTunnel *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your system through an SSH server that acts as a bastion host for your network."`
}

type advancedConfig struct {
	PollSchedule    string   `json:"poll,omitempty" jsonschema:"title=Default Polling Schedule,description=When and how often to execute fetch queries. Accepts a Go duration string like '5m' or '6h' for frequency-based polling or a string like 'daily at 12:34Z' to poll at a specific time (specified in UTC) every day. Defaults to '5m' if unset." jsonschema_extras:"pattern=^([+]?([0-9]+([.][0-9]+)?(h|m|s|ms))+|daily at [0-9][0-9]?:[0-9]{2}Z)$,nonsensitive=true"`
	DiscoverSchemas []string `json:"discover_schemas,omitempty" jsonschema:"title=Discovery Schema Selection,description=If this is specified only tables in the selected schema(s) will be automatically discovered. Omit all entries to discover tables from all schemas." jsonschema_extras:"nonsensitive=true"`
	SSLMode         string   `json:"sslmode,omitempty" jsonschema:"title=SSL Mode,description=Overrides SSL connection behavior by setting the 'sslmode' parameter.,enum=disable,enum=allow,enum=prefer,enum=require,enum=verify-ca,enum=verify-full"`
	SourceTag       string   `json:"source_tag,omitempty" jsonschema:"title=Source Tag,description=When set the capture will add this value as the property 'tag' in the source metadata of each document." jsonschema_extras:"nonsensitive=true"`
	FeatureFlags    string   `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`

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
	// value, and if the port is unspecified it should be the Oracle
	// default 1521.
	if !strings.Contains(c.Address, ":") {
		c.Address += ":1521"
	}

	if c.Advanced.PollSchedule == "" {
		c.Advanced.PollSchedule = "5m"
	}
}

// ToURI converts the Config to a DSN string.
func (c *Config) ToURI() string {
	var address = c.Address
	if c.NetworkTunnel.InUse() {
		address = "localhost:1521"
	}
	var uri = url.URL{
		Scheme: "oracle",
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
	if len(params) > 0 {
		uri.RawQuery = params.Encode()
	}
	return uri.String()
}

func connectOracle(ctx context.Context, cfg *Config) (*sql.DB, error) {
	log.WithFields(log.Fields{
		"address":  cfg.Address,
		"user":     cfg.User,
		"database": cfg.Database,
	}).Info("connecting to database")

	// If a network tunnel is configured, then try to start it before establishing connections.
	if cfg.NetworkTunnel.InUse() {
		if _, err := cfg.NetworkTunnel.Start(ctx, cfg.Address, "1521"); err != nil {
			return nil, err
		}
	}

	var db, err = sql.Open("oracle", cfg.ToURI())
	if err != nil {
		return nil, fmt.Errorf("error opening database connection: %w", err)
	} else if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("error pinging database: %w", err)
	} else if _, err := db.ExecContext(ctx, "SELECT 1 FROM dual"); err != nil {
		return nil, fmt.Errorf("error executing no-op query: %w", err)
	}
	return db, nil
}

// A discussion on the use of ORA_ROWSCN as cursor
//
// ORA_ROWSCN indicates the SCN (System Change Number) of the latest modification to a row, however
// it by default is an indicator of the "block" of the row, rather than the row itself, it means multiple rows can
// share a ROWSCN. This is fine for incremental capture as long as we ensure that we only commit a checkpoint after
// having read all rows with the same SCN.
// It follows that this column cannot be used as a primary key, but it can be used
// as a cursor.
const tableQueryTemplateSCN = `{{if .IsFirstQuery -}}
  SELECT ORA_ROWSCN AS TXID, {{quoteTableName .Owner .TableName}}.* FROM {{quoteTableName .Owner .TableName}} ORDER BY ORA_ROWSCN
{{- else -}}
  SELECT ORA_ROWSCN AS TXID, {{quoteTableName .Owner .TableName}}.* FROM {{quoteTableName .Owner .TableName}}
    WHERE ORA_ROWSCN > :1
    ORDER BY ORA_ROWSCN
{{- end}}`

const tableQueryTemplateCursor = `{{if .CursorFields -}}
  {{- if .IsFirstQuery -}}
    SELECT * FROM {{quoteTableName .Owner .TableName}}
  {{- else -}}
    SELECT * FROM {{quoteTableName .Owner .TableName}}
	  {{- range $i, $k := $.CursorFields -}}
	    {{- if eq $i 0}} WHERE ({{else}}) OR ({{end -}}
        {{- range $j, $n := $.CursorFields -}}
		  {{- if lt $j $i -}}
		    {{$n}} = {{index $.CursorArgs $j}} AND {{end -}}
	    {{- end -}}
	    {{$k}} > {{index $.CursorArgs $i}}
	  {{- end -}}
	  )
    {{- end}} ORDER BY {{range $i, $k := $.CursorFields}}{{if gt $i 0}}, {{end}}{{$k}}{{if index $.CursorNullsFirst $i}} NULLS FIRST{{end}}{{end}}
{{- else -}}
  SELECT * FROM {{quoteTableName .Owner .TableName}}
{{- end}}`

func selectQueryTemplate(res *Resource) (string, error) {
	if res.Template != "" {
		return res.Template, nil
	} else if isRowSCNCursor(res.Cursor) {
		return tableQueryTemplateSCN, nil
	}
	return tableQueryTemplateCursor, nil
}

// isRowSCNCursor reports whether the cursor is ORA_ROWSCN, which
// tableQueryTemplateSCN selects as TXID.
func isRowSCNCursor(cursor []string) bool {
	return len(cursor) == 1 && cursor[0] == "TXID"
}

// cursorNullsFirst reports which cursor columns tableQueryTemplateCursor has to
// sort with NULLS FIRST. Rows with a NULL cursor value must be captured before
// the first checkpoint, because a query which resumes from one never returns
// them, and Oracle sorts NULL last by default.
//
// NULLS FIRST keeps Oracle from reading an index on the cursor column in order,
// so it's left off where no NULL can be returned: the leading cursor column of a
// query after the first, and a column which is NOT NULL.
func cursorNullsFirst(ctx context.Context, db *sql.DB, res *Resource, state *streamState) ([]bool, error) {
	var isFirstQuery = len(state.CursorValues) == 0
	var nullsFirst = make([]bool, len(state.CursorNames))
	for i := range nullsFirst {
		nullsFirst[i] = isFirstQuery || i > 0
	}
	if res.Template != "" || isRowSCNCursor(res.Cursor) || !slices.Contains(nullsFirst, true) {
		return nullsFirst, nil // Nothing depends on which columns are NOT NULL
	}

	var notNull, err = notNullColumns(ctx, db, res.Owner, res.TableName)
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

// notNullColumns returns the columns of a table or view which Oracle reports as
// NOT NULL. It reports that only where a validated NOT NULL or primary key
// constraint means no row has a NULL in the column. Every other column might have
// one, and so might every column of a table or view which isn't found.
func notNullColumns(ctx context.Context, db *sql.DB, owner, tableName string) ([]string, error) {
	const query = `SELECT column_name FROM all_tab_columns WHERE owner = :1 AND table_name = :2 AND nullable = 'N'`
	var rows, err = db.QueryContext(ctx, query, owner, tableName)
	if err != nil {
		return nil, fmt.Errorf("error executing query %q: %w", query, err)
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

func quoteTableName(schema, table string) string {
	return quoteIdentifier(schema) + "." + quoteIdentifier(table)
}

var templateFuncs = template.FuncMap{
	"add":             func(a, b int) int { return a + b },
	"quoteTableName":  quoteTableName,
	"quoteIdentifier": quoteIdentifier,
}

func generateOracleResource(resourceName, owner, tableName, tableType string) (*Resource, error) {
	return &Resource{
		Name:      resourceName,
		Owner:     owner,
		TableName: tableName,
		Cursor:    []string{"TXID"},
	}, nil
}

// The formats cursorArgValue writes a cursor value in and cursorArgSQL reads.
const (
	cursorDateFormat      = `'YYYY-MM-DD"T"HH24:MI:SS'`
	cursorTimestampFormat = `'YYYY-MM-DD"T"HH24:MI:SS.FF'`
)

// cursorDateTimeTypes returns the data type of each cursor column which is a
// DATE or TIMESTAMP, and "" for every other one.
//
// The cursor of a query template override gets no types, because it might not be
// a column of the table.
func (c *capture) cursorDateTimeTypes(ctx context.Context, res *Resource) ([]string, error) {
	var types = make([]string, len(res.Cursor))
	if res.Template != "" || isRowSCNCursor(res.Cursor) || len(res.Cursor) == 0 {
		return types, nil
	}

	// The lookup is a query, so it takes a query slot like a poll does.
	if err := c.Sempahore.Acquire(ctx, 1); err != nil {
		return nil, fmt.Errorf("error acquiring semaphore: %w", err)
	}
	defer c.Sempahore.Release(1)

	const query = `SELECT column_name, data_type FROM all_tab_columns WHERE owner = :1 AND table_name = :2 AND (data_type = 'DATE' OR data_type LIKE 'TIMESTAMP%')`
	var rows, err = c.DB.QueryContext(ctx, query, res.Owner, res.TableName)
	if err != nil {
		return nil, fmt.Errorf("error executing query %q: %w", query, err)
	}
	defer rows.Close()

	for rows.Next() {
		var columnName, dataType string
		if err := rows.Scan(&columnName, &dataType); err != nil {
			return nil, fmt.Errorf("error scanning result row: %w", err)
		}
		if i := slices.Index(res.Cursor, columnName); i >= 0 {
			types[i] = dataType
		}
	}
	return types, rows.Err()
}

// cursorArgSQL returns the SQL a query compares a cursor column with. For a DATE
// or TIMESTAMP column it converts the bound text to the column's own type, which
// lets Oracle use an index on the column.
func cursorArgSQL(placeholder, dataType string) string {
	switch {
	case dataType == "":
		return placeholder
	case dataType == "DATE":
		return fmt.Sprintf("TO_DATE(%s, %s)", placeholder, cursorDateFormat)
	case strings.Contains(dataType, "LOCAL TIME ZONE"):
		return fmt.Sprintf("CAST(FROM_TZ(TO_TIMESTAMP(%s, %s), 'UTC') AS TIMESTAMP WITH LOCAL TIME ZONE)", placeholder, cursorTimestampFormat)
	case strings.Contains(dataType, "TIME ZONE"):
		return fmt.Sprintf("FROM_TZ(TO_TIMESTAMP(%s, %s), 'UTC')", placeholder, cursorTimestampFormat)
	default:
		return fmt.Sprintf("TO_TIMESTAMP(%s, %s)", placeholder, cursorTimestampFormat)
	}
}

// cursorArgValue returns the text cursorArgSQL converts for a DATE or TIMESTAMP
// cursor value, and any other value unchanged. The value is a time while the
// capture runs and RFC 3339 text once loaded from a checkpoint. Zoned types are
// written in UTC, as cursorArgSQL reads them.
func cursorArgValue(val any, dataType string) (any, error) {
	if dataType == "" || val == nil {
		return val, nil
	}

	var t time.Time
	switch val := val.(type) {
	case time.Time:
		t = val
	case string:
		var err error
		if t, err = time.Parse(time.RFC3339Nano, val); err != nil {
			return nil, fmt.Errorf("value %q isn't a timestamp: %w", val, err)
		}
	default:
		return nil, fmt.Errorf("value %v of type %T isn't a timestamp", val, val)
	}

	if dataType == "DATE" {
		return t.Format("2006-01-02T15:04:05"), nil
	}
	if strings.Contains(dataType, "TIME ZONE") {
		t = t.UTC()
	}
	return t.Format("2006-01-02T15:04:05.000000000"), nil
}

func translateOracleValue(val any, databaseTypeName string) (any, error) {
	if val, ok := val.(float32); ok {
		if math.IsNaN(float64(val)) {
			return "NaN", nil
		} else if math.IsInf(float64(val), +1) {
			return "Infinity", nil
		} else if math.IsInf(float64(val), -1) {
			return "-Infinity", nil
		}
		return val, nil
	}
	if val, ok := val.(float64); ok {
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

var oracleDriver = &BatchSQLDriver{
	DocumentationURL:    "https://go.estuary.dev/source-oracle-batch",
	ConfigSchema:        generateConfigSchema(),
	Connect:             connectOracle,
	GenerateResource:    generateOracleResource,
	TranslateValue:      translateOracleValue,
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
	boilerplate.RunMain(oracleDriver)
}
