package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/rds/auth"
	iam "github.com/estuary/connectors/go/auth/iam"
	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	pgtls "github.com/estuary/connectors/go/postgres/tls"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	"github.com/estuary/connectors/sqlcapture"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/invopop/jsonschema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

var postgresDriver = &sqlcapture.Driver{
	ConfigSchema:     configSchema(),
	DocumentationURL: "https://go.estuary.dev/source-postgresql",
	Connect:          connectPostgres,
}

// The standard library `time.RFC3339Nano` is wrong for historical reasons, this
// format string is better because it always uses 9-digit fractional seconds, and
// thus it can be sorted lexicographically as bytes.
const sortableRFC3339Nano = "2006-01-02T15:04:05.000000000Z07:00"

func main() {
	boilerplate.RunMain(postgresDriver)
}

func connectPostgres(ctx context.Context, name string, cfg json.RawMessage, _ common.CreatedAt) (sqlcapture.Database, error) {
	var config Config
	if err := pf.UnmarshalStrict(cfg, &config); err != nil {
		return nil, fmt.Errorf("error parsing config json: %w", err)
	}
	config.SetDefaults()

	// If SSH Endpoint is configured, then try to start a tunnel before establishing connections
	if config.NetworkTunnel.InUse() {
		// FIXME/question: do we need to shut down the tunnel manually if it is a child process?
		// at the moment tunnel.Stop is not being called anywhere, but if the connector shuts down, the child process also shuts down.
		if _, err := config.NetworkTunnel.Start(ctx, config.Address, "5432"); err != nil {
			return nil, err
		}
	}

	var featureFlags = common.ParseFeatureFlags(config.Advanced.FeatureFlags, featureFlagDefaults)
	if config.Advanced.FeatureFlags != "" {
		logrus.WithField("flags", featureFlags).Info("parsed feature flags")
	}

	// This is a bit of an ugly hack to allow us to specify a single _value_ as part of a feature flag.
	// The alternative would be that we'd have to add a visible advanced option for what is really just
	// an internal mechanism for us to use.
	var initialBackfillCursor string
	var forceResetCursor string
	for flag, value := range featureFlags {
		if strings.HasPrefix(flag, "initial_backfill_cursor=") && value {
			initialBackfillCursor = strings.TrimPrefix(flag, "initial_backfill_cursor=")
		}
		if strings.HasPrefix(flag, "force_reset_cursor=") && value {
			forceResetCursor = strings.TrimPrefix(flag, "force_reset_cursor=")
		}
	}

	var db = &postgresDatabase{
		config:                &config,
		featureFlags:          featureFlags,
		initialBackfillCursor: initialBackfillCursor,
		forceResetCursor:      forceResetCursor,
	}
	if err := db.connect(ctx); err != nil {
		return nil, err
	}
	return db, nil
}

// Config tells the connector how to connect to and interact with the source database.
type Config struct {
	Address     string            `json:"address" jsonschema:"title=Server Address,description=The host or host:port at which the database can be reached." jsonschema_extras:"order=0"`
	User        string            `json:"user" jsonschema:"title=User,description=The database user to authenticate as.,default=flow_capture" jsonschema_extras:"order=1"`
	Password    string            `json:"password,omitempty" jsonschema:"-"`
	Database    string            `json:"database" jsonschema:"default=postgres,description=Logical database name to capture from." jsonschema_extras:"order=2"`
	HistoryMode bool              `json:"historyMode" jsonschema:"default=false,description=Capture change events without reducing them to a final state." jsonschema_extras:"order=3,nonsensitive=true"`
	Credentials *credentialConfig `json:"credentials" jsonschema:"title=Authentication" jsonschema_extras:"order=4,x-iam-auth=true,x-iam-azure-scope=https://ossrdbms-aad.database.windows.net/.default"`

	DiscoveryFilters discoveryFilters `json:"discoveryFilters,omitempty" jsonschema:"title=Discovery Filters,description=Options that restrict which tables are visible to discovery."`
	Advanced         advancedConfig   `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`

	NetworkTunnel *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your system through an SSH server that acts as a bastion host for your network."`
}

type authType string

const (
	UserPassword authType = "UserPassword"
	GCPIAM       authType = "GCPIAM"
	AWSIAM       authType = "AWSIAM"
	AzureIAM     authType = "AzureIAM"
)

type userPassword struct {
	Password string `json:"password" jsonschema:"title=Password,description=Database user's password" jsonschema_extras:"secret=true"`
}

type credentialConfig struct {
	AuthType authType `json:"auth_type"`

	userPassword
	iam.IAMConfig
	awsRDSEndpoint
}

// awsIAMConfig is the schema of the AWS IAM authentication option. The RDS
// endpoint isn't part of the shared iam.AWSConfig because only connectors that
// generate RDS authentication tokens can use it.
type awsIAMConfig struct {
	iam.AWSConfig
	awsRDSEndpoint
}

// credentialConfig embeds awsRDSEndpoint instead of awsIAMConfig because
// iam.IAMConfig already provides the iam.AWSConfig fields, and encoding/json
// ignores a field that two embedded structs both provide.
type awsRDSEndpoint struct {
	RDSEndpoint string `json:"aws_rds_endpoint,omitempty" jsonschema:"title=RDS Endpoint,description=The host or host:port of your RDS or Aurora endpoint. The connector generates its authentication tokens for this endpoint. Only needed when Server Address points at something in front of the database such as a PrivateLink endpoint or a load balancer. Defaults to Server Address."`
}

func (credentialConfig) JSONSchema() *jsonschema.Schema {
	subSchemas := []schemagen.OneOfSubSchemaT{
		schemagen.OneOfSubSchema("Password", userPassword{}, string(UserPassword)),
		schemagen.OneOfSubSchema("AWS IAM", awsIAMConfig{}, string(AWSIAM)),
		schemagen.OneOfSubSchema("Google Cloud IAM", iam.GCPConfig{}, string(GCPIAM)),
		schemagen.OneOfSubSchema("Azure IAM", iam.AzureConfig{}, string(AzureIAM)),
	}

	schema := schemagen.OneOfSchema("Authentication", "", "auth_type", string(UserPassword), subSchemas...)

	return schema
}

type advancedConfig struct {
	PublicationName           string   `json:"publicationName,omitempty" jsonschema:"default=flow_publication,description=The name of the PostgreSQL publication to replicate from."`
	SlotName                  string   `json:"slotName,omitempty" jsonschema:"default=flow_slot,description=The name of the PostgreSQL replication slot to replicate from."`
	WatermarksTable           string   `json:"watermarksTable,omitempty" jsonschema:"default=public.flow_watermarks,description=The name of the table used for watermark writes during backfills. Must be fully-qualified in '<schema>.<table>' form."`
	SkipBackfills             string   `json:"skip_backfills,omitempty" jsonschema:"title=Skip Backfills,description=A comma-separated list of fully-qualified table names which should not be backfilled."`
	BackfillChunkSize         int      `json:"backfill_chunk_size,omitempty" jsonschema:"title=Backfill Chunk Size,default=50000,description=The number of rows which should be fetched from the database in a single backfill query." jsonschema_extras:"nonsensitive=true"`
	SSLMode                   string   `json:"sslmode,omitempty" jsonschema:"title=SSL Mode,description=Overrides SSL connection behavior by setting the 'sslmode' parameter. 'verify-ca' and 'verify-full' trust public certificate authorities and the CAs of Amazon RDS and Google Cloud SQL (shared CA).,enum=disable,enum=allow,enum=prefer,enum=require,enum=verify-ca,enum=verify-full"`
	DiscoverSchemas           []string `json:"discover_schemas,omitempty" jsonschema:"title=Discovery Schema Selection,description=If this is specified only tables in the selected schema(s) will be automatically discovered. Omit all entries to discover tables from all schemas." jsonschema_extras:"nonsensitive=true"`
	MinimumBackfillXID        string   `json:"min_backfill_xid,omitempty" jsonschema:"title=Minimum Backfill XID,description=Only backfill rows with XMIN values greater (in a 32-bit modular comparison) than the specified XID. Helpful for reducing re-backfill data volume in certain edge cases." jsonschema_extras:"pattern=^[0-9]+$"`
	ReadOnlyCapture           bool     `json:"read_only_capture,omitempty" jsonschema:"title=Read-Only Capture,description=When set the capture will operate in read-only mode and avoid operations such as watermark writes. This comes with some tradeoffs; consult the connector documentation for more information." jsonschema_extras:"nonsensitive=true"`
	CaptureAsPartitions       bool     `json:"capture_as_partitions,omitempty" jsonschema:"title=Capture Partitioned Tables As Partitions,description=When set the capture will discover and capture partitioned tables as individual partitions rather than as a single root table. This requires the publication to be created without 'publish_via_partition_root'." jsonschema_extras:"nonsensitive=true"`
	DiscoverUnpublishedTables bool     `json:"discover_unpublished_tables,omitempty" jsonschema:"title=Discover Unpublished Tables,description=When set the capture will discover all tables including those not currently in the publication. Unpublished tables will be added to the publication at capture time if possible. Use with caution as this requires appropriate database permissions." jsonschema_extras:"nonsensitive=true"`
	SourceTag                 string   `json:"source_tag,omitempty" jsonschema:"title=Source Tag,description=When set the capture will add this value as the property 'tag' in the source metadata of each document." jsonschema_extras:"nonsensitive=true"`
	RediscoveryInterval       string   `json:"rediscovery_interval,omitempty" jsonschema:"title=Rediscovery Interval,default=15m,description=How often the connector re-runs discovery while a capture is running to notice schema changes and newly added tables. Accepts duration strings like '15m' or '1h'. Defaults to 15m when unspecified." jsonschema_extras:"pattern=^[0-9]+(ms|s|m|h)$"`
	FeatureFlags              string   `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
	StatementTimeout          string   `json:"statement_timeout,omitempty" jsonschema:"title=Statement Timeout,description=Overrides the statement timeout used by the connector. Leave blank to use the default of 2 minutes. Set to '0' to disable statement timeouts entirely.,enum=,enum=0,enum=30s,enum=1m,enum=2m,enum=5m,enum=30m,default=" jsonschema_extras:"nonsensitive=true"`

	DeprecatedDiscoverOnlyPublished bool `json:"discover_only_published,omitempty" jsonschema_extras:"x-hidden-field=true,nonsensitive=true"` // Unused, only supported to avoid breaking existing captures
}

var featureFlagDefaults = map[string]bool{
	// Raise the per-field truncation threshold from 8 MiB to 32 MiB for captures
	// with a single large column per row. The 64 MiB document limit still applies.
	"extended_field_truncation_threshold": false,

	// Replace any part of a json or jsonb value nested more than 122 levels deep with
	// {"flow_truncated":true}, for captures whose JSON values are nested more deeply
	// than Flow's runtime can parse or store.
	"truncate_deeply_nested_json": false,

	// When set, discovered collection schemas will request that schema inference be
	// used _in addition to_ the full column/types discovery we already do.
	"use_schema_inference": true,

	// When set, discovered collection schemas will be emitted as SourcedSchema messages
	// so that Flow can have access to 'official' schema information from the source DB.
	"emit_sourced_schemas": true,

	// When true, DATE columns are captured as YYYY-MM-DD dates. Historically these
	// used to be captured as RFC3339 timestamps, which is usually not what users expect.
	"date_as_date": true,

	// When true, TIME WITHOUT TIME ZONE columns (also known as TIME) are captured as strings
	// satisfying `format: time`. Historically these used to be captured as Unix microseconds,
	// which is usually not what users expect.
	"time_as_time": true,

	// When true, array columns are captured as an actual multidimensional array of values.
	// Confusingly, this is not the opposite of the 'flatten_arrays' flag. There are three
	// different ways we can handle arrays:
	//
	// - multidimensional_arrays=false and flatten_arrays=false: The legacy behavior, in
	//   which arrays are captured as a `{dimensions, elements}` object which combines a
	//   dimensions array (of integers) with a flattened elements array (of the array type).
	//   This is the only way that we can represent PostgreSQL arrays with specific JSON
	//   schema value types _and_ without discarding dimensionality information, but it's
	//   a pain to actually use the resulting data for any purpose.
	//
	// - multidimensional_arrays=false and flatten_arrays=true: The current default behavior,
	//   in which arrays are captured as just the `elements` array. This preserves JSON schema
	//   value types, but discards the dimensionality information in favor of being easier to
	//   use in the common case (1D arrays, or arrays where the dimensionality is unimportant).
	//
	// - multidimensional_arrays=true: A new opt-in behavior, in which arrays are captured as
	//   actual nested arrays as necessary to represent a specific value. The problem is, since
	//   PostgreSQL array dimensionality can vary wildly on a per-row basis, the JSON schema type
	//   for this would be disgusting and not actually usable by a materialization, so instead we
	//   just schematize this as `{type: array}` without any information about element types or
	//   the fact that elements might themselves be either scalars or arrays of the same type.
	"multidimensional_arrays": false,

	// When true (and so long as 'multidimensional_arrays' isn't also set) array columns are
	// captured as a flat array of values in the JSON output.
	"flatten_arrays": true,

	// When true, the connector will manage replication slot creation and deletion automatically.
	// This is the default, but advanced users could set `no_create_replication_slot` if they want
	// to manage their replication slots manually instead.
	"create_replication_slot": true,

	// When true, all prerequisite checks (both global and per-table) are skipped. This is intended
	// as an escape hatch for situations where the checks themselves are buggy or do not apply.
	"skip_prerequisites": false,

	// When true, per-table prerequisite checks are skipped. Implied by `skip_prerequisites`.
	"skip_table_prerequisites": false,

	// When true, pending streams are activated for replication before the initial catch-up
	// stream and the replication cursor is preserved even when every binding is new, so a
	// newly added or re-backfilled binding observes changes from the checkpointed cursor
	// onward. Only safe when no DDL affected those tables since that cursor.
	"activate_streams_before_catchup": false,
}

// slotNameRegex and watermarksTableRegex match valid unquoted identifiers. The
// names have to stay unquoted because quoting would stop Postgres from
// lowercasing them, so a name like `public.Flow_Watermarks` would refer to a
// different table.
var (
	slotNameRegex        = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	watermarksTableRegex = regexp.MustCompile(`^[\p{L}_][\p{L}\p{N}_$]*\.[\p{L}_][\p{L}\p{N}_$]*$`)
)

// Validate checks that the configuration possesses all required properties.
func (c *Config) Validate() error {
	if c.Address == "" {
		return errors.New("missing 'address'")
	}
	if c.User == "" {
		return errors.New("missing 'user'")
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
	}

	// Connection poolers like pgbouncer or the Supabase one are not supported. They will silently
	// ignore the `replication=database` option, meaning that captures can never be successful, and
	// they can introduce other weird failure modes which aren't worth trying to fix given that core
	// incompatibility.
	//
	// It might be useful to add a generic "are we connected via a pooler" heuristic if we can figure
	// one out. Until then all we can do is check for specific address patterns that match common ones
	// we see people trying to use. Even once we have a generic check this is probably still useful,
	// since it lets us name the specific thing they're using and give instructions for precisely how
	// to get the correct address instead.
	if strings.HasSuffix(c.Address, ".pooler.supabase.com:6543") || strings.HasSuffix(c.Address, ".pooler.supabase.com") {
		return cerrors.NewUserError(nil, fmt.Sprintf("address must be a direct connection: address %q is using the Supabase connection pooler, consult go.estuary.dev/supabase-direct-address for details", c.Address))
	}

	if c.Advanced.WatermarksTable != "" && !strings.Contains(c.Advanced.WatermarksTable, ".") {
		return fmt.Errorf("invalid 'watermarksTable' configuration: table name %q must be fully-qualified as \"<schema>.<table>\"", c.Advanced.WatermarksTable)
	}
	if c.Advanced.WatermarksTable != "" && !c.Advanced.ReadOnlyCapture && !watermarksTableRegex.MatchString(c.Advanced.WatermarksTable) {
		return fmt.Errorf("invalid 'watermarksTable' configuration: in %q, the schema and table names must each start with a letter or '_' and contain only letters, digits, '_', and '$'", c.Advanced.WatermarksTable)
	}
	if c.Advanced.SlotName != "" && !slotNameRegex.MatchString(c.Advanced.SlotName) {
		return fmt.Errorf("invalid 'slotName' configuration: %q must start with a letter or '_' and contain only letters, digits, and '_'", c.Advanced.SlotName)
	}
	if c.Advanced.MinimumBackfillXID != "" {
		if _, err := strconv.ParseUint(c.Advanced.MinimumBackfillXID, 10, 64); err != nil {
			return fmt.Errorf("invalid 'min_backfill_xid' configuration: %q must be a non-negative integer", c.Advanced.MinimumBackfillXID)
		}
	}
	if c.Advanced.SkipBackfills != "" {
		for _, skipStreamID := range strings.Split(c.Advanced.SkipBackfills, ",") {
			if !strings.Contains(skipStreamID, ".") {
				return fmt.Errorf("invalid 'skipBackfills' configuration: table name %q must be fully-qualified as \"<schema>.<table>\"", skipStreamID)
			}
		}
	}
	if c.Advanced.SSLMode != "" {
		if !slices.Contains([]string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}, c.Advanced.SSLMode) {
			return fmt.Errorf("invalid 'sslmode' configuration: unknown setting %q", c.Advanced.SSLMode)
		}
	}
	for _, s := range c.Advanced.DiscoverSchemas {
		if len(s) == 0 {
			return fmt.Errorf("discovery schema selection must not contain any entries that are blank: To discover tables from all schemas, remove all entries from the discovery schema selection list. To discover tables only from specific schemas, provide their names as non-blank entries")
		}
	}
	if c.Advanced.StatementTimeout != "" {
		if _, err := time.ParseDuration(c.Advanced.StatementTimeout); err != nil {
			return fmt.Errorf("invalid statement timeout %q: %w", c.Advanced.StatementTimeout, err)
		}
	}
	if err := sqlcapture.ValidateRediscoveryInterval(c.Advanced.RediscoveryInterval); err != nil {
		return err
	}
	if err := c.DiscoveryFilters.Validate(); err != nil {
		return err
	}

	return nil
}

// SetDefaults fills in the default values for unset optional parameters.
func (c *Config) SetDefaults() {
	// Note these are 1:1 with 'omitempty' in Config field tags,
	// which cause these fields to be emitted as non-required.
	if c.Advanced.SlotName == "" {
		c.Advanced.SlotName = "flow_slot"
	}
	if c.Advanced.PublicationName == "" {
		c.Advanced.PublicationName = "flow_publication"
	}
	if c.Advanced.WatermarksTable == "" {
		c.Advanced.WatermarksTable = "public.flow_watermarks"
	}
	if c.Advanced.BackfillChunkSize <= 0 {
		c.Advanced.BackfillChunkSize = 50000
	}

	// The address config property should accept a host or host:port
	// value, and if the port is unspecified it should be the PostgreSQL
	// default 5432.
	if !strings.Contains(c.Address, ":") {
		c.Address += ":5432"
	}
	if c.Credentials != nil && c.Credentials.RDSEndpoint != "" && !strings.Contains(c.Credentials.RDSEndpoint, ":") {
		c.Credentials.RDSEndpoint += ":5432"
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

// EffectivePassword returns the secret to present as the Postgres password for the
// configured authentication method. For AWS IAM, each call mints a new RDS auth token
// from the session credentials the runtime injects.
func (c *Config) EffectivePassword(ctx context.Context) (string, error) {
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
			// RDS only accepts a token generated for its own endpoint's host and port.
			// Those differ from Address when we connect through a PrivateLink endpoint
			// or a load balancer.
			var tokenAddress = c.Address
			if c.Credentials.RDSEndpoint != "" {
				tokenAddress = c.Credentials.RDSEndpoint
			}
			pass, err = auth.BuildAuthToken(
				ctx,
				tokenAddress,
				c.Credentials.AWSRegion,
				c.User,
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
	return pass, nil
}

// ToURI converts the Config to a DSN string.
func (c *Config) ToURI(ctx context.Context) (string, error) {
	var address = c.Address
	// If SSH Tunnel is configured, we are going to create a tunnel from localhost:5432
	// to address through the bastion server, so we use the tunnel's address
	if c.NetworkTunnel.InUse() {
		address = "localhost:5432"
	}

	var user = c.User
	pass, err := c.EffectivePassword(ctx)
	if err != nil {
		return "", err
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
	params.Set("application_name", "estuary_flow")

	// Lower TCP keepalive settings so that half-open connections are detected more
	// quickly. With these settings a dead connection will be noticed within ~5 minutes
	// rather than the OS default of 2+ hours.
	params.Set("tcp_keepalives_idle", "120")
	params.Set("tcp_keepalives_interval", "30")
	params.Set("tcp_keepalives_count", "6")

	// Set SSL mode - user configuration takes precedence, then cloud IAM defaults
	if c.Advanced.SSLMode != "" {
		params.Set("sslmode", c.Advanced.SSLMode)
	} else if c.Credentials != nil && (c.Credentials.AuthType == GCPIAM || c.Credentials.AuthType == AzureIAM) {
		// Enable SSL for cloud provider IAM connections by default when not explicitly set
		params.Set("sslmode", "require")
	}
	if len(params) > 0 {
		uri.RawQuery = params.Encode()
	}
	return uri.String(), nil
}

func configSchema() json.RawMessage {
	var schema = schemagen.GenerateSchema("PostgreSQL Connection", &Config{})
	var configSchema, err = schema.MarshalJSON()
	if err != nil {
		panic(err)
	}
	return json.RawMessage(configSchema)
}

type postgresDatabase struct {
	config          *Config
	conn            *pgxpool.Pool
	explained       map[sqlcapture.StreamID]struct{} // Tracks tables which have had an `EXPLAIN` run on them during this connector invocation
	includeTxIDs    map[sqlcapture.StreamID]bool     // Tracks which tables should have XID properties in their replication metadata
	tablesPublished map[sqlcapture.StreamID]bool     // Tracks which tables are part of the configured publication

	tableStatistics map[sqlcapture.StreamID]*postgresTableStatistics // Tracks table statistics for the current connector invocation

	// Counts of replication events discarded because the table isn't currently active.
	discardCounts struct {
		sync.Mutex
		byStream map[sqlcapture.StreamID]int64
	}

	featureFlags          map[string]bool // Parsed feature flag settings with defaults applied
	initialBackfillCursor string          // When set, this cursor will be used instead of the current WAL end when a backfill resets the cursor
	forceResetCursor      string          // When set, this cursor will be used instead of the checkpointed one regardless of backfilling. DO NOT USE unless you know exactly what you're doing.

	connectRetryPolicy *connectRetryPolicy // Overrides defaultConnectRetryPolicy, for tests.
}

func (db *postgresDatabase) HistoryMode() bool {
	return db.config.HistoryMode
}

func (db *postgresDatabase) ActivateStreamsBeforeCatchup() bool {
	return db.featureFlags["activate_streams_before_catchup"]
}

// The statement timeout applied to database connections when none is configured.
const defaultStatementTimeout = 2 * time.Minute

func (db *postgresDatabase) connect(ctx context.Context) error {
	logrus.WithFields(logrus.Fields{
		"address":  db.config.Address,
		"user":     db.config.User,
		"database": db.config.Database,
		"slot":     db.config.Advanced.SlotName,
	}).Info("connecting to database")

	var connURI, err = db.config.ToURI(ctx)
	if err != nil {
		return fmt.Errorf("error generating connectiong URL: %w", err)
	}
	config, err := pgxpool.ParseConfig(connURI)
	if err != nil {
		return fmt.Errorf("error parsing database uri: %w", err)
	}
	pgtls.Configure(&config.ConnConfig.Config, db.config.Advanced.SSLMode, db.config.tlsServerHost())
	if config.ConnConfig.ConnectTimeout == 0 {
		config.ConnConfig.ConnectTimeout = 20 * time.Second
	}
	// By default the pool gives every connection it opens the password from connURI.
	// With AWS IAM auth, that password is a token that expires after fifteen minutes,
	// and the pool keeps opening connections for as long as the capture runs. We give
	// each connection a fresh password to prevent the pool from using a potentially
	// expired password when it opens a new connection.
	config.BeforeConnect = func(ctx context.Context, cc *pgx.ConnConfig) error {
		var pass, err = db.config.EffectivePassword(ctx)
		if err != nil {
			return err
		}
		cc.Password = pass
		return nil
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		// Register custom datatype handling details.
		if err := registerDatatypeTweaks(ctx, conn, conn.TypeMap()); err != nil {
			return err
		}

		// Attempt (non-fatal) to set the statement_timeout parameter. If a timeout is
		// configured in settings we use that, otherwise fall back to a conservative
		// default which bounds runaway queries.
		var statementTimeout = fmt.Sprintf("%d", defaultStatementTimeout.Milliseconds())
		if db.config.Advanced.StatementTimeout != "" {
			if timeout, err := time.ParseDuration(db.config.Advanced.StatementTimeout); err == nil {
				statementTimeout = fmt.Sprintf("%d", timeout.Milliseconds())
			}
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("SET statement_timeout = %s;", statementTimeout)); err != nil {
			logrus.WithFields(logrus.Fields{"err": err, "timeout": statementTimeout}).Debug("failed to set statement_timeout")
		}

		// Ask the database never to use parallel workers for our queries. In general they shouldn't
		// be something we need, and sometimes the query planner makes really bad decisions when they
		// are used, most notably when it sees a simple `WHERE ctid > $1 AND ctid <= $2` keyless backfill
		// query and decides to use parallel workers scanning the entire table instead of a TID Range Scan.
		if _, err := conn.Exec(ctx, "SET max_parallel_workers_per_gather TO 0"); err != nil {
			logrus.WithField("err", err).Warn("error attempting to disable parallel workers")
		}
		return nil
	}
	var pool *pgxpool.Pool
	var openPool = func(ctx context.Context) error {
		var p, err = pgxpool.NewWithConfig(ctx, config)
		if err != nil {
			return err
		}
		// The pool connects lazily, so without a ping a connection failure
		// surfaces from whichever query happens to run first.
		if err := p.Ping(ctx); err != nil {
			p.Close()
			return err
		}
		pool = p
		return nil
	}
	if sqlcapture.IsCaptureStartup(ctx) {
		// A capture which fails to start raises an alert, and connection resets or
		// timeouts at startup often clear up on their own within seconds. Validate
		// and Discover report the failure straight away instead, since a person is
		// usually waiting on them.
		var policy = defaultConnectRetryPolicy
		if db.connectRetryPolicy != nil {
			policy = *db.connectRetryPolicy
		}
		err = retryConnect(ctx, policy, openPool)
	} else {
		err = openPool(ctx)
	}
	if err != nil {
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
			switch pgErr.Code {
			case "28P01":
				return cerrors.NewUserError(err, "incorrect username or password")
			case "3D000":
				return cerrors.NewUserError(err, fmt.Sprintf("database %q does not exist", db.config.Database))
			case "42501":
				return cerrors.NewUserError(err, fmt.Sprintf("user %q does not have CONNECT privilege to database %q", db.config.User, db.config.Database))
			}
		}

		return fmt.Errorf("unable to connect to database: %w", err)
	}

	// Log the effective statement_timeout for visibility.
	var actualTimeout string
	if err := pool.QueryRow(ctx, "SHOW statement_timeout").Scan(&actualTimeout); err != nil {
		logrus.WithField("err", err).Warn("failed to query statement_timeout")
	} else {
		logrus.WithField("timeout", actualTimeout).Info("queried statement_timeout")
	}

	db.conn = pool
	return nil
}

func (db *postgresDatabase) Close(ctx context.Context) error {
	db.conn.Close()
	return nil
}

func (db *postgresDatabase) SourceMetadataSchema(writeSchema bool) *jsonschema.Schema {
	var sourceSchema = (&jsonschema.Reflector{
		ExpandedStruct:            true,
		DoNotReference:            true,
		AllowAdditionalProperties: writeSchema,
	}).Reflect(&postgresSource{})
	sourceSchema.Version = ""
	if db.config.Advanced.SourceTag == "" {
		sourceSchema.Properties.Delete("tag")
	}
	return sourceSchema
}

func (db *postgresDatabase) FallbackCollectionKey() []string {
	return []string{"/_meta/source/loc/0", "/_meta/source/loc/1", "/_meta/source/loc/2"}
}

func (db *postgresDatabase) RediscoveryInterval() time.Duration {
	return sqlcapture.ParseRediscoveryInterval(db.config.Advanced.RediscoveryInterval)
}

func (db *postgresDatabase) ReplicationPollingInterval() time.Duration {
	return 0 // Logical replication events arrive continuously rather than being polled for.
}

func (db *postgresDatabase) ShouldBackfill(streamID sqlcapture.StreamID) bool {
	// Allow the setting "*.*" to skip backfilling any tables.
	if db.config.Advanced.SkipBackfills == "*.*" {
		return false
	}

	if db.config.Advanced.SkipBackfills != "" {
		// This repeated splitting is a little inefficient, but this check is done at
		// most once per table during connector startup and isn't really worth caching.
		for _, skipStreamID := range strings.Split(db.config.Advanced.SkipBackfills, ",") {
			if strings.EqualFold(streamID.String(), skipStreamID) {
				return false
			}
		}
	}
	return true
}

// TODO: Implement backfill signals for this connector.
func (db *postgresDatabase) BackfillSignals() (sqlcapture.BackfillSignals, error) {
	return sqlcapture.BackfillSignals{}, sqlcapture.ErrBackfillSignalsNotImplemented
}

func (db *postgresDatabase) RequestTxIDs(schema, table string) {
	if db.includeTxIDs == nil {
		db.includeTxIDs = make(map[sqlcapture.StreamID]bool)
	}
	db.includeTxIDs[sqlcapture.JoinStreamID(schema, table)] = true
}
