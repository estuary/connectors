package connector

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"text/template"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/estuary/connectors/go/blob"
	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	"github.com/estuary/connectors/go/dbt"
	m "github.com/estuary/connectors/go/materialize"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	// Imported for side-effects (registers the required stdsql driver)
	_ "github.com/jackc/pgx/v5/stdlib"
)

const (
	// This is the maximum length that any redshift VARCHAR column can be. There is no variable
	// unlimited length text column type (equivalent to Postgres TEXT type, for example), and there
	// are negative query performance implications from creating string columns with this maximum
	// length by default.
	//
	// Because of this we create string columns as their default maximum length of 256 characters
	// initially (somewhat confusingly, using the Redshift TEXT type, which is actually a
	// VARCHAR(256)), and only enlarge the columns to the maximum length if we observe a string that
	// is longer than 256 bytes.
	//
	// Strings longer than 65535 bytes will be truncated automatically by Redshift: In the
	// materialized columns if they are included in the field selection via setting TRUNCATECOLUMNS
	// in the COPY command, and in the `flow_document` column by setting
	// `json_parse_truncate_strings=ON` in the session that performs the Store to the target table.
	redshiftVarcharMaxLength = 65535

	// The default TEXT column is an alias for VARCHAR(256).
	redshiftTextColumnLength = 256
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"datetime_keys_as_string":          common.FlagEnabled,
	"s3_use_dualstack_endpoints":       common.FlagDisabled,
	"retain_existing_data_on_backfill": common.FlagDisabled,
	"native_binary_column_type":        common.FlagEnabled,
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

type advancedConfig struct {
	NoFlowDocument bool   `json:"no_flow_document,omitempty" jsonschema:"title=Exclude Flow Document,description=When enabled the root document will not be required for standard updates.,default=false" jsonschema_extras:"nonsensitive=true"`
	FeatureFlags   string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

type config struct {
	Address            string                      `json:"address" jsonschema:"title=Address,description=Host and port of the database. Example: red-shift-cluster-name.account.us-east-2.redshift.amazonaws.com:5439" jsonschema_extras:"order=0"`
	User               string                      `json:"user" jsonschema:"title=User,description=Database user to connect as." jsonschema_extras:"order=1"`
	Password           string                      `json:"password" jsonschema:"title=Password,description=Password for the specified database user." jsonschema_extras:"secret=true,order=2"`
	Database           string                      `json:"database,omitempty" jsonschema:"title=Database,description=Name of the logical database to materialize to. The materialization will attempt to connect to the default database for the provided user if omitted." jsonschema_extras:"order=3"`
	Schema             string                      `json:"schema,omitempty" jsonschema:"title=Database Schema,default=public,description=Database schema for bound collection tables (unless overridden within the binding resource configuration) as well as the flow_checkpoints_v1 metadata table." jsonschema_extras:"order=4"`
	Bucket             string                      `json:"bucket" jsonschema:"title=S3 Staging Bucket,description=Name of the S3 bucket to use for staging data loads." jsonschema_extras:"order=5"`
	AWSAccessKeyID     string                      `json:"awsAccessKeyId" jsonschema:"title=Access Key ID,description=AWS Access Key ID for reading and writing data to the S3 staging bucket." jsonschema_extras:"order=6"`
	AWSSecretAccessKey string                      `json:"awsSecretAccessKey" jsonschema:"title=Secret Access Key,description=AWS Secret Access Key for reading and writing data to the S3 staging bucket." jsonschema_extras:"secret=true,order=7"`
	Region             string                      `json:"region" jsonschema:"title=Region,description=Region of the S3 staging bucket. For optimal performance this should be in the same region as the Redshift database cluster." jsonschema_extras:"order=8"`
	BucketPath         string                      `json:"bucketPath,omitempty" jsonschema:"title=Bucket Path,description=A prefix that will be used to store objects in S3." jsonschema_extras:"order=9"`
	HardDelete         bool                        `json:"hardDelete,omitempty" jsonschema:"title=Hard Delete,description=If this option is enabled items deleted in the source will also be deleted from the destination. By default is disabled and _meta/op in the destination will signify whether rows have been deleted (soft-delete).,default=false" jsonschema_extras:"order=10,nonsensitive=true"`
	Schedule           m.ScheduleConfig            `json:"syncSchedule,omitempty" jsonschema:"title=Sync Schedule,description=Configure schedule of transactions for the materialization."`
	DBTJobTrigger      dbt.JobConfig               `json:"dbt_job_trigger,omitempty" jsonschema:"title=dbt Cloud Job Trigger,description=Trigger a dbt Job when new data is available"`
	NetworkTunnel      *networkTunnel.TunnelConfig `json:"networkTunnel,omitempty" jsonschema:"title=Network Tunnel,description=Connect to your Redshift cluster through an SSH server that acts as a bastion host for your network."`

	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`
}

func (c config) Validate() error {
	var requiredProperties = [][]string{
		{"address", c.Address},
		{"user", c.User},
		{"password", c.Password},
		{"bucket", c.Bucket},
		{"awsAccessKeyId", c.AWSAccessKeyID},
		{"awsSecretAccessKey", c.AWSSecretAccessKey},
		{"region", c.Region},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if err := c.Schedule.Validate(); err != nil {
		return err
	}

	if err := c.DBTJobTrigger.Validate(); err != nil {
		return err
	}

	if err := blob.ValidateBucketPath(c.effectiveBucketPath()); err != nil {
		return fmt.Errorf("bucketPath %w", err)
	}

	return nil
}

func (c config) effectiveBucketPath() string {
	// If BucketPath starts with a / trim the leading / so that we don't end up with repeated /
	// chars in the URI and so that the object key does not start with a /.
	return strings.TrimPrefix(c.BucketPath, "/")
}

func (c config) DefaultNamespace() string {
	return c.Schema
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

func (c config) networkTunnelEnabled() bool {
	return c.NetworkTunnel.InUse()
}

func (c config) toURI() string {
	var address = c.Address
	// If SSH Tunnel is configured, we are going to create a tunnel from localhost:5432 to address
	// through the bastion server, so we use the tunnel's address
	if c.networkTunnelEnabled() {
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

	// Always require encryption when not connecting through a tunnel.
	if !c.networkTunnelEnabled() {
		uri.RawQuery = "sslmode=require"
	}

	return uri.String()
}

func (c config) toS3Client(ctx context.Context, featureFlags map[string]bool) (*s3.Client, error) {
	opts := []func(*awsConfig.LoadOptions) error{
		awsConfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(c.AWSAccessKeyID, c.AWSSecretAccessKey, ""),
		),
		awsConfig.WithRegion(c.Region),
		awsConfig.WithRetryMaxAttempts(7),
	}
	if featureFlags["s3_use_dualstack_endpoints"] {
		opts = append(opts, awsConfig.WithUseDualStackEndpoint(aws.DualStackEndpointStateEnabled))
	}

	awsCfg, err := awsConfig.LoadDefaultConfig(ctx, opts...)

	if err != nil {
		return nil, err
	}

	return s3.NewFromConfig(awsCfg), nil
}

type tableConfig struct {
	Table  string `json:"table" jsonschema:"title=Table,description=Name of the database table." jsonschema_extras:"x-collection-name=true"`
	Schema string `json:"schema,omitempty" jsonschema:"title=Alternative Schema,description=Alternative schema for this table (optional)." jsonschema_extras:"x-schema-name=true"`
	Delta  bool   `json:"delta_updates,omitempty" jsonschema:"default=false,title=Delta Update,description=Should updates to this table be done via delta updates. Default is false." jsonschema_extras:"x-delta-updates=true,nonsensitive=true"`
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
		DocumentationURL: "https://go.estuary.dev/materialize-redshift",
		StartTunnel: func(ctx context.Context, cfg config) error {
			// If SSH Endpoint is configured, then try to start a tunnel before establishing connections
			if cfg.networkTunnelEnabled() {
				if _, err := cfg.NetworkTunnel.Start(ctx, cfg.Address, "5432"); err != nil {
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

			db, err := stdsql.Open("pgx", cfg.toURI())
			if err != nil {
				return nil, fmt.Errorf("opening db: %w", err)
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

			var caseSensitiveIdentifier string
			if err := db.QueryRowContext(ctx, "SHOW enable_case_sensitive_identifier;").Scan(&caseSensitiveIdentifier); err != nil {
				return nil, fmt.Errorf("querying enable_case_sensitive_identifier: %w", err)
			}

			var caseSensitiveIdentifierEnabled = strings.EqualFold(caseSensitiveIdentifier, "on")
			var dialect = createRsDialect(caseSensitiveIdentifierEnabled, featureFlags)
			var templates = renderTemplates(dialect)

			if caseSensitiveIdentifierEnabled {
				log.WithField("caseSensitiveIdentifierEnabled", caseSensitiveIdentifierEnabled).Info("detected value for enable_case_sensitive_identifier")
			}

			if cfg.Advanced.FeatureFlags != "" {
				log.WithField("flags", featureFlags).Info("parsed feature flags")
			}

			return &sql.Endpoint[config]{
				Config:    cfg,
				Dialect:   dialect,
				SerPolicy: boilerplate.SerPolicyStd,
				// Creates the row that holds applied-transaction tokens; the
				// fence itself is unused.
				MetaCheckpoints:     sql.FlowCheckpointsTable(metaBase),
				NewClient:           newClient,
				CreateTableTemplate: templates.createTargetTable,
				NewTransactor:       prepareNewTransactor(templates, caseSensitiveIdentifierEnabled),
				ConcurrentApply:     true,
				NoFlowDocument:      cfg.Advanced.NoFlowDocument,
				KeyChangeInPlace:    true,
				Options: m.MaterializeOptions{
					ExtendedLogging: true,
					AckSchedule: &m.AckScheduleOption{
						Config: cfg.Schedule,
						Jitter: []byte(cfg.Address),
					},
					DBTJobTrigger: &cfg.DBTJobTrigger,
				},
			}, nil
		},
		PreReqs: preReqs,
	}
}

type transactor struct {
	templates                      templates
	bindings                       []*binding
	be                             *m.BindingEvents
	profiler                       *boilerplate.QueryProfiler
	cfg                            config
	store                          *s3Store
	caseSensitiveIdentifierEnabled bool
	dialect                        sql.Dialect

	rangeKey string
	// The shard whose key range begins at 0 applies every shard's staged
	// work; the others only stage.
	primary          bool
	checkpointsTable *checkpointsTable
	// IDs of every stateItem already committed, across the materialization.
	committedTokens map[string]bool
	// The whole state: staged transactions not yet applied, from every shard.
	state connectorState
	// inferredDeletesEnabled permits deleting the rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a backfill that
	// completed in the current transaction, for staging by Store.
	inferredDeletes map[int]time.Time
	// Set only for a task crossing over from the old format, whose row still
	// holds the runtime checkpoint and whose state has nothing staged.
	runtimeCheckpoint m.RuntimeCheckpoint
	// The runtime checkpoint of the most recent StartCommit in this process,
	// mirrored into the checkpoints row so a downgraded connector can resume
	// from it. Nil until a StartCommit has actually run here, which a
	// recovery Acknowledge (settling work recovered from the state, with no
	// preceding StartCommit in this process) must not mistake for one.
	//
	// Known accepted gap: a recovery Acknowledge durably applies its work to
	// Redshift while correctly leaving this mirror stale (there is no fresh
	// checkpoint to advance it to). Downgrading to a pre-migration binary
	// while that gap is open makes the runtime replay the just-applied
	// transaction against a binary with no idempotency mechanism of its own;
	// a MERGE binding self-heals, but a delta-updates (no-MERGE) binding
	// duplicates those rows. The gap closes on its own at the next
	// StartCommit in this process, but stays open indefinitely on an idle
	// task. Do not downgrade a task that has crashed and recovered without
	// first confirming at least one more transaction has committed since.
	lastRuntimeCheckpoint []byte
}

var _ m.Transactor = (*transactor)(nil)

func (d *transactor) RecoverCheckpoint(_ context.Context, _ pf.MaterializationSpec, _ pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return d.runtimeCheckpoint, nil
}

func prepareNewTransactor(
	templates templates,
	caseSensitiveIdentifierEnabled bool,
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
			templates:                      templates,
			cfg:                            cfg,
			be:                             be,
			caseSensitiveIdentifierEnabled: caseSensitiveIdentifierEnabled,
			rangeKey:                       rangeKeyOf(fence.KeyBegin, fence.KeyEnd),
			primary:                        fence.KeyBegin == 0,
			dialect:                        ep.Dialect,
			checkpointsTable: &checkpointsTable{
				table:           ep.Dialect.Identifier(fence.TablePath...),
				materialization: fence.Materialization.String(),
				keyBegin:        fence.KeyBegin,
				keyEnd:          fence.KeyEnd,
			},
			committedTokens:        make(map[string]bool),
			state:                  make(connectorState),
			inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
		}

		client, err := d.cfg.toS3Client(ctx, featureFlags)
		if err != nil {
			return nil, err
		}
		d.store = newS3Store(client, d.cfg.Bucket)

		for _, target := range bindings {
			if err = d.addBinding(target, is); err != nil {
				return nil, fmt.Errorf("addBinding of %s: %w", target.Path, err)
			}
		}
		d.profiler = newQueryProfiler(cfg, d.bindings)

		// The crossover decision below needs the state before the runtime
		// hands it over separately.
		state, err := parseState(open.StateJson)
		if err != nil {
			return nil, err
		}

		conn, err := pgx.Connect(ctx, d.cfg.toURI())
		if err != nil {
			return nil, fmt.Errorf("open pgx.Connect: %w", err)
		}
		defer conn.Close(ctx)

		if err := d.checkpointsTable.ensureTokensColumn(ctx, conn); err != nil {
			return nil, err
		}

		var legacyCheckpoint []byte
		var crossedOver bool
		if d.committedTokens, legacyCheckpoint, crossedOver, err = d.checkpointsTable.readAll(ctx, conn); err != nil {
			return nil, err
		}
		if d.primary {
			d.state = state
		}

		// A shard's row is authoritative only until it has staged a
		// transaction: after that the recovery log is, and returning the
		// row's checkpoint would rewind the runtime and stage that
		// transaction twice. A row this connector has already written to
		// once is never authoritative again, even though it keeps mirroring
		// a legacy checkpoint from then on.
		if legacyCheckpoint != nil && !crossedOver && !state.hasRange(d.rangeKey) {
			d.runtimeCheckpoint = legacyCheckpoint
		}

		return d, nil
	}
}

type binding struct {
	target                    sql.Table
	nullFieldsToStrip         []string
	varcharColumnMetas        []VarcharColumnMeta
	loadFile                  *stagedFile
	storeFile                 *stagedFile
	deleteFile                *stagedFile
	createLoadTableTemplate   *template.Template
	createStoreTableTemplate  *template.Template
	createDeleteTableTemplate *template.Template
	mergeIntoSQL              string
	deleteQuerySQL            string
	loadQuerySQL              string
	// inferredDeletesSQL deletes the rows published before a boundary, or with
	// soft deletes marks them deleted. It is empty when inferredDeletesReason
	// says why the binding can't apply inferred deletes.
	inferredDeletesSQL    string
	inferredDeletesReason error

	// The transaction being staged, if any.
	staged *stateItem
}

// VarcharColumnMeta contains metadata about Redshift varchar columns. Currently this is just the
// maximum length of the field as reported from the database, populated upon connector startup.
type VarcharColumnMeta struct {
	Identifier string
	MaxLength  int
	IsVarchar  bool
}

func (t *transactor) addBinding(target sql.Table, is *boilerplate.InfoSchema) error {
	var b = &binding{
		target:     target,
		loadFile:   newStagedFile(t.store, t.cfg.effectiveBucketPath(), target.KeyNames()),
		storeFile:  newStagedFile(t.store, t.cfg.effectiveBucketPath(), target.ColumnNames()),
		deleteFile: newStagedFile(t.store, t.cfg.effectiveBucketPath(), target.KeyNames()),
	}

	if t.cfg.Advanced.NoFlowDocument {
		b.nullFieldsToStrip = target.NullablePropertiesToStrip()
	}

	// Choose appropriate templates based on configuration
	var loadQueryTemplate = t.templates.loadQuery
	if t.cfg.Advanced.NoFlowDocument {
		loadQueryTemplate = t.templates.loadQueryNoFlowDocument
	}

	// Render templates that rely only on the target table.
	for _, m := range []struct {
		sql *string
		tpl *template.Template
	}{
		{&b.mergeIntoSQL, t.templates.mergeInto},
		{&b.deleteQuerySQL, t.templates.deleteQuery},
		{&b.loadQuerySQL, loadQueryTemplate},
	} {
		var err error
		if *m.sql, err = sql.RenderTableTemplate(target, m.tpl); err != nil {
			return err
		}
	}

	b.inferredDeletesSQL, b.inferredDeletesReason = setupInferredDeletes(target, t.cfg.HardDelete)

	// The load/store/delete tables template are re-evaluated every transaction
	// to account for the specific string lengths observed for string keys.
	b.createLoadTableTemplate = t.templates.createLoadTable
	b.createStoreTableTemplate = t.templates.createStoreTable
	b.createDeleteTableTemplate = t.templates.createDeleteTable

	// Retain column metadata information for this binding as a snapshot of the target table
	// configuration when the connector started, indexed in the same order as values will be
	// received from the runtime for Store requests. Only VARCHAR columns will have non-zero-valued
	// varcharColumnMeta.
	allColumns := target.Columns()
	columnMetas := make([]VarcharColumnMeta, len(allColumns))
	for idx, col := range allColumns {
		existing := is.GetResource(target.Path).GetField(col.Field)
		if existing.Type == "character varying" {
			columnMetas[idx] = VarcharColumnMeta{
				Identifier: col.Identifier,
				MaxLength:  existing.CharacterMaxLength,
				IsVarchar:  true,
			}

			log.WithFields(log.Fields{
				"table":            b.target.Identifier,
				"column":           col.Identifier,
				"varcharMaxLength": existing.CharacterMaxLength,
				"collection":       b.target.Source.String(),
				"field":            col.Field,
			}).Debug("matched string collection field to table VARCHAR column")
		}
	}
	b.varcharColumnMetas = columnMetas

	t.bindings = append(t.bindings, b)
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
	if hardDelete {
		return fmt.Sprintf("DELETE FROM %s WHERE %s < $1;", target.Identifier, published.Identifier), nil
	}
	op, err := target.MetaOpColumn()
	if err != nil {
		return "", err
	}
	// Redshift has no IS DISTINCT FROM.
	return fmt.Sprintf("UPDATE %s SET %s = 'd' WHERE %s < $1 AND (%s IS NULL OR %s <> 'd');",
		target.Identifier, op.Identifier, published.Identifier, op.Identifier, op.Identifier), nil
}

// copyFromS3 renders the COPY of a staged manifest into target.
func (t *transactor) copyFromS3(target string, manifestKey string, truncateColumns bool) (string, error) {
	var sql strings.Builder
	if err := t.templates.copyFromS3.Execute(&sql, copyFromS3Params{
		Target:                         target,
		ManifestURL:                    t.store.objectURI(manifestKey),
		Config:                         t.cfg,
		CaseSensitiveIdentifierEnabled: t.caseSensitiveIdentifierEnabled,
		TruncateColumns:                truncateColumns,
	}); err != nil {
		return "", fmt.Errorf("rendering COPY for %s: %w", target, err)
	}
	return sql.String(), nil
}

func (t *transactor) UnmarshalState(state json.RawMessage) error {
	if !t.primary {
		return nil
	}
	pending, err := parseState(state)
	if err != nil {
		return err
	}
	t.state = pending
	return nil
}

// mergePeerStatePatches folds the other shards' StartedCommit patches of the
// just-committed transaction into the primary's state. Runtime v1 never
// sends any, so the primary's own entries can't come from here: StartCommit
// records them directly, and runtime v2's echo of them is skipped.
func (t *transactor) mergePeerStatePatches(patches []json.RawMessage) error {
	if !t.primary {
		return nil
	}
	for _, patch := range patches {
		if bytes.Equal(bytes.TrimSpace(patch), []byte("null")) {
			// The runtime's encoding of a peer's full (non-merge-patch) state
			// replacement, which no shard here ever produces.
			return fmt.Errorf("unexpected state reset patch in aggregated shard state")
		}
		state, err := parseState(patch)
		if err != nil {
			return fmt.Errorf("parsing aggregated state patch: %w", err)
		}
		for sk, bucket := range state {
			for rk, e := range bucket {
				if rk == t.rangeKey {
					continue // Own range: already recorded by StartCommit.
				}
				// The previous transaction's entry is applied before the next
				// one's patch arrives, so a collision would lose staged work.
				if t.state[sk][rk] != nil {
					return fmt.Errorf("shard %s staged a new transaction for %s while its previous one is still pending", rk, sk)
				}
				t.state.add(sk, rk, e)
			}
		}
	}
	return nil
}

func (d *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) (returnErr error) {
	var ctx = it.Context()
	gotLoads := false
	var profile = d.profiler.NewProfile()

	// Keep track of the maximum length of any string values encountered so the temporary load table
	// can be created with long enough string columns.
	maxStringLengths := make([]int, len(d.bindings))

	for it.Next() {
		gotLoads = true
		profile.AddKeys(it.Binding, 1)

		var b = d.bindings[it.Binding]
		b.loadFile.start()

		converted, err := b.target.ConvertKey(it.Key)
		if err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		}

		for _, c := range converted {
			if s, ok := c.(string); ok {
				l := len(s)

				if l > redshiftVarcharMaxLength {
					return fmt.Errorf(
						"cannot load string keys with byte lengths longer than %d: collection for table %s had a string key with length %d",
						redshiftVarcharMaxLength,
						b.target.Identifier,
						l,
					)
				}

				if l > redshiftTextColumnLength && l > maxStringLengths[it.Binding] {
					maxStringLengths[it.Binding] = l
				}
			}
		}

		if err := b.loadFile.writeRow(ctx, converted); err != nil {
			return fmt.Errorf("writing row for load: %w", err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	if !gotLoads {
		// Early return as an optimization to avoid the remaining load queries if no loads were
		// received, as would be the case if all bindings of the materialization were set to use
		// delta updates.
		return nil
	}

	var loads []bindingLoad
	var objects []string
	defer func() { d.store.deleteObjects(ctx, objects) }()
	for idx, b := range d.bindings {
		if !b.loadFile.started {
			continue
		}
		files, err := b.loadFile.flush()
		if err != nil {
			return fmt.Errorf("flushing load file for binding[%d]: %w", idx, err)
		}
		objects = append(objects, files...)
		manifest, err := d.putManifest(ctx, files)
		if err != nil {
			return err
		}
		objects = append(objects, manifest)
		loads = append(loads, bindingLoad{binding: idx, files: files, manifest: manifest, maxStringLength: maxStringLengths[idx]})
	}

	// Temporary tables are scoped to a session, so each binding loads on a
	// connection of its own. One goroutine sends their documents, since Loaded
	// responses are written in sequence.
	var loadCtx, cancel = context.WithCancel(ctx)
	defer cancel()
	var docs = make(chan loadDoc)
	var sendErr = make(chan error, 1)
	go func() {
		var err = d.sendLoaded(docs, loaded)
		if err != nil {
			cancel()
		}
		sendErr <- err
	}()

	d.be.StartedEvaluatingLoads()
	var evaluating atomic.Int32
	evaluating.Store(int32(len(loads)))

	var group, groupCtx = errgroup.WithContext(loadCtx)
	group.SetLimit(maxConcurrentLoads)
	for _, load := range loads {
		group.Go(func() error {
			var finishEvaluating = sync.OnceFunc(func() {
				if evaluating.Add(-1) == 0 {
					d.be.FinishedEvaluatingLoads()
				}
			})
			defer finishEvaluating()
			return d.loadBinding(groupCtx, profile, load, docs, finishEvaluating)
		})
	}

	var queryErr = group.Wait()
	close(docs)
	// A failure to send cancels the queries, so it's the cause of theirs.
	if err := <-sendErr; err != nil {
		return err
	}
	return queryErr
}

// sendLoaded strips null fields from loaded documents and passes them to
// loaded, in the order they arrive.
func (d *transactor) sendLoaded(docs <-chan loadDoc, loaded func(int, json.RawMessage) error) error {
	for doc := range docs {
		if b := d.bindings[doc.binding]; len(b.nullFieldsToStrip) > 0 {
			var err error
			if doc.document, err = sql.StripNullFields(doc.document, b.nullFieldsToStrip); err != nil {
				return fmt.Errorf("stripping null fields: %w", err)
			}
		}
		if err := loaded(doc.binding, doc.document); err != nil {
			return err
		}
	}
	return nil
}

// maxConcurrentLoads is how many bindings' load queries run at once.
const maxConcurrentLoads = 5

// bindingLoad is a binding's load keys, staged for its load query.
type bindingLoad struct {
	binding         int
	files           []string
	manifest        string
	maxStringLength int
}

type loadDoc struct {
	binding  int
	document json.RawMessage
}

// loadBinding copies the binding's staged load keys into a temporary table on
// a connection of its own and sends the documents they match to docs. It calls
// queried once its load query returns.
func (d *transactor) loadBinding(ctx context.Context, profile *boilerplate.QueryProfile, load bindingLoad, docs chan<- loadDoc, queried func()) (returnErr error) {
	var b = d.bindings[load.binding]

	conn, err := pgx.Connect(ctx, d.cfg.toURI())
	if err != nil {
		return fmt.Errorf("load pgx.Connect: %w", err)
	}
	defer conn.Close(ctx)

	txn, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("load BeginTx: %w", err)
	}
	defer txn.Rollback(ctx)

	var createLoadTableSQL strings.Builder
	if err := b.createLoadTableTemplate.Execute(&createLoadTableSQL, loadTableParams{
		Target:        b.target,
		VarCharLength: load.maxStringLength,
	}); err != nil {
		return fmt.Errorf("evaluating create load table template: %w", err)
	} else if _, err := txn.Exec(ctx, createLoadTableSQL.String()); err != nil {
		return fmt.Errorf("creating load table for target table '%s': %w", b.target.Identifier, err)
	}

	if copySQL, err := d.copyFromS3(fmt.Sprintf("flow_temp_table_%d", b.target.Binding), load.manifest, false); err != nil {
		return err
	} else if _, err := d.execTraced(ctx, txn, load.binding, copySQL); err != nil {
		return handleCopyIntoErr(ctx, txn, d.dialect, d.cfg.Bucket, load.files, b.target.Identifier, err)
	}

	var _, trace = profile.Trace(ctx, load.binding, "load")
	defer func() { trace.Finish(returnErr) }()
	rows, err := txn.Query(ctx, b.loadQuerySQL)
	queried()
	if err != nil {
		return fmt.Errorf("querying load documents for '%s': %w", b.target.Identifier, err)
	}
	defer rows.Close()

	for rows.Next() {
		// pgx returns from Query before the results begin to arrive.
		trace.Executed()
		var doc loadDoc
		if err = rows.Scan(&doc.binding, &doc.document); err != nil {
			return fmt.Errorf("scanning load document: %w", err)
		}
		trace.AddDocument(len(doc.document))
		select {
		case docs <- doc:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err = rows.Err(); err != nil {
		return fmt.Errorf("querying Loads for '%s': %w", b.target.Identifier, err)
	}
	trace.Executed()
	setQueryID(ctx, txn, trace)

	if err := txn.Commit(ctx); err != nil {
		return fmt.Errorf("committing load transaction: %w", err)
	}
	return nil
}

func (d *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()

	flushStagedFile := func(ctx context.Context, b *binding) error {
		var err error
		if b.storeFile.started {
			if b.staged.StoreFiles, err = b.storeFile.flush(); err != nil {
				return fmt.Errorf("flushing store file: %w", err)
			}
		}
		if b.deleteFile.started {
			if b.staged.DeleteFiles, err = b.deleteFile.flush(); err != nil {
				return fmt.Errorf("flushing delete file: %w", err)
			}
		}
		return nil
	}

	var lastBinding = -1
	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(d.cfg.HardDelete) {
		if lastBinding == -1 {
			lastBinding = it.Binding
		}

		if lastBinding != it.Binding {
			// Flush the staged file(s) for the binding now that it's stores are
			// fully processed.
			var b = d.bindings[lastBinding]
			if err := flushStagedFile(ctx, b); err != nil {
				return nil, fmt.Errorf("flushing staged files for collection %q: %w", b.target.Source.String(), err)
			}
			lastBinding = it.Binding
		}

		var b = d.bindings[it.Binding]
		if b.staged == nil {
			b.staged = &stateItem{ID: uuid.NewString(), Round: it.Round}
		}
		b.staged.Rows++
		var file *stagedFile

		var err error
		var converted []any

		// Unfortunately Redshift does not support MERGE INTO statements with multiple clauses
		// so we can't use it to both update and delete rows. So instead we use a separate
		// temporary table and run a `DELETE USING` query to delete rows
		if d.cfg.HardDelete && it.Delete {
			file = b.deleteFile

			converted, err = b.target.ConvertKey(it.Key)
			if err != nil {
				return nil, fmt.Errorf("converting delete parameters: %w", err)
			}
		} else {
			if it.Exists {
				b.staged.MustMerge = true
			}

			file = b.storeFile

			converted, err = b.target.ConvertAll(it.Key, it.Values, it.RawJSON)
			if err != nil {
				return nil, fmt.Errorf("converting store parameters: %w", err)
			}
		}

		file.start()

		// See if we need to increase any VARCHAR column lengths.
		for idx, c := range converted {
			varcharMeta := b.varcharColumnMetas[idx]
			if varcharMeta.IsVarchar {
				switch v := c.(type) {
				case string:
					// If the column is already at its maximum length, it can't be enlarged any
					// more. The string values will be truncated by Redshift when loading them into
					// the table.
					if len(v) > varcharMeta.MaxLength && varcharMeta.MaxLength != redshiftVarcharMaxLength {
						log.WithFields(log.Fields{
							"table":               b.target.Identifier,
							"column":              varcharMeta.Identifier,
							"currentColumnLength": varcharMeta.MaxLength,
							"stringValueLength":   len(v),
						}).Info("column will be altered to VARCHAR(MAX) to accommodate large string value")
						b.staged.Widen = append(b.staged.Widen, varcharMeta.Identifier)
						b.varcharColumnMetas[idx].MaxLength = redshiftVarcharMaxLength // Do not need to alter this column again.
					}
				case nil:
					// Values for string fields may be null, in which case there is nothing to do.
					continue
				default:
					// Invariant: This value must either be a string or nil, since the column it is
					// going into is a VARCHAR.
					return nil, fmt.Errorf("expected type string or nil for column %s of table %s, got %T", varcharMeta.Identifier, b.target.Identifier, c)
				}
			}
		}

		if err := file.writeRow(ctx, converted); err != nil {
			return nil, fmt.Errorf("writing row for store: %w", err)
		}
	}
	if it.Err() != nil {
		return nil, it.Err()
	}

	// Flush the final binding.
	if lastBinding != -1 {
		var b = d.bindings[lastBinding]
		if err := flushStagedFile(ctx, b); err != nil {
			return nil, fmt.Errorf("final binding flushing staged files for collection %q: %w", b.target.Source.String(), err)
		}
	}

	for binding, boundary := range d.inferredDeletes {
		var b = d.bindings[binding]
		if b.staged == nil {
			b.staged = &stateItem{ID: uuid.NewString(), Round: it.Round}
		}
		b.staged.InferredDeletesBefore = &boundary
	}
	d.inferredDeletes = nil

	return func(ctx context.Context, checkpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		if checkpoint != nil {
			raw, err := checkpoint.Marshal()
			if err != nil {
				return nil, m.FinishedOperation(fmt.Errorf("marshalling runtime checkpoint: %w", err))
			}
			d.lastRuntimeCheckpoint = raw
		}

		// Only this transaction's entries: an entry whose state key no longer
		// has a binding stays pending forever and must not be re-sent. The
		// primary records its own entries here rather than waiting for
		// Acknowledge's statePatches to echo them: runtime v1 sends none.
		var update = make(connectorState)
		for _, b := range d.bindings {
			if b.staged == nil {
				continue
			}
			update.add(b.target.StateKey, d.rangeKey, b.staged)
			if d.primary {
				d.state.add(b.target.StateKey, d.rangeKey, b.staged)
			}
			b.staged = nil
		}

		patch, err := json.Marshal(update)
		if err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("marshalling staged transactions: %w", err))
		}
		return &pf.ConnectorState{UpdatedJson: patch, MergePatch: true}, nil
	}, nil
}

// Flush records completed backfills on the primary only, since every shard
// receives the same completions and only the primary applies staged work.
func (d *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	if !d.primary {
		return nil
	}
	d.inferredDeletes = make(map[int]time.Time, len(completes))
	for binding, boundary := range completes {
		var b = d.bindings[binding]
		if b.target.DeltaUpdates {
			continue
		} else if !d.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"table":    b.target.Identifier,
				"boundary": boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		}
		if b.inferredDeletesSQL == "" {
			d.be.Warn(b.target.Identifier, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", b.target.Identifier, b.inferredDeletesReason))
			continue
		}
		d.inferredDeletes[binding] = boundary
	}
	return nil
}

func (d *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	if err := d.mergePeerStatePatches(statePatches); err != nil {
		return nil, err
	}
	if !d.primary {
		return nil, nil
	}

	// Entries of a binding with no live table are left pending. Clearing an
	// entry from the state is a null at its place.
	var shouldProcess = m.StateKeyFilter(stateKeys)
	var pending = make(connectorState)
	var clear = make(connectorState)
	var toDelete []string
	for _, b := range d.bindings {
		var sk = b.target.StateKey
		if !shouldProcess(sk) {
			continue
		}
		for rk, e := range d.state[sk] {
			pending.add(sk, rk, e)
			clear.add(sk, rk, nil)
			toDelete = append(toDelete, e.objects()...)
		}
	}
	if len(pending) == 0 {
		return nil, nil
	}

	// Mirror the runtime checkpoint into the checkpoints row, for a
	// downgraded connector to resume from, only when this call settles
	// every pending entry (not a partial, Apply-RPC-scoped commit) and a
	// StartCommit has actually run in this process to produce one. See
	// lastRuntimeCheckpoint's comment for the accepted downgrade gap this
	// leaves open on a recovery Acknowledge.
	var legacyCheckpoint []byte
	if pending.entryCount() == d.state.entryCount() {
		legacyCheckpoint = d.lastRuntimeCheckpoint
	}

	if err := d.commit(ctx, pending, legacyCheckpoint); err != nil {
		return nil, err
	}

	d.store.deleteObjects(ctx, toDelete)
	for sk, bucket := range pending {
		for rk := range bucket {
			delete(d.state[sk], rk)
		}
		if len(d.state[sk]) == 0 {
			delete(d.state, sk)
		}
	}

	patch, err := json.Marshal(clear)
	if err != nil {
		return nil, fmt.Errorf("marshalling state clearing patch: %w", err)
	}
	return &pf.ConnectorState{UpdatedJson: patch, MergePatch: true}, nil
}

// lastCopyCount is the number of rows the session's most recent COPY loaded.
// COPY's command tag carries no row count, unlike DELETE.
func lastCopyCount(ctx context.Context, txn pgx.Tx) (int64, error) {
	var n int64
	err := txn.QueryRow(ctx, "SELECT pg_last_copy_count()").Scan(&n)
	return n, err
}

// commitGroup is one binding's pending transactions from every shard, merged
// into one, with manifests written for the commit.
type commitGroup struct {
	binding                       *binding
	merged                        stateItem
	storeManifest, deleteManifest string
	// round is this shard's own entry's round when it has one, else the
	// first merged entry's; a multi-shard commit is unchecked anyway.
	round    int
	hasRound bool
	// inferredDeleted is the number of rows the group's inferred deletes
	// deleted, once they have run.
	inferredDeleted *int64
}

// commit runs the staged transactions of pending as one Redshift
// transaction, skipping any whose token is already committed. legacyCheckpoint,
// when non-nil, is mirrored into the checkpoints row alongside the tokens.
func (d *transactor) commit(ctx context.Context, pending connectorState, legacyCheckpoint []byte) error {
	var groups []*commitGroup
	var tokensMap = make(checkpointTokensMap)
	for _, b := range d.bindings {
		var bucket = pending[b.target.StateKey]
		if len(bucket) == 0 {
			continue
		}
		var g = &commitGroup{binding: b}
		for rk, e := range bucket {
			if d.committedTokens[e.ID] {
				log.WithFields(log.Fields{
					"table": b.target.Identifier,
					"range": rk,
					"id":    e.ID,
				}).Info("skipping staged transaction that was already applied")
				continue
			}
			g.merged.StoreFiles = append(g.merged.StoreFiles, e.StoreFiles...)
			g.merged.DeleteFiles = append(g.merged.DeleteFiles, e.DeleteFiles...)
			g.merged.MustMerge = g.merged.MustMerge || e.MustMerge
			g.merged.Rows += e.Rows
			if e.InferredDeletesBefore != nil && (g.merged.InferredDeletesBefore == nil || e.InferredDeletesBefore.After(*g.merged.InferredDeletesBefore)) {
				g.merged.InferredDeletesBefore = e.InferredDeletesBefore
			}
			if rk == d.rangeKey || !g.hasRound {
				g.round, g.hasRound = e.Round, true
			}
			for _, column := range e.Widen {
				if !slices.Contains(g.merged.Widen, column) {
					g.merged.Widen = append(g.merged.Widen, column)
				}
			}
			tokensMap.add(b.target.StateKey, rk, e.ID)
		}
		if len(g.merged.StoreFiles) > 0 || len(g.merged.DeleteFiles) > 0 || g.merged.InferredDeletesBefore != nil {
			groups = append(groups, g)
		}
	}
	if len(groups) == 0 {
		return nil
	}

	var manifests []string
	defer func() { d.store.deleteObjects(ctx, manifests) }()
	for _, g := range groups {
		var err error
		if g.storeManifest, err = d.putManifest(ctx, g.merged.StoreFiles); err != nil {
			return err
		} else if g.storeManifest != "" {
			manifests = append(manifests, g.storeManifest)
		}
		if g.deleteManifest, err = d.putManifest(ctx, g.merged.DeleteFiles); err != nil {
			return err
		} else if g.deleteManifest != "" {
			manifests = append(manifests, g.deleteManifest)
		}
	}

	conn, err := pgx.Connect(ctx, d.cfg.toURI())
	if err != nil {
		return fmt.Errorf("store pgx.Connect: %w", err)
	}
	defer conn.Close(ctx)

	// Truncate strings within SUPER types by setting this option, since these have the same limits
	// on maximum VARCHAR lengths as table columns do. Notably, this will truncate any strings in
	// `flow_document` (stored as a SUPER column) that otherwise would prevent the row from being
	// added to the table.
	if _, err := conn.Exec(ctx, "SET json_parse_truncate_strings=ON;"); err != nil {
		return fmt.Errorf("configuring json_parse_truncate_strings=ON: %w", err)
	}

	// Update any columns that require setting to VARCHAR(MAX) for storing large strings. ALTER
	// TABLE ALTER COLUMN statements cannot be run inside transaction blocks.
	for _, g := range groups {
		var b = g.binding
		for _, column := range g.merged.Widen {
			if _, err := conn.Exec(ctx, fmt.Sprintf(varcharTableAlter, b.target.Identifier, column)); err != nil {
				// It is possible that another shard of this materialization will have already
				// updated this column. Practically this means we will try to set a column that is
				// already VARCHAR(MAX) to VARCHAR(MAX), and Redshift returns a specific error in
				// this case that can be safely discarded.
				if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
					if pgErr.Code == "0A000" && strings.Contains(pgErr.Message, "target column size should be different") {
						log.WithFields(log.Fields{
							"table":  b.target.Identifier,
							"column": column,
						}).Info("attempted to alter column VARCHAR(MAX) but it was already VARCHAR(MAX)")
						continue
					}
				}

				return fmt.Errorf("altering size for column %s of table %s: %w", column, b.target.Identifier, err)
			}

			log.WithFields(log.Fields{
				"table":  b.target.Identifier,
				"column": column,
			}).Info("column altered to VARCHAR(MAX) to accommodate large string value")
		}
		// A recovered or peer-staged entry may widen a column this shard's
		// metadata still has at its original length.
		for idx := range b.varcharColumnMetas {
			if slices.Contains(g.merged.Widen, b.varcharColumnMetas[idx].Identifier) {
				b.varcharColumnMetas[idx].MaxLength = redshiftVarcharMaxLength
			}
		}
	}

	var affected map[*commitGroup]int64
	if err := commitRetry.Do(ctx, "applying staged data", func(ctx context.Context) error {
		var err error
		affected, err = d.applyStaged(ctx, conn, groups, tokensMap, legacyCheckpoint)
		return err
	}); err != nil {
		return err
	}

	for _, g := range groups {
		stats := m.TotalRowStats(affected[g])
		if g.merged.Rows > 0 {
			stats = stats.WithStaged(g.merged.Rows)
		}
		if g.inferredDeleted != nil {
			stats = stats.WithTruncated(*g.inferredDeleted)
		}
		d.be.ReportRowStats(g.round, g.binding.target.Path, stats)
	}
	for _, bucket := range tokensMap {
		for _, token := range bucket {
			d.committedTokens[token] = true
		}
	}

	return nil
}

// applyStaged applies the groups in one transaction and returns the target
// rows each touched.
func (d *transactor) applyStaged(ctx context.Context, conn *pgx.Conn, groups []*commitGroup, tokensMap checkpointTokensMap, legacyCheckpoint []byte) (map[*commitGroup]int64, error) {
	txn, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, fmt.Errorf("store BeginTx: %w", err)
	}
	defer txn.Rollback(ctx)

	if err := d.checkpointsTable.lock(ctx, txn); err != nil {
		return nil, err
	}

	var affected = make(map[*commitGroup]int64)
	for _, g := range groups {
		var b = g.binding
		d.be.StartedResourceCommit(b.target.Path)

		if g.deleteManifest != "" {
			// Create the temporary table for staging values to delete from the target table.
			// Redshift actually supports transactional DDL for creating tables, so this can be
			// executed within the transaction.
			var createDeleteTableSQL strings.Builder
			if err := b.createDeleteTableTemplate.Execute(&createDeleteTableSQL, deleteTableParams{
				Target:            &b.target,
				VarcharColumnMeta: b.varcharColumnMetas,
			}); err != nil {
				return nil, fmt.Errorf("evaluating create delete table template: %w", err)
			} else if _, err := txn.Exec(ctx, createDeleteTableSQL.String()); err != nil {
				return nil, fmt.Errorf("creating delete table: %w", err)
			}

			if copySQL, err := d.copyFromS3(fmt.Sprintf("flow_temp_table_%d_deleted", b.target.Binding), g.deleteManifest, false); err != nil {
				return nil, err
			} else if _, err := d.execTraced(ctx, txn, b.target.Binding, copySQL); err != nil {
				return nil, handleCopyIntoErr(ctx, txn, d.dialect, d.cfg.Bucket, g.merged.DeleteFiles, b.target.Identifier, err)
			} else if tag, err := d.execTraced(ctx, txn, b.target.Binding, b.deleteQuerySQL); err != nil {
				return nil, fmt.Errorf("deleting from table '%s': %w", b.target.Identifier, err)
			} else {
				affected[g] += tag.RowsAffected()
			}
		}

		if g.storeManifest == "" {
			// Pass.
		} else if g.merged.MustMerge {
			// Create the temporary table for staging values to merge into the target table.
			// Redshift actually supports transactional DDL for creating tables, so this can be
			// executed within the transaction.
			var createStoreTableSQL strings.Builder
			if err := b.createStoreTableTemplate.Execute(&createStoreTableSQL, storeTableParams{
				Target:            &b.target,
				VarcharColumnMeta: b.varcharColumnMetas,
			}); err != nil {
				return nil, fmt.Errorf("evaluating create store table template: %w", err)
			} else if _, err := txn.Exec(ctx, createStoreTableSQL.String()); err != nil {
				return nil, fmt.Errorf("creating store table: %w", err)
			}

			if copySQL, err := d.copyFromS3(fmt.Sprintf("flow_temp_table_%d", b.target.Binding), g.storeManifest, true); err != nil {
				return nil, err
			} else if _, err := d.execTraced(ctx, txn, b.target.Binding, copySQL); err != nil {
				return nil, handleCopyIntoErr(ctx, txn, d.dialect, d.cfg.Bucket, g.merged.StoreFiles, b.target.Identifier, err)
			} else if n, err := lastCopyCount(ctx, txn); err != nil {
				return nil, fmt.Errorf("reading rows staged for table '%s': %w", b.target.Identifier, err)
			} else if _, err := d.execTraced(ctx, txn, b.target.Binding, b.mergeIntoSQL); err != nil {
				return nil, fmt.Errorf("merging to table '%s': %w", b.target.Identifier, err)
			} else {
				// MERGE's command tag counts only the rows it inserted, so
				// the rows COPY loaded into the staging table stand in for
				// the target rows: each matches or inserts exactly one.
				affected[g] += n
			}
		} else {
			// Can copy directly into the target table since all values are new.
			if copySQL, err := d.copyFromS3(b.target.Identifier, g.storeManifest, true); err != nil {
				return nil, err
			} else if _, err := d.execTraced(ctx, txn, b.target.Binding, copySQL); err != nil {
				return nil, handleCopyIntoErr(ctx, txn, d.dialect, d.cfg.Bucket, g.merged.StoreFiles, b.target.Identifier, err)
			} else if n, err := lastCopyCount(ctx, txn); err != nil {
				return nil, fmt.Errorf("reading rows loaded into table '%s': %w", b.target.Identifier, err)
			} else {
				affected[g] += n
			}
		}

		// The inferred deletes run after the stores, so that they keep the
		// rows the stores just wrote, which were published after the boundary.
		if g.merged.InferredDeletesBefore == nil {
			// Pass.
		} else if b.inferredDeletesSQL == "" {
			log.WithFields(log.Fields{
				"table":    b.target.Identifier,
				"boundary": *g.merged.InferredDeletesBefore,
				"reason":   b.inferredDeletesReason.Error(),
			}).Warn("skipping staged inferred deletes because the binding no longer supports them")
		} else if tag, err := d.execTraced(ctx, txn, b.target.Binding, b.inferredDeletesSQL, *g.merged.InferredDeletesBefore); err != nil {
			return nil, fmt.Errorf("applying inferred deletes to %s: %w", b.target.Identifier, err)
		} else {
			var n = tag.RowsAffected()
			g.inferredDeleted = &n
			boilerplate.LogInferredDeletes(map[string]any{
				"table":    b.target.Identifier,
				"boundary": *g.merged.InferredDeletesBefore,
			}, n, d.cfg.HardDelete)
		}

		d.be.FinishedResourceCommit(b.target.Path)
	}

	// Written in the same transaction as the data: a committed token proves
	// the data committed, and a rolled-back commit leaves no token.
	if err := d.checkpointsTable.write(ctx, txn, tokensMap, legacyCheckpoint); err != nil {
		return nil, err
	} else if err := txn.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing store transaction: %w", err)
	}
	return affected, nil
}

// putManifest writes a manifest listing files under a fresh key, or returns
// "" when there are none.
func (d *transactor) putManifest(ctx context.Context, files []string) (string, error) {
	if len(files) == 0 {
		return "", nil
	}
	var key = path.Join(d.cfg.effectiveBucketPath(), uuid.NewString(), manifestFile)
	if err := d.store.putManifest(ctx, key, files); err != nil {
		return "", err
	}
	return key, nil
}

// handleCopyIntoErr queries the `sys_load_error_detail` table for relevant COPY INTO error details
// and returns a more useful error than the opaque error returned by Redshift. This function will
// always return an error. `sys_load_error_detail` is queried instead of `stl_load_errors` since it
// is available to both serverless and provisioned versions of Redshift, whereas `stl_load_errors`
// is only available on provisioned Redshift.
func handleCopyIntoErr(ctx context.Context, txn pgx.Tx, dialect sql.Dialect, bucket string, files []string, table string, copyIntoErr error) error {
	// The transaction has failed. It must be finish being rolled back before using its underlying
	// connection again.
	txn.Rollback(ctx)
	conn := txn.Conn()

	loadErrInfo, err := getLoadErrorInfo(ctx, conn, dialect, bucket, files)
	if err != nil {
		// If querying sys_load_error_detail fails for some reason, return the original error back
		// unchanged, but log why sys_load_error_detail could not be queried. Some errors (target
		// table doesn't exist, cluster ran out of memory, and maybe others) don't result in an
		// error being added to sys_load_error_detail, but do have a descriptive error message from
		// the COPY INTO operation.
		log.WithError(err).Info("COPY INTO error but could not query sys_load_error_detail")
		return copyIntoErr
	}

	log.WithFields(log.Fields{
		"table":       table,
		"copyInfoErr": copyIntoErr,
		"errMsg":      loadErrInfo.errMsg,
		"errCode":     loadErrInfo.errCode,
		"colName":     loadErrInfo.colName,
		"colType":     loadErrInfo.colType,
		"colLength":   loadErrInfo.colLength,
	}).Info("loadErrInfo")

	// See https://docs.aws.amazon.com/redshift/latest/dg/r_Load_Error_Reference.html for load error
	// codes.
	switch code := loadErrInfo.errCode; code {
	case 1204:
		// Input data exceeded the acceptable range for the data type. This is a case where the
		// column has some kind of length limit (like a VARCHAR(X)), but the input to the column is too
		// long.
		return fmt.Errorf(
			"cannot COPY INTO table '%s' column '%s' having type '%s' and allowable length '%s': %s (code %d)",
			table,
			loadErrInfo.colName,
			loadErrInfo.colType,
			loadErrInfo.colLength,
			loadErrInfo.errMsg,
			loadErrInfo.errCode,
		)
	case 1216:
		// General "Input line is not valid" error. This is almost always going to be because a very
		// large document is in the collection being materialized, and Redshift cannot parse single
		// JSON lines larger than 4MB.
		return fmt.Errorf(
			"cannot COPY INTO table '%s': %s (code %d)",
			table,
			loadErrInfo.errMsg,
			loadErrInfo.errCode,
		)
	case 1224:
		// A problem copying into a SUPER column. The most common cause is field of the root
		// document being excessively large (ex: an object field larger than 1MB, or having too many
		// attributes). May also happen for an individual selected field that is mapped as a SUPER
		// column type.
		return fmt.Errorf(
			"cannot COPY INTO table '%s' SUPER column '%s': %s (code %d)",
			table,
			loadErrInfo.colName,
			loadErrInfo.errMsg,
			loadErrInfo.errCode,
		)
	default:
		// Catch-all: Return general information from sys_load_error_detail. This will be pretty
		// helpful on its own. We'll want to specifically handle any other cases as we see them come
		// up frequently.
		return fmt.Errorf(
			"COPY INTO table `%s` failed with details from sys_load_error_detail: column_name: '%s', column_type: '%s', column_length: '%s', error_code: %d: error_message: %s",
			table,
			loadErrInfo.colName,
			loadErrInfo.colType,
			loadErrInfo.colLength,
			loadErrInfo.errCode,
			loadErrInfo.errMsg,
		)
	}
}

func (d *transactor) Destroy() {
	d.profiler.Stop()
}
