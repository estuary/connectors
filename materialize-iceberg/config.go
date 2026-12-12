package connector

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	emr "github.com/aws/aws-sdk-go-v2/service/emrserverless"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/estuary/connectors/go/auth/iam"
	"github.com/estuary/connectors/go/blob"
	"github.com/estuary/connectors/go/common"
	"github.com/estuary/connectors/go/dbt"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	"github.com/invopop/jsonschema"
	"github.com/segmentio/encoding/json"
	orderedmap "github.com/wk8/go-ordered-map/v2"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	// An alternate naming style for the Iceberg table data.  By default (when
	// false), the naming is:
	//   <base_location>/<namespace>_<table>_<hash>
	// When this flag is enabled:
	//   <base_location>/<namespace>/<table>.<hash>
	"nested_dot_hash_location_style": common.FlagDisabled,
	// Materialize objects, arrays, multi-type fields, and the root document
	// as Iceberg format v3 `variant` columns instead of JSON strings. Tables
	// with a variant column are created as (or upgraded to) format v3, and
	// the Spark job must run on Spark 4 (EMR release emr-spark-8.0.0 or
	// later). Tasks created before the cutoff keep their JSON string columns
	// unless opted in; toggling the flag on an existing table migrates the
	// affected columns in place, preserving rows.
	"variant_columns": common.FlagEnabledForTasksCreatedAfter("2026-09-23"),
	// inferred_deletes permits deleting rows published before a completed
	// backfill.
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
	"retain_existing_data_on_backfill": common.FlagDisabled,
}

var (
	sparkJobPropertyRegex = regexp.MustCompile(`^[0-9A-Za-z]+$`)

	validSparkJobPropertyKeys = []string{
		"spark.dynamicAllocation.initialExecutors",
		"spark.dynamicAllocation.maxExecutors",
		"spark.executor.instances",
	}
)

type config struct {
	URL                   string                `json:"url" jsonschema:"title=URL,description=Base URL for the catalog. If you are using AWS Glue as a catalog this should look like 'https://glue.<region>.amazonaws.com/iceberg'. Otherwise it may look like 'https://yourserver.com/api/catalog'." jsonschema_extras:"order=0"`
	Warehouse             string                `json:"warehouse" jsonschema:"title=Warehouse,description=Warehouse to connect to. For AWS Glue this is the account ID." jsonschema_extras:"order=1"`
	Namespace             string                `json:"namespace" jsonschema:"title=Namespace,description=Namespace for bound collection tables (unless overridden within the binding resource configuration).," jsonschema_extras:"order=2,pattern=^[^.]*$"`
	BaseLocation          string                `json:"base_location,omitempty" jsonschema:"title=Base Location,description=Base location for the catalog tables. Required if using AWS Glue as a catalog. Example: 's3://your_bucket/your_prefix/'" jsonschema_extras:"order=3"`
	HardDelete            bool                  `json:"hard_delete,omitempty" jsonschema:"title=Hard Delete,description=If this option is enabled items deleted in the source will also be deleted from the destination. It is disabled by default and _meta/op in the destination will signify whether rows have been deleted (soft-delete)." jsonschema_extras:"order=4,nonsensitive=true"`
	Credentials           *catalogAuthConfig    `json:"credentials" jsonschema_extras:"x-iam-auth=true,order=5"`
	CatalogAuthentication *oldCatalogAuthConfig `json:"catalog_authentication,omitempty" jsonschema:"-"`
	Compute               computeConfig         `json:"compute"`
	Schedule              m.ScheduleConfig      `json:"syncSchedule,omitempty" jsonschema:"title=Sync Schedule,description=Configure schedule of transactions for the materialization."`
	DBTJobTrigger         dbt.JobConfig         `json:"dbt_job_trigger,omitempty" jsonschema:"title=dbt Cloud Job Trigger,description=Trigger a dbt Job when new data is available"`

	Advanced       advancedConfig       `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`
	GlueOptimizers glueOptimizersConfig `json:"glue_optimizers,omitempty" jsonschema:"title=Glue Table Optimizers,description=Configure AWS Glue managed table optimizers for compaction, snapshot retention, and orphan file deletion. Only applicable when using AWS Glue as the catalog."`
}

// glueOptimizersConfig controls AWS Glue's native table optimizer service.
// Enabling any optimizer will cause the connector to register it with Glue at
// table creation time and keep it up to date when the connector configuration
// is applied.
type glueOptimizersConfig struct {
	ExecutionRoleArn          string `json:"execution_role_arn,omitempty" jsonschema:"title=Execution Role ARN,description=IAM role ARN that Glue assumes to perform table optimization. The role must have permissions to read/write table data in S3 and access the Glue catalog." jsonschema_extras:"order=0"`
	EnableCompaction          bool   `json:"enable_compaction,omitempty" jsonschema:"title=Enable Compaction,description=Enable automatic compaction of small Iceberg data files to improve query performance." jsonschema_extras:"order=1,nonsensitive=true"`
	EnableRetention           bool   `json:"enable_retention,omitempty" jsonschema:"title=Enable Snapshot Retention,description=Enable automatic removal of old Iceberg table snapshots to reduce storage costs." jsonschema_extras:"order=2,nonsensitive=true"`
	SnapshotRetentionDays     int    `json:"snapshot_retention_days,omitempty" jsonschema:"title=Snapshot Retention Days,description=Number of days to retain Iceberg snapshots. Uses the Glue default of 5 if unset." jsonschema_extras:"order=3,nonsensitive=true"`
	NumberOfSnapshotsToRetain int    `json:"number_of_snapshots_to_retain,omitempty" jsonschema:"title=Number of Snapshots to Retain,description=Minimum number of Iceberg snapshots to retain regardless of the retention period. Uses the Glue default of 1 if unset." jsonschema_extras:"order=4,nonsensitive=true"`
	EnableOrphanFileDeletion  bool   `json:"enable_orphan_file_deletion,omitempty" jsonschema:"title=Enable Orphan File Deletion,description=Enable automatic deletion of files that are no longer referenced by any table snapshot." jsonschema_extras:"order=5,nonsensitive=true"`
	OrphanFileRetentionDays   int    `json:"orphan_file_retention_days,omitempty" jsonschema:"title=Orphan File Retention Days,description=Number of days to retain orphan files before deletion. Uses the Glue default of 3 if unset." jsonschema_extras:"order=6,nonsensitive=true"`
}

func (c glueOptimizersConfig) anyEnabled() bool {
	return c.EnableCompaction || c.EnableRetention || c.EnableOrphanFileDeletion
}

// identifierCase is the set of casing behaviors that can be applied to
// identifiers created by the materialization. The empty value means "whatever
// specs published before this option existed did", which is not the same for
// every option: table_identifier_case defaults to identifierCaseLowercase,
// while field_name_case defaults to identifierCasePreserve.
type identifierCase string

const (
	identifierCaseLowercase identifierCase = "lowercase"
	identifierCaseUppercase identifierCase = "uppercase"
	identifierCasePreserve  identifierCase = "preserve"
)

func (c identifierCase) valid() bool {
	switch c {
	case "", identifierCaseLowercase, identifierCaseUppercase, identifierCasePreserve:
		return true
	default:
		return false
	}
}

// fieldNameCase resolves field_name_case together with the deprecated
// lowercase_column_names option it replaces.
func (c advancedConfig) fieldNameCase() identifierCase {
	if c.FieldNameCase != "" {
		return c.FieldNameCase
	} else if c.LowercaseColumnNames {
		return identifierCaseLowercase
	}

	return identifierCasePreserve
}

// translateFieldName cases a Flow field name the way a column created for it is
// named.
func (c advancedConfig) translateFieldName(field string) string {
	switch c.fieldNameCase() {
	case identifierCaseLowercase:
		return strings.ToLower(field)
	case identifierCaseUppercase:
		return strings.ToUpper(field)
	default:
		return field
	}
}

type advancedConfig struct {
	// LowercaseColumnNames is superseded by FieldNameCase and hidden from the
	// generated schema so that new materializations are not offered it, but it
	// is still decoded and honored for specs that already set it.
	LowercaseColumnNames bool           `json:"lowercase_column_names,omitempty" jsonschema:"-"`
	TableIdentifierCase  identifierCase `json:"table_identifier_case,omitempty" jsonschema:"title=Table Identifier Case,enum=lowercase,enum=uppercase,enum=preserve,default=lowercase,description=Casing applied to the namespace and table name (together the Iceberg table identifier) of tables created by this materialization. 'lowercase' (the default) folds them to lower case so a binding for MyTable creates the table mytable; 'uppercase' folds them to upper case which is needed for catalogs where unquoted identifiers resolve upper-case such as Snowflake's; 'preserve' uses them exactly as written in the binding. Tables that already exist are never renamed." jsonschema_extras:"nonsensitive=true"`
	FieldNameCase        identifierCase `json:"field_name_case,omitempty" jsonschema:"title=Field Name Case,enum=lowercase,enum=uppercase,enum=preserve,default=preserve,description=Casing applied to the names of columns created by this materialization. 'preserve' (the default) names them exactly as the fields are named in the collection; 'lowercase' folds them to lower case which is necessary for some systems such as querying S3 Table Buckets with Athena; 'uppercase' folds them to upper case which is needed for catalogs where unquoted identifiers resolve upper-case such as Snowflake's. Columns that already exist are matched case-insensitively and are never renamed." jsonschema_extras:"nonsensitive=true"`
	FeatureFlags         string         `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (c config) Validate() error {
	var requiredProperties = [][]string{
		{"url", c.URL},
		{"warehouse", c.Warehouse},
		{"namespace", c.Namespace},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if strings.Contains(c.Namespace, ".") {
		return fmt.Errorf("namespace %q must not contain dots", c.Namespace)
	}

	if !c.Advanced.TableIdentifierCase.valid() {
		return fmt.Errorf("invalid table_identifier_case %q: must be one of %q, %q, or %q", c.Advanced.TableIdentifierCase, identifierCaseLowercase, identifierCaseUppercase, identifierCasePreserve)
	}

	if !c.Advanced.FieldNameCase.valid() {
		return fmt.Errorf("invalid field_name_case %q: must be one of %q, %q, or %q", c.Advanced.FieldNameCase, identifierCaseLowercase, identifierCaseUppercase, identifierCasePreserve)
	}

	if c.Advanced.LowercaseColumnNames && c.Advanced.FieldNameCase != "" && c.Advanced.FieldNameCase != identifierCaseLowercase {
		return fmt.Errorf("field_name_case %q conflicts with the deprecated lowercase_column_names option: unset lowercase_column_names to use field_name_case %q", c.Advanced.FieldNameCase, c.Advanced.FieldNameCase)
	}

	catalogAuth, err := c.CatalogAuthConfig()
	if err != nil {
		return err
	}

	if err := catalogAuth.Validate(); err != nil {
		return err
	}
	if err := c.Compute.Validate(); err != nil {
		return err
	}

	if c.Compute.Credentials != nil && c.Compute.Credentials.AuthType == emrAuthTypeUseCatalogAuth {
		if c.Credentials.AuthType != catalogAuthTypeSigV4 && c.Credentials.AuthType != catalogAuthTypeAWSIAM {
			return fmt.Errorf("must use AWS EMR Serverless with SigV4 or IAM catalog credentials")
		}
	}

	if c.Compute.ComputeType == computeTypeEmrServerless && catalogAuth.AuthType == catalogAuthTypeClientCredential {
		if c.Compute.emrConfig.SystemsManagerPrefix == "" {
			return fmt.Errorf("must specify Systems Manager Prefix for AWS EMR Serverless compute with Client Credentials catalog authentication")
		}
	}

	if c.GlueOptimizers.anyEnabled() {
		if c.GlueOptimizers.ExecutionRoleArn == "" {
			return fmt.Errorf("glue_optimizers.execution_role_arn is required when any Glue table optimizer is enabled")
		}
		signingName, err := SigningName(c.URL)
		if err != nil {
			return fmt.Errorf("Glue table optimizers are only supported when using AWS Glue as the catalog: %w", err)
		}
		if signingName != "glue" {
			return fmt.Errorf("Glue table optimizers are only supported when using AWS Glue as the catalog")
		}
	}

	if err := c.Schedule.Validate(); err != nil {
		return err
	} else if err := c.DBTJobTrigger.Validate(); err != nil {
		return err
	}

	return nil
}

func (c config) DefaultNamespace() string {
	// This must apply the same transform to the namespace that
	// resource.Parameters applies to its namespace element, or the boilerplate
	// will create a second, differently-cased namespace alongside the one
	// tables are created in.
	switch c.Advanced.TableIdentifierCase {
	case identifierCaseUppercase:
		return strings.ToUpper(sanitize(c.Namespace))
	case identifierCasePreserve:
		return sanitize(c.Namespace)
	default: // "" (unset) or lowercase.
		return strings.ToLower(sanitize(c.Namespace))
	}
}

func (c config) FeatureFlags() (raw string, defaults map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

// Returns the signing name for a catalog URL.  Only AWS glue and s3tables URLs
// have a signing name.
func SigningName(catalogURL string) (string, error) {
	u, err := url.Parse(catalogURL)
	if err != nil {
		return "", err
	}

	hostname := u.Hostname()
	if strings.HasPrefix(hostname, "glue.") {
		return "glue", nil
	}
	if strings.HasPrefix(hostname, "s3tables.") {
		return "s3tables", nil
	}
	return "", errors.New("could not determine signing name")
}

// CatalogAuthConfig returns the configured catalogAuthConfig, this can be in
// different locations within the config in order to provide backwards
// compatability.
func (c config) CatalogAuthConfig() (*catalogAuthConfig, error) {
	if c.Credentials != nil {
		return c.Credentials, nil
	}
	if c.CatalogAuthentication != nil {
		return c.CatalogAuthentication.ToCatalogAuthConfig()
	}
	return nil, errors.New("missing 'credentials'")
}

type catalogAuthType string

const (
	oldCatalogAuthTypeClientCredential catalogAuthType = "OAuth 2.0 Client Credentials"
	oldCatalogAuthTypeSigV4            catalogAuthType = "AWS SigV4"
)

type oldCatalogAuthConfig struct {
	CatalogAuthType catalogAuthType `json:"catalog_auth_type"`

	catalogAuthClientCredentialConfig
	oldCatalogAuthSigV4Config
}

func (c *oldCatalogAuthConfig) ToCatalogAuthConfig() (*catalogAuthConfig, error) {
	switch c.CatalogAuthType {
	case oldCatalogAuthTypeClientCredential:
		return &catalogAuthConfig{
			AuthType:                          catalogAuthTypeClientCredential,
			catalogAuthClientCredentialConfig: c.catalogAuthClientCredentialConfig,
		}, nil
	case oldCatalogAuthTypeSigV4:
		return &catalogAuthConfig{
			AuthType: catalogAuthTypeSigV4,
			catalogAuthSigV4Config: catalogAuthSigV4Config{
				AWSAccessKeyID:     c.oldCatalogAuthSigV4Config.AWSAccessKeyID,
				AWSSecretAccessKey: c.oldCatalogAuthSigV4Config.AWSSecretAccessKey,
				AWSRegion:          c.oldCatalogAuthSigV4Config.Region,
			},
		}, nil
	}
	return nil, errors.New("invalid 'catalog_auth_type'")
}

type oldCatalogAuthSigV4Config struct {
	AWSAccessKeyID     string `json:"aws_access_key_id" jsonschema:"title=AWS Access Key ID,description=Access Key ID for authentication." jsonschema_extras:"order=1"`
	AWSSecretAccessKey string `json:"aws_secret_access_key" jsonschema:"title=AWS Secret Access key,description=Secret Access Key for authentication." jsonschema_extras:"secret=true,order=2"`
	Region             string `json:"region" jsonschema:"title=Region,description=AWS region for authentication." jsonschema_extras:"order=3"`
	SigningName        string `json:"signing_name" jsonschema:"-"`
}

type AuthType string

const (
	catalogAuthTypeClientCredential AuthType = "OAuth 2.0 Client Credentials"
	catalogAuthTypeSigV4            AuthType = "AWS SigV4"
	catalogAuthTypeAWSIAM           AuthType = "AWS IAM"
)

type catalogAuthConfig struct {
	AuthType AuthType `json:"auth_type"`

	catalogAuthClientCredentialConfig
	catalogAuthSigV4Config
	iam.IAMConfig
}

// Since the SigV4 and IAMConfig have conflicting JSON field names, only parse
// the embedded struct of interest.
func (c *catalogAuthConfig) UnmarshalJSON(data []byte) error {
	var discriminator struct {
		AuthType AuthType `json:"auth_type"`
	}
	if err := json.Unmarshal(data, &discriminator); err != nil {
		return err
	}
	c.AuthType = discriminator.AuthType

	switch c.AuthType {
	case catalogAuthTypeClientCredential:
		return json.Unmarshal(data, &c.catalogAuthClientCredentialConfig)
	case catalogAuthTypeSigV4:
		return json.Unmarshal(data, &c.catalogAuthSigV4Config)
	case catalogAuthTypeAWSIAM:
		return json.Unmarshal(data, &c.IAMConfig)
	}
	return fmt.Errorf("unexpected auth_type: %s", c.AuthType)
}

func (c *catalogAuthConfig) Validate() error {
	switch c.AuthType {
	case catalogAuthTypeClientCredential:
		return c.catalogAuthClientCredentialConfig.Validate()
	case catalogAuthTypeSigV4:
		return c.catalogAuthSigV4Config.Validate()
	case catalogAuthTypeAWSIAM:
		return c.ValidateIAM()
	}
	return fmt.Errorf("unexpected catalog auth type %q", c.AuthType)
}

func (catalogAuthConfig) JSONSchema() *jsonschema.Schema {
	return schemagen.OneOfSchema("Catalog Authentication", "Iceberg Catalog Authentication Configuration", "auth_type", string(catalogAuthTypeClientCredential),
		schemagen.OneOfSubSchema("OAuth 2.0 Client Credentials", catalogAuthClientCredentialConfig{}, string(catalogAuthTypeClientCredential)),
		schemagen.OneOfSubSchema("AWS SigV4 Authentication", catalogAuthSigV4Config{}, string(catalogAuthTypeSigV4)),
		schemagen.OneOfSubSchema("AWS IAM Authentication", iam.AWSConfig{}, string(catalogAuthTypeAWSIAM)),
	)
}

type catalogAuthClientCredentialConfig struct {
	Oauth2ServerURI string `json:"oauth2_server_uri" jsonschema:"title=OAuth 2.0 Server URI,default=v1/oauth/tokens,description=OAuth 2.0 server URI for requesting access tokens when using OAuth client credentials. Either a path relative to the catalog URL (usually 'v1/oauth/tokens') or a full URL if the token endpoint is on a different host (for example 'https://login.dremio.cloud/oauth/token' for Dremio Cloud)." jsonschema_extras:"order=0"`
	Credential      string `json:"credential" jsonschema:"title=Catalog Credential,description=Credential for connecting to the REST catalog. Must be in the format of '<client_id>:<client_secret>' for OAuth client credentials. For Bearer authentication use '<token>'." jsonschema_extras:"order=1,secret=true"`
	Scope           string `json:"scope,omitempty" jsonschema:"title=Scope,description=Authorization scope for connecting to the catalog when using OAuth client credentials. Example: 'PRINCIPAL_ROLE:your_principal'" jsonschema_extras:"order=2"`
}

func (c catalogAuthClientCredentialConfig) Validate() error {
	var requiredProperties = [][]string{
		{"oauth2_server_uri", c.Oauth2ServerURI},
		{"credential", c.Credential},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	// An absolute oauth2_server_uri (as with Dremio's token host) is used
	// as-is by catalog.New; a relative one is joined onto the catalog URL.
	// Mirror that url.IsAbs check here so an absolute value is a usable
	// http(s) endpoint rather than something that would be silently treated
	// as a relative path.
	if u, err := url.Parse(c.Oauth2ServerURI); err != nil {
		return fmt.Errorf("parsing oauth2_server_uri: %w", err)
	} else if u.IsAbs() && ((u.Scheme != "http" && u.Scheme != "https") || u.Host == "") {
		return fmt.Errorf("oauth2_server_uri %q must be an http(s) URL or a path relative to the catalog URL", c.Oauth2ServerURI)
	}

	return nil
}

type catalogAuthSigV4Config struct {
	AWSAccessKeyID     string `json:"aws_access_key_id" jsonschema:"title=AWS Access Key ID,description=Access Key ID for authentication." jsonschema_extras:"order=1"`
	AWSSecretAccessKey string `json:"aws_secret_access_key" jsonschema:"title=AWS Secret Access key,description=Secret Access Key for authentication." jsonschema_extras:"secret=true,order=2"`
	AWSRegion          string `json:"aws_region" jsonschema:"title=Region,description=AWS region for authentication." jsonschema_extras:"order=3"`
}

func (c catalogAuthSigV4Config) Validate() error {
	var requiredProperties = [][]string{
		{"aws_access_key_id", c.AWSAccessKeyID},
		{"aws_secret_access_key", c.AWSSecretAccessKey},
		{"aws_region", c.AWSRegion},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	return nil
}

type computeType string

const (
	computeTypeEmrServerless   computeType = "AWS EMR Serverless"
	computeTypeSparkStandalone computeType = "Spark Standalone"
)

type computeConfig struct {
	ComputeType computeType `json:"compute_type" jsonschema_extras:"nonsensitive=true"`

	emrConfig
	sparkConfig
}

func (c computeConfig) Validate() error {
	switch c.ComputeType {
	case computeTypeEmrServerless:
		return c.emrConfig.Validate()
	case computeTypeSparkStandalone:
		return c.sparkConfig.Validate(c.emrConfig)
	}
	return fmt.Errorf("invalid compute type %q", c.ComputeType)
}

func (computeConfig) JSONSchema() *jsonschema.Schema {
	// Spark Standalone is intentionally excluded from the public schema. It is
	// used only by docker-compose-based integration tests.
	return schemagen.OneOfSchema("Compute", "Compute Configuration", "compute_type", string(computeTypeEmrServerless),
		schemagen.OneOfSubSchema("AWS EMR Serverless", emrConfig{}, string(computeTypeEmrServerless)),
	)
}

// sparkConfig is the test-only compute variant. Connector binaries do not
// surface these fields in the published JSON schema; they are populated only
// by the integration test harness which boots a Spark cluster via
// docker-compose alongside Polaris and an S3-compatible store.
//
// All Iceberg/catalog/S3-internal configuration lives inside the spark-daemon
// container as environment variables; the connector only needs to know how
// to reach the daemon (DaemonURL, host-facing) and how to reach the
// S3-compatible store from the host (S3Endpoint, S3PathStyle). The remaining
// emrConfig fields (Bucket, BucketPath, Region, AWS keys) are reused for
// the connector's own S3 client.
type sparkConfig struct {
	DaemonURL   string `json:"daemon_url,omitempty" jsonschema:"-"`
	S3Endpoint  string `json:"s3_endpoint,omitempty" jsonschema:"-"`
	S3PathStyle bool   `json:"s3_path_style,omitempty" jsonschema:"-"`
}

func (c sparkConfig) Validate(emr emrConfig) error {
	var requiredProperties = [][]string{
		{"daemon_url", c.DaemonURL},
		{"region", emr.Region},
		{"bucket", emr.Bucket},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}
	if emr.AWSAccessKeyID == "" {
		return errors.New("missing 'aws_access_key_id'")
	}
	if emr.AWSSecretAccessKey == "" {
		return errors.New("missing 'aws_secret_access_key'")
	}
	if err := blob.ValidateBucketPath(emr.BucketPath); err != nil {
		return fmt.Errorf("bucket_path %w", err)
	}
	return nil
}

type emrAuthType string

const (
	emrAuthTypeAWSAccessKey   emrAuthType = "AWSAccessKey"
	emrAuthTypeUseCatalogAuth emrAuthType = "UseCatalogAuth"
)

type AccessKeyCredentials struct {
	AWSAccessKeyID     string `json:"aws_access_key_id" jsonschema:"title=AWS Access Key ID,description=Access Key ID for writing data to the bucket." jsonschema_extras:"order=1"`
	AWSSecretAccessKey string `json:"aws_secret_access_key" jsonschema:"title=AWS Secret Access key,description=Secret Access Key for writing data to the bucket." jsonschema_extras:"secret=true,order=2"`
}

func (c AccessKeyCredentials) Validate() error {
	var requiredProperties = [][]string{
		{"aws_access_key_id", c.AWSAccessKeyID},
		{"aws_secret_access_key", c.AWSSecretAccessKey},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	return nil
}

type emrIAMConfig struct{}

type emrCredentials struct {
	AuthType emrAuthType `json:"auth_type"`

	AccessKeyCredentials
	emrIAMConfig
}

func (c *emrCredentials) Validate() error {
	switch c.AuthType {
	case emrAuthTypeAWSAccessKey:
		return c.AccessKeyCredentials.Validate()
	case emrAuthTypeUseCatalogAuth:
		return nil
	}
	return fmt.Errorf("unexpected EMR auth type %q", c.AuthType)
}

func (emrCredentials) JSONSchema() *jsonschema.Schema {
	return schemagen.OneOfSchema("AWS EMR Authentication", "", "auth_type", string(emrAuthTypeAWSAccessKey),
		schemagen.OneOfSubSchema("AWS AccessKey", AccessKeyCredentials{}, string(emrAuthTypeAWSAccessKey)),
		schemagen.OneOfSubSchema("Use Catalog Authentication", emrIAMConfig{}, string(emrAuthTypeUseCatalogAuth)),
	)
}

type sparkJobProperty struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func (sparkJobProperty) JSONSchema() *jsonschema.Schema {
	properties := make([]any, 0, len(validSparkJobPropertyKeys))
	for _, key := range validSparkJobPropertyKeys {
		properties = append(properties, key)
	}
	return &jsonschema.Schema{
		Type: "object",
		Properties: orderedmap.New[string, *jsonschema.Schema](orderedmap.WithInitialData[string, *jsonschema.Schema](
			orderedmap.Pair[string, *jsonschema.Schema]{
				Key: "key",
				Value: &jsonschema.Schema{
					Type:        "string",
					Title:       "Key",
					Description: "Spark Job Property Key.",
					Enum:        properties,
					Extras: map[string]any{
						"order":        1,
						"nonsensitive": true,
					},
				},
			},
			orderedmap.Pair[string, *jsonschema.Schema]{
				Key: "value",
				Value: &jsonschema.Schema{
					Type:        "string",
					Title:       "Value",
					Description: "Spark Job Property Value.",
					Pattern:     "^[0-9A-Za-z]+$",
					Extras: map[string]any{
						"order":        2,
						"nonsensitive": true,
					},
				},
			},
		)),
		Required: []string{
			"key",
			"value",
		},
	}
}

type emrConfig struct {
	AWSAccessKeyID       string             `json:"aws_access_key_id" jsonschema:"-"`
	AWSSecretAccessKey   string             `json:"aws_secret_access_key" jsonschema:"-" jsonschema_extras:"secret=true"`
	Region               string             `json:"region" jsonschema:"title=Region,description=Region of the EMR application and staging bucket." jsonschema_extras:"order=3"`
	ApplicationId        string             `json:"application_id" jsonschema:"title=Application ID,description=ID of the EMR serverless application." jsonschema_extras:"order=4"`
	ExecutionRoleArn     string             `json:"execution_role_arn" jsonschema:"title=Execution Role ARN,description=ARN of the EMR serverless execution role used to run jobs." jsonschema_extras:"order=5"`
	Bucket               string             `json:"bucket" jsonschema:"title=Bucket,description=Bucket to store staged data files." jsonschema_extras:"order=6"`
	BucketPath           string             `json:"bucket_path,omitempty" jsonschema:"title=Bucket Path,description=Optional prefix that will be used to store staged data files." jsonschema_extras:"order=7"`
	SystemsManagerPrefix string             `json:"systems_manager_prefix,omitempty" jsonschema:"title=System Manager Prefix,description=Prefix for parameters in Systems Manager as an absolute directory path (must start and end with /). This is required when using Client Credentials for catalog authentication." jsonschema_extras:"pattern=^/.+/$,order=8"`
	Credentials          *emrCredentials    `json:"credentials" jsonschema:"title=Authentication" jsonschema_extras:"order=9"`
	SparkJobProperties   []sparkJobProperty `json:"spark_job_properties,omitempty" jsonschema:"title=Spark Job Properties,description=Override Spark Job Properties" jsonschema_extras:"order=10,nonsensitive=true"`
}

func (c emrConfig) Validate() error {
	var requiredProperties = [][]string{
		{"region", c.Region},
		{"application_id", c.ApplicationId},
		{"execution_role_arn", c.ExecutionRoleArn},
		{"bucket", c.Bucket},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if c.Credentials == nil {
		if c.AWSAccessKeyID == "" {
			return errors.New("missing 'aws_access_key_id'")
		}
		if c.AWSSecretAccessKey == "" {
			return errors.New("missing 'aws_secret_access_key'")
		}
	} else {
		if err := c.Credentials.Validate(); err != nil {
			return err
		}
	}

	if err := blob.ValidateBucketPath(c.BucketPath); err != nil {
		return fmt.Errorf("bucket_path %w", err)
	}

	if c.SystemsManagerPrefix != "" {
		if !strings.HasPrefix(c.SystemsManagerPrefix, "/") || !strings.HasSuffix(c.SystemsManagerPrefix, "/") {
			return fmt.Errorf("systems manager prefix %q must start and end with /", c.SystemsManagerPrefix)
		}
	}

	for _, property := range c.SparkJobProperties {
		if !slices.Contains(validSparkJobPropertyKeys, property.Key) {
			return fmt.Errorf("spark job property key %q is not supported", property.Key)
		}
		if !sparkJobPropertyRegex.MatchString(property.Value) {
			return fmt.Errorf("spark job property value %q is invalid", property.Value)
		}
	}

	return nil
}

func (c config) toCatalog(ctx context.Context) (*catalog.Catalog, error) {
	catalogAuth, err := c.CatalogAuthConfig()
	if err != nil {
		return nil, err
	}

	var opts []catalog.CatalogOption
	if catalogAuth.AuthType == catalogAuthTypeClientCredential {
		cfg := catalogAuth.catalogAuthClientCredentialConfig

		var scope *string
		if cfg.Scope != "" {
			scope = &cfg.Scope
		}
		opts = append(opts, catalog.WithClientCredential(cfg.Credential, cfg.Oauth2ServerURI, scope))
	} else if catalogAuth.AuthType == catalogAuthTypeSigV4 {
		cfg := catalogAuth.catalogAuthSigV4Config
		signingName, err := SigningName(c.URL)
		if err != nil {
			return nil, err
		}
		opts = append(opts, catalog.WithSigV4(
			signingName,
			cfg.AWSAccessKeyID,
			cfg.AWSSecretAccessKey,
			cfg.AWSRegion,
			"",
		))
	} else if catalogAuth.AuthType == catalogAuthTypeAWSIAM {
		cfg := catalogAuth.IAMConfig
		signingName, err := SigningName(c.URL)
		if err != nil {
			return nil, err
		}
		opts = append(opts, catalog.WithSigV4(
			signingName,
			cfg.AWSAccessKeyID,
			cfg.AWSSecretAccessKey,
			cfg.AWSRegion,
			cfg.AWSSessionToken,
		))
	}

	return catalog.New(ctx, c.URL, c.Warehouse, opts...)
}

func (c config) toAwsConfig(ctx context.Context) (*aws.Config, error) {
	var credProvider aws.CredentialsProvider
	if c.Compute.Credentials == nil {
		credProvider = credentials.NewStaticCredentialsProvider(
			c.Compute.AWSAccessKeyID,
			c.Compute.AWSSecretAccessKey,
			"",
		)
	} else if c.Compute.Credentials.AuthType == emrAuthTypeAWSAccessKey {
		credProvider = credentials.NewStaticCredentialsProvider(
			c.Compute.Credentials.AWSAccessKeyID,
			c.Compute.Credentials.AWSSecretAccessKey,
			"",
		)
	} else if c.Compute.Credentials.AuthType == emrAuthTypeUseCatalogAuth && c.Credentials.AuthType == catalogAuthTypeSigV4 {
		credProvider = credentials.NewStaticCredentialsProvider(
			c.Credentials.AWSAccessKeyID,
			c.Credentials.AWSSecretAccessKey,
			"",
		)
	} else if c.Compute.Credentials.AuthType == emrAuthTypeUseCatalogAuth && c.Credentials.AuthType == catalogAuthTypeAWSIAM {
		var err error
		credProvider, err = c.Credentials.IAMTokens.AWSCredentialsProvider()
		if err != nil {
			return nil, err
		}
	}

	awsCfg, err := awsConfig.LoadDefaultConfig(ctx,
		awsConfig.WithCredentialsProvider(credProvider),
		awsConfig.WithRegion(c.Compute.Region),
	)
	if err != nil {
		return nil, err
	}
	return &awsCfg, nil
}

func (c config) toBucket(ctx context.Context) (blob.Bucket, error) {
	awsCfg, err := c.toAwsConfig(ctx)
	if err != nil {
		return nil, err
	}

	var clientOpts []func(*s3.Options)
	if c.Compute.S3Endpoint != "" {
		// Test-only path: target an S3-compatible store (e.g. RustFS) at a
		// fixed endpoint with path-style addressing. Setting Region here also
		// short-circuits the region probe in blob.NewS3Bucket which would
		// otherwise try to reach s3.amazonaws.com.
		endpoint := c.Compute.S3Endpoint
		region := c.Compute.Region
		clientOpts = append(clientOpts, func(o *s3.Options) {
			o.BaseEndpoint = &endpoint
			o.UsePathStyle = c.Compute.S3PathStyle
			o.Region = region
		})
	}

	return blob.NewS3Bucket(ctx, c.Compute.Bucket, awsCfg.Credentials, clientOpts...)
}

func (c config) toEmrClient(ctx context.Context) (*emr.Client, error) {
	awsCfg, err := c.toAwsConfig(ctx)
	if err != nil {
		return nil, err
	}

	return emr.NewFromConfig(*awsCfg), nil
}

func (c config) toSsmClient(ctx context.Context) (*ssm.Client, error) {
	awsCfg, err := c.toAwsConfig(ctx)
	if err != nil {
		return nil, err
	}

	return ssm.NewFromConfig(*awsCfg), nil
}

func (c config) toGlueClient(ctx context.Context) (*glue.Client, error) {
	catalogAuth, err := c.CatalogAuthConfig()
	if err != nil {
		return nil, err
	}

	var credProvider aws.CredentialsProvider
	var region string

	switch catalogAuth.AuthType {
	case catalogAuthTypeSigV4:
		cfg := catalogAuth.catalogAuthSigV4Config
		credProvider = credentials.NewStaticCredentialsProvider(cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey, "")
		region = cfg.AWSRegion
	case catalogAuthTypeAWSIAM:
		var err error
		credProvider, err = catalogAuth.IAMTokens.AWSCredentialsProvider()
		if err != nil {
			return nil, err
		}
		region = catalogAuth.IAMConfig.AWSRegion
	default:
		return nil, fmt.Errorf("Glue optimizers require AWS credentials (SigV4 or IAM), not %q", catalogAuth.AuthType)
	}

	awsCfg, err := awsConfig.LoadDefaultConfig(ctx,
		awsConfig.WithCredentialsProvider(credProvider),
		awsConfig.WithRegion(region),
	)
	if err != nil {
		return nil, err
	}

	return glue.NewFromConfig(awsCfg), nil
}

type resource struct {
	Table                     string            `json:"table" jsonschema:"title=Table,description=Name of the database table." jsonschema_extras:"x-collection-name=true"`
	Namespace                 string            `json:"namespace,omitempty" jsonschema:"title=Alternative Namespace,description=Alternative Namespace for this table (optional)." jsonschema_extras:"x-schema-name=true"`
	AdditionalTableProperties map[string]string `json:"additional_table_properties,omitempty" jsonschema:"title=Additional Table Properties,description=Additional Iceberg table properties to set when the table is created. These are set only at creation time and cannot be changed afterwards. Example: {'write.parquet.compression-codec': 'zstd'}"`
	PartitionBy               string            `json:"partition_by,omitempty" jsonschema:"title=Partition By,description=Partition spec for the table\\, as a comma-separated list of Flow field names and transforms in Spark's PARTITIONED BY syntax. For example: days(created_at)\\, bucket(16\\, id). The transforms are years\\, months\\, days\\, hours\\, bucket(N\\, field) and truncate(W\\, field). Quote a field name in backticks if it contains a comma\\, a parenthesis or whitespace. Changing it makes a new partition spec the table's default. Data already written keeps its old partitioning until it is rewritten\\, for instance by backfilling the binding." jsonschema_extras:"advanced=true"`

	// tableIdentifierCase is populated from the endpoint config in WithDefaults
	// so that Parameters can case the elements of the resource path.
	tableIdentifierCase identifierCase
}

func (r resource) Validate() error {
	var requiredProperties = [][]string{
		{"table", r.Table},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if _, err := parsePartitionBy(r.PartitionBy); err != nil {
		return err
	}

	return nil
}

func (r resource) WithDefaults(cfg config) resource {
	if r.Namespace == "" {
		r.Namespace = cfg.Namespace
	}
	r.tableIdentifierCase = cfg.Advanced.TableIdentifierCase

	return r
}

func (r resource) Parameters() (path []string, deltaUpdates bool, err error) {
	switch r.tableIdentifierCase {
	case identifierCaseUppercase:
		path = []string{strings.ToUpper(sanitize(r.Namespace)), strings.ToUpper(sanitize(r.Table))}
	case identifierCasePreserve:
		path = []string{sanitize(r.Namespace), sanitize(r.Table)}
	default: // "" (unset) or lowercase: historical behavior.
		path = sanitizePath(r.Namespace, r.Table)
	}
	return path, false, nil
}
