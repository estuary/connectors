package connector

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	awsHttp "github.com/aws/smithy-go/transport/http"
	"github.com/estuary/connectors/filesink"
	"github.com/estuary/connectors/go/blob"
	"github.com/estuary/connectors/go/common"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	"github.com/estuary/connectors/go/writer"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/invopop/jsonschema"
	iso8601 "github.com/senseyeio/duration"
	log "github.com/sirupsen/logrus"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"retain_existing_data_on_backfill": common.FlagDisabled,

	// An alternate naming style for the Iceberg table data.  By default (when
	// false), the naming is:
	//   <base_location>/<namespace>/<table>_<hash>
	// When this flag is enabled:
	//   <base_location>/<namespace>/<table>.<hash>
	"nested_dot_hash_location_style": common.FlagDisabled,

	// Leave the storage location out of create-table requests and let the
	// catalog assign it. Needed for catalogs that reject explicit locations,
	// such as Snowflake Horizon with Snowflake-managed Iceberg tables.
	"omit_table_location": common.FlagDisabled,
}

type catalogType string

const (
	catalogTypeGlue catalogType = "AWS Glue"
	catalogTypeRest catalogType = "Iceberg REST Server"
)

// Field ordering preserves the original schema layout
// (legacy aws_* keys first, bucket/prefix/region/namespace next) so existing
// users do not see fields rearranged on next view.
//
// TODO: AWSAccessKeyID, AWSSecretAccessKey, Advanced, and
// advancedConfig.FeatureFlags are pointers so the generated schema emits a
// null branch (oneOf: [original, {type: null}]) for backwards-compatibility
// with any prod config that stores literal null in these fields. Convert back
// to plain value types + `omitempty` (the convention used by
// materialize-bigquery / materialize-snowflake / etc.) once we are confident
// no live config depends on the union-with-null shape, and remove the deref /
// nil-check sites in Validate / s3StoreConfig / FeatureFlags / catalog.go.
type config struct {
	AWSAccessKeyID     *string                     `json:"aws_access_key_id,omitempty" jsonschema:"title=AWS Access Key ID,description=Access Key ID for accessing AWS services (legacy).,nullable" jsonschema_extras:"order=0,x-hidden-field=true"`
	AWSSecretAccessKey *string                     `json:"aws_secret_access_key,omitempty" jsonschema:"title=AWS Secret Access Key,description=Secret Access Key for accessing AWS services (legacy).,nullable" jsonschema_extras:"order=1,secret=true,x-hidden-field=true"`
	Credentials        *filesink.CredentialsConfig `json:"credentials" jsonschema:"title=Authentication" jsonschema_extras:"order=2,x-iam-auth=true"`
	Bucket             string                      `json:"bucket" jsonschema:"title=Bucket,description=The S3 bucket to write data files to." jsonschema_extras:"order=3"`
	Prefix             string                      `json:"prefix,omitempty" jsonschema:"title=Prefix,description=Optional prefix that will be used to store objects." jsonschema_extras:"order=4"`
	Region             string                      `json:"region" jsonschema:"title=Region,description=AWS region." jsonschema_extras:"order=5"`
	Namespace          string                      `json:"namespace" jsonschema:"title=Namespace,description=Namespace for bound collection tables (unless overridden within the binding resource configuration)." jsonschema_extras:"order=6,pattern=^[^.]*$"`
	UploadInterval     string                      `json:"upload_interval,omitempty" jsonschema:"title=Upload Interval,description=Frequency at which files will be uploaded. Must be a valid ISO8601 duration string no greater than 4 hours.,default=PT5M,format=duration" jsonschema_extras:"order=7,nonsensitive=true"`
	S3Endpoint         string                      `json:"s3_endpoint,omitempty" jsonschema:"title=S3 Endpoint,description=Custom S3 endpoint URL. The default AWS S3 endpoint for the specified region is used if not provided." jsonschema_extras:"order=8"`
	Catalog            catalogConfig               `json:"catalog" jsonschema:"title=Catalog" jsonschema_extras:"order=9"`
	Advanced           *advancedConfig             `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these.,nullable" jsonschema_extras:"advanced=true,order=10"`
}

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

func (c identifierCase) apply(s string) string {
	switch c {
	case identifierCaseLowercase:
		return strings.ToLower(s)
	case identifierCaseUppercase:
		return strings.ToUpper(s)
	default:
		return s
	}
}

// applyToField cases a field name. Columns are matched to fields ignoring
// case, so a character whose cased form no longer matches it that way, such as
// the dotless ı, is left as it is.
func (c identifierCase) applyToField(field string) string {
	if c != identifierCaseLowercase && c != identifierCaseUppercase {
		return field
	}
	return strings.Map(func(r rune) rune {
		var cased = unicode.ToLower(r)
		if c == identifierCaseUppercase {
			cased = unicode.ToUpper(r)
		}
		if !strings.EqualFold(string(r), string(cased)) {
			return r
		}
		return cased
	}, field)
}

// strVal dereferences an optional string config field, returning "" when nil.
func strVal(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type catalogConfig struct {
	CatalogType catalogType `json:"catalog_type" jsonschema_extras:"nonsensitive=true"`

	// Glue catalog configuration.
	GlueID string `json:"glue_id,omitempty"`

	// Rest catalog configuration.
	URI        string `json:"uri,omitempty"`
	Credential string `json:"credential,omitempty"`
	Token      string `json:"token,omitempty"`
	Warehouse  string `json:"warehouse,omitempty"`
	Scope      string `json:"scope,omitempty"`
}

// restCatalogProps and glueCatalogProps drive ONLY schema generation via
// catalogConfig.JSONSchema. JSON-decoded REST/Glue config values land in
// catalogConfig (above), so the optional *string fields here only affect the
// emitted JSON Schema (they preserve the prior ["string","null"] type union).
// See the TODO on `config` above.
type restCatalogProps struct {
	URI        string  `json:"uri" jsonschema:"title=URI,description=URI identifying the REST catalog. Format: 'https://yourserver.com/catalog'." jsonschema_extras:"order=1"`
	Credential *string `json:"credential,omitempty" jsonschema:"title=Credential,description=Credential for connecting to the catalog.,nullable" jsonschema_extras:"order=2,secret=true"`
	Token      *string `json:"token,omitempty" jsonschema:"title=Token,description=Token for connecting to the catalog.,nullable" jsonschema_extras:"order=3,secret=true"`
	Warehouse  string  `json:"warehouse" jsonschema:"title=Warehouse,description=Warehouse to connect to." jsonschema_extras:"order=4"`
	Scope      *string `json:"scope,omitempty" jsonschema:"title=Scope,description=Desired scope of the requested security token.,nullable" jsonschema_extras:"order=5"`
}

type glueCatalogProps struct {
	GlueID *string `json:"glue_id,omitempty" jsonschema:"title=Glue Catalog ID,description=Glue Catalog ID to use. Defaults to the account ID of the configured credentials when not set.,nullable" jsonschema_extras:"order=1"`
}

// JSONSchema returns the catalog discriminator schema. Struct tags on
// catalogConfig itself are NOT consulted — the schema is built entirely from
// restCatalogProps and glueCatalogProps via OneOfSchema.
func (catalogConfig) JSONSchema() *jsonschema.Schema {
	return schemagen.OneOfSchema("Catalog", "", "catalog_type", string(catalogTypeRest),
		schemagen.OneOfSubSchema("REST", restCatalogProps{}, string(catalogTypeRest)),
		schemagen.OneOfSubSchema("AWS Glue", glueCatalogProps{}, string(catalogTypeGlue)),
	)
}

type advancedConfig struct {
	FeatureFlags         *string        `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support.,nullable" jsonschema_extras:"nonsensitive=true"`
	NanosecondTimestamps bool           `json:"nanosecond_timestamps,omitempty" jsonschema:"title=Nanosecond Timestamps,description=Use nanosecond precision (Iceberg format v3) for date-time columns instead of microsecond precision (format v2). Toggling this on an existing materialization applies to data going forward: existing rows read as null for converted columns unless the binding is explicitly backfilled.,default=false" jsonschema_extras:"nonsensitive=true"`
	VariantColumns       bool           `json:"variant_columns,omitempty" jsonschema:"title=Variant Columns,description=Use the Iceberg variant column type (format v3) for object/array/multi-type fields and the root document instead of JSON strings. Toggling this on an existing materialization applies to data going forward: existing rows read as null for converted columns unless the binding is explicitly backfilled.,default=false" jsonschema_extras:"nonsensitive=true"`
	TableIdentifierCase  identifierCase `json:"table_identifier_case,omitempty" jsonschema:"title=Table Identifier Case,enum=lowercase,enum=uppercase,enum=preserve,default=lowercase,description=Casing applied to the namespace and table name (together the Iceberg table identifier) of tables created by this materialization. 'lowercase' (the default) folds them to lower case so a binding for MyTable creates the table mytable; 'uppercase' folds them to upper case which is needed for catalogs where unquoted identifiers resolve upper-case such as Snowflake's; 'preserve' uses them exactly as written in the binding. Changing this option only applies to bindings added or backfilled afterwards: other existing bindings keep writing to their existing tables." jsonschema_extras:"nonsensitive=true"`
	FieldNameCase        identifierCase `json:"field_name_case,omitempty" jsonschema:"title=Field Name Case,enum=lowercase,enum=uppercase,enum=preserve,default=preserve,description=Casing applied to the names of columns in tables created by this materialization. 'preserve' (the default) names them exactly as the fields are named in the collection; 'lowercase' folds them to lower case; 'uppercase' folds them to upper case which is needed for catalogs where unquoted identifiers resolve upper-case such as Snowflake's. Each table keeps the casing it was created with: changing this option does not rename existing columns or change the casing of columns later added to existing tables. A table re-created by a backfill is a new table and uses the current setting." jsonschema_extras:"nonsensitive=true"`
}

func (c config) s3StoreConfig() filesink.S3StoreConfig {
	cfg := filesink.S3StoreConfig{
		Bucket:   c.Bucket,
		Region:   c.Region,
		Endpoint: c.S3Endpoint,
		// Custom S3 endpoints (R2, S3-compatible) typically require
		// path-style addressing; AWS S3 still accepts it.
		UsePathStyle: c.S3Endpoint != "",
	}

	if c.Credentials != nil {
		cfg.Credentials = c.Credentials
	} else {
		cfg.AWSAccessKeyID = strVal(c.AWSAccessKeyID)
		cfg.AWSSecretAccessKey = strVal(c.AWSSecretAccessKey)
	}

	return cfg
}

// normalizeCredentials folds legacy top-level aws_access_key_id/
// aws_secret_access_key into cfg.Credentials as an AWSAccessKey credential,
// mirroring the removed Python `transform_legacy_credentials`. Downstream code
// then reads only cfg.Credentials, so the REST and Glue catalog paths treat
// legacy and modern configs identically. When both are supplied, the explicit
// credentials win and the legacy keys are ignored.
func (c *config) normalizeCredentials() {
	legacyAccessKey := strVal(c.AWSAccessKeyID)
	legacySecretKey := strVal(c.AWSSecretAccessKey)
	c.AWSAccessKeyID = nil
	c.AWSSecretAccessKey = nil

	if c.Credentials != nil {
		if legacyAccessKey != "" || legacySecretKey != "" {
			log.Warn("both legacy aws_access_key_id/aws_secret_access_key and credentials are set; the former will be ignored in favour of the latter")
		}
		return
	}

	if legacyAccessKey == "" && legacySecretKey == "" {
		return
	}

	c.Credentials = &filesink.CredentialsConfig{
		AuthType: filesink.AWSAccessKey,
		AccessKeyCredentials: filesink.AccessKeyCredentials{
			AWSAccessKeyID:     legacyAccessKey,
			AWSSecretAccessKey: legacySecretKey,
		},
	}
}

func (c config) Validate() error {
	requiredProperties := [][]string{
		{"bucket", c.Bucket},
		{"namespace", c.Namespace},
		{"region", c.Region},
		{"upload_interval", c.UploadInterval},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	legacyAccessKey := strVal(c.AWSAccessKeyID)
	legacySecretKey := strVal(c.AWSSecretAccessKey)

	if c.Credentials != nil {
		if err := c.Credentials.Validate(); err != nil {
			return err
		}
	} else if legacyAccessKey != "" || legacySecretKey != "" {
		if legacyAccessKey == "" {
			return fmt.Errorf("missing 'aws_access_key_id'")
		}
		if legacySecretKey == "" {
			return fmt.Errorf("missing 'aws_secret_access_key'")
		}
	} else {
		return fmt.Errorf("must provide credentials")
	}

	if c.Catalog.CatalogType == "" {
		return fmt.Errorf("missing 'catalog_type'")
	}

	if c.Catalog.CatalogType == catalogTypeRest {
		var requiredProperties = [][]string{
			{"uri", c.Catalog.URI},
			{"warehouse", c.Catalog.Warehouse},
		}
		for _, req := range requiredProperties {
			if req[1] == "" {
				return fmt.Errorf("REST catalog config missing '%s'", req[0])
			}
		}
	}

	if strings.Contains(c.Namespace, ".") {
		return fmt.Errorf("namespace %q must not contain dots", c.Namespace)
	} else if _, err := parse8601(c.UploadInterval); err != nil {
		return err
	}

	if err := blob.ValidateBucketPath(c.Prefix); err != nil {
		return fmt.Errorf("prefix %w", err)
	}

	if c.Advanced != nil {
		if !c.Advanced.TableIdentifierCase.valid() {
			return fmt.Errorf("invalid table_identifier_case %q: must be one of %q, %q, or %q", c.Advanced.TableIdentifierCase, identifierCaseLowercase, identifierCaseUppercase, identifierCasePreserve)
		}
		if !c.Advanced.FieldNameCase.valid() {
			return fmt.Errorf("invalid field_name_case %q: must be one of %q, %q, or %q", c.Advanced.FieldNameCase, identifierCaseLowercase, identifierCaseUppercase, identifierCasePreserve)
		}
		if c.Catalog.CatalogType == catalogTypeGlue && c.tableIdentifierCase() != identifierCaseLowercase {
			return fmt.Errorf("table_identifier_case %q is not supported with the %s catalog, which stores namespace and table names in lower case: use %q", c.Advanced.TableIdentifierCase, catalogTypeGlue, identifierCaseLowercase)
		}
	}

	return nil
}

func (c config) DefaultNamespace() string {
	return ""
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	if c.Advanced == nil {
		return "", featureFlagDefaults
	}
	return strVal(c.Advanced.FeatureFlags), featureFlagDefaults
}

func (c config) nanosecondTimestamps() bool {
	return c.Advanced != nil && c.Advanced.NanosecondTimestamps
}

func (c config) variantColumns() bool {
	return c.Advanced != nil && c.Advanced.VariantColumns
}

func (c config) tableIdentifierCase() identifierCase {
	if c.Advanced == nil || c.Advanced.TableIdentifierCase == "" {
		return identifierCaseLowercase
	}
	return c.Advanced.TableIdentifierCase
}

func (c config) fieldNameCase() identifierCase {
	if c.Advanced == nil || c.Advanced.FieldNameCase == "" {
		return identifierCasePreserve
	}
	return c.Advanced.FieldNameCase
}

func parse8601(in string) (time.Duration, error) {
	parsed, err := iso8601.ParseISO8601(in)
	if err != nil {
		return 0, err
	}

	var dur time.Duration
	dur += time.Duration(parsed.TH * int(time.Hour))
	dur += time.Duration(parsed.TM * int(time.Minute))
	dur += time.Duration(parsed.TS * int(time.Second))

	if dur > 4*time.Hour || parsed.Y != 0 || parsed.M != 0 || parsed.W != 0 || parsed.D != 0 {
		return 0, fmt.Errorf("upload_interval %q is invalid: must be no greater than 4 hours", in)
	}

	return dur, nil
}

type resource struct {
	Table                     string            `json:"table" jsonschema:"title=Table,description=Name of the database table." jsonschema_extras:"x-collection-name=true"`
	Namespace                 string            `json:"namespace,omitempty" jsonschema:"title=Alternative Namespace,description=Alternative namespace for this table (optional)."`
	Delta                     *bool             `json:"delta_updates,omitempty" jsonschema:"default=true,title=Delta Update,description=Should updates to this table be done via delta updates. Currently this connector only supports delta updates." jsonschema_extras:"nonsensitive=true"`
	AdditionalTableProperties map[string]string `json:"additional_table_properties,omitempty" jsonschema:"title=Additional Table Properties,description=Additional Iceberg table properties to set when the table is created. These are set only at creation time and cannot be changed afterwards. Example: {'write.parquet.compression-codec': 'zstd'}"`
	TableIdentifierCase       identifierCase    `json:"-" jsonschema:"-"`
}

func pathToFQN(p []string) string {
	return strings.Join(p, ".")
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

	if strings.Contains(r.Table, ".") {
		return fmt.Errorf("table %q must not contain dots", r.Table)
	} else if strings.Contains(r.Namespace, ".") {
		return fmt.Errorf("namespace %q must not contain dots", r.Namespace)
	} else if r.Delta != nil && !*r.Delta {
		return fmt.Errorf("connector only supports delta update mode: delta update must be enabled")
	}

	return nil
}

func (r resource) WithDefaults(cfg config) resource {
	if r.Namespace == "" {
		r.Namespace = cfg.Namespace
	}
	r.TableIdentifierCase = cfg.tableIdentifierCase()
	return r
}

func (r resource) Parameters() ([]string, bool, error) {
	var tableIdentifierCase = cmp.Or(r.TableIdentifierCase, identifierCaseLowercase)
	return []string{tableIdentifierCase.apply(r.Namespace), tableIdentifierCase.apply(r.Table)}, true, nil
}

type driver struct{}

var _ boilerplate.Connector = &driver{}

// NewDriver builds the connector, and is its entry point: an importing
// caller is handed the assembled connector rather than its pieces.
func NewDriver() boilerplate.Connector { return driver{} }

func (driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	endpointSchemaObj := schemagen.GenerateSchema("EndpointConfig", &config{})
	collapseNullableScalars(endpointSchemaObj)
	endpointSchema, err := endpointSchemaObj.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resourceSchema, err := schemagen.GenerateSchema("ResourceConfig", &resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return boilerplate.RunSpec(ctx, req, "https://go.estuary.dev/materialize-s3-iceberg", endpointSchema, resourceSchema)
}

// Similar to boilerplate.RunValidate, but a binding that already exists keeps
// its resource path. See resolveResourcePaths.
func (driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	var cfg config
	if err := boilerplate.UnmarshalStrict(req.ConfigJson, &cfg); err != nil {
		return nil, err
	}

	featureFlags, err := boilerplate.ResolveFlags(cfg, req.LastMaterialization)
	if err != nil {
		return nil, err
	}

	materializer, err := NewMaterializer(ctx, req.Name.String(), cfg, featureFlags)
	if err != nil {
		return nil, err
	}
	defer materializer.Close(ctx)

	var materializeCfg = materializer.Config()

	prereqErrs := materializer.CheckPrerequisites(ctx)
	if prereqErrs != nil && prereqErrs.Len() != 0 {
		return nil, cerrors.NewUserError(nil, prereqErrs.Error())
	}

	var resources = make([]resource, 0, len(req.Bindings))
	var deltaUpdates = make([]bool, 0, len(req.Bindings))
	for _, b := range req.Bindings {
		var res resource
		if err := boilerplate.UnmarshalStrict(b.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}
		res = res.WithDefaults(cfg)

		_, delta, err := res.Parameters()
		if err != nil {
			return nil, err
		}

		resources = append(resources, res)
		deltaUpdates = append(deltaUpdates, delta)
	}

	paths, err := resolveResourcePaths(resources, req.Bindings, req.LastMaterialization, featureFlags["retain_existing_data_on_backfill"])
	if err != nil {
		return nil, err
	}

	var is = boilerplate.InitInfoSchema(materializeCfg)
	if err := materializer.PopulateInfoSchema(ctx, is, paths); err != nil {
		return nil, err
	}

	var validator = boilerplate.NewValidator(constrainter{materializer: materializer}, is, materializeCfg.MaxFieldLength, materializeCfg.CaseInsensitiveFields, featureFlags)
	var out = make([]*pm.Response_Validated_Binding, 0, len(req.Bindings))
	for idx, b := range req.Bindings {
		constraints, err := validator.ValidateBinding(paths[idx], deltaUpdates[idx], b.Backfill, *req.BindingCollection(b), b.FieldConfigJsonMap, req.LastMaterialization)
		if err != nil {
			return nil, fmt.Errorf("validating binding: %w", err)
		}

		out = append(out, &pm.Response_Validated_Binding{
			CaseInsensitiveFields: materializeCfg.CaseInsensitiveFields,
			ProjectionConstraints: boilerplate.ValidatedConstraints(constraints),
			DeltaUpdates:          deltaUpdates[idx],
			ResourcePath:          paths[idx],
			SerPolicy:             materializeCfg.SerPolicy,
		})
	}

	return &pm.Response_Validated{Bindings: out}, nil
}

// resolveResourcePaths returns the resource path of each binding. A binding
// that already exists keeps its path, so changing table_identifier_case does
// not move it to a new table. A backfilled binding is the exception, unless
// its table is retained: the table is re-created and follows the current
// config.
func resolveResourcePaths(resources []resource, bindings []*pm.Request_Validate_Binding, lastSpec *pf.MaterializationSpec, retainTablesOnBackfill bool) ([][]string, error) {
	paths, err := casedResourcePaths(resources)
	if err != nil || lastSpec == nil {
		return paths, err
	}

	lastBindings, err := matchLastBindings(resources, paths, lastSpec)
	if err != nil {
		return nil, err
	}
	for i, lastBinding := range lastBindings {
		// A lower counter is not a backfill: the control plane restores the
		// last one once the path is validated.
		if lastBinding != nil && (retainTablesOnBackfill || bindings[i].Backfill <= lastBinding.Backfill) {
			paths[i] = lastBinding.ResourcePath
		}
	}

	return paths, nil
}

func casedResourcePaths(resources []resource) ([][]string, error) {
	var paths = make([][]string, len(resources))
	for i, res := range resources {
		path, _, err := res.Parameters()
		if err != nil {
			return nil, err
		}
		paths[i] = path
	}
	return paths, nil
}

// matchLastBindings returns the last binding of each resource, or nil for a
// new one. Paths are compared ignoring case, since table_identifier_case may
// have changed since the binding was created. Each last binding is matched at
// most once, exact matches before case-insensitive ones and active bindings
// before inactive ones, so bindings whose tables differ only in case each
// find their own.
func matchLastBindings(resources []resource, paths [][]string, lastSpec *pf.MaterializationSpec) ([]*pf.MaterializationSpec_Binding, error) {
	var matches = make([]*pf.MaterializationSpec_Binding, len(resources))
	var matched = make(map[*pf.MaterializationSpec_Binding]bool)

	for _, lastBindings := range [][]*pf.MaterializationSpec_Binding{lastSpec.Bindings, lastSpec.InactiveBindings} {
		var matchExact = func(pathOf func(i int) []string) {
			for i := range resources {
				if matches[i] != nil {
					continue
				}
				for _, lastBinding := range lastBindings {
					if !matched[lastBinding] && slices.Equal(lastBinding.ResourcePath, pathOf(i)) {
						matches[i], matched[lastBinding] = lastBinding, true
						break
					}
				}
			}
		}
		// Several bindings share a cased path under lowercase or uppercase.
		// The one written exactly as that path is matched to it first, and
		// the others fall back to their names as written.
		var pathAsWritten = func(i int) []string { return []string{resources[i].Namespace, resources[i].Table} }
		matchExact(func(i int) []string {
			if !slices.Equal(pathAsWritten(i), paths[i]) {
				return nil
			}
			return paths[i]
		})
		matchExact(func(i int) []string { return paths[i] })
		matchExact(pathAsWritten)

		for i := range resources {
			if matches[i] != nil {
				continue
			}

			var candidates []*pf.MaterializationSpec_Binding
			for _, lastBinding := range lastBindings {
				if !matched[lastBinding] && caseInsensitiveKey(lastBinding.ResourcePath) == caseInsensitiveKey(paths[i]) {
					candidates = append(candidates, lastBinding)
				}
			}

			switch len(candidates) {
			case 0:
			case 1:
				matches[i], matched[candidates[0]] = candidates[0], true
			default:
				var tables []string
				for _, candidate := range candidates {
					tables = append(tables, pathToFQN(candidate.ResourcePath))
				}
				return nil, fmt.Errorf("table %q matches multiple existing tables %q that differ only in case: set the binding's table name to one of them exactly", pathToFQN(paths[i]), tables)
			}
		}
	}

	return matches, nil
}

// caseInsensitiveKey is equal for paths that differ only in case. Upper-casing
// first also covers characters such as the dotless ı, which strings.EqualFold
// does not match with its upper case I.
func caseInsensitiveKey(path []string) string {
	return strings.ToLower(strings.ToUpper(pathToFQN(path)))
}

// constrainter adapts the materializer to boilerplate.Constrainter, in the
// same way boilerplate.RunValidate does.
type constrainter struct {
	materializer boilerplate.Materializer[config, fieldConfig, resource, mappedType]
}

func (c constrainter) NewConstraints(p *pf.Projection, deltaUpdates bool, rawFieldConfig json.RawMessage) (*pm.Response_Validated_Constraint, error) {
	fieldCfg, err := parseFieldConfig(rawFieldConfig)
	if err != nil {
		return nil, err
	}

	var constraint = c.materializer.NewConstraint(*p, deltaUpdates, fieldCfg)
	return &constraint, nil
}

func (c constrainter) Compatible(existing boilerplate.ExistingField, p *pf.Projection, rawFieldConfig json.RawMessage) (bool, error) {
	fieldCfg, err := parseFieldConfig(rawFieldConfig)
	if err != nil {
		return false, err
	}

	// A key column is never migrated: changing its type requires a backfill.
	mapped, _ := c.materializer.MapType(boilerplate.MapProjection(*p, fieldCfg), fieldCfg)
	return mapped.Compatible(existing) || (!p.IsPrimaryKey && mapped.CanMigrate(existing)), nil
}

func (c constrainter) DescriptionForType(p *pf.Projection, rawFieldConfig json.RawMessage) (string, error) {
	fieldCfg, err := parseFieldConfig(rawFieldConfig)
	if err != nil {
		return "", err
	}

	mapped, _ := c.materializer.MapType(boilerplate.MapProjection(*p, fieldCfg), fieldCfg)
	return mapped.String(), nil
}

func parseFieldConfig(rawFieldConfig json.RawMessage) (fieldConfig, error) {
	var fieldCfg fieldConfig
	if len(rawFieldConfig) > 0 {
		if err := boilerplate.UnmarshalStrict(rawFieldConfig, &fieldCfg); err != nil {
			return fieldConfig{}, err
		}
	}
	return fieldCfg, nil
}

func (driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	resp, err := boilerplate.RunApply(ctx, req, NewMaterializer)
	if err != nil {
		return nil, err
	}

	dropped, err := dropReplacedTables(ctx, req)
	if err != nil {
		return nil, err
	}
	for _, desc := range dropped {
		if resp.ActionDescription != "" {
			resp.ActionDescription += "\n"
		}
		resp.ActionDescription += desc
	}

	return resp, nil
}

// dropReplacedTables drops the previous table of each binding that a backfill
// re-created under a differently cased path. RunApply treats such a binding
// as new, which would leave its previous table behind.
func dropReplacedTables(ctx context.Context, req *pm.Request_Apply) ([]string, error) {
	var cfg config
	if err := boilerplate.UnmarshalStrict(req.Materialization.ConfigJson, &cfg); err != nil {
		return nil, err
	}

	replaced, err := replacedTablePaths(cfg, req.Materialization, req.LastMaterialization)
	if err != nil || len(replaced) == 0 {
		return nil, err
	}

	featureFlags, err := boilerplate.ResolveFlags(cfg, req.Materialization)
	if err != nil {
		return nil, err
	}
	materializer, err := NewMaterializer(ctx, req.Materialization.Name.String(), cfg, featureFlags)
	if err != nil {
		return nil, err
	}
	defer materializer.Close(ctx)

	var dropped []string
	for _, path := range replaced {
		desc, drop, err := materializer.DeleteResource(ctx, path)
		if err != nil {
			return nil, fmt.Errorf("getting DeleteResource action for replaced table: %w", err)
		}
		// Already dropped by an earlier attempt of this Apply.
		if err := drop(ctx); errors.Is(err, icebergcatalog.ErrNoSuchTable) {
			continue
		} else if err != nil {
			return nil, err
		}
		dropped = append(dropped, desc)
	}

	return dropped, nil
}

// replacedTablePaths returns the last path of each binding whose path changed
// case, which resolveResourcePaths only allows for a backfilled binding.
func replacedTablePaths(cfg config, spec, lastSpec *pf.MaterializationSpec) ([][]string, error) {
	if lastSpec == nil {
		return nil, nil
	}

	var resources = make([]resource, 0, len(spec.Bindings))
	for _, b := range spec.Bindings {
		var res resource
		if err := boilerplate.UnmarshalStrict(b.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}
		resources = append(resources, res.WithDefaults(cfg))
	}

	paths, err := casedResourcePaths(resources)
	if err != nil {
		return nil, err
	}
	lastBindings, err := matchLastBindings(resources, paths, lastSpec)
	if err != nil {
		return nil, err
	}

	var replaced [][]string
	for i, lastBinding := range lastBindings {
		if lastBinding == nil || spec.Bindings[i].Backfill <= lastBinding.Backfill {
			continue
		}
		var inUse = slices.ContainsFunc(spec.Bindings, func(b *pf.MaterializationSpec_Binding) bool {
			return slices.Equal(b.ResourcePath, lastBinding.ResourcePath)
		})
		if !inUse {
			replaced = append(replaced, lastBinding.ResourcePath)
		}
	}

	return replaced, nil
}

func (d driver) NewTransactor(ctx context.Context, req pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	return boilerplate.RunNewTransactor(ctx, req, be, NewMaterializer)
}

type materialization struct {
	cfg     config
	catalog *catalog
}

var _ boilerplate.Materializer[config, fieldConfig, resource, mappedType] = &materialization{}

func NewMaterializer(ctx context.Context, materializationName string, cfg config, featureFlags map[string]bool) (boilerplate.Materializer[config, fieldConfig, resource, mappedType], error) {
	if strings.Contains(cfg.Catalog.URI, "r2.cloudflarestorage.com") {
		if !strings.HasPrefix(cfg.Prefix, "__r2_data_catalog/") {
			cfg.Prefix = "__r2_data_catalog/" + cfg.Prefix
		}
	}
	locationStyle := NestedLocationStyle
	if featureFlags["nested_dot_hash_location_style"] {
		locationStyle = NestedDotHashLocationStyle
	}

	omitLocation := featureFlags["omit_table_location"]
	catalog, err := newCatalog(ctx, cfg, locationStyle, omitLocation)
	if err != nil {
		return nil, fmt.Errorf("creating iceberg catalog: %w", err)
	}

	return &materialization{
		cfg:     cfg,
		catalog: catalog,
	}, nil
}

func (d *materialization) Config() boilerplate.MaterializeCfg {
	interval, err := parse8601(d.cfg.UploadInterval)
	if err != nil {
		interval = time.Hour
	}

	return boilerplate.MaterializeCfg{
		MaxFieldLength:        255,
		CaseInsensitiveFields: true,
		ConcurrentApply:       true,
		NoTruncateResources:   true,
		MaterializeOptions: m.MaterializeOptions{
			AckSchedule: &m.AckScheduleOption{
				Config: m.ScheduleConfig{
					SyncFrequency: interval.String(),
				},
			},
			ExtendedLogging: true,
		},
	}
}

func (d *materialization) PopulateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, resourcePaths [][]string) error {
	return d.catalog.populateInfoSchema(ctx, is, resourcePaths)
}

func (d *materialization) CheckPrerequisites(ctx context.Context) *cerrors.PrereqErr {
	errs := &cerrors.PrereqErr{}

	s3store, err := filesink.NewS3Store(ctx, d.cfg.s3StoreConfig())
	if err != nil {
		errs.Err(fmt.Errorf("creating s3 store: %w", err))
		return errs
	}

	s3client := s3store.Client()
	// Overwriting a fixed key on each check leaves no object behind without
	// requiring s3:DeleteObject.
	testKey := path.Join(d.cfg.Prefix, ".estuary-prerequisites-check")

	if _, err := s3client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(testKey),
		Body:   strings.NewReader("testing"),
	}); err != nil {
		if awsErr, ok := errors.AsType[*awsHttp.ResponseError](err); ok {
			if awsErr.Response.Response.StatusCode == http.StatusNotFound {
				err = fmt.Errorf("bucket %q does not exist", d.cfg.Bucket)
			} else if awsErr.Response.Response.StatusCode == http.StatusForbidden {
				err = fmt.Errorf("not authorized to write to %q", path.Join(d.cfg.Bucket, d.cfg.Prefix))
			}
		}
		errs.Err(err)
	} else if _, err := s3client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(d.cfg.Bucket),
		Key:    aws.String(testKey),
	}); err != nil {
		if awsErr, ok := errors.AsType[*awsHttp.ResponseError](err); ok && awsErr.Response.Response.StatusCode == http.StatusForbidden {
			err = fmt.Errorf("not authorized to read from %q", path.Join(d.cfg.Bucket, d.cfg.Prefix))
		}
		errs.Err(err)
	}

	return errs
}

func (d *materialization) NewConstraint(p pf.Projection, deltaUpdates bool, fc fieldConfig) pm.Response_Validated_Constraint {
	_, isNumeric := m.AsFormattedNumeric(&p)

	var constraint = pm.Response_Validated_Constraint{}
	switch {
	case p.IsPrimaryKey:
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
		constraint.Reason = "All Locations that are part of the collections key are required"
	case p.IsRootDocumentProjection() && deltaUpdates:
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "The root document should usually be materialized"
	case p.IsRootDocumentProjection():
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
		constraint.Reason = "The root document must be materialized"
	case len(p.Inference.Types) == 0:
		constraint.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
		constraint.Reason = "Cannot materialize a field with no types"
	case p.Field == "_meta/op":
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "The operation type should usually be materialized"
	case strings.HasPrefix(p.Field, "_meta/"):
		constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
		constraint.Reason = "Metadata fields are able to be materialized"
	case p.Inference.IsSingleScalarType() || isNumeric:
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "The projection has a single scalar type"
	case slices.Equal(p.Inference.Types, []string{"null"}):
		constraint.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
		constraint.Reason = "Cannot materialize a field where the only possible type is 'null'"
	case p.Inference.IsSingleType() && slices.Contains(p.Inference.Types, "object"):
		constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
		constraint.Reason = "Object fields may be materialized"
	default:
		// Any other case is one where the field is an array or has multiple types.
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "This field is able to be materialized"
	}

	return constraint
}

func (d *materialization) MapType(p boilerplate.Projection, fc fieldConfig) (mappedType, boilerplate.ElementConverter) {
	s, err := projectionToParquetSchemaElement(p.Projection, fc, d.cfg)
	if err != nil {
		// The only error here is ignoreStringFormat being set on a non-string
		// field, where it is a no-op. Map by the field's native type rather
		// than returning a zero mappedType, whose nil iceberg.Type would panic
		// in String/Compatible. The misconfiguration still surfaces with a
		// clear error at table creation (parquetSchema).
		s, _ = projectionToParquetSchemaElement(p.Projection, fieldConfig{}, d.cfg)
	}

	// Clamp date and timestamp values before they reach the writer: microsecond
	// timestamps and dates to years 1-9999 (see clampDate/clampTimestamp for the
	// bound's origin), nanosecond timestamps to the int64-ns band. The converters
	// also normalize near-RFC3339 variants that the writer's strict parse rejects.
	var elementConverter boilerplate.ElementConverter
	switch s.DataType {
	case writer.LogicalTypeTimestamp:
		elementConverter = clampTimestamp
	case writer.LogicalTypeTimestampNanos:
		elementConverter = clampTimestampNanos
	case writer.LogicalTypeDate:
		elementConverter = clampDate
	}

	return mappedType{icebergType: parquetTypeToIcebergType(s.DataType)}, elementConverter
}

func (d *materialization) Setup(ctx context.Context, is *boilerplate.InfoSchema) (string, error) {
	return "", nil
}

func (d *materialization) CreateNamespace(ctx context.Context, ns string) (string, error) {
	return fmt.Sprintf("create namespace %q", ns), d.catalog.createNamespace(ctx, ns)
}

func (d *materialization) CreateResource(ctx context.Context, res boilerplate.MappedBinding[config, resource, mappedType]) (string, boilerplate.ActionApplyFn, error) {
	return d.catalog.CreateResource(ctx, &res.MaterializationSpec_Binding, res.Collection, res.Config)
}

func (d *materialization) DeleteResource(ctx context.Context, resourcePath []string) (string, boilerplate.ActionApplyFn, error) {
	return d.catalog.DeleteResource(ctx, resourcePath)
}

func (d *materialization) TruncateResource(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	panic("not supported")
}

func (d *materialization) MustRecreateResource(req *pm.Request_Apply, lastBinding, newBinding *pf.MaterializationSpec_Binding) (bool, error) {
	return false, nil
}

func (d *materialization) UpdateResource(
	ctx context.Context,
	resourcePath []string,
	existing boilerplate.ExistingResource,
	update boilerplate.BindingUpdate[config, resource, mappedType],
) (string, boilerplate.ActionApplyFn, error) {
	return d.catalog.UpdateResource(ctx, update)
}

func (d *materialization) NewTransactor(
	ctx context.Context,
	req pm.Request_Open,
	mappedBindings []boilerplate.MappedBinding[config, resource, mappedType],
	be *m.BindingEvents,
) (m.Transactor, error) {
	if err := boilerplate.RequireSingleShard(req); err != nil {
		return nil, err
	}

	var resourcePaths [][]string
	var bindings []binding

	for i := range mappedBindings {
		b := &mappedBindings[i]
		pqSchema, err := parquetSchema(b.FieldSelection.AllFields(), b.Collection, b.FieldSelection.FieldConfigJsonMap, d.cfg)
		if err != nil {
			return nil, err
		}

		resourcePaths = append(resourcePaths, b.ResourcePath)
		bindings = append(bindings, binding{
			path:     b.ResourcePath,
			pqSchema: pqSchema,
			stateKey: b.StateKey,
			mapped:   b,
		})
	}

	tableInfos, err := d.catalog.tableInfos(ctx, resourcePaths)
	if err != nil {
		return nil, fmt.Errorf("looking up tables: %w", err)
	}

	for idx := range bindings {
		b := &bindings[idx]
		b.catalogTablePath = tableInfos[idx].location

		// Data files are uploaded to the configured bucket, so a table
		// location in another bucket would commit references to files
		// that were never written there.
		if d.catalog.omitLocation {
			if err := checkTableLocationBucket(pathToFQN(b.path), b.catalogTablePath, d.cfg.Bucket); err != nil {
				return nil, err
			}
		}

		// Embed the table's field IDs in written parquet files so they are
		// self-describing: readers then never consult the table's name mapping
		// for them, which is what allows a schema-evolved column (new field ID,
		// same name) to read correctly from new files while old ID-less files
		// resolve to null.
		for i := range b.pqSchema {
			column, id, err := tableInfos[idx].resolveColumn(b.pqSchema[i].Name, pathToFQN(b.path))
			if err != nil {
				return nil, err
			}
			fieldID := int32(id)
			b.pqSchema[i].Name = column
			b.pqSchema[i].FieldId = &fieldID
		}
	}

	s3store, err := filesink.NewS3Store(ctx, d.cfg.s3StoreConfig())
	if err != nil {
		return nil, fmt.Errorf("creating s3 store: %w", err)
	}

	return &transactor{
		materialization: req.Materialization.Name.String(),
		catalog:         d.catalog,
		bindings:        bindings,
		bucket:          d.cfg.Bucket,
		prefix:          d.cfg.Prefix,
		store:           s3store,
		be:              be,
	}, nil
}

func (d *materialization) ListTestTasks(ctx context.Context) ([]string, error) {
	return nil, nil
}

func (d *materialization) CleanupTestTask(ctx context.Context, taskName string) error {
	return nil
}

func (d *materialization) SnapshotTestResource(ctx context.Context, path []string) ([]string, [][]any, error) {
	tablePaths, err := d.catalog.tablePaths(ctx, [][]string{path})
	if err != nil {
		return nil, nil, fmt.Errorf("getting table path for %s.%s: %w", path[0], path[1], err)
	}

	tableLocation := tablePaths[0]
	if tableLocation == "" {
		return nil, nil, nil
	}

	// The data directory is at {tableLocation}/data/
	// tableLocation is like s3://{bucket}/{prefix}/...
	dataPrefix := strings.TrimPrefix(tableLocation, "s3://"+d.cfg.Bucket+"/")
	dataPrefix = dataPrefix + "/data/"

	s3store, err := filesink.NewS3Store(ctx, d.cfg.s3StoreConfig())
	if err != nil {
		return nil, nil, fmt.Errorf("creating s3 store: %w", err)
	}
	s3client := s3store.Client()

	listOut, err := s3client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: aws.String(d.cfg.Bucket),
		Prefix: aws.String(dataPrefix),
	})
	if err != nil {
		return nil, nil, fmt.Errorf("listing objects at %s: %w", dataPrefix, err)
	}

	var parquetKeys []string
	for _, obj := range listOut.Contents {
		if strings.HasSuffix(*obj.Key, ".parquet") {
			parquetKeys = append(parquetKeys, *obj.Key)
		}
	}

	if len(parquetKeys) == 0 {
		return nil, nil, nil
	}

	sort.Strings(parquetKeys)

	// Read parquet files using the in-process DuckDB pinned in go.mod rather
	// than a host CLI: snapshot content must not depend on whichever duckdb
	// version a contributor or CI happens to have installed, and variant
	// columns are only readable from DuckDB 1.5.3 on.
	var allRows []map[string]any
	for _, key := range parquetKeys {
		getOut, err := s3client.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(d.cfg.Bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			return nil, nil, fmt.Errorf("getting object %s: %w", key, err)
		}

		data, err := io.ReadAll(getOut.Body)
		getOut.Body.Close()
		if err != nil {
			return nil, nil, fmt.Errorf("reading object %s: %w", key, err)
		}

		rows, err := duckdbReadParquet(ctx, data)
		if err != nil {
			return nil, nil, fmt.Errorf("reading %s with duckdb: %w", key, err)
		}
		allRows = append(allRows, rows...)
	}

	if len(allRows) == 0 {
		return nil, nil, nil
	}

	// Extract column names.
	colSet := make(map[string]struct{})
	for _, row := range allRows {
		for k := range row {
			colSet[k] = struct{}{}
		}
	}
	columns := make([]string, 0, len(colSet))
	for k := range colSet {
		columns = append(columns, k)
	}
	sort.Strings(columns)

	// Build rows in column order.
	var result [][]any
	for _, row := range allRows {
		r := make([]any, len(columns))
		for i, col := range columns {
			r[i] = row[col]
		}
		result = append(result, r)
	}

	// Sort for determinism.
	sort.Slice(result, func(i, j int) bool {
		for c := range columns {
			vi := fmt.Sprint(result[i][c])
			vj := fmt.Sprint(result[j][c])
			if vi != vj {
				return vi < vj
			}
		}
		return false
	})

	return columns, result, nil
}

// duckdbReadParquet runs the in-process DuckDB over a parquet file's bytes and
// returns its rows. The file is staged in a temp directory that is removed
// before returning rather than accumulating across a caller's loop.
func duckdbReadParquet(ctx context.Context, data []byte) ([]map[string]any, error) {
	tmpDir, err := os.MkdirTemp("", "iceberg-test-*")
	if err != nil {
		return nil, fmt.Errorf("creating temporary directory: %w", err)
	}
	defer os.RemoveAll(tmpDir)

	var tmpPath = filepath.Join(tmpDir, "data.parquet")
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return nil, fmt.Errorf("writing %s: %w", tmpPath, err)
	}

	db, err := sql.Open("duckdb", "") // opens an in-memory database
	if err != nil {
		return nil, fmt.Errorf("opening duckdb: %w", err)
	}
	defer db.Close()

	if _, err := db.ExecContext(ctx, "SET timezone TO 'UTC'"); err != nil {
		return nil, fmt.Errorf("setting duckdb timezone: %w", err)
	}

	selectList, err := duckdbSelectList(ctx, db, tmpPath)
	if err != nil {
		return nil, err
	}

	var outPath = filepath.Join(tmpDir, "out.json")
	if _, err := db.ExecContext(ctx, fmt.Sprintf(
		"COPY (SELECT %s FROM '%s' ORDER BY flow_published_at) TO '%s' (FORMAT JSON, ARRAY true)",
		selectList, tmpPath, outPath,
	)); err != nil {
		return nil, fmt.Errorf("running duckdb copy: %w", err)
	}

	out, err := os.ReadFile(outPath)
	if err != nil {
		return nil, fmt.Errorf("reading duckdb output: %w", err)
	}

	var rows []map[string]any
	if err := json.Unmarshal(out, &rows); err != nil {
		return nil, fmt.Errorf("parsing duckdb output: %w", err)
	}

	return rows, nil
}

// duckdbSelectList builds the projection for reading a parquet file, casting
// VARIANT columns to JSON. Without the cast a variant column is serialized
// using DuckDB's display form (`{'k': v}`, values unquoted) rather than as
// JSON, which is neither valid JSON nor comparable to the JSON string columns
// the same field produces without variant_columns enabled.
func duckdbSelectList(ctx context.Context, db *sql.DB, path string) (string, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("DESCRIBE SELECT * FROM '%s'", path))
	if err != nil {
		return "", fmt.Errorf("describing %s: %w", path, err)
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return "", fmt.Errorf("getting DESCRIBE columns: %w", err)
	}

	var out []string
	for rows.Next() {
		var vals = make([]any, len(cols))
		for i := range vals {
			vals[i] = new(sql.NullString)
		}
		if err := rows.Scan(vals...); err != nil {
			return "", fmt.Errorf("scanning DESCRIBE row: %w", err)
		}

		var name, typ string
		for i, c := range cols {
			switch c {
			case "column_name":
				name = vals[i].(*sql.NullString).String
			case "column_type":
				typ = vals[i].(*sql.NullString).String
			}
		}

		var quoted = fmt.Sprintf(`"%s"`, strings.ReplaceAll(name, `"`, `""`))
		if typ == "VARIANT" {
			out = append(out, fmt.Sprintf("%s::JSON AS %s", quoted, quoted))
		} else {
			out = append(out, quoted)
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("iterating DESCRIBE rows: %w", err)
	}

	return strings.Join(out, ", "), nil
}

func (d *materialization) Close(ctx context.Context) {}
