package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/estuary/connectors/go/blob"
	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	"github.com/estuary/connectors/materialize-iceberg/python"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

const (
	// metadataPrefix is where metadata for the materialization is stored in the
	// configured staging file bucket. It should not be considered permanent,
	// although it is useful for files to persist in this bucket for some time.
	// As of right now only the PySpark scripts are stored here, but in the
	// future metadata related to table maintenance may be as well.
	metadataPrefix = "flow_metadata_v1"

	// The number of concurrent workers reading from S3 objects that contain
	// loaded document data. It probably won't take many of these to max out the
	// connector CPU.
	loadFileWorkers = 3

	// Generated name of a file representing the status of an EMR job. Output by
	// the various PySpark files.
	statusFile = "status.json"
)

// computeJob is the fields required to start a compute job.
type computeJob struct {
	Input            any
	EntryPointURI    string
	PyFilesCommonURI string
	Name             string
	WorkingPrefix    string
	// IdempotencyToken is used to avoid starting duplicate jobs.  If a job
	// with this token is already started the computeRunner will attempt to
	// adopt it and not start a new job.  If the job cannot be adopted, a new
	// job will be created.
	//
	// Not all computeRunner implementations support this, in this case a new
	// job will be started.
	//
	// This is a resource saving device, it cannot be relied on for
	// correctness.  The token has a limited lifetime, and after it expires a
	// new job would be created even with the same token.
	IdempotencyToken   string
	SparkJobProperties []sparkJobProperty
}

// jobResult is what a compute backend reports of a job it ran, which it may
// also do of a job that failed.
type jobResult struct {
	// id is the backend's ID of the run, if its runs have one.
	id string
	// fields are the backend's own measurements of the run, for its query
	// profile.
	fields log.Fields
	stats  python.JobStats
}

// computeRunner abstracts the execution backend that runs the materialization's
// PySpark jobs. emrClient submits to AWS EMR Serverless for production
// deployments; sparkClient shells out to a local Spark standalone cluster
// running in docker-compose for integration tests.
type computeRunner interface {
	runJob(ctx context.Context, job computeJob) (jobResult, error)
	checkPrereqs(ctx context.Context, errs *cerrors.PrereqErr)
	ensureSecret(ctx context.Context, wantCred string) error
}

type Driver struct{}

var _ boilerplate.Connector = &Driver{}

func (Driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	endpointSchema, err := schemagen.GenerateSchema("configSchema", &config{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resourceSchema, err := schemagen.GenerateSchema("resourceConfigSchema", &resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return boilerplate.RunSpec(ctx, req, "https://go.estuary.dev/materialize-iceberg", endpointSchema, resourceSchema)
}

func (Driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	resp, err := boilerplate.RunValidate(ctx, req, NewMaterializer)
	if err != nil {
		return nil, err
	}
	var evolving [][]string
	for i, rb := range req.Bindings {
		if err := constrainPartitionFields(rb, req.BindingCollection(rb), req.LastMaterialization, resp.Bindings[i]); err != nil {
			return nil, err
		} else if ok, err := evolvesPartitionSpec(rb, resp.Bindings[i].ResourcePath, req.LastMaterialization); err != nil {
			return nil, err
		} else if ok {
			evolving = append(evolving, resp.Bindings[i].ResourcePath)
		}
	}
	if len(evolving) > 0 {
		var cfg config
		if err := boilerplate.UnmarshalStrict(req.ConfigJson, &cfg); err != nil {
			return nil, err
		}
		cat, err := cfg.toCatalog(ctx)
		if err != nil {
			return nil, fmt.Errorf("creating catalog: %w", err)
		}
		if err := refuseFormatV1(ctx, cat, evolving); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// evolvesPartitionSpec reports whether applying the binding would change the
// partition spec of an existing table at path: its partition_by differs from
// the last spec's, and no backfill re-creates the table. A binding new to the
// task sets the spec of any table it adopts.
func evolvesPartitionSpec(rb *pm.Request_Validate_Binding, path []string, lastSpec *pf.MaterializationSpec) (bool, error) {
	spec, err := partitionSpecOf(rb.ResourceConfigJson)
	if err != nil {
		return false, err
	}
	last := boilerplate.FindLastBinding(path, lastSpec)
	if last == nil {
		return len(spec) > 0, nil
	} else if rb.Backfill != last.Backfill {
		return false, nil
	}
	lastPartitions, err := partitionSpecOf(last.ResourceConfigJson)
	if err != nil {
		return false, fmt.Errorf("last binding: %w", err)
	}
	return !slices.Equal(spec, lastPartitions), nil
}

// refuseFormatV1 refuses the format version 1 tables among paths, whose
// partition specs the connector cannot change. A table that doesn't exist
// yet is created with the spec.
func refuseFormatV1(ctx context.Context, cat *catalog.Catalog, paths [][]string) error {
	for _, path := range paths {
		tbl, err := cat.GetTable(ctx, path[0], path[1])
		if errors.Is(err, catalog.ErrTableNotFound) {
			continue
		} else if err != nil {
			return fmt.Errorf("getting table %q: %w", path, err)
		} else if v := tbl.Metadata.Version(); v < 2 {
			return cerrors.NewUserError(nil, fmt.Sprintf("cannot change the partition spec of format version %d table %q; backfill the binding, or leave its partition_by unchanged", v, path))
		}
	}
	return nil
}

// constrainPartitionFields requires the fields a binding's partition_by
// names, and refuses a partition_by its table cannot be created or evolved
// with. A partition_by that is unchanged since the last spec is checked only
// as far as an existing table needs it, unless the binding is backfilled,
// which re-creates the table.
func constrainPartitionFields(rb *pm.Request_Validate_Binding, collection *pf.CollectionSpec, lastSpec *pf.MaterializationSpec, validated *pm.Response_Validated_Binding) error {
	spec, err := partitionSpecOf(rb.ResourceConfigJson)
	if err != nil {
		return err
	}

	strict := true
	if last := boilerplate.FindLastBinding(validated.ResourcePath, lastSpec); last != nil {
		lastPartitions, err := partitionSpecOf(last.ResourceConfigJson)
		if err != nil {
			return fmt.Errorf("last binding: %w", err)
		}
		strict = !slices.Equal(spec, lastPartitions) || rb.Backfill != last.Backfill
	}

	for _, f := range spec {
		i := slices.IndexFunc(validated.ProjectionConstraints, func(pc *pm.Response_Validated_ProjectionConstraint) bool { return pc.Field == f.Field })
		if i == -1 {
			if !strict {
				// The existing table keeps its column after the field is
				// gone.
				continue
			}
			return cerrors.NewUserError(nil, fmt.Sprintf("partition_by field %q is not a field of collection %q", f.Field, collection.Name))
		}

		c := validated.ProjectionConstraints[i].Constraint
		switch c.Type {
		case pm.Response_Validated_Constraint_FIELD_FORBIDDEN, pm.Response_Validated_Constraint_INCOMPATIBLE:
			if strict {
				return cerrors.NewUserError(nil, fmt.Sprintf("partition_by field %q cannot be materialized: %s", f.Field, c.Reason))
			}
			continue
		case pm.Response_Validated_Constraint_FIELD_REQUIRED:
		default:
			c.Type = pm.Response_Validated_Constraint_FIELD_REQUIRED
			c.Reason = "This field is named by the binding's partition_by"
		}

		if err := checkPartitionFieldType(f, collection, rb.FieldConfigJsonMap[f.Field]); err != nil {
			return err
		}
	}
	return nil
}

// checkPartitionFieldType refuses a transform that cannot apply to the
// column type of field f.
func checkPartitionFieldType(f partitionField, collection *pf.CollectionSpec, fieldConfigJSON json.RawMessage) error {
	proj := collection.GetProjection(f.Field)
	if proj == nil {
		return nil
	}
	var fc fieldConfig
	if len(fieldConfigJSON) > 0 {
		if err := json.Unmarshal(fieldConfigJSON, &fc); err != nil {
			return fmt.Errorf("parsing field config of %q: %w", f.Field, err)
		}
	}
	p := boilerplate.MapProjection(*proj, fc)
	switch p.FlatType.(type) {
	case boilerplate.FlatTypeArray, boilerplate.FlatTypeObject, boilerplate.FlatTypeMultiple:
		return cerrors.NewUserError(nil, fmt.Sprintf("partition_by cannot partition by %q, whose values are JSON documents", f.Field))
	}
	m, _ := mapProjection(p, func(field string) string { return field }, false)
	if !transformAccepts(f.Transform, m.type_) {
		return cerrors.NewUserError(nil, fmt.Sprintf("partition_by cannot apply %s to field %q, whose column type is %s", f.Transform, f.Field, m.type_))
	}
	return nil
}

func (Driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	return boilerplate.RunApply(ctx, req, NewMaterializer)
}

func (Driver) NewTransactor(ctx context.Context, req pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	return boilerplate.RunNewTransactor(ctx, req, be, NewMaterializer,
		boilerplate.WithConfigUpdates([]string{"advanced", "feature_flags"}))
}

type materialization struct {
	cfg                 config
	materializationName string
	catalog             *catalog.Catalog
	bucket              blob.Bucket
	compute             computeRunner
	templates           templates
	pyFiles             *pyFileURIs // populated in Setup and NewTransactor
	locationStyle       LocationStyle
	// variantColumns is the resolved variant_columns feature flag: JSON-shaped
	// fields are materialized as Iceberg format v3 variant columns rather
	// than JSON strings.
	variantColumns bool
	// inferredDeletesEnabled permits deleting rows published before a
	// completed backfill.
	inferredDeletesEnabled bool
}

var _ boilerplate.Materializer[config, fieldConfig, resource, mapped] = &materialization{}

func NewMaterializer(ctx context.Context, materializationName string, cfg config, featureFlags map[string]bool) (boilerplate.Materializer[config, fieldConfig, resource, mapped], error) {
	catalog, err := cfg.toCatalog(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating catalog: %w", err)
	}

	bucket, err := cfg.toBucket(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating bucket: %w", err)
	}

	catalogAuth, err := cfg.CatalogAuthConfig()
	if err != nil {
		return nil, err
	}

	var compute computeRunner
	switch cfg.Compute.ComputeType {
	case computeTypeEmrServerless:
		ssmClient, err := cfg.toSsmClient(ctx)
		if err != nil {
			return nil, fmt.Errorf("creating SSM client: %w", err)
		}
		emr, err := cfg.toEmrClient(ctx)
		if err != nil {
			return nil, fmt.Errorf("creating EMR client: %w", err)
		}
		compute = &emrClient{
			cfg:                 cfg.Compute.emrConfig,
			catalogAuth:         *catalogAuth,
			catalogURL:          cfg.URL,
			warehouse:           cfg.Warehouse,
			materializationName: materializationName,
			c:                   emr,
			bucket:              bucket,
			ssmClient:           ssmClient,
			tokenURL:            catalog.TokenURL(),
			variantColumns:      featureFlags["variant_columns"],
		}
	case computeTypeSparkStandalone:
		compute = &sparkClient{
			cfg: cfg.Compute.sparkConfig,
			// No timeout: spark jobs can run for tens of seconds and the
			// caller's context already carries the cancellation signal.
			httpClient: &http.Client{},
		}
	default:
		return nil, fmt.Errorf("unsupported compute type %q", cfg.Compute.ComputeType)
	}

	locationStyle := FlatLocationStyle
	if featureFlags["nested_dot_hash_location_style"] {
		locationStyle = NestedDotHashLocationStyle
	}

	return &materialization{
		cfg:                    cfg,
		materializationName:    materializationName,
		catalog:                catalog,
		bucket:                 bucket,
		compute:                compute,
		templates:              parseTemplates(),
		locationStyle:          locationStyle,
		variantColumns:         featureFlags["variant_columns"],
		inferredDeletesEnabled: sql.InferredDeletesEnabled(featureFlags),
	}, nil
}

func (d *materialization) Config() boilerplate.MaterializeCfg {
	return boilerplate.MaterializeCfg{
		TranslateField:        d.cfg.Advanced.translateFieldName,
		ConcurrentApply:       true,
		MaxFieldLength:        255,
		CaseInsensitiveFields: true,
		NoTruncateResources:   true,
		MultiShard:            false,
		MaterializeOptions: m.MaterializeOptions{
			ExtendedLogging: true,
			AckSchedule: &m.AckScheduleOption{
				Config: d.cfg.Schedule,
				Jitter: []byte(d.materializationName),
			},
			DBTJobTrigger: &d.cfg.DBTJobTrigger,
		},
	}
}

func (d *materialization) PopulateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, resourcePaths [][]string) error {
	relevantPaths := make(map[string][]string)
	for _, path := range resourcePaths {
		relevantPaths[path[0]] = append(relevantPaths[path[0]], path[1])
	}

	existingNamespaces, err := d.catalog.ListNamespaces(ctx)
	if err != nil {
		return fmt.Errorf("listing namespaces: %w", err)
	}

	for _, ns := range existingNamespaces {
		is.PushNamespace(ns)
	}

	var workerLimit = 5
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(workerLimit)
	var mu sync.Mutex

	processTableMetadata := func(ctx context.Context, ns string, t string) error {
		table, err := d.catalog.GetTable(ctx, ns, t)
		if err != nil {
			if errors.Is(err, catalog.ErrTableNotFound) {
				// Most likely cause is this is not an Iceberg table, or it has
				// been deleted very recently.
				return nil
			}
			return fmt.Errorf("getting table: %w", err)
		}

		mu.Lock()
		defer mu.Unlock()

		res := is.PushResource(ns, t)
		res.Meta = table.Metadata

		for _, f := range table.Metadata.CurrentSchema().Fields() {
			res.PushField(boilerplate.ExistingField{
				Name:       f.Name,
				Nullable:   !f.Required,
				Type:       f.Type.String(),
				HasDefault: f.WriteDefault != nil,
			})
		}

		return nil
	}

	for _, ns := range existingNamespaces {
		relevantTables, ok := relevantPaths[ns]
		if !ok {
			continue
		}

		existingTables, err := d.catalog.ListTables(ctx, ns)
		if err != nil {
			return fmt.Errorf("listing tables: %w", err)
		}

		for _, t := range existingTables {
			if !slices.Contains(relevantTables, t) {
				continue
			}

			group.Go(func() error {
				return processTableMetadata(groupCtx, ns, t)
			})
		}
	}

	return group.Wait()
}

func (d *materialization) CheckPrerequisites(ctx context.Context) *cerrors.PrereqErr {
	errs := &cerrors.PrereqErr{}

	d.compute.checkPrereqs(ctx, errs)

	if err := d.bucket.CheckPermissions(ctx, blob.CheckPermissionsConfig{
		Prefix: d.cfg.Compute.BucketPath,
		Lister: true,
	}); err != nil {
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

func (d *materialization) MapType(p boilerplate.Projection, fc fieldConfig) (mapped, boilerplate.ElementConverter) {
	m, converter := mapProjection(p, d.cfg.Advanced.translateFieldName, d.variantColumns)
	m.Nullable = fc.Nullable
	return m, converter
}

func (d *materialization) Setup(ctx context.Context, is *boilerplate.InfoSchema) (string, error) {
	catalogAuth, err := d.cfg.CatalogAuthConfig()
	if err != nil {
		return "", err
	}

	if catalogAuth.AuthType == catalogAuthTypeClientCredential {
		if err := d.compute.ensureSecret(ctx, catalogAuth.Credential); err != nil {
			return "", err
		}
	}

	pyFiles, err := d.putPyFiles(ctx)
	if err != nil {
		return "", fmt.Errorf("putting PySpark scripts: %w", err)
	}
	d.pyFiles = pyFiles

	return "", nil
}

func (d *materialization) CreateNamespace(ctx context.Context, ns string) (string, error) {
	if err := d.catalog.CreateNamespace(ctx, ns); err != nil {
		return "", fmt.Errorf("creating namespace: %w", err)
	}

	return fmt.Sprintf("created namespace %s", ns), nil
}

func (d *materialization) CreateResource(ctx context.Context, res boilerplate.MappedBinding[config, resource, mapped]) (string, boilerplate.ActionApplyFn, error) {
	ns := res.ResourcePath[0]
	name := res.ResourcePath[1]
	schema := computeSchemaForNewTable(res)

	var location *string
	if d.cfg.BaseLocation != "" {
		base := strings.TrimSuffix(d.cfg.BaseLocation, "/") + "/" + createLocationSuffix(ns, name, d.locationStyle)
		location = &base
	}

	properties := defaultTableProperties()
	for k, v := range res.Config.AdditionalTableProperties {
		properties[k] = v
	}

	hasVariant := schemaHasVariant(schema)
	if hasVariant {
		if err := checkFormatVersionProperty(res.Config.AdditionalTableProperties); err != nil {
			return "", nil, err
		}
		properties[formatVersionProperty] = "3"
	}

	spec, err := parsePartitionBy(res.Config.PartitionBy)
	if err != nil {
		return "", nil, err
	}
	partitionFields, err := buildPartitionFields(spec, schema, selectedColumn(res))
	if err != nil {
		return "", nil, cerrors.NewUserError(err, fmt.Sprintf("invalid partition_by for table %q.%q", ns, name))
	}
	if len(spec) > 0 {
		properties[partitionByProperty] = spec.String()
	}

	desc := fmt.Sprintf("created table %q.%q as %s", ns, name, schema.String())
	if len(spec) > 0 {
		desc += fmt.Sprintf(" partitioned by %s", spec)
	}

	return desc, func(ctx context.Context) error {
		// The list of IdentifierFieldIDs will be empty for delta updates
		// tables. For standard updates it is populated in collection key order.
		// Collection keys are never allowed to change, and neither are the keys
		// that were initially selected for a materialization.
		if err := d.catalog.CreateTable(ctx, ns, name, schema, schema.IdentifierFieldIDs, partitionFields, location, properties); err != nil {
			if len(spec) > 0 && catalog.Refused(err) {
				return partitionRefusal(err, fmt.Sprintf("creating table %q.%q partitioned by %s", ns, name, spec))
			}
			return errorWithVariantHint(err, hasVariant)
		}

		if d.cfg.GlueOptimizers.anyEnabled() {
			signingName, err := SigningName(d.cfg.URL)
			if err != nil {
				return fmt.Errorf("determining signing name: %w", err)
			}
			if signingName == "glue" {
				glueClient, err := d.cfg.toGlueClient(ctx)
				if err != nil {
					return fmt.Errorf("creating Glue client: %w", err)
				}
				if err := configureTableOptimizers(ctx, glueClient, d.cfg.Warehouse, ns, name, d.cfg.GlueOptimizers); err != nil {
					return fmt.Errorf("configuring Glue table optimizers for %s.%s: %w", ns, name, err)
				}
			}
		}

		return nil
	}, nil
}

const formatVersionProperty = "format-version"

const variantRemedy = "set the 'no_variant_columns' feature flag in the endpoint's advanced configuration to materialize these fields as JSON strings instead"

const variantRemedyHint = "the catalog may not support Iceberg format v3 or variant columns; " + variantRemedy

func schemaHasVariant(schema *iceberg.Schema) bool {
	return slices.ContainsFunc(schema.Fields(), func(f iceberg.NestedField) bool {
		return f.Type.Equals(iceberg.VariantType{})
	})
}

func checkFormatVersionProperty(props map[string]string) error {
	if v, ok := props[formatVersionProperty]; ok && v != "3" {
		return fmt.Errorf("table property %s=%q conflicts with variant columns, which require format version 3: remove the property, or %s", formatVersionProperty, v, variantRemedy)
	}
	return nil
}

// errorWithVariantHint appends the remedy to a catalog error from a request that
// carried a variant column, when the error itself is about the variant type
// or the table's format version; other errors on such requests are left as
// they are.
func errorWithVariantHint(err error, hasVariant bool) error {
	if err == nil || !hasVariant {
		return err
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"variant", "format-version", "format version"} {
		if strings.Contains(msg, marker) {
			return fmt.Errorf("%w (%s)", err, variantRemedyHint)
		}
	}
	return err
}

// partitionRefusal is the error of a catalog that refused a request which
// sets a table's partition spec, as described by action.
func partitionRefusal(err error, action string) error {
	return cerrors.NewUserError(err, fmt.Sprintf("the catalog refused this change: %s. The catalog may not allow this connector to set the partitioning of its tables; remove the binding's partition_by, or allow it in the catalog", action))
}

// defaultTableProperties returns the Iceberg table properties this connector
// applies at table creation.
//
// Strict downstream readers - notably Snowflake reading an Iceberg table from
// S3 - refuse to import a `required` column whose manifest null_value_counts
// entry is absent: `errno=100478, non-nullable column without default
// missing data`. They will not assume an absent count is 0.
//
// Iceberg's `MetricsConfig` only applies its default metrics mode (which
// populates value_counts and null_value_counts in the manifest) to the first
// `write.metadata.metrics.max-inferred-column-defaults` columns. The default
// of 100 fires for wide tables, dropping all subsequent columns from the
// manifest entirely. Flow projections of nested JSON paths (e.g.
// `ad_group_ad.ad.responsive_search_ad.headlines`) make this worse: dots in
// Iceberg field names are interpreted as nested struct paths in some code
// paths, which makes per-column `write.metadata.metrics.column.<name>`
// overrides ineffective and pulls the cap forward (a customer schema with
// 141 dotted projections saw the cap land at ID 65, matching the Snowflake
// error pointing at columnId 66).
//
// Setting the cap to a very large number forces the inferred default mode
// to apply to every column. We keep Iceberg's default mode (`truncate(16)`),
// so query-planner min/max pruning is preserved for short string columns
// at modest manifest metadata cost. Customers can still override the cap or
// individual columns via AdditionalTableProperties.
func defaultTableProperties() map[string]string {
	return map[string]string{
		"write.metadata.metrics.max-inferred-column-defaults": "100000",
	}
}

func (d *materialization) DeleteResource(ctx context.Context, resourcePath []string) (string, boilerplate.ActionApplyFn, error) {
	ns := resourcePath[0]
	name := resourcePath[1]

	return fmt.Sprintf("deleted table %q.%q", ns, name), func(ctx context.Context) error {
		return d.catalog.DeleteTable(ctx, ns, name)
	}, nil
}

func (d *materialization) TruncateResource(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	panic("not supported")
}

func (d *materialization) MustRecreateResource(req *pm.Request_Apply, lastBinding, newBinding *pf.MaterializationSpec_Binding) (bool, error) {
	return false, nil
}

// selectedColumn returns the column of a selected field of the binding.
func selectedColumn(b boilerplate.MappedBinding[config, resource, mapped]) func(field string) (string, bool) {
	return func(field string) (string, bool) {
		for _, p := range b.SelectedProjections() {
			if p.Field == field {
				return p.Mapped.Name, true
			}
		}
		return "", false
	}
}

// partitionUpdate returns the requirements and updates that move a table's
// default partition spec to its binding's partition_by, and a description of
// the change. When the partition_by is the one last applied to the table, the
// default spec is kept, so a spec changed outside the connector stays until
// the partition_by changes. A field of either spec on a column that moved
// maps to a replacement column is moved to the replacement.
func partitionUpdate(md table.Metadata, sch *iceberg.Schema, b boilerplate.MappedBinding[config, resource, mapped], moved map[int]iceberg.NestedField) ([]catalog.TableRequirement, []catalog.TableUpdate, string, error) {
	spec, err := parsePartitionBy(b.Config.PartitionBy)
	if err != nil {
		return nil, nil, "", err
	}
	changed := spec.String() != md.Properties()[partitionByProperty]

	var fields []catalog.PartitionField
	if changed {
		if fields, err = buildPartitionFields(spec, sch, selectedColumn(b)); err != nil {
			return nil, nil, "", cerrors.NewUserError(err, fmt.Sprintf("invalid partition_by for table %q", b.ResourcePath))
		}
	} else {
		current := md.PartitionSpec()
		for _, f := range current.Fields() {
			fields = append(fields, catalog.PartitionField{Name: f.Name, Transform: f.Transform.String(), SourceID: f.SourceIDs[0], FieldID: f.FieldID})
		}
	}

	var movedFields []string
	for i, f := range fields {
		to, ok := moved[f.SourceID]
		if !ok {
			continue
		} else if !transformAccepts(f.Transform, to.Type) {
			return nil, nil, "", cerrors.NewUserError(nil, fmt.Sprintf("partition field %q of table %q cannot apply %s to the column's new type %s; change the binding's partition_by or backfill it", f.Name, b.ResourcePath, f.Transform, to.Type))
		}
		fields[i].SourceID = to.ID
		movedFields = append(movedFields, f.Name)
	}

	// A spec field named after a column must be an identity of it, and a
	// table keeps every spec it has had.
	for _, spec := range md.PartitionSpecs() {
		for _, f := range spec.Fields() {
			if to, ok := moved[f.SourceIDs[0]]; ok && f.Name == strings.TrimSuffix(to.Name, migrateFieldSuffix) {
				return nil, nil, "", cerrors.NewUserError(nil, fmt.Sprintf("cannot migrate column %q of table %q, because its partition field %q is named after it; backfill the binding", f.Name, b.ResourcePath, f.Name))
			}
		}
	}
	if !changed && len(movedFields) == 0 {
		return nil, nil, "", nil
	} else if md.Version() < 2 {
		return nil, nil, "", cerrors.NewUserError(nil, fmt.Sprintf("cannot change the partition spec of format version %d table %q", md.Version(), b.ResourcePath))
	}

	// An unpartitioned table has assigned no partition field IDs, which
	// Iceberg records as 999.
	lastPartitionID := 999
	if id := md.LastPartitionSpecID(); id != nil {
		lastPartitionID = *id
	}
	reqs, upds := evolvePartitionSpec(md.PartitionSpecs(), md.DefaultPartitionSpec(), lastPartitionID, fields)

	if !changed {
		return reqs, upds, fmt.Sprintf("moved partition fields %q of table %q to their migrated columns", movedFields, b.ResourcePath), nil
	}
	desc := "unpartitioned"
	if len(spec) > 0 {
		desc = spec.String()
		upds = append(upds, catalog.SetPropertiesUpdate(map[string]string{partitionByProperty: desc}))
	} else {
		upds = append(upds, catalog.RemovePropertiesUpdate(partitionByProperty))
	}
	return reqs, upds, fmt.Sprintf("set partition spec of table %q to %s", b.ResourcePath, desc), nil
}

// migratedColumns maps the ID of each column that update's migrations replace
// in current, including the temporary column of an earlier attempt, to its
// replacement in next. The temporary column of an earlier attempt that no
// migration of update continues maps back to the column it was to replace.
func migratedColumns(current, next *iceberg.Schema, update boilerplate.BindingUpdate[config, resource, mapped]) map[int]iceberg.NestedField {
	out := map[int]iceberg.NestedField{}
	for _, m := range update.FieldsToMigrate {
		to, ok := next.FindFieldByName(m.To.Mapped.Name + migrateFieldSuffix)
		if !ok {
			continue
		}
		for _, name := range []string{m.From.Name, m.From.Name + migrateFieldSuffix} {
			if from, ok := current.FindFieldByName(name); ok && from.ID != to.ID {
				out[from.ID] = to
			}
		}
	}
	for _, f := range current.Fields() {
		if _, ok := out[f.ID]; ok {
			continue
		} else if base, ok := strings.CutSuffix(f.Name, migrateFieldSuffix); !ok {
			continue
		} else if to, ok := next.FindFieldByName(base); ok {
			out[f.ID] = to
		}
	}
	return out
}

// partitionSpecOf parses the partition_by of a binding's resource config.
func partitionSpecOf(resourceConfigJSON json.RawMessage) (partitionSpec, error) {
	var res resource
	if err := json.Unmarshal(resourceConfigJSON, &res); err != nil {
		return nil, fmt.Errorf("parsing resource config: %w", err)
	}
	return parsePartitionBy(res.PartitionBy)
}

func (d *materialization) UpdateResource(
	ctx context.Context,
	resourcePath []string,
	existing boilerplate.ExistingResource,
	update boilerplate.BindingUpdate[config, resource, mapped],
) (string, boilerplate.ActionApplyFn, error) {
	ns := resourcePath[0]
	name := resourcePath[1]

	needsGlueOptimizers := false
	if d.cfg.GlueOptimizers.anyEnabled() {
		signingName, err := SigningName(d.cfg.URL)
		if err != nil {
			return "", nil, fmt.Errorf("determining signing name: %w", err)
		}
		needsGlueOptimizers = signingName == "glue"
	}

	md := existing.Meta.(table.Metadata)
	current := md.CurrentSchema()
	partitioned := func(id int) bool { return slices.Contains(partitionSources(md), id) }
	schemaChange := len(update.NewProjections) > 0 || len(update.NewlyNullableFields) > 0 || len(update.FieldsToMigrate) > 0

	next := current
	var reqs []catalog.TableRequirement
	var upds []catalog.TableUpdate
	var actions []string
	for _, p := range update.NewProjections {
		if nameTaken(md.PartitionSpecs(), p.Mapped.Name) {
			// Iceberg refuses a column named after a partition field of
			// another column, and a table keeps every spec it has had.
			return "", nil, cerrors.NewUserError(nil, fmt.Sprintf("cannot add column %q to table %q.%q, because a partition field of the table has that name; backfill the binding", p.Mapped.Name, ns, name))
		}
	}
	if schemaChange {
		next = computeSchemaForUpdatedTable(md.LastColumnID(), current, update, partitioned)
		reqs = append(reqs, catalog.AssertCurrentSchemaID(current.ID))
		// A variant column is only valid in format v3. Upgrading in the same
		// request as the schema change keeps the table valid throughout.
		if schemaHasVariant(next) && !schemaHasVariant(current) {
			if err := checkFormatVersionProperty(update.Binding.Config.AdditionalTableProperties); err != nil {
				return "", nil, err
			}
			if md.Version() < 3 {
				upds = append(upds, catalog.UpgradeFormatVersionUpdate(3))
			}
		}
		upds = append(upds, catalog.AddSchemaUpdate(next), catalog.SetCurrentSchemaUpdate(next.ID))
		actions = append(actions, fmt.Sprintf("updated table %q.%q schema from %s to %s", ns, name, current.String(), next.String()))
	}

	// The partition spec evolves in the same request as the schema, so that
	// it may partition by a column the schema change adds, and so that the
	// migration job rewrites the table's data under a spec of the columns
	// that outlive the migration.
	moved := migratedColumns(current, next, update)
	partReqs, partUpds, partAction, err := partitionUpdate(md, next, update.Binding, moved)
	if err != nil {
		return "", nil, err
	}
	reqs = append(reqs, partReqs...)
	upds = append(upds, partUpds...)

	if !schemaChange && len(partUpds) == 0 {
		if !needsGlueOptimizers {
			return "", nil, nil
		}
		return fmt.Sprintf("configured Glue table optimizers for %q.%q", ns, name), func(ctx context.Context) error {
			glueClient, err := d.cfg.toGlueClient(ctx)
			if err != nil {
				return fmt.Errorf("creating Glue client: %w", err)
			}
			return configureTableOptimizers(ctx, glueClient, d.cfg.Warehouse, ns, name, d.cfg.GlueOptimizers)
		}, nil
	}

	var afterMigrateReqs []catalog.TableRequirement
	var afterMigrateUpds []catalog.TableUpdate
	if len(update.FieldsToMigrate) > 0 {
		// If there are migrations, the table is initially updated to |next|,
		// which will add temporary columns that existing data will be cast
		// into. After the compute job is run to cast the existing column data
		// into the temporary column, the table is updated to |afterMigrate|,
		// which will delete the original columns and rename the temporary
		// columns to be the name of the original columns in an atomic schema
		// update.
		//
		// The AssertSchemaID requirements throughout these two table updates
		// ensure that no other process comes in and modifies the table schema
		// while this is happening. If the schema IDs aren't as expected, the
		// connector will crash and start over, which should work fine.
		afterMigrate := computeSchemaForCompletedMigrations(next, update.FieldsToMigrate, partitioned)
		afterMigrateReqs = []catalog.TableRequirement{catalog.AssertCurrentSchemaID(next.ID)}
		afterMigrateUpds = []catalog.TableUpdate{catalog.AddSchemaUpdate(afterMigrate), catalog.SetCurrentSchemaUpdate(afterMigrate.ID)}
		actions[0] = fmt.Sprintf("updated table %q.%q schema from %s to %s", ns, name, current.String(), afterMigrate.String())
	}
	if partAction != "" {
		actions = append(actions, partAction)
	}
	action := strings.Join(actions, "; ")

	return action, func(ctx context.Context) error {
		if err := d.catalog.UpdateTable(ctx, ns, name, reqs, upds); err != nil {
			if partAction != "" && catalog.Refused(err) {
				return partitionRefusal(err, partAction)
			}
			return errorWithVariantHint(err, schemaHasVariant(next))
		}

		if len(update.FieldsToMigrate) > 0 {
			input := migrateInput{
				ResourcePath: resourcePath,
				Migrations:   make([]migrateColumn, 0, len(update.FieldsToMigrate)),
			}
			for _, migration := range update.FieldsToMigrate {
				input.Migrations = append(input.Migrations, migrateColumn{
					Name:       migration.From.Name,
					FromType:   migration.From.Type,
					TargetType: migration.To.Mapped.type_,
				})
			}

			var q strings.Builder
			if err := d.templates.migrateQuery.Execute(&q, input); err != nil {
				return err
			}

			outputPrefix := path.Join(d.cfg.Compute.BucketPath, uuid.NewString())
			defer func() {
				if err := cleanPrefixOnceFn(ctx, d.bucket, outputPrefix)(); err != nil {
					log.WithError(err).Warn("failed to clean up status file after running a column migration job")
				}
			}()

			ll := log.WithFields(log.Fields{
				"table":      fmt.Sprintf("%s.%s", ns, name),
				"numColumns": len(update.FieldsToMigrate),
			})
			ll.Info("running column migration job")
			ts := time.Now()
			if _, err := d.compute.runJob(ctx, computeJob{
				Input:            python.ExecInput{Query: q.String()},
				EntryPointURI:    d.pyFiles.exec,
				PyFilesCommonURI: d.pyFiles.common,
				Name:             fmt.Sprintf("column migration for: %s", d.materializationName),
				WorkingPrefix:    outputPrefix,
			}); err != nil {
				return fmt.Errorf("failed to run column migration job: %w", err)
			}
			ll.WithField("took", time.Since(ts).String()).Info("column migration job complete")

			if err := d.catalog.UpdateTable(ctx, ns, name, afterMigrateReqs, afterMigrateUpds); err != nil {
				return fmt.Errorf("failed to update table %s.%s after migration job: %w", ns, name, err)
			}

		}

		if needsGlueOptimizers {
			glueClient, err := d.cfg.toGlueClient(ctx)
			if err != nil {
				return fmt.Errorf("creating Glue client: %w", err)
			}
			if err := configureTableOptimizers(ctx, glueClient, d.cfg.Warehouse, ns, name, d.cfg.GlueOptimizers); err != nil {
				return fmt.Errorf("configuring Glue table optimizers for %s.%s: %w", ns, name, err)
			}
		}

		return nil
	}, nil
}

func (d *materialization) NewTransactor(
	ctx context.Context,
	req pm.Request_Open,
	mappedBindings []boilerplate.MappedBinding[config, resource, mapped],
	be *m.BindingEvents,
) (m.Transactor, error) {
	pyFiles, err := d.putPyFiles(ctx)
	if err != nil {
		return nil, fmt.Errorf("putting PySpark scripts: %w", err)
	}

	t := &transactor{
		materializationName:    d.materializationName,
		be:                     be,
		cfg:                    d.cfg,
		bucket:                 d.bucket,
		compute:                d.compute,
		catalog:                d.catalog,
		templates:              d.templates,
		bindings:               make([]binding, 0, len(mappedBindings)),
		loadFiles:              boilerplate.NewStagedFiles(stagedFileClient{}, d.bucket, fileSizeLimit, d.cfg.Compute.BucketPath, false, false),
		storeFiles:             boilerplate.NewStagedFiles(stagedFileClient{}, d.bucket, fileSizeLimit, d.cfg.Compute.BucketPath, true, true),
		pyFiles:                *pyFiles,
		inferredDeletesEnabled: d.inferredDeletesEnabled,
		profiler:               newQueryProfiler(d.catalog, d.compute, mappedBindings),
	}

	for idx, mapped := range mappedBindings {
		t.loadFiles.AddBinding(idx, nil)
		t.storeFiles.AddBinding(idx, nil)

		b := binding{
			Idx:    idx,
			Mapped: &mapped,
		}
		if col, err := publishedAtColumn(&mapped); err == nil {
			b.publishedAtColumn = col
		}

		for _, p := range mapped.SelectedProjections() {
			pyField := python.NestedField{
				Name: p.Field,
				Type: p.Mapped.type_.Type(),
			}
			if m, ok := p.Mapped.type_.(*iceberg.ListType); ok {
				pyField.Element = m.Element.Type()
			}

			if p.IsPrimaryKey {
				b.load.keys = append(b.load.keys, pyField)
			}
			b.store.columns = append(b.store.columns, pyField)
		}

		b.load.mergeBounds = newMergeBoundsBuilder(mapped.Keys)
		b.store.mergeBounds = newMergeBoundsBuilder(mapped.Keys)

		t.bindings = append(t.bindings, b)
	}

	return t, nil
}

func (d *materialization) ListTestTasks(ctx context.Context) ([]string, error) {
	return nil, nil
}

func (d *materialization) CleanupTestTask(ctx context.Context, taskName string) error {
	return nil
}

// SnapshotTestResource reads a table back through the local Spark daemon,
// which is the only compute backend that returns query results. Variant
// columns are rendered as JSON text so their contents can be compared.
func (d *materialization) SnapshotTestResource(ctx context.Context, path []string) ([]string, [][]any, error) {
	querier, ok := d.compute.(rowQuerier)
	if !ok {
		return nil, nil, nil
	}

	ns, name := path[0], path[1]
	tbl, err := d.catalog.GetTable(ctx, ns, name)
	if err != nil {
		return nil, nil, fmt.Errorf("getting table %s.%s: %w", ns, name, err)
	}
	schema := tbl.Metadata.CurrentSchema()

	var selects, idents, orderBy []string
	for _, f := range schema.Fields() {
		ident := quoteIdentifier(f.Name)
		idents = append(idents, ident)
		if f.Type.Equals(iceberg.VariantType{}) {
			selects = append(selects, fmt.Sprintf("TO_JSON(%s) AS %s", ident, ident))
		} else {
			selects = append(selects, ident)
		}
	}
	for _, id := range schema.IdentifierFieldIDs {
		if f, ok := schema.FindFieldByID(id); ok {
			orderBy = append(orderBy, quoteIdentifier(f.Name))
		}
	}
	if len(orderBy) == 0 {
		// A delta-updates table has no identifier fields; its first column
		// is the first key.
		orderBy = idents[:1]
	}

	fqn := fmt.Sprintf("`estuary`.%s.%s", quoteIdentifier(ns), quoteIdentifier(name))
	query := fmt.Sprintf("SELECT %s FROM %s ORDER BY %s", strings.Join(selects, ", "), fqn, strings.Join(orderBy, ", "))

	return querier.queryRows(ctx, query)
}

func (d *materialization) Close(ctx context.Context) {}

//go:embed python/common.py python/exec.py python/load.py python/merge.py
var pyFilesFS embed.FS

type pyFileURIs struct {
	common string
	exec   string
	load   string
	merge  string
}

// putPyFiles uploads PySpark scripts to the staging bucket metadata location
// under a prefix that includes a hash of their contents. If the scripts are
// changed because of connector updates a new set of files will be written, but
// this is not expected to happen very often so the number of excessive files
// should be minimal.
func (d *materialization) putPyFiles(ctx context.Context) (*pyFileURIs, error) {
	if d.cfg.Compute.ComputeType == computeTypeSparkStandalone {
		// In Spark Standalone mode the compose stack bind-mounts the python/
		// directory of this package into the master and worker containers, so
		// the scripts are already present at known local:// paths.
		out := pyFileURIs{
			common: "local:///opt/jobs/common.py",
			exec:   "local:///opt/jobs/exec.py",
			load:   "local:///opt/jobs/load.py",
			merge:  "local:///opt/jobs/merge.py",
		}
		d.pyFiles = &out
		return d.pyFiles, nil
	}

	var out pyFileURIs

	pyFiles := []struct {
		name string
		prop *string
	}{
		{name: "common", prop: &out.common},
		{name: "exec", prop: &out.exec},
		{name: "load", prop: &out.load},
		{name: "merge", prop: &out.merge},
	}
	pyBytes := make([][]byte, 0, len(pyFiles))
	hasher := sha256.New()

	for _, pf := range pyFiles {
		bs, err := pyFilesFS.ReadFile(fmt.Sprintf("python/%s.py", pf.name))
		if err != nil {
			return nil, fmt.Errorf("reading embedded python script %s: %w", pf.name, err)
		}
		if _, err := hasher.Write(bs); err != nil {
			return nil, fmt.Errorf("computing hash of embedded python script %s: %w", pf.name, err)
		}
		pyBytes = append(pyBytes, bs)
	}

	fullMetaPrefix := path.Join(d.cfg.Compute.emrConfig.BucketPath, metadataPrefix, "pySparkFiles", fmt.Sprintf("%x", hasher.Sum(nil)))
	for idx, pf := range pyFiles {
		key := path.Join(fullMetaPrefix, fmt.Sprintf("%s.py", pf.name))
		if err := d.bucket.Upload(ctx, key, bytes.NewReader(pyBytes[idx])); err != nil {
			return nil, fmt.Errorf("uploading %s: %w", pf.name, err)
		}

		*pf.prop = "s3://" + path.Join(d.cfg.Compute.emrConfig.Bucket, key)
		log.WithField("uri", *pf.prop).Debug("uploaded PySpark script")
	}

	d.pyFiles = &out
	return d.pyFiles, nil
}
