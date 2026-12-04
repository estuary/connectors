package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	icebergglue "github.com/apache/iceberg-go/catalog/glue"
	icebergrest "github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	_ "github.com/apache/iceberg-go/io/gocloud" // registers s3, gs, abfs schemes
	icebergtable "github.com/apache/iceberg-go/table"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/estuary/connectors/filesink"
	"github.com/estuary/connectors/go/retry"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

// flowCheckpointsKey is the table property used to track per-materialization
// checkpoints for the Recovery Log with Idempotent Apply pattern.
const flowCheckpointsKey = "flow_checkpoints_v1"

// flowFieldNameCaseKey is the table property used to record the
// field_name_case a table was created with.
const flowFieldNameCaseKey = "flow_field_name_case"

type catalog struct {
	cfg           *config
	locationStyle LocationStyle
	cat           icebergcatalog.Catalog
	omitLocation  bool
}

func newCatalog(ctx context.Context, cfg config, locationStyle LocationStyle, omitLocation bool) (*catalog, error) {
	cfg.normalizeCredentials()

	var cat icebergcatalog.Catalog
	var err error
	switch cfg.Catalog.CatalogType {
	case catalogTypeRest:
		cat, err = buildRestCatalog(ctx, &cfg)
	case catalogTypeGlue:
		cat, err = buildGlueCatalog(ctx, &cfg)
	default:
		return nil, fmt.Errorf("unsupported catalog type %q", cfg.Catalog.CatalogType)
	}
	if err != nil {
		return nil, err
	}

	return &catalog{
		cfg:           &cfg,
		locationStyle: locationStyle,
		cat:           cat,
		omitLocation:  omitLocation,
	}, nil
}

func buildRestCatalog(ctx context.Context, cfg *config) (icebergcatalog.Catalog, error) {
	var opts []icebergrest.Option
	if cfg.Catalog.Credential != "" {
		opts = append(opts, icebergrest.WithCredential(cfg.Catalog.Credential))
	}
	if cfg.Catalog.Token != "" {
		opts = append(opts, icebergrest.WithOAuthToken(cfg.Catalog.Token))
	}
	if cfg.Catalog.Warehouse != "" {
		opts = append(opts, icebergrest.WithWarehouseLocation(cfg.Catalog.Warehouse))
	}
	if cfg.Catalog.Scope != "" {
		opts = append(opts, icebergrest.WithScope(cfg.Catalog.Scope))
	}

	// The S3 region (and any custom endpoint) is a client-side fact that is
	// independent of how credentials are obtained: even when the catalog vends
	// per-table S3 credentials, iceberg-go's FileIO still needs a region to
	// resolve the S3 endpoint. Always pass it so the catalog-vended path (AWS
	// Lakekeeper / Polaris, used by AWSIAM) can reach S3. Without this, vended
	// reads/writes fail with "A region must be set when sending requests to S3".
	fileIOProps := iceberg.Properties{}
	if cfg.Region != "" {
		fileIOProps[icebergio.S3Region] = cfg.Region
	}
	if cfg.S3Endpoint != "" {
		fileIOProps[icebergio.S3EndpointURL] = cfg.S3Endpoint
	}

	// Whenever the user supplied AWS access keys, bypass catalog credential
	// vending and pass the keys straight to iceberg-go's S3 FileIO. This
	// handles both S3-compatible setups (rustfs, MinIO) and non-vending REST
	// catalogs (e.g. Nessie) on real AWS. AWSIAM users fall through to the
	// catalog-vended path, which is the model AWS Lakekeeper / Polaris assume.
	directS3Creds := cfg.Credentials != nil &&
		cfg.Credentials.AuthType == filesink.AWSAccessKey &&
		cfg.Region != ""

	if directS3Creds {
		for k, v := range s3PropsForDirectCreds(cfg) {
			fileIOProps[k] = v
		}
		// Some catalogs (e.g. Polaris) gate _WITH_WRITE_DELEGATION ops on a
		// privilege the connector does not need when it has its own S3
		// credentials. The vended-credentials header is hardcoded in
		// iceberg-go's REST session, so strip it from outgoing requests.
		opts = append(opts, icebergrest.WithCustomTransport(&stripDelegationTransport{base: http.DefaultTransport}))
	}

	if len(fileIOProps) > 0 {
		opts = append(opts, icebergrest.WithAdditionalProps(fileIOProps))
	}

	return icebergrest.NewCatalog(ctx, "default", cfg.Catalog.URI, opts...)
}

func buildGlueCatalog(ctx context.Context, cfg *config) (icebergcatalog.Catalog, error) {
	credProvider, err := cfg.s3StoreConfig().CredentialsProvider(ctx)
	if err != nil {
		return nil, fmt.Errorf("building AWS credentials: %w", err)
	}
	awsCfg, err := awsConfig.LoadDefaultConfig(ctx,
		awsConfig.WithRegion(cfg.Region),
		awsConfig.WithCredentialsProvider(credProvider),
	)
	if err != nil {
		return nil, fmt.Errorf("loading AWS config: %w", err)
	}

	glueProps := icebergglue.AwsProperties{}
	if cfg.Catalog.GlueID != "" {
		glueProps[icebergglue.CatalogIdKey] = cfg.Catalog.GlueID
	}
	for k, v := range s3PropsForDirectCreds(cfg) {
		glueProps[k] = v
	}

	exportGlueFileIOEnv(cfg)

	return icebergglue.NewCatalog(
		icebergglue.WithAwsConfig(awsCfg),
		icebergglue.WithAwsProperties(glueProps),
	), nil
}

// exportGlueFileIOEnv publishes the resolved S3 region and credentials into the
// process environment so iceberg-go's S3 FileIO can find them on the Glue path.
//
// iceberg-go v0.6.0's only S3 FileIO is the gocloud backend, which reads its
// region and credentials solely from the FileIO properties it is handed. The
// Glue catalog loads tables with an empty property set (LoadFSFunc(nil, ...))
// and never forwards its AWS config, so those reads/writes would otherwise fall
// back to the default AWS credential chain with no region and fail with a 301
// redirect. (The REST catalog sidesteps this by passing WithAdditionalProps.)
// The gocloud opener builds its client from config.LoadDefaultConfig, which does
// consult the environment, so seeding these variables is the available hook.
//
// This is deliberately process-global but low-blast-radius: filesink's own S3
// access uses explicit credential providers and ignores the environment, and
// Flow restarts the connector when injected IAM session credentials rotate, so
// the values captured here stay valid for the process lifetime.
func exportGlueFileIOEnv(cfg *config) {
	if cfg.Region != "" {
		os.Setenv("AWS_REGION", cfg.Region)
	}
	props := s3PropsForDirectCreds(cfg)
	for prop, env := range map[string]string{
		icebergio.S3AccessKeyID:     "AWS_ACCESS_KEY_ID",
		icebergio.S3SecretAccessKey: "AWS_SECRET_ACCESS_KEY",
		icebergio.S3SessionToken:    "AWS_SESSION_TOKEN",
	} {
		if v := props[prop]; v != "" {
			os.Setenv(env, v)
		}
	}
}

// s3PropsForDirectCreds builds iceberg-go S3 IO properties when the connector
// is using its own S3 credentials directly (legacy or new AWSAccessKey/AWSIAM
// credentials). Returns an empty map if there are no direct credentials, in
// which case the catalog vends credentials via its standard flow.
func s3PropsForDirectCreds(cfg *config) iceberg.Properties {
	props := iceberg.Properties{}

	legacyAccessKey := strVal(cfg.AWSAccessKeyID)
	legacySecretKey := strVal(cfg.AWSSecretAccessKey)

	switch {
	case legacyAccessKey != "" && legacySecretKey != "":
		props[icebergio.S3AccessKeyID] = legacyAccessKey
		props[icebergio.S3SecretAccessKey] = legacySecretKey
		props[icebergio.S3Region] = cfg.Region
	case cfg.Credentials != nil:
		switch cfg.Credentials.AuthType {
		case filesink.AWSAccessKey:
			props[icebergio.S3AccessKeyID] = cfg.Credentials.AWSAccessKeyID
			props[icebergio.S3SecretAccessKey] = cfg.Credentials.AWSSecretAccessKey
			props[icebergio.S3Region] = cfg.Region
		case filesink.AWSIAM:
			// AWSAccessKeyID / AWSSecretAccessKey / AWSSessionToken under
			// IAMTokens are runtime-injected session credentials produced by
			// assuming the configured role — not user-provided keys. They must
			// be read through .IAMTokens explicitly: CredentialsConfig also
			// embeds AccessKeyCredentials, whose AWSAccessKeyID/
			// AWSSecretAccessKey fields (empty under IAM auth) otherwise shadow
			// these via shallower field promotion.
			props[icebergio.S3AccessKeyID] = cfg.Credentials.IAMTokens.AWSAccessKeyID
			props[icebergio.S3SecretAccessKey] = cfg.Credentials.IAMTokens.AWSSecretAccessKey
			props[icebergio.S3SessionToken] = cfg.Credentials.IAMTokens.AWSSessionToken
			props[icebergio.S3Region] = cfg.Region
		default:
			return iceberg.Properties{}
		}
	default:
		return iceberg.Properties{}
	}

	if cfg.S3Endpoint != "" {
		props[icebergio.S3EndpointURL] = cfg.S3Endpoint
	}
	return props
}

type stripDelegationTransport struct {
	base http.RoundTripper
}

func (t *stripDelegationTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := req.Header["X-Iceberg-Access-Delegation"]; ok {
		req = req.Clone(req.Context())
		req.Header.Del("X-Iceberg-Access-Delegation")
	}
	return t.base.RoundTrip(req)
}

// forEachTable loads each table identifier in parallel (up to 10 concurrent)
// and invokes fn with the loaded table and its input index. Each table is
// released after fn returns instead of being accumulated: a loaded table
// retains its full parsed metadata, including the entire snapshot history, so
// holding one per binding exhausts the container's memory on materializations
// with many long-lived tables. fn must be safe to call concurrently.
func (c *catalog) forEachTable(ctx context.Context, idents []icebergtable.Identifier, fn func(idx int, tbl *icebergtable.Table) error) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(10)
	for i, ident := range idents {
		g.Go(func() error {
			tbl, err := c.cat.LoadTable(gctx, ident)
			if err != nil {
				return fmt.Errorf("loading table %s: %w", pathToFQN(ident), err)
			}
			return fn(i, tbl)
		})
	}
	return g.Wait()
}

func (c *catalog) populateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, resourcePaths [][]string) error {
	// info-schema is consulted before namespaces are necessarily created. List
	// the existing namespaces first, both to register them and to scan tables
	// only in namespaces that exist, mirroring the removed Python info_schema.
	// Relying on ListTables to report an absent namespace is not portable: Glue
	// surfaces a raw EntityNotFoundException never mapped to ErrNoSuchNamespace.
	existing, err := c.listNamespaces(ctx)
	if err != nil {
		return fmt.Errorf("listing namespaces: %w", err)
	}
	for _, ns := range existing {
		is.PushNamespace(ns)
	}

	if len(resourcePaths) == 0 {
		// No bindings so there are no tables that we care about; nothing to do.
		return nil
	}

	wantTables := make(map[string]map[string]struct{})
	for _, p := range resourcePaths {
		if wantTables[p[0]] == nil {
			wantTables[p[0]] = map[string]struct{}{}
		}
		wantTables[p[0]][p[1]] = struct{}{}
	}

	log.WithField("count", len(resourcePaths)).Info("info-schema: scanning tables")

	existingNamespaces := make(map[string]struct{}, len(existing))
	for _, ns := range existing {
		existingNamespaces[ns] = struct{}{}
	}

	var matched []icebergtable.Identifier
	for ns, want := range wantTables {
		if _, ok := existingNamespaces[ns]; !ok {
			continue
		}
		nsIdent := icebergtable.Identifier{ns}
		for tblIdent, err := range c.cat.ListTables(ctx, nsIdent) {
			if err != nil {
				return fmt.Errorf("listing tables in %s: %w", ns, err)
			}
			tbl := tblIdent[len(tblIdent)-1]
			if _, ok := want[tbl]; ok {
				matched = append(matched, tblIdent)
			}
		}
	}

	fields := make([][]boilerplate.ExistingField, len(matched))
	if err := c.forEachTable(ctx, matched, func(idx int, tbl *icebergtable.Table) error {
		schemaFields := tbl.Schema().Fields()
		out := make([]boilerplate.ExistingField, len(schemaFields))
		for i, f := range schemaFields {
			out[i] = boilerplate.ExistingField{
				Name:     f.Name,
				Nullable: !f.Required,
				Type:     f.Type.Type(),
			}
		}
		fields[idx] = out
		return nil
	}); err != nil {
		return err
	}

	for i, ident := range matched {
		ns, name := ident[0], ident[len(ident)-1]
		res := is.PushResource(ns, name)
		for _, f := range fields[i] {
			res.PushField(f)
		}
	}
	log.WithField("count", len(matched)).Info("info-schema: found tables")
	return nil
}

// tablePaths returns the registered storage path for each resource path in a
// list, in the same order as the input.
func (c *catalog) tablePaths(ctx context.Context, resourcePaths [][]string) ([]string, error) {
	infos, err := c.tableInfos(ctx, resourcePaths)
	if err != nil {
		return nil, err
	}
	out := make([]string, len(infos))
	for i, info := range infos {
		out[i] = info.location
	}
	return out, nil
}

// tableInfo carries the per-table facts the transactor needs at Open: the
// registered storage location, and the current schema's name→field-ID
// assignments so written parquet files can embed the table's real field IDs.
type tableInfo struct {
	location string
	fieldIDs map[string]int
}

// resolveColumn returns the column name and field ID for a field, preferring
// an exact match over a case-insensitive one.
func (ti tableInfo) resolveColumn(field, table string) (string, int, error) {
	if id, ok := ti.fieldIDs[field]; ok {
		return field, id, nil
	}

	var matchingColumns []string
	for column := range ti.fieldIDs {
		if strings.EqualFold(column, field) {
			matchingColumns = append(matchingColumns, column)
		}
	}
	switch len(matchingColumns) {
	case 0:
		return "", 0, fmt.Errorf("selected field %q has no column in table %q", field, table)
	case 1:
		return matchingColumns[0], ti.fieldIDs[matchingColumns[0]], nil
	default:
		slices.Sort(matchingColumns)
		return "", 0, fmt.Errorf("selected field %q matches multiple columns %q in table %q", field, matchingColumns, table)
	}
}

func (c *catalog) tableInfos(ctx context.Context, resourcePaths [][]string) ([]tableInfo, error) {
	idents := make([]icebergtable.Identifier, len(resourcePaths))
	for i, p := range resourcePaths {
		idents[i] = p
	}
	out := make([]tableInfo, len(idents))
	if err := c.forEachTable(ctx, idents, func(idx int, tbl *icebergtable.Table) error {
		fieldIDs := make(map[string]int)
		for _, f := range tbl.Schema().Fields() {
			fieldIDs[f.Name] = f.ID
		}
		out[idx] = tableInfo{location: tbl.Location(), fieldIDs: fieldIDs}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *catalog) listNamespaces(ctx context.Context) ([]string, error) {
	got, err := c.cat.ListNamespaces(ctx, nil)
	if err != nil {
		return nil, err
	}

	out := make([]string, 0, len(got))
	for _, ns := range got {
		if len(ns) == 0 {
			continue
		}
		out = append(out, ns[0])
	}
	return out, nil
}

func (c *catalog) createNamespace(ctx context.Context, namespace string) error {
	return c.cat.CreateNamespace(ctx, icebergtable.Identifier{namespace}, nil)
}

func (c *catalog) CreateResource(ctx context.Context, b *pf.MaterializationSpec_Binding, collection pf.CollectionSpec, res resource) (string, boilerplate.ActionApplyFn, error) {
	parquetSchema, err := parquetSchema(b.FieldSelection.AllFields(), collection, b.FieldSelection.FieldConfigJsonMap, *c.cfg)
	if err != nil {
		return "", nil, err
	}

	// Reject a conflicting user-supplied format version rather than silently
	// overriding it: timestamptz_ns and variant columns are only valid in
	// format v3.
	if v, ok := res.AdditionalTableProperties[icebergtable.PropertyFormatVersion]; ok &&
		v != "3" && (c.cfg.nanosecondTimestamps() || c.cfg.variantColumns()) {
		var opts []string
		if c.cfg.nanosecondTimestamps() {
			opts = append(opts, "nanosecond_timestamps")
		}
		if c.cfg.variantColumns() {
			opts = append(opts, "variant_columns")
		}
		return "", nil, fmt.Errorf(
			"additional table property %s=%q conflicts with %s, which requires format version 3: remove the property or set it to \"3\"",
			icebergtable.PropertyFormatVersion, v, strings.Join(opts, " and "))
	}

	fieldNameCase := c.cfg.fieldNameCase()

	fields := make([]iceberg.NestedField, 0, len(parquetSchema))
	for i, f := range parquetSchema {
		fields = append(fields, iceberg.NestedField{
			ID:       i + 1,
			Name:     fieldNameCase.applyToField(f.Name),
			Type:     parquetTypeToIcebergType(f.DataType),
			Required: f.Required,
		})
	}
	schema := iceberg.NewSchema(0, fields...)

	fqn := pathToFQN(b.ResourcePath)

	return fmt.Sprintf("create table %q", fqn), func(ctx context.Context) error {
		nameMappingJSON, err := json.Marshal(schema.NameMapping())
		if err != nil {
			return fmt.Errorf("marshaling name mapping: %w", err)
		}
		props := iceberg.Properties{
			icebergtable.DefaultNameMappingKey: string(nameMappingJSON),
		}
		if c.cfg.nanosecondTimestamps() || c.cfg.variantColumns() {
			props[icebergtable.PropertyFormatVersion] = "3"
		}
		for k, v := range res.AdditionalTableProperties {
			// Never let a user-supplied key override properties managed by the
			// connector.
			if k == icebergtable.DefaultNameMappingKey || k == flowFieldNameCaseKey {
				continue
			}
			props[k] = v
		}
		if fieldNameCase != identifierCasePreserve {
			props[flowFieldNameCaseKey] = string(fieldNameCase)
		}

		opts := []icebergcatalog.CreateTableOpt{icebergcatalog.WithProperties(props)}
		if !c.omitLocation {
			location := tablePath(c.cfg.Bucket, c.cfg.Prefix, b.ResourcePath[0], b.ResourcePath[1], c.locationStyle)
			opts = append(opts, icebergcatalog.WithLocation(location))
		}

		tbl, err := c.cat.CreateTable(ctx, b.ResourcePath, schema, opts...)
		if err != nil {
			// Some catalogs (e.g. Glue) can't assign a location themselves.
			if c.omitLocation {
				return fmt.Errorf("creating table %q without a location (omit_table_location is enabled; the catalog must be able to assign a default table location, otherwise disable the flag): %w", fqn, err)
			}
			return fmt.Errorf("creating table %q: %w", fqn, err)
		}

		// Fail at publish time on a bucket mismatch, dropping the new (empty)
		// table so a later publish or flag change can't proceed with it.
		if c.omitLocation {
			if err := checkTableLocationBucket(fqn, tbl.Location(), c.cfg.Bucket); err != nil {
				if dropErr := c.cat.DropTable(ctx, b.ResourcePath); dropErr != nil {
					return fmt.Errorf("%w (dropping table %q also failed, so it must be dropped by hand: %v)", err, fqn, dropErr)
				}
				return err
			}
		}

		return nil
	}, nil
}

// checkTableLocationBucket errors if a table's location is outside the
// configured bucket, where data files are written.
func checkTableLocationBucket(fqn, location, bucket string) error {
	if got := bucketFromS3Path(location); got != bucket {
		return fmt.Errorf(
			"table %q has storage location %q in bucket %q, but data files are written to the configured bucket %q: set Bucket to the bucket of the catalog's storage location",
			fqn, location, got, bucket)
	}
	return nil
}

func (c *catalog) DeleteResource(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	fqn := pathToFQN(path)

	return fmt.Sprintf("drop table %q", fqn), func(ctx context.Context) error {
		if err := c.cat.DropTable(ctx, path); err != nil {
			return fmt.Errorf("dropping table %q: %w", fqn, err)
		}

		return nil
	}, nil
}

func (c *catalog) UpdateResource(_ context.Context, bindingUpdate boilerplate.BindingUpdate[config, resource, mappedType]) (string, boilerplate.ActionApplyFn, error) {
	if len(bindingUpdate.NewProjections) == 0 && len(bindingUpdate.NewlyNullableFields) == 0 &&
		len(bindingUpdate.FieldsToMigrate) == 0 {
		// Nothing to do, since only adding new columns, dropping nullability
		// constraints, and migrating timestamp precision is supported currently.
		return "", nil, nil
	}

	type addCol struct {
		name string
		typ  iceberg.Type
	}
	var adds []addCol

	var migrates []addCol
	for _, f := range bindingUpdate.FieldsToMigrate {
		migrates = append(migrates, addCol{name: f.From.Name, typ: f.To.Mapped.icebergType})
	}
	for _, p := range bindingUpdate.NewProjections {
		var fc fieldConfig
		if rawFieldConfig, ok := bindingUpdate.Binding.FieldSelection.FieldConfigJsonMap[p.Field]; ok {
			if err := json.Unmarshal(rawFieldConfig, &fc); err != nil {
				return "", nil, fmt.Errorf("unmarshaling field config for %q: %w", p.Field, err)
			} else if err := fc.Validate(); err != nil {
				return "", nil, fmt.Errorf("validating field config for %q: %w", p.Field, err)
			}
		}

		s, err := projectionToParquetSchemaElement(p.Projection.Projection, fc, *c.cfg)
		if err != nil {
			return "", nil, err
		}
		adds = append(adds, addCol{name: s.Name, typ: parquetTypeToIcebergType(s.DataType)})
	}

	relax := make([]string, 0, len(bindingUpdate.NewlyNullableFields))
	for _, f := range bindingUpdate.NewlyNullableFields {
		relax = append(relax, f.Name)
	}

	fqn := pathToFQN(bindingUpdate.Binding.ResourcePath)

	return fmt.Sprintf("alter table %q", fqn), func(ctx context.Context) error {
		tbl, err := c.cat.LoadTable(ctx, bindingUpdate.Binding.ResourcePath)
		if err != nil {
			return fmt.Errorf("loading table %q: %w", fqn, err)
		}

		// New columns use the table's casing, not the current field_name_case.
		var fieldNameCase = tableFieldNameCase(tbl.Properties())
		for i := range adds {
			adds[i].name = fieldNameCase.applyToField(adds[i].name)
		}

		tx := tbl.NewTransaction()
		// timestamptz_ns and variant columns are only valid in Iceberg format
		// v3. A table created before nanosecond_timestamps or variant_columns
		// was enabled may still be v2, so upgrade it as part of the same
		// commit as the schema change.
		var requiresV3 = func(cols []addCol) bool {
			return slices.ContainsFunc(cols, func(a addCol) bool {
				return a.typ.Equals(iceberg.PrimitiveTypes.TimestampTzNs) || isVariant(a.typ)
			})
		}
		var needsV3Upgrade = tbl.Metadata().Version() < 3 && (requiresV3(adds) || requiresV3(migrates))
		if needsV3Upgrade {
			if err := tx.UpgradeFormatVersion(3); err != nil {
				return fmt.Errorf("upgrading table %q to format version 3: %w", fqn, err)
			}
		}

		// iceberg-go's UpdateSchema.AddColumn does not accept VariantType (its
		// validation predates the variant type), so variant columns are staged
		// under a string placeholder and rewritten to variant in the computed
		// successor schema by commitSchemaWithVariants.
		var variantColumns []string
		for _, col := range slices.Concat(adds, migrates) {
			if isVariant(col.typ) {
				variantColumns = append(variantColumns, col.name)
			}
		}
		var stagedType = func(typ iceberg.Type) iceberg.Type {
			if isVariant(typ) {
				return iceberg.PrimitiveTypes.String
			}
			return typ
		}

		// caseSensitive=true matches pyiceberg's update_schema() default that
		// the removed Python tool relied on; the connector's field names are
		// case-sensitive, so column matches during add/relax must be too.
		us := tx.UpdateSchema(true, false)
		for _, a := range adds {
			us = us.AddColumn([]string{a.name}, stagedType(a.typ), "", false, nil)
		}
		for _, name := range relax {
			us = us.UpdateColumn([]string{name}, icebergtable.ColumnUpdate{
				Required: iceberg.Optional[bool]{Val: false, Valid: true},
			})
		}
		// Iceberg cannot change a column's type in place. Migrate by dropping
		// and re-adding the column under a new field ID: data going forward is
		// written with the new type, while prior rows read as null for this
		// column (their values remain in old data files under the retired
		// field ID, reachable via time travel).
		var migratedNames = make([]string, len(migrates))
		for i, mig := range migrates {
			us = us.DeleteColumn([]string{mig.name})
			us = us.AddColumn([]string{mig.name}, stagedType(mig.typ), "", false, nil)
			migratedNames[i] = mig.name
		}

		if len(variantColumns) > 0 {
			return c.commitSchemaWithVariants(ctx, bindingUpdate.Binding.ResourcePath, tbl, us, variantColumns, migratedNames, needsV3Upgrade)
		}

		if err := us.Commit(); err != nil {
			return fmt.Errorf("staging schema update for %q: %w", fqn, err)
		}
		if len(migrates) > 0 {
			if err := removeFromNameMapping(tx, tbl.Properties(), migratedNames); err != nil {
				return fmt.Errorf("updating name mapping of %q: %w", fqn, err)
			}
		}
		if _, err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("altering table %q: %w", fqn, err)
		}

		return nil
	}, nil
}

// commitSchemaWithVariants commits a staged schema update that introduces
// variant columns. iceberg-go's UpdateSchema can stage and apply such an
// update but not commit it (AddColumn rejects VariantType), so the successor
// schema — whose variant columns were staged under a string placeholder — is
// computed with Apply, the placeholders are rewritten to variant, and the
// resulting updates are committed directly through the catalog as the same
// single atomic commit the transaction path would have produced.
func (c *catalog) commitSchemaWithVariants(
	ctx context.Context,
	path []string,
	tbl *icebergtable.Table,
	us *icebergtable.UpdateSchema,
	variantColumns []string,
	migratedNames []string,
	needsV3Upgrade bool,
) error {
	var fqn = pathToFQN(path)

	newSchema, err := us.Apply()
	if err != nil {
		return fmt.Errorf("staging schema update for %q: %w", fqn, err)
	}
	var fields = newSchema.Fields()
	for i, f := range fields {
		if slices.Contains(variantColumns, f.Name) {
			fields[i].Type = iceberg.VariantType{}
		}
	}
	var finalSchema = iceberg.NewSchemaWithIdentifiers(newSchema.ID, newSchema.IdentifierFieldIDs, fields...)

	var updates []icebergtable.Update
	if needsV3Upgrade {
		updates = append(updates, icebergtable.NewUpgradeFormatVersionUpdate(3))
	}
	updates = append(updates,
		icebergtable.NewAddSchemaUpdate(finalSchema),
		icebergtable.NewSetCurrentSchemaUpdate(finalSchema.ID),
	)
	if len(migratedNames) > 0 {
		mappingJSON, ok, err := scrubNameMapping(tbl.Properties(), migratedNames)
		if err != nil {
			return fmt.Errorf("updating name mapping of %q: %w", fqn, err)
		}
		if ok {
			updates = append(updates, icebergtable.NewSetPropertiesUpdate(iceberg.Properties{
				icebergtable.DefaultNameMappingKey: mappingJSON,
			}))
		}
	}

	// The same guards Transaction.Commit would have carried: the schema-ID
	// assertion is what BuildUpdates emits for a schema change, and the UUID
	// assertion is appended by every transaction commit.
	var requirements = []icebergtable.Requirement{
		icebergtable.AssertCurrentSchemaID(tbl.Schema().ID),
		icebergtable.AssertTableUUID(tbl.Metadata().TableUUID()),
	}
	if _, _, err := c.cat.CommitTable(ctx, path, requirements, updates); err != nil {
		return fmt.Errorf("altering table %q: %w", fqn, err)
	}

	return nil
}

// removeFromNameMapping strips migrated column names from the table's default
// name mapping. Legacy files without embedded field IDs must resolve a
// re-added column to null rather than misreading their old-encoding values as
// the new type; files written after the migration embed field IDs and never
// consult the mapping.
func removeFromNameMapping(tx *icebergtable.Transaction, props iceberg.Properties, migrated []string) error {
	mappingJSON, ok, err := scrubNameMapping(props, migrated)
	if err != nil || !ok {
		return err
	}
	return tx.SetProperties(iceberg.Properties{icebergtable.DefaultNameMappingKey: mappingJSON})
}

// scrubNameMapping returns the table's default name mapping with the migrated
// column names removed, reporting ok=false when the table has no mapping.
func scrubNameMapping(props iceberg.Properties, migrated []string) (string, bool, error) {
	raw, ok := props[icebergtable.DefaultNameMappingKey]
	if !ok {
		return "", false, nil
	}
	var mapping iceberg.NameMapping
	if err := json.Unmarshal([]byte(raw), &mapping); err != nil {
		return "", false, fmt.Errorf("parsing name mapping: %w", err)
	}
	mapping = slices.DeleteFunc(mapping, func(f iceberg.MappedField) bool {
		return slices.ContainsFunc(migrated, func(name string) bool {
			return slices.Contains(f.Names, name)
		})
	})
	mappingJSON, err := json.Marshal(mapping)
	if err != nil {
		return "", false, fmt.Errorf("marshaling name mapping: %w", err)
	}
	return string(mappingJSON), true, nil
}

// tableFieldNameCase returns the field_name_case a table was created with,
// which is preserve for tables that do not record one.
func tableFieldNameCase(props iceberg.Properties) identifierCase {
	switch fieldNameCase := identifierCase(props[flowFieldNameCaseKey]); fieldNameCase {
	case identifierCaseLowercase, identifierCaseUppercase:
		return fieldNameCase
	default:
		return identifierCasePreserve
	}
}

func (c *catalog) appendFiles(
	ctx context.Context,
	materialization string,
	tablePath []string,
	filePaths []string,
	prevCheckpoint string,
	nextCheckpoint string,
) error {
	fqn := pathToFQN(tablePath)

	logger := log.WithFields(log.Fields{
		"table":           fqn,
		"materialization": materialization,
		"prev_checkpoint": prevCheckpoint,
		"next_checkpoint": nextCheckpoint,
		"num_files":       len(filePaths),
	})
	logger.Info("append_files: starting")

	var attempt int
	return appendRetry.Do(ctx, "append files to "+fqn, func(ctx context.Context) error {
		attempt++
		tbl, err := c.cat.LoadTable(ctx, tablePath)
		if err != nil {
			return fmt.Errorf("loading table %q: %w", fqn, err)
		}

		checkpoints := map[string]string{}
		if raw, ok := tbl.Properties()[flowCheckpointsKey]; ok && raw != "" {
			if err := json.Unmarshal([]byte(raw), &checkpoints); err != nil {
				return retry.Permanent(fmt.Errorf("parsing %s on %q: %w", flowCheckpointsKey, fqn, err))
			}
		}

		if checkpoints[materialization] == nextCheckpoint {
			logger.WithField("attempt", attempt).Info("append_files: already at next-checkpoint, skipping")
			return nil
		}

		checkpoints[materialization] = nextCheckpoint
		newProps, err := json.Marshal(checkpoints)
		if err != nil {
			return retry.Permanent(fmt.Errorf("marshaling checkpoints: %w", err))
		}

		tx := tbl.NewTransaction()
		// ignoreDuplicates=true: checking for duplicates requires reading
		// every manifest of the current snapshot, which cannot finish within
		// the Acknowledge deadline on long-lived tables. The checkpoint fence
		// above is the guard against replaying an already-recorded append,
		// matching the pyiceberg 0.7.0 behavior this connector shipped with.
		if err := tx.AddFiles(ctx, filePaths, nil, true); err != nil {
			return fmt.Errorf("staging files for %q: %w", fqn, err)
		}
		if err := tx.SetProperties(iceberg.Properties{flowCheckpointsKey: string(newProps)}); err != nil {
			return retry.Permanent(fmt.Errorf("setting %s on %q: %w", flowCheckpointsKey, fqn, err))
		}
		if _, err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("committing append on %q: %w", fqn, err)
		}

		logger.WithField("attempt", attempt).Info("append_files: committed")
		return nil
	})
}
