package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/estuary/connectors/go/common"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/weaviate/weaviate/entities/models"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"retain_existing_data_on_backfill": common.FlagDisabled,
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

type config struct {
	Endpoint   string         `json:"endpoint" jsonschema:"title=Endpoint,format=uri,minLength=1" jsonschema_extras:"order=0"`
	ApiKey     string         `json:"apiKey" jsonschema:"title=API Key,minLength=1" jsonschema_extras:"secret=true,order=1"`
	HardDelete bool           `json:"hardDelete,omitempty" jsonschema:"title=Hard Delete,default=false" jsonschema_extras:"order=2,nonsensitive=true"`
	Advanced   advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options" jsonschema_extras:"advanced=true"`
}

func (config) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Endpoint":
		return "HTTP or HTTPS URL of your Weaviate REST endpoint."
	case "ApiKey":
		return "API key used to authenticate to Weaviate with Bearer authentication."
	case "HardDelete":
		return "Delete objects from Weaviate when source documents are deleted. When disabled, deletion documents replace existing objects and must include any configured vector."
	case "Advanced":
		return "Options for advanced users. You should not typically need to modify these."
	default:
		return ""
	}
}

type advancedConfig struct {
	FeatureFlags string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

func (c config) Validate() error {
	var requiredProperties = [][]string{
		{"endpoint", c.Endpoint},
		{"apiKey", c.ApiKey},
	}
	for _, req := range requiredProperties {
		if strings.TrimSpace(req[1]) == "" {
			return fmt.Errorf("endpoint config missing required property '%s'", req[0])
		}
	}

	u, err := url.Parse(c.Endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.Opaque != "" {
		return fmt.Errorf("endpoint must be an absolute HTTP or HTTPS URL")
	} else if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return fmt.Errorf("endpoint must not include credentials, a query, or a fragment")
	}

	return nil
}

func (c config) DefaultNamespace() string { return "" }

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

var collectionNamePattern = regexp.MustCompile(`^[A-Z][A-Za-z0-9_]*$`)
var jsonPointerPattern = regexp.MustCompile(`^(/([^~/]|~[01])*)*$`)

// Weaviate's API still calls a collection a "class" (models.Class and the
// "class" JSON field); both words mean the same thing here.
type resource struct {
	Collection  string `json:"collection" jsonschema:"title=Collection,pattern=^[A-Z][A-Za-z0-9_]*$" jsonschema_extras:"x-collection-name=true"`
	VectorField string `json:"vectorField,omitempty" jsonschema:"title=Vector Field,pattern=^(/([^~/]|~[01])*)*$"`
}

func (resource) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Collection":
		return "Name of the Weaviate collection. Must start with an uppercase letter and contain only letters, numbers, and underscores. The name is used exactly as provided."
	case "VectorField":
		return "Optional JSON Pointer to a nonempty array of finite numbers in each source document. Vectors must have consistent dimensions. Omit this field to store objects without vectors."
	default:
		return ""
	}
}

func (r resource) Validate() error {
	if !collectionNamePattern.MatchString(r.Collection) {
		return fmt.Errorf("collection must match [A-Z][A-Za-z0-9_]*")
	} else if !jsonPointerPattern.MatchString(r.VectorField) {
		return fmt.Errorf("vectorField must be a JSON Pointer")
	}
	return nil
}

func (r resource) WithDefaults(config) resource { return r }

func (r resource) Parameters() ([]string, bool, error) {
	return []string{r.Collection}, true, nil
}

// driver is the connector entry point. Read the files in this order:
// driver.go: config, resource, and Validate, Apply and Open checks;
// materializer.go: applying specs (create, update and check collections);
// schema.go: mapping source JSON schemas to Weaviate classes;
// transactor.go: writing objects (batch upserts and deletes);
// client.go: the Weaviate and HTTP clients, raw REST requests, error helpers.
type driver struct {
	// Test seam: nil in production. restFixture.driver (transactor_test.go)
	// sets it to send HTTP requests to an in-memory fake Weaviate.
	newMaterializer boilerplate.NewMaterializerFn[config, fieldConfig, resource, mappedType]
}

func (d driver) materializer() boilerplate.NewMaterializerFn[config, fieldConfig, resource, mappedType] {
	if d.newMaterializer != nil {
		return d.newMaterializer
	}
	return NewMaterializer
}

func NewDriver() boilerplate.Connector { return new(driver) }

func (d driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	endpointSchema, err := schemagen.GenerateSchema("Materialize Weaviate Spec", &config{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resourceSchema, err := schemagen.GenerateSchema("Weaviate Collection", &resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return &pm.Response_Spec{
		ConfigSchemaJson:         json.RawMessage(endpointSchema),
		ResourceConfigSchemaJson: json.RawMessage(resourceSchema),
		DocumentationUrl:         "https://go.estuary.dev/materialize-weaviate",
	}, nil
}

func (d driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := resolveEndpointConfig(req.ConfigJson)
	if err != nil {
		return nil, err
	}
	flags, err := boilerplate.ResolveFlags(cfg, req.LastMaterialization)
	if err != nil {
		return nil, err
	}

	var out []*pm.Response_Validated_Binding
	var paths [][]string
	var schemas []*propertySchema
	var resources []resource
	destinations := make(map[string]bool)
	for _, b := range req.Bindings {
		res, err := resolveResourceConfig(b.ResourceConfigJson)
		if err != nil {
			return nil, err
		} else if destinations[res.Collection] {
			return nil, fmt.Errorf("duplicate destination collection %q", res.Collection)
		}
		destinations[res.Collection] = true

		source := req.BindingCollection(b)
		if source == nil {
			return nil, fmt.Errorf("missing source collection for destination %q", res.Collection)
		}
		schema, err := collectionSchema(*source, res)
		if err != nil {
			return nil, fmt.Errorf("collection %q: %w", res.Collection, err)
		}
		schemas = append(schemas, schema)
		resources = append(resources, res)

		var constraints []*pm.Response_Validated_ProjectionConstraint
		for _, projection := range source.Projections {
			constraint := (&materialization{}).NewConstraint(projection, true, fieldConfig{})
			constraints = append(constraints, &pm.Response_Validated_ProjectionConstraint{
				Field:      projection.Field,
				Constraint: &constraint,
			})
		}

		path, deltaUpdates, err := res.Parameters()
		if err != nil {
			return nil, err
		}
		paths = append(paths, path)
		out = append(out, &pm.Response_Validated_Binding{
			CaseInsensitiveFields: false,
			ProjectionConstraints: constraints,
			DeltaUpdates:          deltaUpdates,
			ResourcePath:          path,
		})
	}
	materializer, err := d.materializer()(ctx, req.Name.String(), cfg, flags)
	if err != nil {
		return nil, err
	}
	defer materializer.Close(ctx)
	is := boilerplate.InitInfoSchema(materializer.Config())
	if err := materializer.PopulateInfoSchema(ctx, is, paths); err != nil {
		return nil, err
	}
	for i, b := range req.Bindings {
		existing := is.GetResource(paths[i])
		last := boilerplate.FindLastBinding(paths[i], req.LastMaterialization)
		if last != nil && b.Backfill <= last.Backfill {
			if err := checkVectorChange(req, last, resources[i], schemas[i]); err != nil {
				return nil, err
			}
		}
		if existing == nil || (last != nil && last.Backfill != b.Backfill) {
			continue
		}
		if err := checkExistingCollection(existing, last, flags, resources[i], schemas[i]); err != nil {
			return nil, err
		}
	}

	return &pm.Response_Validated{Bindings: out}, nil
}

// checkVectorChange runs when a binding is not being backfilled. It refuses a
// vectorField change, or a change in the vector length the source schema
// fixes, since stored objects keep the vectors they were written with.
func checkVectorChange(req *pm.Request_Validate, last *pf.MaterializationSpec_Binding, next resource, schema *propertySchema) error {
	previous, err := resolveResourceConfig(last.ResourceConfigJson)
	if err != nil {
		return err
	} else if err := vectorFieldUnchanged(previous, next); err != nil {
		return err
	}
	if previous.VectorField == "" {
		return nil
	}
	previousSource := req.LastMaterialization.BindingCollection(last)
	if previousSource == nil {
		return fmt.Errorf("missing previous source collection for destination %q", previous.Collection)
	}
	// A previous schema that no longer parses has no dimensions to compare.
	if previousSchema, err := collectionSchema(*previousSource, previous); err == nil {
		before := previousSchema.atPointer(previous.VectorField).dimensions
		after := schema.atPointer(previous.VectorField).dimensions
		if before != 0 && after != 0 && before != after {
			return fmt.Errorf("collection %q cannot change vector dimensions without a backfill", previous.Collection)
		}
	}
	return nil
}

// checkExistingCollection checks a collection that already exists in Weaviate
// against this binding. Validate skips it when a backfill will recreate the
// collection.
func checkExistingCollection(existing *boilerplate.ExistingResource, last *pf.MaterializationSpec_Binding, flags map[string]bool, res resource, schema *propertySchema) error {
	if last == nil && !flags["allow_existing_tables_for_new_bindings"] {
		return fmt.Errorf("collection %q already exists for a new binding; enable allow_existing_tables_for_new_bindings to use it", res.Collection)
	}
	if _, err := classUpdates(existing.Meta.(*models.Class), schema.class(res)); err != nil {
		if last == nil {
			return fmt.Errorf("existing collection %q is not compatible with this new binding, so drop it in Weaviate or change the source schema: %w", res.Collection, err)
		}
		return err
	}
	return nil
}

// vectorFieldUnchanged is the rule Validate and Apply share: vectorField can
// change only with a backfill.
func vectorFieldUnchanged(previous, next resource) error {
	if previous.VectorField != next.VectorField {
		return fmt.Errorf("collection %q cannot change vectorField without a backfill", next.Collection)
	}
	return nil
}

func (d driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	request := *req
	var err error
	if request.Materialization, err = inlineSpec(req.Materialization); err != nil {
		return nil, err
	} else if request.LastMaterialization, err = inlineSpec(req.LastMaterialization); err != nil {
		return nil, err
	} else if err := validateBindings(request.Materialization); err != nil {
		return nil, err
	}
	for _, b := range request.Materialization.Bindings {
		last := boilerplate.FindLastBinding(b.ResourcePath, request.LastMaterialization)
		if last == nil || last.Backfill != b.Backfill {
			continue
		}
		previous, err := resolveResourceConfig(last.ResourceConfigJson)
		if err != nil {
			return nil, err
		}
		// Already parsed by validateBindings above.
		next, _ := resolveResourceConfig(b.ResourceConfigJson)
		if err := vectorFieldUnchanged(previous, next); err != nil {
			return nil, err
		}
	}
	return boilerplate.RunApply(ctx, &request, d.materializer())
}

func (d driver) NewTransactor(ctx context.Context, open pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	var err error
	if open.Materialization, err = inlineSpec(open.Materialization); err != nil {
		return nil, nil, nil, err
	} else if err := validateBindings(open.Materialization); err != nil {
		return nil, nil, nil, err
	}
	return boilerplate.RunNewTransactor(ctx, open, be, d.materializer())
}

// inlineSpec copies each binding's linked collection (CollectionIndex) into
// b.Collection, which the boilerplate and validateBindings read directly.
func inlineSpec(spec *pf.MaterializationSpec) (*pf.MaterializationSpec, error) {
	if spec == nil || len(spec.LinkedCollections) == 0 {
		return spec, nil
	}
	out := *spec
	inline := func(bindings []*pf.MaterializationSpec_Binding) ([]*pf.MaterializationSpec_Binding, error) {
		var result []*pf.MaterializationSpec_Binding
		for _, b := range bindings {
			collection := spec.BindingCollection(b)
			if collection == nil {
				return nil, fmt.Errorf("missing source collection for binding %q", b.ResourcePath)
			}
			copy := *b
			copy.Collection, copy.CollectionIndex = *collection, 0
			result = append(result, &copy)
		}
		return result, nil
	}
	var err error
	if out.Bindings, err = inline(spec.Bindings); err != nil {
		return nil, err
	} else if out.InactiveBindings, err = inline(spec.InactiveBindings); err != nil {
		return nil, err
	}
	out.LinkedCollections = nil
	return &out, nil
}

func validateBindings(spec *pf.MaterializationSpec) error {
	if spec == nil {
		return fmt.Errorf("missing materialization specification")
	}
	seen := make(map[string]bool)
	for _, b := range spec.Bindings {
		res, err := resolveResourceConfig(b.ResourceConfigJson)
		if err != nil {
			return err
		} else if seen[res.Collection] {
			return fmt.Errorf("duplicate destination collection %q", res.Collection)
		} else if !slices.Equal(b.ResourcePath, []string{res.Collection}) {
			return fmt.Errorf("resource path must match collection %q", res.Collection)
		}
		seen[res.Collection] = true
		// Each object is built from the root document alone and keyed by the
		// collection key, and Load is not supported, so a binding must use delta
		// updates and select only the root document plus the collection keys.
		fs := b.FieldSelection
		if !b.DeltaUpdates || fs.Document == "" || len(fs.Values) != 0 || len(fs.Keys) != len(b.Collection.Key) {
			return fmt.Errorf("collection %q requires delta updates, the root document, and collection keys only", res.Collection)
		} else if p := b.Collection.GetProjection(fs.Document); p == nil || !p.IsRootDocumentProjection() {
			return fmt.Errorf("collection %q requires the root document", res.Collection)
		}
		for i, field := range fs.Keys {
			if p := b.Collection.GetProjection(field); p == nil || p.Ptr != b.Collection.Key[i] {
				return fmt.Errorf("collection %q requires keys in collection-key order", res.Collection)
			}
		}
		if _, err := collectionSchema(b.Collection, res); err != nil {
			return fmt.Errorf("collection %q: %w", res.Collection, err)
		}
	}
	return nil
}

func resolveEndpointConfig(specJson json.RawMessage) (config, error) {
	var cfg config
	if err := pf.UnmarshalStrict(specJson, &cfg); err != nil {
		return cfg, fmt.Errorf("parsing endpoint config: %w", err)
	}
	return cfg, nil
}

func resolveResourceConfig(specJson json.RawMessage) (resource, error) {
	var res resource
	if err := pf.UnmarshalStrict(specJson, &res); err != nil {
		return res, fmt.Errorf("parsing resource config: %w", err)
	}
	return res, nil
}
