package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/weaviate/weaviate-go-client/v5/weaviate"
	"github.com/weaviate/weaviate/entities/models"
)

type fieldConfig struct{}

func (fieldConfig) Validate() error    { return nil }
func (fieldConfig) CastToString() bool { return false }

type mappedType struct{}

func (mappedType) String() string                            { return "document" }
func (mappedType) Compatible(boilerplate.ExistingField) bool { return true }
func (mappedType) CanMigrate(boilerplate.ExistingField) bool { return false }

type materialization struct {
	cfg          config
	client       *weaviate.Client
	httpClient   *http.Client
	featureFlags map[string]bool
}

var _ boilerplate.Materializer[config, fieldConfig, resource, mappedType] = &materialization{}

func NewMaterializer(ctx context.Context, name string, cfg config, flags map[string]bool) (boilerplate.Materializer[config, fieldConfig, resource, mappedType], error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	client, httpClient, err := cfg.client()
	if err != nil {
		return nil, err
	}
	return &materialization{cfg: cfg, client: client, httpClient: httpClient, featureFlags: flags}, nil
}

func (d *materialization) Config() boilerplate.MaterializeCfg {
	return boilerplate.MaterializeCfg{
		MultiShard:          false,
		NoCreateNamespaces:  true,
		NoTruncateResources: true,
	}
}

func (d *materialization) PopulateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema, paths [][]string) error {
	for _, path := range paths {
		class, err := d.client.Schema().ClassGetter().WithClassName(path[0]).Do(ctx)
		if isNotFound(err) {
			continue
		} else if err != nil {
			return fmt.Errorf("getting collection %q: %w", path[0], requestError(ctx, err))
		}
		is.PushResource(path...).Meta = class
	}
	return nil
}

func (d *materialization) CheckPrerequisites(context.Context) *cerrors.PrereqErr { return nil }

func (d *materialization) NewConstraint(p pf.Projection, delta bool, fc fieldConfig) pm.Response_Validated_Constraint {
	switch {
	case p.IsPrimaryKey:
		return pm.Response_Validated_Constraint{Type: pm.Response_Validated_Constraint_LOCATION_REQUIRED, Reason: "Components of the collection key must be materialized"}
	case p.IsRootDocumentProjection():
		return pm.Response_Validated_Constraint{Type: pm.Response_Validated_Constraint_LOCATION_REQUIRED, Reason: "The root document must be materialized"}
	default:
		return pm.Response_Validated_Constraint{Type: pm.Response_Validated_Constraint_FIELD_FORBIDDEN, Reason: "All business fields are materialized from the root document"}
	}
}

func (d *materialization) MapType(boilerplate.Projection, fieldConfig) (mappedType, boilerplate.ElementConverter) {
	return mappedType{}, nil
}

func (d *materialization) Setup(context.Context, *boilerplate.InfoSchema) (string, error) {
	return "", nil
}

func (d *materialization) CreateNamespace(context.Context, string) (string, error) {
	return "", nil
}

func (d *materialization) newBinding(res boilerplate.MappedBinding[config, resource, mappedType]) (*binding, error) {
	schema, err := collectionSchema(res.Collection, res.Config)
	if err != nil {
		return nil, err
	}
	b := &binding{resource: res.Config, schema: schema, path: res.ResourcePath, deltaUpdates: res.DeltaUpdates}
	if res.Config.VectorField != "" {
		b.dimensions = schema.atPointer(res.Config.VectorField).dimensions
	}
	// Never use a business property as a deletion boundary or overwrite it
	// with a deletion marker.
	if !b.deltaUpdates {
		if schema.properties[publishedAtField] != nil {
			b.inferredDeletesErr = fmt.Errorf("the source already has a property named %q", publishedAtField)
		} else if !d.cfg.HardDelete && schema.properties[opField] != nil {
			b.inferredDeletesErr = fmt.Errorf("the source already has a property named %q", opField)
		}
	}
	return b, nil
}

func (b *binding) class(hardDelete bool) *models.Class {
	class := b.schema.class(b.resource)
	if !b.deltaUpdates && b.inferredDeletesErr == nil {
		class.Properties = append(class.Properties, &models.Property{Name: publishedAtField, DataType: []string{"date"}})
		if !hardDelete {
			class.Properties = append(class.Properties, &models.Property{Name: opField, DataType: []string{"text"}, Tokenization: "field"})
		}
	}
	return class
}

func (d *materialization) CreateResource(ctx context.Context, res boilerplate.MappedBinding[config, resource, mappedType]) (string, boilerplate.ActionApplyFn, error) {
	b, err := d.newBinding(res)
	if err != nil {
		return "", nil, err
	}
	class := b.class(d.cfg.HardDelete)
	return fmt.Sprintf("create collection %q", class.Class), func(ctx context.Context) error {
		return requestError(ctx, d.client.Schema().ClassCreator().WithClass(class).Do(ctx))
	}, nil
}

func (d *materialization) DeleteResource(ctx context.Context, path []string) (string, boilerplate.ActionApplyFn, error) {
	return fmt.Sprintf("drop collection %q", path[0]), func(ctx context.Context) error {
		err := d.client.Schema().ClassDeleter().WithClassName(path[0]).Do(ctx)
		if isNotFound(err) {
			return nil
		}
		return requestError(ctx, err)
	}, nil
}

func (d *materialization) TruncateResource(context.Context, []string) (string, boilerplate.ActionApplyFn, error) {
	return "", nil, fmt.Errorf("backfills must recreate the collection")
}

func (d *materialization) MustRecreateResource(*pm.Request_Apply, *pf.MaterializationSpec_Binding, *pf.MaterializationSpec_Binding) (bool, error) {
	return true, nil
}

func (d *materialization) UpdateResource(ctx context.Context, path []string, existing boilerplate.ExistingResource, update boilerplate.BindingUpdate[config, resource, mappedType]) (string, boilerplate.ActionApplyFn, error) {
	b, err := d.newBinding(update.Binding)
	if err != nil {
		return "", nil, err
	}
	additions, err := classUpdates(existing.Meta.(*models.Class), b.class(d.cfg.HardDelete))
	if err != nil {
		return "", nil, err
	} else if len(additions) == 0 {
		return "", nil, nil
	}
	return fmt.Sprintf("add properties to collection %q", path[0]), func(ctx context.Context) error {
		for _, p := range additions {
			if err := d.client.Schema().PropertyCreator().WithClassName(path[0]).WithProperty(p).Do(ctx); err != nil {
				return fmt.Errorf("adding property %q: %w", p.Name, requestError(ctx, err))
			}
		}
		return nil
	}, nil
}

func classUpdates(existing, desired *models.Class) ([]*models.Property, error) {
	// Accept only the settings class() creates. Store sends its own vectors and
	// no tenant, so other settings are refused here, before any data is written.
	indexConfig, _ := existing.VectorIndexConfig.(map[string]any)
	wantIndex := desired.VectorIndexConfig.(map[string]any)
	skip, _ := indexConfig["skip"].(bool)
	wantSkip, _ := wantIndex["skip"].(bool)
	if existing.Vectorizer != "none" || existing.VectorIndexType != "hnsw" || len(existing.VectorConfig) != 0 || skip != wantSkip || (!wantSkip && indexConfig["distance"] != "cosine") {
		return nil, fmt.Errorf("collection %q has incompatible vector settings; backfill to recreate it", desired.Class)
	} else if existing.MultiTenancyConfig != nil && existing.MultiTenancyConfig.Enabled {
		return nil, fmt.Errorf("collection %q uses unsupported multi-tenancy", desired.Class)
	} else if existing.ReplicationConfig != nil && existing.ReplicationConfig.Factor != 1 {
		return nil, fmt.Errorf("collection %q must use replication factor 1", desired.Class)
	}

	var additions []*models.Property
	for _, p := range desired.Properties {
		idx := slices.IndexFunc(existing.Properties, func(other *models.Property) bool { return other.Name == p.Name })
		if idx == -1 {
			additions = append(additions, p)
			continue
		}
		old := existing.Properties[idx]
		if !slices.Equal(old.DataType, p.DataType) {
			return nil, fmt.Errorf("property %q has incompatible type %v (expected %v)", p.Name, old.DataType, p.DataType)
		}
		if err := nestedUpdates(old.NestedProperties, p.NestedProperties, p.Name, desired.Class); err != nil {
			return nil, err
		}
	}
	return additions, nil
}

func nestedUpdates(existing, desired []*models.NestedProperty, path, collection string) error {
	for _, p := range desired {
		fieldPath := path + "/" + p.Name
		idx := slices.IndexFunc(existing, func(other *models.NestedProperty) bool { return other.Name == p.Name })
		if idx == -1 {
			return fmt.Errorf("property %q is a new nested field; Weaviate cannot add nested fields reliably, so adding it requires a backfill of collection %q", fieldPath, collection)
		}
		old := existing[idx]
		if !slices.Equal(old.DataType, p.DataType) {
			return fmt.Errorf("property %q has incompatible type %v (expected %v)", fieldPath, old.DataType, p.DataType)
		}
		if err := nestedUpdates(old.NestedProperties, p.NestedProperties, fieldPath, collection); err != nil {
			return err
		}
	}
	return nil
}

func (d *materialization) NewTransactor(ctx context.Context, req pm.Request_Open, mapped []boilerplate.MappedBinding[config, resource, mappedType], be *m.BindingEvents) (m.Transactor, error) {
	paths := make([][]string, 0, len(mapped))
	for _, b := range mapped {
		paths = append(paths, b.ResourcePath)
	}
	is := boilerplate.InitInfoSchema(d.Config())
	if err := d.PopulateInfoSchema(ctx, is, paths); err != nil {
		return nil, err
	}

	var bindings []*binding
	for _, b := range mapped {
		binding, err := d.newBinding(b)
		if err != nil {
			return nil, err
		}
		// Apply may open the previous spec just to acknowledge pending state.
		// Report destination schema errors only when Store uses this binding.
		existing := is.GetResource(b.ResourcePath)
		if existing == nil {
			binding.schemaErr = fmt.Errorf("collection %q does not exist", b.Config.Collection)
		} else if additions, err := classUpdates(existing.Meta.(*models.Class), binding.class(d.cfg.HardDelete)); err != nil {
			binding.schemaErr = err
		} else if len(additions) != 0 {
			binding.schemaErr = fmt.Errorf("collection %q must be applied before opening", b.Config.Collection)
		}
		if binding.schemaErr != nil {
			binding.inferredDeletesErr = binding.schemaErr
		}
		bindings = append(bindings, binding)
	}
	return &transactor{
		client: d.client, httpClient: d.httpClient, bindings: bindings, cfg: d.cfg, be: be,
		inferredDeletesEnabled: d.featureFlags["inferred_deletes"] && !d.featureFlags["retain_existing_data_on_backfill"],
	}, nil
}

func (d *materialization) ListTestTasks(context.Context) ([]string, error) { return nil, nil }
func (d *materialization) CleanupTestTask(context.Context, string) error   { return nil }

// Only tests read snapshots. With two objects per page, the three objects in
// TestSnapshotTestResource walk the "after" cursor.
const snapshotPageSize = "2"

func (d *materialization) SnapshotTestResource(ctx context.Context, path []string) ([]string, [][]any, error) {
	if len(path) != 1 || !collectionNamePattern.MatchString(path[0]) {
		return nil, nil, fmt.Errorf("invalid collection path %q", path)
	}
	var rows [][]any
	seen := make(map[string]bool)
	after := ""
	for {
		// Use an explicit class parameter without the client's version probe.
		query := url.Values{"class": {path[0]}, "after": {after}, "limit": {snapshotPageSize}, "include": {"vector"}}
		req, err := d.cfg.newRequest(ctx, http.MethodGet, "/v1/objects?"+query.Encode(), nil)
		if err != nil {
			return nil, nil, err
		}
		resp, err := d.httpClient.Do(req)
		if err != nil {
			return nil, nil, requestError(ctx, err)
		}
		var page models.ObjectsListResponse
		if resp.StatusCode != http.StatusOK {
			err = fmt.Errorf("reading collection %q: unexpected HTTP status %d", path[0], resp.StatusCode)
		} else {
			decoder := json.NewDecoder(resp.Body)
			decoder.UseNumber()
			err = decoder.Decode(&page)
		}
		resp.Body.Close()
		if err != nil {
			return nil, nil, requestError(ctx, err)
		} else if len(page.Objects) == 0 {
			break
		}
		for _, object := range page.Objects {
			if object == nil || object.Class != path[0] || object.ID == "" || seen[string(object.ID)] {
				return nil, nil, fmt.Errorf("invalid or repeated object while paging collection %q", path[0])
			}
			after = string(object.ID)
			seen[after] = true
			vector := []float32(object.Vector)
			if vector == nil {
				vector = []float32{}
			}
			rows = append(rows, []any{object.Class, after, object.Properties, vector})
		}
	}
	return []string{"class", "uuid", "value", "vector"}, rows, nil
}

func (d *materialization) Close(context.Context) { d.httpClient.CloseIdleConnections() }
