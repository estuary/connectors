package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"

	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
)

// Driver resolves constraints per binding because Salesforce objects can assign
// different types and permissions to the same field name.
//
// Validate, Apply and NewTransactor all call connect, then loadBinding for each
// active binding. Validate returns constraints. Apply and NewTransactor check the selected
// fields in open. Writes start in transactor.Store.
type Driver struct{ transport http.RoundTripper }

var _ boilerplate.Connector = (*Driver)(nil)

func (Driver) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	endpointSchema, err := schemagen.GenerateSchema("Salesforce", &config{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}
	resourceSchema, err := schemagen.GenerateSchema("Salesforce Object", &resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}
	return boilerplate.RunSpec(ctx, req, "https://go.estuary.dev/materialize-salesforce", endpointSchema, resourceSchema)
}

func (d Driver) connect(ctx context.Context, raw json.RawMessage, spec *pf.MaterializationSpec) (*client, error) {
	cfg, err := parseConfig(raw, spec)
	if err != nil {
		return nil, err
	}
	c := newClient(cfg, d.transport)
	if err := c.checkPrerequisites(ctx); err != nil {
		c.http.CloseIdleConnections()
		return nil, err
	}
	return c, nil
}

func (d Driver) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}
	c, err := d.connect(ctx, req.ConfigJson, req.LastMaterialization)
	if err != nil {
		return nil, err
	}
	defer c.http.CloseIdleConnections()
	seen := make(map[string]bool)
	var out pm.Response_Validated
	for i, spec := range req.Bindings {
		collection := req.BindingCollection(spec)
		b, err := c.loadBinding(ctx, spec.ResourceConfigJson, collection, nil, seen)
		if err != nil {
			return nil, fmt.Errorf("binding %d: %w", i, err)
		}
		constraints, err := b.constraints(collection, spec.GroupBy, spec.FieldConfigJsonMap, req.LastMaterialization)
		if err != nil {
			return nil, err
		}
		out.Bindings = append(out.Bindings, &pm.Response_Validated_Binding{
			ResourcePath:          []string{b.resource.Object},
			DeltaUpdates:          true,
			CaseInsensitiveFields: false,
			ProjectionConstraints: boilerplate.ValidatedConstraints(constraints),
		})
	}
	return &out, nil
}

func (c *client) loadBinding(ctx context.Context, raw json.RawMessage, collection *pf.CollectionSpec, selection *pf.FieldSelection, seen map[string]bool) (*binding, error) {
	r, err := parseResource(raw)
	if err != nil {
		return nil, err
	}
	obj, err := c.describe(ctx, r.Object)
	if err != nil {
		return nil, err
	}
	b, err := obj.bind(r)
	if err != nil {
		return nil, err
	}
	if seen[b.resource.Object] {
		return nil, fmt.Errorf("use only one binding for the Salesforce object %s", b.resource.Object)
	}
	seen[b.resource.Object] = true
	if err := b.describeParents(ctx, c, collection, selection); err != nil {
		return nil, err
	}
	return b, nil
}

// Salesforce owns the schema. Apply checks the same metadata as Open and
// leaves existing records in place, including on backfill and binding removal.
func (d Driver) Apply(ctx context.Context, req *pm.Request_Apply) (*pm.Response_Applied, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}
	c, err := d.connect(ctx, req.Materialization.ConfigJson, req.Materialization)
	if err != nil {
		return nil, err
	}
	defer c.http.CloseIdleConnections()
	if _, err := c.open(ctx, req.Materialization, req.LastMaterialization); err != nil {
		return nil, err
	}
	return &pm.Response_Applied{}, nil
}

func (d Driver) NewTransactor(ctx context.Context, req pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	if err := boilerplate.RequireSingleShard(req); err != nil {
		return nil, nil, nil, err
	}
	if err := req.Validate(); err != nil {
		return nil, nil, nil, fmt.Errorf("validating request: %w", err)
	}
	c, err := d.connect(ctx, req.Materialization.ConfigJson, req.Materialization)
	if err != nil {
		return nil, nil, nil, err
	}
	bindings, err := c.open(ctx, req.Materialization, nil)
	if err != nil {
		c.http.CloseIdleConnections()
		return nil, nil, nil, err
	}
	c.running = true
	t := &transactor{client: c, bindings: bindings, be: be}
	return t, &pm.Response_Opened{DisableLoadOptimization: true}, nil, nil
}

func (c *client) open(ctx context.Context, spec, last *pf.MaterializationSpec) ([]*binding, error) {
	seen := make(map[string]bool)
	for _, b := range spec.InactiveBindings {
		if len(b.ResourcePath) == 1 {
			seen[b.ResourcePath[0]] = true
		}
	}
	var bindings []*binding
	for i, s := range spec.Bindings {
		collection := spec.BindingCollection(s)
		b, err := c.loadBinding(ctx, s.ResourceConfigJson, collection, &s.FieldSelection, seen)
		if err != nil {
			return nil, fmt.Errorf("binding %d: %w", i, err)
		}
		if !s.DeltaUpdates || !slices.Equal(s.ResourcePath, []string{b.resource.Object}) {
			return nil, fmt.Errorf("use delta updates and the resource path [%s] for this binding", b.resource.Object)
		}
		if err := b.selectFields(collection, s.FieldSelection, last); err != nil {
			return nil, err
		}
		bindings = append(bindings, b)
	}
	return bindings, nil
}
