package main

import (
	"encoding/json"
	"testing"

	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

var (
	ordersResourceJSON = json.RawMessage(`{"sheet":"orders"}`)
	eventsResourceJSON = json.RawMessage(`{"sheet":"events"}`)
)

func stringInference() pf.Inference {
	return pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST}
}

// ordersCollection projects /_meta/op as "_meta/op". Projections are sorted
// by field, as GetProjection requires.
func ordersCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/orders",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			{Ptr: "/_meta/op", Field: "_meta/op", Inference: stringInference()},
			{Ptr: "", Field: "flow_document", Inference: pf.Inference{Types: []string{"object"}, Exists: pf.Inference_MUST}},
			{Ptr: "/id", Field: "id", IsPrimaryKey: true, Inference: stringInference()},
			{Ptr: "/val", Field: "val", Inference: stringInference()},
		},
	}
}

// eventsCollection projects /_meta/op as "op", a field ordersCollection
// lacks, and has a non-scalar "tags" field.
func eventsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/events",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			{Ptr: "", Field: "flow_document", Inference: pf.Inference{Types: []string{"object"}, Exists: pf.Inference_MUST}},
			{Ptr: "/id", Field: "id", IsPrimaryKey: true, Inference: stringInference()},
			{Ptr: "/_meta/op", Field: "op", Inference: stringInference()},
			{Ptr: "/tags", Field: "tags", Inference: pf.Inference{Types: []string{"array"}, Exists: pf.Inference_MAY}},
		},
	}
}

// ordersValidateReq returns a single-binding inline Validate request of
// ordersCollection.
func ordersValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name: "acmeCo/sheets",
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: ordersResourceJSON,
			Collection:         ordersCollection(),
		}},
	}
}

func projectionConstraint(t pm.Response_Validated_Constraint_Type, reason, field string) *pm.Response_Validated_ProjectionConstraint {
	return &pm.Response_Validated_ProjectionConstraint{
		Field:      field,
		Constraint: &pm.Response_Validated_Constraint{Type: t, Reason: reason},
	}
}

func TestValidateBindingsResolvesCollections(t *testing.T) {
	var keyRequired = "Components of the collection key must be materialized"
	var rootRequired = "The root document must be materialized"
	var scalarRecommended = "Scalar types are recommended for materialization"

	var ordersConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "Metadata fields are optional", "_meta/op"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, keyRequired, "id"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_RECOMMENDED, scalarRecommended, "val"),
	}
	var eventsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, keyRequired, "id"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_RECOMMENDED, scalarRecommended, "op"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "Field is optional", "tags"),
	}
	var validated = func(sheet string, constraints []*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
		return &pm.Response_Validated_Binding{
			ProjectionConstraints: constraints,
			ResourcePath:          []string{sheet},
		}
	}

	t.Run("inline request", func(t *testing.T) {
		var req = ordersValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: eventsResourceJSON,
			Collection:         eventsCollection(),
		})

		out, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", ordersConstraints),
			validated("events", eventsConstraints),
		}, out)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, ordersValidateReq(), eventsResourceJSON)

		out, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", ordersConstraints),
			validated("events", ordersConstraints),
		}, out)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, ordersValidateReq(), eventsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, eventsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", ordersConstraints),
			validated("events", eventsConstraints),
		}, out)
	})
}

func TestBuildTransactorBindingsResolvesCollections(t *testing.T) {
	// The "op" field projects /_meta/op only in eventsCollection.
	var ordersFields = pf.FieldSelection{Keys: []string{"id"}, Values: []string{"val", "_meta/op"}, Document: "flow_document"}
	var eventsFields = pf.FieldSelection{Keys: []string{"id"}, Values: []string{"op", "tags"}, Document: "flow_document"}

	var bindings = func() []*pf.MaterializationSpec_Binding {
		return []*pf.MaterializationSpec_Binding{
			{ResourceConfigJson: ordersResourceJSON, ResourcePath: []string{"orders"}, FieldSelection: ordersFields},
			{ResourceConfigJson: eventsResourceJSON, ResourcePath: []string{"events"}, FieldSelection: eventsFields},
		}
	}
	var states = []SheetState{
		{SheetID: 11, SheetName: "orders"},
		{SheetID: 22, SheetName: "events"},
	}
	// Column 0 holds the row state, then the key and value fields.
	var want = []transactorBinding{
		{Fields: ordersFields, UserSheetId: 11, UserSheetName: "orders", opColumn: 3},
		{Fields: eventsFields, UserSheetId: 22, UserSheetName: "events", opColumn: 2},
	}

	t.Run("inline spec", func(t *testing.T) {
		var b = bindings()
		b[0].Collection = ordersCollection()
		b[1].Collection = eventsCollection()
		var spec = &pf.MaterializationSpec{Name: "acmeCo/sheets", Bindings: b}

		out, err := buildTransactorBindings(spec, 0, states)
		require.NoError(t, err)
		require.Equal(t, want, out)
	})

	t.Run("indirect spec", func(t *testing.T) {
		var b = bindings()
		b[0].CollectionIndex = 0
		b[1].CollectionIndex = 1
		var spec = &pf.MaterializationSpec{
			Name:              "acmeCo/sheets",
			Bindings:          b,
			LinkedCollections: []pf.CollectionSpec{ordersCollection(), eventsCollection()},
		}

		out, err := buildTransactorBindings(spec, 0, states)
		require.NoError(t, err)
		require.Equal(t, want, out)
	})
}
