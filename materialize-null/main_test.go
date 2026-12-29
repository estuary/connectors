package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

var (
	ordersResourceJSON = json.RawMessage(`{"table":"orders"}`)
	eventsResourceJSON = json.RawMessage(`{"table":"events","delta_updates":true}`)
)

// ordersCollection is keyed on /id and has a top-level 'status' field.
func ordersCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/orders",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			{Ptr: "/id", Field: "id", IsPrimaryKey: true},
			{Ptr: "", Field: "flow_document"},
			{Ptr: "/status", Field: "status"},
		},
	}
}

// eventsCollection is keyed on /event_id and has a nested 'status' field.
func eventsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/events",
		Key:  []string{"/event_id"},
		Projections: []pf.Projection{
			{Ptr: "/event_id", Field: "event_id", IsPrimaryKey: true},
			{Ptr: "", Field: "flow_document"},
			{Ptr: "/detail/status", Field: "status"},
		},
	}
}

// ordersValidateReq returns a single-binding inline Validate request of
// ordersCollection.
func ordersValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name:       "acmeCo/null",
		ConfigJson: json.RawMessage(`{}`),
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: ordersResourceJSON,
			Collection:         ordersCollection(),
		}},
	}
}

func projectionConstraint(t pm.Response_Validated_Constraint_Type, field string) *pm.Response_Validated_ProjectionConstraint {
	return &pm.Response_Validated_ProjectionConstraint{
		Field:      field,
		Constraint: &pm.Response_Validated_Constraint{Type: t, Reason: "null"},
	}
}

func TestValidateResolvesCollections(t *testing.T) {
	var ordersConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, "id"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, "flow_document"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_RECOMMENDED, "status"),
	}
	var eventsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, "event_id"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, "flow_document"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "status"),
	}
	var validated = func(table string, delta bool, constraints []*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
		return &pm.Response_Validated_Binding{
			ProjectionConstraints: constraints,
			DeltaUpdates:          delta,
			ResourcePath:          []string{table},
		}
	}

	t.Run("inline request", func(t *testing.T) {
		var req = ordersValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: eventsResourceJSON,
			Collection:         eventsCollection(),
		})

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", false, ordersConstraints),
			validated("events", true, eventsConstraints),
		}, out.Bindings)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, ordersValidateReq(), eventsResourceJSON)

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", false, ordersConstraints),
			validated("events", true, ordersConstraints),
		}, out.Bindings)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, ordersValidateReq(), eventsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, eventsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("orders", false, ordersConstraints),
			validated("events", true, eventsConstraints),
		}, out.Bindings)
	})
}
