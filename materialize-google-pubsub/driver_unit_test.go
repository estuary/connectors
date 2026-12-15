package connector

import (
	"encoding/json"
	"testing"

	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

var (
	documentsResourceJSON = json.RawMessage(`{"topic":"documents"}`)
	ticketsResourceJSON   = json.RawMessage(`{"topic":"tickets","identifier":"support"}`)
)

func rootProjection() pf.Projection {
	return pf.Projection{
		Ptr:       "",
		Field:     "flow_document",
		Inference: pf.Inference{Types: []string{"object"}, Exists: pf.Inference_MUST},
	}
}

// documentsCollection has a string key and a single value field.
func documentsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/documents",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			{
				Ptr:          "/id",
				Field:        "id",
				IsPrimaryKey: true,
				Inference:    pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST},
			},
			{
				Ptr:       "/title",
				Field:     "title",
				Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST},
			},
			rootProjection(),
		},
	}
}

// ticketsCollection has a composite key and two value fields.
func ticketsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/tickets",
		Key:  []string{"/queue", "/ticket"},
		Projections: []pf.Projection{
			{
				Ptr:          "/queue",
				Field:        "queue",
				IsPrimaryKey: true,
				Inference:    pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST},
			},
			{
				Ptr:          "/ticket",
				Field:        "ticket",
				IsPrimaryKey: true,
				Inference:    pf.Inference{Types: []string{"integer"}, Exists: pf.Inference_MUST},
			},
			{
				Ptr:       "/tags",
				Field:     "tags",
				Inference: pf.Inference{Types: []string{"array"}, Exists: pf.Inference_MAY},
			},
			{
				Ptr:       "/status",
				Field:     "status",
				Inference: pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST},
			},
			rootProjection(),
		},
	}
}

// documentsValidateReq returns a single-binding inline Validate request of
// documentsCollection.
func documentsValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name: "acmeCo/pubsub",
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: documentsResourceJSON,
			Collection:         documentsCollection(),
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
	var rootRequired = "The root document must be materialized"
	var forbidden = "PubSub only materializes the full document"

	var documentsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "", "id"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, forbidden, "title"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
	}
	var ticketsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "", "queue"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "", "ticket"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, forbidden, "tags"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, forbidden, "status"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
	}
	var validated = func(path []string, constraints []*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
		return &pm.Response_Validated_Binding{
			ProjectionConstraints: constraints,
			DeltaUpdates:          true,
			ResourcePath:          path,
		}
	}
	var wantTopics = map[string]struct{}{"documents": {}, "tickets": {}}

	t.Run("inline request", func(t *testing.T) {
		var req = documentsValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: ticketsResourceJSON,
			Collection:         ticketsCollection(),
		})

		out, topics, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated([]string{"documents"}, documentsConstraints),
			validated([]string{"tickets", "support"}, ticketsConstraints),
		}, out)
		require.Equal(t, wantTopics, topics)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, documentsValidateReq(), ticketsResourceJSON)

		out, topics, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated([]string{"documents"}, documentsConstraints),
			validated([]string{"tickets", "support"}, documentsConstraints),
		}, out)
		require.Equal(t, wantTopics, topics)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, documentsValidateReq(), ticketsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, ticketsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, topics, err := validateBindings(req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated([]string{"documents"}, documentsConstraints),
			validated([]string{"tickets", "support"}, ticketsConstraints),
		}, out)
		require.Equal(t, wantTopics, topics)
	})
}
