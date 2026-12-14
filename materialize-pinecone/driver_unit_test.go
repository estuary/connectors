package main

import (
	"encoding/json"
	"testing"

	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/pinecone-io/go-pinecone/pinecone"
	"github.com/stretchr/testify/require"
)

var (
	documentsResourceJSON = json.RawMessage(`{"namespace":"documents"}`)
	ticketsResourceJSON   = json.RawMessage(`{"namespace":"tickets"}`)
)

func rootProjection() pf.Projection {
	return pf.Projection{
		Ptr:       "",
		Field:     "flow_document",
		Inference: pf.Inference{Types: []string{"object"}, Exists: pf.Inference_MUST},
	}
}

// documentsCollection has a string key and a scalar value.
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

// ticketsCollection has an integer key and a non-scalar value.
func ticketsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/tickets",
		Key:  []string{"/ticket"},
		Projections: []pf.Projection{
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
			rootProjection(),
		},
	}
}

// documentsValidateReq returns a single-binding inline Validate request of
// documentsCollection.
func documentsValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name: "acmeCo/pinecone",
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
	var keyRequired = "Components of the collection key must be materialized"
	var rootRequired = "The root document must be materialized"

	var documentsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, keyRequired, "id"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_RECOMMENDED, "The projection has a single scalar type", "title"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
	}
	var ticketsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, keyRequired, "ticket"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "This field can be materializaed", "tags"),
		projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, rootRequired, "flow_document"),
	}
	var validated = func(namespace string, constraints []*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
		return &pm.Response_Validated_Binding{
			ProjectionConstraints: constraints,
			DeltaUpdates:          true,
			ResourcePath:          []string{"my-index", namespace},
		}
	}

	t.Run("inline request", func(t *testing.T) {
		var req = documentsValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: ticketsResourceJSON,
			Collection:         ticketsCollection(),
		})

		out, err := validateBindings(req, "my-index")
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("documents", documentsConstraints),
			validated("tickets", ticketsConstraints),
		}, out)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, documentsValidateReq(), ticketsResourceJSON)

		out, err := validateBindings(req, "my-index")
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("documents", documentsConstraints),
			validated("tickets", documentsConstraints),
		}, out)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, documentsValidateReq(), ticketsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, ticketsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, err := validateBindings(req, "my-index")
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("documents", documentsConstraints),
			validated("tickets", ticketsConstraints),
		}, out)
	})
}

func TestBuildBindingsResolvesCollections(t *testing.T) {
	var documentsBinding = func() *pf.MaterializationSpec_Binding {
		return &pf.MaterializationSpec_Binding{
			ResourceConfigJson: documentsResourceJSON,
			ResourcePath:       []string{"my-index", "documents"},
			FieldSelection:     pf.FieldSelection{Keys: []string{"id"}, Values: []string{"title"}, Document: "flow_document"},
		}
	}
	var ticketsBinding = func() *pf.MaterializationSpec_Binding {
		return &pf.MaterializationSpec_Binding{
			ResourceConfigJson: ticketsResourceJSON,
			ResourcePath:       []string{"my-index", "tickets"},
			FieldSelection:     pf.FieldSelection{Keys: []string{"ticket"}, Values: []string{"tags"}, Document: "flow_document"},
		}
	}
	var want = []binding{
		{
			collection:  "acmeCo/documents",
			path:        []string{"my-index", "documents"},
			dataHeaders: []string{"id", "title", "flow_document"},
		},
		{
			collection:  "acmeCo/tickets",
			path:        []string{"my-index", "tickets"},
			dataHeaders: []string{"ticket", "tags", "flow_document"},
		},
	}
	var build = func(t *testing.T, spec *pf.MaterializationSpec) []binding {
		t.Helper()
		var namespaces []string
		bindings, err := buildBindings(spec, func(namespace string) (*pinecone.IndexConnection, error) {
			namespaces = append(namespaces, namespace)
			return nil, nil
		})
		require.NoError(t, err)
		require.Equal(t, []string{"documents", "tickets"}, namespaces)
		return bindings
	}

	t.Run("inline spec", func(t *testing.T) {
		var b0, b1 = documentsBinding(), ticketsBinding()
		b0.Collection = documentsCollection()
		b1.Collection = ticketsCollection()
		var spec = &pf.MaterializationSpec{Name: "acmeCo/pinecone", Bindings: []*pf.MaterializationSpec_Binding{b0, b1}}

		require.Equal(t, want, build(t, spec))
	})

	t.Run("indirect spec", func(t *testing.T) {
		var b0, b1 = documentsBinding(), ticketsBinding()
		b0.CollectionIndex = 0
		b1.CollectionIndex = 1
		var spec = &pf.MaterializationSpec{
			Name:              "acmeCo/pinecone",
			Bindings:          []*pf.MaterializationSpec_Binding{b0, b1},
			LinkedCollections: []pf.CollectionSpec{documentsCollection(), ticketsCollection()},
		}

		require.Equal(t, want, build(t, spec))
	})
}
