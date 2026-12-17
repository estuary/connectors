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
	configJSON          = json.RawMessage(`{"credentials":{"client_id":"id","client_secret":"secret","access_token":"token"}}`)
	generalResourceJSON = json.RawMessage(`{"channel":"general","sender_config":{}}`)
	alertsResourceJSON  = json.RawMessage(`{"channel":"alerts","sender_config":{}}`)
)

func stringProjection(field string, isKey bool) pf.Projection {
	return pf.Projection{
		Ptr:          "/" + field,
		Field:        field,
		IsPrimaryKey: isKey,
		Inference:    pf.Inference{Types: []string{"string"}, String_: &pf.Inference_String{}, Exists: pf.Inference_MUST},
	}
}

// messagesCollection has an array 'blocks' field.
func messagesCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/messages",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			stringProjection("id", true),
			stringProjection("ts", false),
			stringProjection("text", false),
			{
				Ptr:       "/blocks",
				Field:     "blocks",
				Inference: pf.Inference{Types: []string{"array"}, Exists: pf.Inference_MAY},
			},
		},
	}
}

// alertsCollection has a string 'blocks' field and an extra value field.
func alertsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/alerts",
		Key:  []string{"/id"},
		Projections: []pf.Projection{
			stringProjection("id", true),
			stringProjection("ts", false),
			stringProjection("text", false),
			stringProjection("blocks", false),
			stringProjection("severity", false),
		},
	}
}

// messagesValidateReq returns a single-binding inline Validate request of
// messagesCollection.
func messagesValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name:       "acmeCo/slack",
		ConfigJson: configJSON,
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: generalResourceJSON,
			Collection:         messagesCollection(),
		}},
	}
}

func projectionConstraint(t pm.Response_Validated_Constraint_Type, reason, field string) *pm.Response_Validated_ProjectionConstraint {
	return &pm.Response_Validated_ProjectionConstraint{
		Field:      field,
		Constraint: &pm.Response_Validated_Constraint{Type: t, Reason: reason},
	}
}

func TestValidateResolvesCollections(t *testing.T) {
	var keyRequired = projectionConstraint(pm.Response_Validated_Constraint_LOCATION_REQUIRED, "Keys are all required", "id")
	var tsRequired = projectionConstraint(pm.Response_Validated_Constraint_FIELD_REQUIRED, "The Slack materialization requires a message timestamp", "ts")
	var textRequired = projectionConstraint(pm.Response_Validated_Constraint_FIELD_REQUIRED, "The Slack materialization requires 'text'", "text")

	var messagesConstraints = []*pm.Response_Validated_ProjectionConstraint{
		keyRequired,
		tsRequired,
		textRequired,
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "The Slack materialization would like 'blocks'", "blocks"),
	}
	var alertsConstraints = []*pm.Response_Validated_ProjectionConstraint{
		keyRequired,
		tsRequired,
		textRequired,
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, "The Slack materialization requires 'blocks' to be an array", "blocks"),
		projectionConstraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, "All fields other than 'ts', 'text', and 'blocks' will be ignored", "severity"),
	}
	var validated = func(channel string, constraints []*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
		return &pm.Response_Validated_Binding{
			ProjectionConstraints: constraints,
			DeltaUpdates:          true,
			ResourcePath:          []string{channel},
		}
	}

	t.Run("inline request", func(t *testing.T) {
		var req = messagesValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: alertsResourceJSON,
			Collection:         alertsCollection(),
		})

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("general", messagesConstraints),
			validated("alerts", alertsConstraints),
		}, out.Bindings)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, messagesValidateReq(), alertsResourceJSON)

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("general", messagesConstraints),
			validated("alerts", messagesConstraints),
		}, out.Bindings)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, messagesValidateReq(), alertsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, alertsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, err := driver{}.Validate(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{
			validated("general", messagesConstraints),
			validated("alerts", alertsConstraints),
		}, out.Bindings)
	})
}
