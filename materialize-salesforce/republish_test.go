package connector

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validateAccount(t *testing.T, d Driver, spec, last *pf.MaterializationSpec) map[string]*pm.Response_Validated_Constraint {
	t.Helper()
	req := validateRequest(spec)
	req.LastMaterialization = last
	out, err := d.Validate(t.Context(), req)
	require.NoError(t, err)
	got := make(map[string]*pm.Response_Validated_Constraint)
	for _, p := range out.Bindings[0].ProjectionConstraints {
		got[p.Field] = p.Constraint
	}
	return got
}

func republishDriver(t *testing.T, account object, denyParent bool) Driver {
	var calls []string
	base := metadataDriver(t, &calls, func(name string) object {
		if name == account.Name {
			return account
		}
		return testObject(name)
	})
	return Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if denyParent && req.URL.Path == apiPath+"/sobjects/Contact/describe" {
			return reply(403, `[{"errorCode":"INSUFFICIENT_ACCESS"}]`)
		}
		return base.transport.RoundTrip(req)
	})}
}

func TestRepublishSelection(t *testing.T) {
	for _, tc := range []struct{ cause, name, reason string }{
		{"read only", "Signal__c", "edit access"},
		{"hidden", "Signal__c", "exact Salesforce API name"},
		{"type", "Signal__c", "cannot be written"},
		{"parent key", "Parent__r.Other__c", "External ID"},
		{"parent access", parentProjection, "HTTP 403"},
		{"currency", "CurrencyIsoCode", "Account.AnnualRevenue"},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			spec, last := testSpec(), testSpec()
			account := testObject("Account")
			if tc.name != "Signal__c" {
				addProjection(&spec.LinkedCollections[0], tc.name, "/value", "string")
				addProjection(&last.LinkedCollections[0], tc.name, "/value", "string")
			}
			switch tc.cause {
			case "read only":
				account.Fields[2].Createable = false
			case "hidden":
				account.Fields = slices.Delete(account.Fields, 2, 3)
			case "type":
				spec.LinkedCollections[0].GetProjection(tc.name).Inference.Types = []string{"boolean"}
			case "parent key", "parent access":
				account.Fields = append(account.Fields, field{Name: "Parent__c", Type: "reference", RelationshipName: "Parent__r", ReferenceTo: []string{"Contact"}, Createable: true, Nillable: true})
			case "currency":
				account.Fields = append(account.Fields,
					field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, DefaultedOnCreate: true},
					field{Name: "AnnualRevenue", Type: "currency", Createable: true, Nillable: true})
			}
			d := republishDriver(t, account, tc.cause == "parent access")
			last.Bindings[0].FieldSelection.Values = []string{"Name"}
			first := validateAccount(t, d, spec, last)[tc.name]
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, first.Type)
			require.Contains(t, first.Reason, tc.reason)
			apply := &pm.Request_Apply{Materialization: spec, LastMaterialization: last}
			spec.Bindings[0].FieldSelection.Values = []string{"Name"}
			_, err := d.Apply(t.Context(), apply)
			require.NoError(t, err)

			selected := []string{"Name", tc.name}
			slices.Sort(selected)
			last.Bindings[0].FieldSelection.Values = selected
			kept := validateAccount(t, d, spec, last)[tc.name]
			assert.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, kept.Type)
			require.Equal(t, first.Reason, kept.Reason)

			spec.Bindings[0].FieldSelection.Values = selected
			_, err = d.Apply(t.Context(), apply)
			require.ErrorContains(t, err, tc.reason)
			assert.ErrorContains(t, err, tc.name)
			assert.ErrorContains(t, err, "fields.exclude")
			switch tc.cause {
			case "hidden", "read only", "parent access":
				assert.Contains(t, strings.ToLower(err.Error()), "restore")
			}

			spec.Bindings[0].FieldSelection.Values = []string{"Name"}
			_, err = d.Apply(t.Context(), apply)
			require.NoError(t, err)
		})
	}
}

// Flow refuses the publication when a field the customer listed is forbidden.
func TestRepublishListedField(t *testing.T) {
	account := testObject("Account")
	account.Fields[2].Createable = false
	d := republishDriver(t, account, false)
	req := validateRequest(testSpec())
	req.LastMaterialization = testSpec()
	for _, tc := range []struct {
		listed string
		want   pm.Response_Validated_Constraint_Type
	}{
		{"Signal__c", pm.Response_Validated_Constraint_FIELD_FORBIDDEN},
		{"Name", pm.Response_Validated_Constraint_FIELD_OPTIONAL},
	} {
		req.Bindings[0].FieldConfigJsonMap = map[string]json.RawMessage{tc.listed: json.RawMessage(`{}`)}
		out, err := d.Validate(t.Context(), req)
		require.NoError(t, err)
		for _, p := range out.Bindings[0].ProjectionConstraints {
			if p.Field == "Signal__c" {
				require.Equal(t, tc.want, p.Constraint.Type, "listed %s", tc.listed)
				require.Contains(t, p.Constraint.Reason, "edit access")
			}
		}
	}
}

func TestRepublishMissingAmount(t *testing.T) {
	spec, last := testSpec(), testSpec()
	for _, s := range []*pf.MaterializationSpec{spec, last} {
		addProjection(&s.LinkedCollections[0], "CurrencyIsoCode", "/code", "string")
		addProjection(&s.LinkedCollections[0], "AnnualRevenue", "/amount", "number")
	}
	last.Bindings[0].FieldSelection.Values = []string{"AnnualRevenue", "Name"}
	spec.LinkedCollections[0].GetProjection("AnnualRevenue").Inference.Types = []string{"string"}
	account := testObject("Account")
	account.Fields = append(account.Fields,
		field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, DefaultedOnCreate: true},
		field{Name: "AnnualRevenue", Type: "currency", Createable: true, Nillable: true})
	got := validateAccount(t, republishDriver(t, account, false), spec, last)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, got["CurrencyIsoCode"].Type)
	require.Contains(t, got["CurrencyIsoCode"].Reason, "Account.AnnualRevenue")
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, got["AnnualRevenue"].Type)
}

func TestRepublishRequiredField(t *testing.T) {
	spec := testSpec()
	spec.LinkedCollections[0].GetProjection("Name").Inference.Types = []string{"boolean"}
	req := validateRequest(spec)
	req.LastMaterialization = testSpec()
	var calls []string
	_, err := metadataDriver(t, &calls, testObject).Validate(t.Context(), req)
	require.ErrorContains(t, err, "Account.Name")
	require.ErrorContains(t, err, "requires on create")
}
