package connector

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestExternalID(t *testing.T) {
	r, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	for _, name := range []string{"Id", "Missing__c", "Loose__c", "Currency__c", "Formula__c", "ReadOnly__c", "Name"} {
		obj := testObject("Account")
		obj.Fields = append(obj.Fields,
			field{Name: "Loose__c", Type: "string", ExternalID: true, Createable: true, Updateable: true},
			field{Name: "Currency__c", Type: "currency", ExternalID: true, Unique: true, Createable: true, Updateable: true})
		r.ExternalIDField = name
		err := r.Validate()
		if err == nil {
			_, err = obj.bind(r)
		}
		require.ErrorContains(t, err, name)
		require.ErrorContains(t, err, "Text, Email or Number (zero decimal places) field with External ID and Unique enabled in Salesforce")
	}
}

func TestBindingPermissions(t *testing.T) {
	r, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	for _, revoke := range []func(*object){
		func(o *object) { o.Createable = false },
		func(o *object) { o.Updateable = false },
		func(o *object) { o.Fields[0].ExternalID = false },
		func(o *object) { o.Fields[0].Unique = false },
		func(o *object) { o.Fields[0].Createable = false },
		func(o *object) { o.Fields[0].Updateable = false },
	} {
		for _, kind := range []string{"string", "double", "email"} {
			obj := testObject("Account")
			obj.Fields[0].Type = kind
			revoke(&obj)
			_, err := obj.bind(r)
			require.ErrorContains(t, err, "Account", kind)
		}
	}
}

func TestSelection(t *testing.T) {
	r, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	for _, tc := range []struct {
		name   string
		change func(*pf.CollectionSpec, *pf.FieldSelection)
		want   string
	}{
		{"missing document", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Document = "" }, "root document"},
		{"document as value", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Values = []string{"Name", "flow_document"} }, "remove Account.flow_document"},
		{"missing key", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Keys = nil }, "string key"},
		{"composite key", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Keys = append(s.Keys, "Name") }, "string key"},
		{"nullable key", func(c *pf.CollectionSpec, _ *pf.FieldSelection) {
			c.GetProjection(keyName).Inference.Types = []string{"null", "string"}
		}, "non-null string"},
		{"optional key", func(c *pf.CollectionSpec, _ *pf.FieldSelection) {
			c.GetProjection(keyName).Inference.Exists = pf.Inference_MAY
		}, "non-null string"},
		{"number key", func(c *pf.CollectionSpec, _ *pf.FieldSelection) {
			c.GetProjection(keyName).Inference.Types = []string{"integer"}
		}, "non-null string"},
		{"missing required field", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Values = nil }, "Account.Name"},
		{"wrong type", func(c *pf.CollectionSpec, _ *pf.FieldSelection) {
			c.GetProjection("Signal__c").Inference.Types = []string{"boolean"}
		}, "Account.Signal__c"},
		{"duplicate", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Values = []string{"Name", "Name"} }, "once"},
		{"calculated", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Values = []string{"Formula__c", "Name"} }, "Account.Formula__c"},
		{"unknown", func(_ *pf.CollectionSpec, s *pf.FieldSelection) { s.Values = []string{"Name", "canary"} }, "Account.canary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, err := testObject("Account").bind(r)
			require.NoError(t, err)
			spec := testSpec()
			collection, selection := &spec.LinkedCollections[0], &spec.Bindings[0].FieldSelection
			tc.change(collection, selection)
			require.ErrorContains(t, b.selectFields(collection, *selection, nil), tc.want)
		})
	}
}

func TestObjectSpecificConstraints(t *testing.T) {
	spec := testSpec()
	for i, s := range spec.Bindings {
		r, err := parseResource(s.ResourceConfigJson)
		require.NoError(t, err)
		b, err := testObject(r.Object).bind(r)
		require.NoError(t, err)
		require.Equal(t, i == 0, b.key.CaseSensitive)
		for j := range spec.LinkedCollections {
			out, err := b.constraints(&spec.LinkedCollections[j], nil, nil, nil)
			require.NoError(t, err)
			want := pm.Response_Validated_Constraint_FIELD_OPTIONAL
			if i != j {
				want = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
			}
			require.Equal(t, want, out["Signal__c"][0].Type)
		}
	}
}

func TestNameDefaultOnCreate(t *testing.T) {
	spec := testSpec()
	r, err := parseResource(spec.Bindings[0].ResourceConfigJson)
	require.NoError(t, err)
	collection := &spec.LinkedCollections[0]
	selection := spec.Bindings[0].FieldSelection
	selection.Values = []string{"Signal__c"}
	for _, defaulted := range []bool{false, true} {
		obj := testObject("Account")
		for i := range obj.Fields {
			if obj.Fields[i].Name == "Name" {
				obj.Fields[i].DefaultedOnCreate = defaulted
			}
		}
		b, err := obj.bind(r)
		require.NoError(t, err)
		out, err := b.constraints(collection, nil, nil, nil)
		require.NoError(t, err)
		err = b.selectFields(collection, selection, nil)
		if defaulted {
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, out["Name"][0].Type)
			require.NoError(t, err)
		} else {
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, out["Name"][0].Type)
			require.ErrorContains(t, err, "Account.Name")
		}
	}
}

func TestCreateOnlyRequiredField(t *testing.T) {
	for _, tc := range []struct{ object, field string }{
		{"OpportunityLineItem", "OpportunityId"}, {"CampaignMember", "CampaignId"}, {"OrderItem", "OrderId"},
		{"PricebookEntry", "Product2Id"}, {"Child__c", "Parent__c"},
	} {
		t.Run(tc.object, func(t *testing.T) {
			obj := testObject(tc.object)
			r := resource{Object: tc.object, ExternalIDField: keyName}
			obj.Fields = append(obj.Fields, field{Name: tc.field, Type: "reference", Createable: true})
			b, err := obj.bind(r)
			require.NoError(t, err)
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			sel := spec.Bindings[0].FieldSelection
			sel.Values = []string{"Name"}
			_, err = b.constraints(c, nil, nil, nil)
			require.ErrorContains(t, err, tc.object+"."+tc.field)
			require.ErrorContains(t, err, "requires on create")
			addProjection(c, tc.field, "/parent", "string")
			out, err := b.constraints(c, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, out[tc.field][0].Type)
			require.ErrorContains(t, b.selectFields(c, sel, nil), tc.object+"."+tc.field)
			sel.Values = []string{"Name", tc.field}
			require.NoError(t, b.selectFields(c, sel, nil))
			obj.Fields[len(obj.Fields)-1].DefaultedOnCreate = true
			b, err = obj.bind(r)
			require.NoError(t, err)
			out, err = b.constraints(c, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, out[tc.field][0].Type)
		})
	}
}

func addProjection(c *pf.CollectionSpec, name, ptr, typ string) {
	c.Projections = append(c.Projections, pf.Projection{Field: name, Ptr: ptr, Explicit: true, Inference: pf.Inference{Types: []string{typ}}})
	slices.SortFunc(c.Projections, func(a, b pf.Projection) int { return strings.Compare(a.Field, b.Field) })
}

func TestCurrencyConstraints(t *testing.T) {
	r, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	obj := testObject("Account")
	obj.Fields = append(obj.Fields,
		field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, Updateable: true, DefaultedOnCreate: true},
		field{Name: "AnnualRevenue", Type: "currency", Createable: true, Updateable: true, Nillable: true})
	for _, typ := range []string{"missing", "string", "number"} {
		t.Run(typ, func(t *testing.T) {
			b, err := obj.bind(r)
			require.NoError(t, err)
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			c.Projections = slices.Insert(c.Projections, 1, pf.Projection{Field: "CurrencyIsoCode", Ptr: "/code", Inference: pf.Inference{Types: []string{"string"}}})
			if typ != "missing" {
				c.Projections = slices.Insert(c.Projections, 0, pf.Projection{Field: "AnnualRevenue", Ptr: "/amount", Inference: pf.Inference{Types: []string{typ}}})
			}
			out, err := b.constraints(c, nil, nil, nil)
			require.NoError(t, err)
			code := out["CurrencyIsoCode"][0]
			sel := spec.Bindings[0].FieldSelection
			if typ == "number" {
				require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, code.Type)
				sel.Values = []string{"CurrencyIsoCode", "Name"}
				require.ErrorContains(t, b.selectFields(c, sel, nil), "Account.AnnualRevenue")
				sel.Values = []string{"AnnualRevenue", "CurrencyIsoCode", "Name"}
			} else {
				require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, code.Type)
				require.Contains(t, code.Reason, "Account.AnnualRevenue")
			}
			require.NoError(t, b.selectFields(c, sel, nil))
		})
	}
}

func TestMissingFieldAdvice(t *testing.T) {
	spec := testSpec()
	addProjection(&spec.LinkedCollections[0], "Missing__c", "/missing", "string")
	addProjection(&spec.LinkedCollections[0], "Parent__r.Missing__c", "/parent", "string")
	account := testObject("Account")
	account.Fields = append(account.Fields, field{Name: "Parent__c", Type: "reference", RelationshipName: "Parent__r", ReferenceTo: []string{"Contact"}, Createable: true, Nillable: true})
	got := validateAccount(t, republishDriver(t, account, false), spec, nil)
	for _, name := range []string{"Missing__c", "Parent__r.Missing__c"} {
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, got[name].Type)
		require.Contains(t, got[name].Reason, "and check that the integration user can see it")
	}
}

func TestChangedKey(t *testing.T) {
	const wayOut = ". To use a different key or External ID field, create a new materialization."
	r, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	b, err := testObject("Account").bind(r)
	require.NoError(t, err)
	spec := testSpec()
	for _, inactive := range []bool{true, false} {
		last := testSpec()
		old := last.Bindings[0]
		if inactive {
			last.InactiveBindings = last.Bindings
			last.Bindings = nil
		}
		_, err = b.constraints(&spec.LinkedCollections[0], nil, nil, last)
		require.NoError(t, err)
		old.FieldSelection.Keys = []string{"Name"}
		_, err = b.constraints(&spec.LinkedCollections[0], nil, nil, last)
		require.ErrorContains(t, err, "published key")
		require.True(t, strings.HasSuffix(err.Error(), wayOut), err.Error())
		old.FieldSelection.Keys = []string{keyName}
		old.ResourceConfigJson = json.RawMessage(strings.Replace(accountConfig, keyName, "Old_Key__c", 1))
		_, err = b.constraints(&spec.LinkedCollections[0], nil, nil, last)
		require.ErrorContains(t, err, "Old_Key__c")
		require.True(t, strings.HasSuffix(err.Error(), wayOut), err.Error())
	}
}
