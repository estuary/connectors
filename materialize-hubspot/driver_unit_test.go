package hubspot

import (
	"encoding/json"
	"testing"

	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

var (
	companiesResource = Resource{Name: "companies", Object: "Companies"}
	contactsResource  = Resource{Name: "contacts", Object: "Contacts"}

	companiesResourceJSON = json.RawMessage(`{"name":"companies","object":"Companies"}`)
	contactsResourceJSON  = json.RawMessage(`{"name":"contacts","object":"Contacts"}`)
)

// companiesCollection is keyed on domain, which a Companies binding requires.
func companiesCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/companies",
		Key:  []string{"/domain"},
		Projections: []pf.Projection{
			{
				Ptr:          "/domain",
				Field:        "domain",
				IsPrimaryKey: true,
				Inference: pf.Inference{
					Types:   []string{"string"},
					String_: &pf.Inference_String{},
					Exists:  pf.Inference_MUST,
					Title:   "Company domain",
				},
			},
			{
				Ptr:   "/name",
				Field: "name",
				Inference: pf.Inference{
					Types:   []string{"string"},
					String_: &pf.Inference_String{},
					Exists:  pf.Inference_MUST,
					Title:   "Company name",
				},
			},
		},
	}
}

// contactsCollection is keyed on email, which a Contacts binding requires.
func contactsCollection() pf.CollectionSpec {
	return pf.CollectionSpec{
		Name: "acmeCo/contacts",
		Key:  []string{"/email"},
		Projections: []pf.Projection{
			{
				Ptr:          "/email",
				Field:        "email",
				IsPrimaryKey: true,
				Inference: pf.Inference{
					Types:   []string{"string"},
					String_: &pf.Inference_String{},
					Exists:  pf.Inference_MUST,
					Title:   "Contact email",
				},
			},
			{
				Ptr:   "/firstname",
				Field: "firstname",
				Inference: pf.Inference{
					Types:   []string{"string"},
					String_: &pf.Inference_String{},
					Exists:  pf.Inference_MUST,
					Title:   "Contact first name",
				},
			},
		},
	}
}

func testValidator() *Validator {
	return NewValidator(&Schema{CRM: &CRMSchema{Objects: map[ObjectName]*CRMObjectSchema{
		ObjectName(CompaniesObject.String()): {Properties: companiesProperties},
		ObjectName(ContactsObject.String()):  {Properties: contactsProperties},
	}}})
}

func constraint(t pm.Response_Validated_Constraint_Type, reason, field string) *pm.Response_Validated_ProjectionConstraint {
	return &pm.Response_Validated_ProjectionConstraint{
		Field:      field,
		Constraint: &pm.Response_Validated_Constraint{Type: t, Reason: reason, FoldedField: field},
	}
}

func validatedBinding(path []string, constraints ...*pm.Response_Validated_ProjectionConstraint) *pm.Response_Validated_Binding {
	return &pm.Response_Validated_Binding{
		ProjectionConstraints: constraints,
		DeltaUpdates:          true,
		ResourcePath:          path,
	}
}

func TestValidateBindingsResolvesCollections(t *testing.T) {
	var keyRequired = "One collections key field is required"
	var optional = "This field is able to be materialized"

	var companiesValidated = validatedBinding([]string{"crm", "companies"},
		constraint(pm.Response_Validated_Constraint_FIELD_REQUIRED, keyRequired, "domain"),
		constraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, optional, "name"),
	)
	var contactsValidated = validatedBinding([]string{"crm", "contacts"},
		constraint(pm.Response_Validated_Constraint_FIELD_REQUIRED, keyRequired, "email"),
		constraint(pm.Response_Validated_Constraint_FIELD_OPTIONAL, optional, "firstname"),
	)
	var companiesOnContacts = validatedBinding([]string{"crm", "contacts"},
		constraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, `A property for this field does not exist: "domain"`, "domain"),
		constraint(pm.Response_Validated_Constraint_FIELD_FORBIDDEN, `A property for this field does not exist: "name"`, "name"),
	)
	var resources = []Resource{companiesResource, contactsResource}

	t.Run("inline request", func(t *testing.T) {
		var req = companiesValidateReq()
		req.Bindings = append(req.Bindings, &pm.Request_Validate_Binding{
			ResourceConfigJson: contactsResourceJSON,
			Collection:         contactsCollection(),
		})

		out, err := validateBindings(testValidator(), req, resources)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{companiesValidated, contactsValidated}, out)
	})

	t.Run("indirect request, shared collection", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, companiesValidateReq(), contactsResourceJSON)

		out, err := validateBindings(testValidator(), req, resources)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{companiesValidated, companiesOnContacts}, out)
	})

	t.Run("indirect request, binding 1 on collection 1", func(t *testing.T) {
		var req = testutil.IndirectValidateReq(t, companiesValidateReq(), contactsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, contactsCollection())
		req.Bindings[1].CollectionIndex = 1

		out, err := validateBindings(testValidator(), req, resources)
		require.NoError(t, err)
		require.Equal(t, []*pm.Response_Validated_Binding{companiesValidated, contactsValidated}, out)
	})

	t.Run("indirect request, nullable key on binding 1", func(t *testing.T) {
		var nullable = contactsCollection()
		nullable.Name = "acmeCo/nullable-contacts"
		nullable.Projections[0].Inference.Exists = pf.Inference_MAY

		var req = testutil.IndirectValidateReq(t, companiesValidateReq(), contactsResourceJSON)
		req.LinkedCollections = append(req.LinkedCollections, nullable)
		req.Bindings[1].CollectionIndex = 1

		_, err := validateBindings(testValidator(), req, resources)
		require.EqualError(t, err, "validating binding: cannot materialize collection 'acmeCo/nullable-contacts' with nullable key field 'email' unless it has a default value annotation")
	})
}

// companiesValidateReq returns a single-binding inline Validate request of
// companiesCollection.
func companiesValidateReq() *pm.Request_Validate {
	return &pm.Request_Validate{
		Name: "acmeCo/hubspot",
		Bindings: []*pm.Request_Validate_Binding{{
			ResourceConfigJson: companiesResourceJSON,
			Collection:         companiesCollection(),
		}},
	}
}

func TestBuildMappedBindingsResolvesCollections(t *testing.T) {
	type mappedProperty struct {
		Name  string
		Label string
	}
	var summarize = func(t *testing.T, mapped []*mappedBinding) [][]mappedProperty {
		t.Helper()
		var out [][]mappedProperty
		for _, b := range mapped {
			var props []mappedProperty
			for _, f := range b.fields {
				props = append(props, mappedProperty{f.Property.Name, f.Property.Label})
			}
			require.Nil(t, b.docField)
			out = append(out, props)
		}
		return out
	}

	var companiesBinding = func() *pf.MaterializationSpec_Binding {
		return &pf.MaterializationSpec_Binding{
			ResourceConfigJson: companiesResourceJSON,
			FieldSelection:     pf.FieldSelection{Keys: []string{"domain"}, Values: []string{"name"}},
		}
	}
	var contactsBinding = func() *pf.MaterializationSpec_Binding {
		return &pf.MaterializationSpec_Binding{
			ResourceConfigJson: contactsResourceJSON,
			FieldSelection:     pf.FieldSelection{Keys: []string{"email"}, Values: []string{"firstname"}},
		}
	}
	var resources = []Resource{companiesResource, contactsResource}
	var want = [][]mappedProperty{
		{{"domain", "Company domain"}, {"name", "Company name"}},
		{{"email", "Contact email"}, {"firstname", "Contact first name"}},
	}

	t.Run("inline spec", func(t *testing.T) {
		var b0, b1 = companiesBinding(), contactsBinding()
		b0.Collection = companiesCollection()
		b1.Collection = contactsCollection()
		var spec = &pf.MaterializationSpec{Name: "acmeCo/hubspot", Bindings: []*pf.MaterializationSpec_Binding{b0, b1}}

		mapped, err := buildMappedBindings(spec, resources)
		require.NoError(t, err)
		require.Equal(t, want, summarize(t, mapped))
	})

	t.Run("indirect spec", func(t *testing.T) {
		var b0, b1 = companiesBinding(), contactsBinding()
		b0.CollectionIndex = 0
		b1.CollectionIndex = 1
		var spec = &pf.MaterializationSpec{
			Name:              "acmeCo/hubspot",
			Bindings:          []*pf.MaterializationSpec_Binding{b0, b1},
			LinkedCollections: []pf.CollectionSpec{companiesCollection(), contactsCollection()},
		}

		mapped, err := buildMappedBindings(spec, resources)
		require.NoError(t, err)
		require.Equal(t, want, summarize(t, mapped))
		require.Equal(t, ObjectName(CompaniesObject.String()), mapped[0].objectName)
		require.Equal(t, ObjectName(ContactsObject.String()), mapped[1].objectName)
	})
}

func TestBuildMappedBindingUpdateOnly(t *testing.T) {
	collection := companiesCollection()
	binding := &pf.MaterializationSpec_Binding{
		FieldSelection: pf.FieldSelection{Keys: []string{"domain"}, Values: []string{"name"}},
	}

	for _, updateOnly := range []bool{false, true} {
		resource := Resource{Name: "companies", Object: "Companies", UpdateOnly: updateOnly}
		mapped, err := buildMappedBinding(resource, binding, &collection)
		require.NoError(t, err)
		require.Equal(t, updateOnly, mapped.updateOnly)
	}

	var resource Resource
	require.NoError(t, json.Unmarshal([]byte(`{"name":"companies","object":"Companies","update_only":true}`), &resource))
	require.True(t, resource.UpdateOnly)
}
