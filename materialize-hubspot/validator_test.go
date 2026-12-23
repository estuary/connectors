package hubspot

import (
	"testing"

	"github.com/estuary/flow/go/protocols/flow"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestValidateBinding(t *testing.T) {
	tests := []struct {
		name        string
		schema      *Schema
		resource    Resource
		binding     *pm.Request_Validate_Binding
		lastSpec    *pf.MaterializationSpec
		expectedErr string
		expected    map[string][]*pm.Response_Validated_Constraint
	}{
		{
			name: "no bindings",
			schema: &Schema{
				CRM: NewCRMSchema(),
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Companies",
			},
			binding:  &pm.Request_Validate_Binding{},
			lastSpec: nil,
			expected: map[string][]*pm.Response_Validated_Constraint{},
		},
		{
			name: "nullable key field no default",
			schema: &Schema{
				CRM: NewCRMSchema(),
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Contacts",
			},
			binding: &pm.Request_Validate_Binding{
				GroupBy: []string{"email"},
				Collection: flow.CollectionSpec{
					Name: "mycollection",
					Projections: []flow.Projection{
						{
							Ptr:          "/email",
							Field:        "email",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MAY,
							},
						},
					},
				},
			},
			lastSpec:    nil,
			expectedErr: "cannot materialize collection 'mycollection' with nullable key field 'email' unless it has a default value annotation",
		},
		{
			name: "no keys selected",
			schema: &Schema{
				CRM: &CRMSchema{Objects: map[ObjectName]*CRMObjectSchema{
					ObjectName(CompaniesObject.String()): &CRMObjectSchema{
						Properties: companiesProperties,
					},
				}},
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Companies",
			},
			binding: &pm.Request_Validate_Binding{
				GroupBy: []string{"howdy"},
				Collection: flow.CollectionSpec{
					Name: "mycollection",
					Projections: []flow.Projection{
						{
							Ptr:          "/howdy",
							Field:        "howdy",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
						{
							Ptr:          "/name",
							Field:        "name",
							IsPrimaryKey: false,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
					},
				},
			},
			lastSpec: nil,
			expected: map[string][]*pm.Response_Validated_Constraint{
				"howdy": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
						Reason:      `A property for this field does not exist: "howdy"`,
						FoldedField: "howdy",
					},
				},
				"name": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
						Reason:      "This field is able to be materialized",
						FoldedField: "name",
					},
				},
			},
		},
		{
			name: "one primary key",
			schema: &Schema{
				CRM: &CRMSchema{
					Objects: map[ObjectName]*CRMObjectSchema{
						ObjectName(CompaniesObject.String()): &CRMObjectSchema{
							Properties: companiesProperties,
						},
					},
				},
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Companies",
			},
			binding: &pm.Request_Validate_Binding{
				GroupBy: []string{"domain"},
				Collection: flow.CollectionSpec{
					Name: "mycollection",
					Projections: []flow.Projection{
						{
							Ptr:          "/domain",
							Field:        "domain",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
					},
				},
			},
			lastSpec: nil,
			expected: map[string][]*pm.Response_Validated_Constraint{
				"domain": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
						Reason:      "One collections key field is required",
						FoldedField: "domain",
					},
				},
			},
		},
		{
			name: "two keys not allowed",
			schema: &Schema{
				CRM: &CRMSchema{
					Objects: map[ObjectName]*CRMObjectSchema{
						ObjectName(ContactsObject.String()): &CRMObjectSchema{
							Properties: contactsProperties,
						},
					},
				},
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Contacts",
			},
			binding: &pm.Request_Validate_Binding{
				GroupBy: []string{"email", "firstname"},
				Collection: flow.CollectionSpec{
					Name: "mycollection",
					Projections: []flow.Projection{
						{
							Ptr:          "/email",
							Field:        "email",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
						{
							Ptr:          "/firstname",
							Field:        "firstname",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
						{
							Ptr:   "/lastname",
							Field: "lastname",
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
					},
				},
			},
			lastSpec: nil,
			expected: map[string][]*pm.Response_Validated_Constraint{
				"email": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
						Reason:      "One collections key field is required",
						FoldedField: "email",
					},
				},
				"firstname": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
						Reason:      "Only one key field may be selected for record matching",
						FoldedField: "firstname",
					},
				},
				"lastname": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
						Reason:      "This field is able to be materialized",
						FoldedField: "lastname",
					},
				},
			},
		},
		{
			name: "incompatible property type",
			schema: &Schema{
				CRM: &CRMSchema{
					Objects: map[ObjectName]*CRMObjectSchema{
						ObjectName(ContactsObject.String()): &CRMObjectSchema{
							Properties: contactsProperties,
						},
					},
				},
			},
			resource: Resource{
				Name:   "myschema_mycollection",
				Object: "Contacts",
			},
			binding: &pm.Request_Validate_Binding{
				GroupBy: []string{"email"},
				Collection: flow.CollectionSpec{
					Name: "mycollection",
					Projections: []flow.Projection{
						{
							Ptr:          "/email",
							Field:        "email",
							IsPrimaryKey: true,
							Inference: flow.Inference{
								Exists: flow.Inference_MUST,
							},
						},
						{
							Ptr:   "/followercount",
							Field: "followercount",
							Inference: flow.Inference{
								Types:  []string{"string"},
								Exists: flow.Inference_MUST,
								String_: &flow.Inference_String{
									Format: "",
								},
							},
						},
					},
				},
			},
			lastSpec: nil,
			expected: map[string][]*pm.Response_Validated_Constraint{
				"email": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
						Reason:      "One collections key field is required",
						FoldedField: "email",
					},
				},
				"followercount": {
					&pm.Response_Validated_Constraint{
						Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
						Reason:      `The existing property for this field has an incompatible type: "number"`,
						FoldedField: "followercount",
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validator := NewValidator(tt.schema)
			constraints, err := validator.ValidateBinding(tt.resource, tt.binding, &tt.binding.Collection, tt.lastSpec)
			if tt.expectedErr != "" {
				require.Error(t, err)
				require.Equal(t, tt.expectedErr, err.Error())
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.expected, constraints)
		})
	}
}

func TestValidateBindingRecordID(t *testing.T) {
	schema := &Schema{CRM: &CRMSchema{Objects: map[ObjectName]*CRMObjectSchema{
		ObjectName(CompaniesObject.String()): {Properties: companiesProperties},
	}}}

	collection := func(keyTypes ...string) flow.CollectionSpec {
		return flow.CollectionSpec{
			Name: "mycollection",
			Projections: []flow.Projection{
				{
					Ptr:          "/hs_object_id",
					Field:        "hs_object_id",
					IsPrimaryKey: true,
					Inference: flow.Inference{
						Types:   keyTypes,
						String_: &flow.Inference_String{},
						Exists:  flow.Inference_MUST,
					},
				},
				{
					Ptr:   "/name",
					Field: "name",
					Inference: flow.Inference{
						Types:   []string{"string"},
						String_: &flow.Inference_String{},
						Exists:  flow.Inference_MUST,
					},
				},
			},
		}
	}

	nameOptional := []*pm.Response_Validated_Constraint{{
		Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
		Reason:      "This field is able to be materialized",
		FoldedField: "name",
	}}

	tests := []struct {
		name       string
		updateOnly bool
		keyTypes   []string
		expected   *pm.Response_Validated_Constraint
	}{
		{
			name:       "forbidden without update only",
			updateOnly: false,
			keyTypes:   []string{"integer"},
			expected: &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
				Reason:      "The Record ID is read-only, enable Update Only on the binding to match existing records by Record ID",
				FoldedField: "hs_object_id",
			},
		},
		{
			name:       "integer with update only",
			updateOnly: true,
			keyTypes:   []string{"integer"},
			expected: &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
				Reason:      "The Record ID is used to match existing records",
				FoldedField: "hs_object_id",
			},
		},
		{
			name:       "string with update only",
			updateOnly: true,
			keyTypes:   []string{"string"},
			expected: &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
				Reason:      "The Record ID is used to match existing records",
				FoldedField: "hs_object_id",
			},
		},
		{
			name:       "number with update only",
			updateOnly: true,
			keyTypes:   []string{"integer", "numeric"},
			expected: &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
				Reason:      "The Record ID can only be matched by an integer or string field",
				FoldedField: "hs_object_id",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			binding := &pm.Request_Validate_Binding{
				GroupBy:    []string{"hs_object_id"},
				Collection: collection(tt.keyTypes...),
			}
			resource := Resource{Name: "companies", Object: "Companies", UpdateOnly: tt.updateOnly}

			constraints, err := NewValidator(schema).ValidateBinding(resource, binding, &binding.Collection, nil)
			require.NoError(t, err)
			require.Equal(t, map[string][]*pm.Response_Validated_Constraint{
				"hs_object_id": {tt.expected},
				"name":         nameOptional,
			}, constraints)
		})
	}

	t.Run("value field stays read-only with update only", func(t *testing.T) {
		binding := &pm.Request_Validate_Binding{
			GroupBy: []string{"domain"},
			Collection: flow.CollectionSpec{
				Name: "mycollection",
				Projections: []flow.Projection{
					{
						Ptr: "/domain", Field: "domain", IsPrimaryKey: true,
						Inference: flow.Inference{Types: []string{"string"}, String_: &flow.Inference_String{}, Exists: flow.Inference_MUST},
					},
					{
						Ptr: "/hs_object_id", Field: "hs_object_id",
						Inference: flow.Inference{Types: []string{"integer"}, Exists: flow.Inference_MUST},
					},
				},
			},
		}
		resource := Resource{Name: "companies", Object: "Companies", UpdateOnly: true}

		constraints, err := NewValidator(schema).ValidateBinding(resource, binding, &binding.Collection, nil)
		require.NoError(t, err)
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, constraints["hs_object_id"][0].Type)
		require.Equal(t, "The existing property for this field is read-only", constraints["hs_object_id"][0].Reason)
	})
}

func TestValidateBindingNumberStringKey(t *testing.T) {
	schema := &Schema{CRM: &CRMSchema{Objects: map[ObjectName]*CRMObjectSchema{
		ObjectName(CompaniesObject.String()): {Properties: companiesProperties},
	}}}

	for _, tt := range []struct {
		field      string
		types      []string
		format     string
		updateOnly bool
		expected   pm.Response_Validated_Constraint_Type
	}{
		{field: "hs_object_id", types: []string{"string"}, format: "number", updateOnly: true, expected: pm.Response_Validated_Constraint_FIELD_FORBIDDEN},
		{field: "hs_object_id", types: []string{"string"}, format: "integer", updateOnly: true, expected: pm.Response_Validated_Constraint_FIELD_REQUIRED},
		{field: "domain", types: []string{"string"}, format: "number", expected: pm.Response_Validated_Constraint_FIELD_FORBIDDEN},
		{field: "domain", types: []string{"null", "string"}, format: "number", expected: pm.Response_Validated_Constraint_FIELD_FORBIDDEN},
		{field: "domain", types: []string{"string"}, expected: pm.Response_Validated_Constraint_FIELD_REQUIRED},
	} {
		t.Run(tt.field+" "+tt.format, func(t *testing.T) {
			projection := flow.Projection{
				Ptr:          "/" + tt.field,
				Field:        tt.field,
				IsPrimaryKey: true,
				Inference: flow.Inference{
					Types:   tt.types,
					String_: &flow.Inference_String{Format: tt.format},
					Exists:  flow.Inference_MUST,
				},
			}

			constraint, err := NewValidator(schema).NewConstraint(
				projection, ObjectName(CompaniesObject.String()), tt.updateOnly, &pm.Request_Validate_Binding{}, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tt.expected, constraint.Type)

			// A key is allowed only if its values can be converted.
			mapped, err := NewMappedField(projection, FieldConfig{})
			require.NoError(t, err)
			_, err = mapped.ConvertString("101", mapped.Property)
			require.Equal(t, tt.expected == pm.Response_Validated_Constraint_FIELD_REQUIRED, err == nil)

			// As a value the same field is not affected.
			if tt.field == "domain" {
				projection.IsPrimaryKey = false
				constraint, err = NewValidator(schema).NewConstraint(
					projection, ObjectName(CompaniesObject.String()), tt.updateOnly, &pm.Request_Validate_Binding{}, nil, nil)
				require.NoError(t, err)
				require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, constraint.Type)
			}
		})
	}
}
