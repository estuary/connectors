package hubspot

import (
	"fmt"
	"slices"

	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
)

var (
	coreMetadata = []string{
		"_meta/op",
		"flow_published_at",
	}
)

type Validator struct {
	schema *Schema
}

type selection struct {
	keys      []string
	documents []string
}

func NewValidator(schema *Schema) *Validator {
	return &Validator{
		schema: schema,
	}
}

// ValidateBinding returns the constraints for the binding.
func (v *Validator) ValidateBinding(
	resource Resource,
	binding *pm.Request_Validate_Binding,
	collection *pf.CollectionSpec,
	lastSpec *pf.MaterializationSpec,
) (map[string][]*pm.Response_Validated_Constraint, error) {
	path, err := resource.Path()
	if err != nil {
		return nil, err
	}

	lastBinding := boilerplate.FindLastBinding(path, lastSpec)

	for _, p := range collection.Projections {
		// Don't allow collection keys to be nullable unless they have a default value set. If a
		// default value is set, there will always be a value provided for the field from the
		// runtime.
		if !p.IsPrimaryKey {
			continue
		}

		mustExist := p.Inference.Exists == pf.Inference_MUST && !slices.Contains(p.Inference.Types, "null")
		hasDefault := p.Inference.DefaultJson != nil

		if !mustExist && !hasDefault {
			return nil, fmt.Errorf(
				"cannot materialize collection '%s' with nullable key field '%s' unless it has a default value annotation",
				collection.Name.String(),
				p.Field)
		}
	}

	objectName, err := resource.ObjectName()
	if err != nil {
		return nil, err
	}

	constraints := make(map[string][]*pm.Response_Validated_Constraint)
	keys := []string{}
	for _, projection := range collection.Projections {
		constraint, err := v.NewConstraint(projection, objectName, resource.UpdateOnly, binding, lastBinding, keys)
		if err != nil {
			return nil, err
		}
		constraints[projection.Field] = []*pm.Response_Validated_Constraint{constraint}

		if projection.IsPrimaryKey && constraint.Type != pm.Response_Validated_Constraint_FIELD_FORBIDDEN {
			keys = append(keys, projection.Field)
		}
	}

	return constraints, nil
}

func (v *Validator) NewConstraint(
	projection pf.Projection,
	objectName ObjectName,
	updateOnly bool,
	binding *pm.Request_Validate_Binding,
	lastBinding *pf.MaterializationSpec_Binding,
	keys []string,
) (*pm.Response_Validated_Constraint, error) {
	objectSchema, ok := v.schema.CRM.Objects[objectName]
	if !ok {
		return nil, fmt.Errorf("no properties loaded for object: %q", objectName)
	}

	name, err := PropertyName(projection.Field)
	if err != nil {
		return nil, err
	}

	property, ok := objectSchema.Properties[name]
	if !ok {
		// New properties cannot be created since we do not request the
		// required scopes.
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      fmt.Sprintf("A property for this field does not exist: %q", name),
			FoldedField: name,
		}, nil
	}

	if projection.IsPrimaryKey && isNumberString(projection) {
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      "Strings with format: number are not supported as the primary key",
			FoldedField: name,
		}, nil
	}

	// The Record ID is read-only, it can't be written but in update only mode
	// it can be used to match existing records.
	if projection.IsPrimaryKey && name == RecordIDProperty {
		if updateOnly {
			return recordIDKeyConstraint(projection, name, keys), nil
		}
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      "The Record ID is read-only, enable Update Only on the binding to match existing records by Record ID",
			FoldedField: name,
		}, nil
	}

	if property.ModificationMetadata.ReadOnlyValue {
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      "The existing property for this field is read-only",
			FoldedField: name,
		}, nil
	}

	var fieldConfig FieldConfig
	if raw := binding.FieldConfigJsonMap[projection.Field]; raw != nil {
		if err := boilerplate.UnmarshalStrict(raw, &fieldConfig); err != nil {
			return nil, fmt.Errorf("parsing field config json: %w", err)
		}
	}

	mappedField, err := NewMappedField(projection, fieldConfig)
	if err != nil {
		return nil, err
	}
	if !mappedField.Compatible(property) {
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      fmt.Sprintf("The existing property for this field has an incompatible type: %q", property.Type),
			FoldedField: name,
		}, nil
	}

	switch {
	case projection.IsPrimaryKey:
		if slices.Contains(projection.Inference.Types, "numeric") {
			return &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
				Reason:      "Numeric types are not supported as the primary key",
				FoldedField: name,
			}, nil
		}

		if len(keys) != 0 {
			return &pm.Response_Validated_Constraint{
				Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
				Reason:      "Only one key field may be selected for record matching",
				FoldedField: name,
			}, nil
		}

		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
			Reason:      "One collections key field is required",
			FoldedField: name,
		}, nil
	case projection.IsRootDocumentProjection():
		// You can optionally store the root document but note it isn't used
		// for loads.
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
			Reason:      "The root document can be materialized",
			FoldedField: name,
		}, nil
	case slices.Contains(coreMetadata, projection.Field):
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
			Reason:      "Core metadata should usually be materialized",
			FoldedField: name,
		}, nil
	default:
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_OPTIONAL,
			Reason:      "This field is able to be materialized",
			FoldedField: name,
		}, nil
	}
}

// isNumberString is true if the field is a string holding a number, which is
// mapped to a number property and may be fractional.
func isNumberString(projection pf.Projection) bool {
	types := slices.DeleteFunc(slices.Clone(projection.Inference.Types), func(s string) bool { return s == "null" })
	return slices.Equal(types, []string{"string"}) &&
		projection.Inference.String_ != nil &&
		projection.Inference.String_.Format == "number"
}

// recordIDKeyConstraint is the constraint for a key field matching records by
// their Record ID, which is only possible in update only mode.
func recordIDKeyConstraint(projection pf.Projection, name string, keys []string) *pm.Response_Validated_Constraint {
	if len(keys) != 0 {
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      "Only one key field may be selected for record matching",
			FoldedField: name,
		}
	}

	types := slices.DeleteFunc(slices.Clone(projection.Inference.Types), func(s string) bool { return s == "null" })
	if !slices.Equal(types, []string{"integer"}) && !slices.Equal(types, []string{"string"}) {
		return &pm.Response_Validated_Constraint{
			Type:        pm.Response_Validated_Constraint_FIELD_FORBIDDEN,
			Reason:      "The Record ID can only be matched by an integer or string field",
			FoldedField: name,
		}
	}

	return &pm.Response_Validated_Constraint{
		Type:        pm.Response_Validated_Constraint_FIELD_REQUIRED,
		Reason:      "The Record ID is used to match existing records",
		FoldedField: name,
	}
}
