package boilerplate

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// StringCaster is a FieldConfiger that can be made to report CastToString.
type StringCaster interface {
	// CastToStringProperty is the name of the boolean JSON property which sets
	// CastToString.
	CastToStringProperty() string
}

// stringMapping is a projection and field config that map a formatted numeric
// field to an existing column of strings or JSON.
type stringMapping struct {
	projection  pf.Projection
	fieldConfig json.RawMessage
}

// keepStringColumn returns an alternative mapping of p, a formatted numeric
// field, under which it is stored as strings or JSON in the existing column. It
// returns nil if p should use its own mapping, which is also the case if no
// mapping suits the column.
func keepStringColumn[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	materializer Materializer[EC, FC, RC, MT],
	p pf.Projection,
	rawFieldConfig json.RawMessage,
	existing ExistingField,
) (*stringMapping, error) {
	if _, ok := m.AsFormattedNumeric(&p); !ok {
		return nil, nil
	}

	// MapType may modify the string inference, so each mapping has a copy.
	newMapping := func(fieldConfig json.RawMessage) *stringMapping {
		sm := &stringMapping{projection: p, fieldConfig: fieldConfig}
		sm.projection.Inference.String_ = new(*p.Inference.String_)
		return sm
	}
	mapType := func(sm *stringMapping) (mt MT, fc FC, err error) {
		if len(sm.fieldConfig) > 0 {
			if err := UnmarshalStrict(sm.fieldConfig, &fc); err != nil {
				return mt, fc, fmt.Errorf("unmarshalling field config of %q: %w", p.Field, err)
			}
		}
		mt, _ = materializer.MapType(MapProjection(sm.projection, fc), fc)
		return mt, fc, nil
	}

	own, fc, err := mapType(newMapping(rawFieldConfig))
	if err != nil {
		return nil, err
	} else if fc.CastToString() || own.Compatible(existing) {
		return nil, nil
	}

	// The mapping of the field's types without regard for its format.
	unformatted := newMapping(rawFieldConfig)
	unformatted.projection.Inference.String_.Format = ""
	unformattedType, _, err := mapType(unformatted)
	if err != nil {
		return nil, err
	}

	// Converting an integer column to a floating point one can lose precision,
	// which converting it to strings or JSON does not.
	number := p.Inference.String_.Format == "number"
	if number && slices.Contains(p.Inference.Types, pf.JsonTypeInteger) &&
		(unformattedType.Compatible(existing) || unformattedType.CanMigrate(existing)) {
		return unformatted, nil
	} else if own.CanMigrate(existing) {
		return nil, nil
	}

	var cast *stringMapping
	if caster, ok := any(fc).(StringCaster); ok {
		castConfig, err := setJSONProperty(rawFieldConfig, caster.CastToStringProperty())
		if err != nil {
			return nil, fmt.Errorf("casting field %q to string: %w", p.Field, err)
		}
		cast = newMapping(castConfig)
		castType, _, err := mapType(cast)
		if err != nil {
			return nil, err
		} else if !castType.Compatible(existing) {
			cast = nil
		}
	}

	// If both mappings suit the column its strings may be JSON, with quotes, or
	// plain. JSON is likelier with "format: number", because a field of integers
	// and such strings has JSON columns in older tables.
	if unformattedType.Compatible(existing) && (number || cast == nil) {
		return unformatted, nil
	}
	return cast, nil
}

// keepStringColumns applies keepStringColumn to the selected fields of a
// binding, by replacing its collection's projections and its field configs.
func keepStringColumns[EC EndpointConfiger, FC FieldConfiger, RC Resourcer[RC, EC], MT MappedTyper](
	materializer Materializer[EC, FC, RC, MT],
	binding *pf.MaterializationSpec_Binding,
	existing ExistingResource,
) error {
	projections := slices.Clone(binding.Collection.Projections)
	fieldConfigs := maps.Clone(binding.FieldSelection.FieldConfigJsonMap)
	if fieldConfigs == nil {
		fieldConfigs = make(map[string]json.RawMessage)
	}

	selected := make(map[string]bool)
	for _, f := range binding.FieldSelection.AllFields() {
		selected[f] = true
	}

	var changed bool
	for i, p := range projections {
		if !selected[p.Field] {
			continue
		}
		column := existing.GetField(p.Field)
		if column == nil {
			continue
		}

		kept, err := keepStringColumn(materializer, p, fieldConfigs[p.Field], *column)
		if err != nil {
			return err
		} else if kept == nil {
			continue
		}

		changed = true
		projections[i] = kept.projection
		if len(kept.fieldConfig) > 0 {
			fieldConfigs[p.Field] = kept.fieldConfig
		}
	}

	if changed {
		binding.Collection.Projections = projections
		binding.FieldSelection.FieldConfigJsonMap = fieldConfigs
	}
	return nil
}

// selectsFormattedNumeric reports whether a selected field of the binding is a
// formatted numeric.
func selectsFormattedNumeric(binding *pf.MaterializationSpec_Binding, collection *pf.CollectionSpec) bool {
	if collection == nil {
		return false
	}
	return slices.ContainsFunc(binding.FieldSelection.AllFields(), func(f string) bool {
		_, ok := m.AsFormattedNumeric(collection.GetProjection(f))
		return ok
	})
}

// setJSONProperty returns the JSON object raw, which may be empty, with the
// named property set to true.
func setJSONProperty(raw json.RawMessage, name string) (json.RawMessage, error) {
	obj := make(map[string]json.RawMessage)
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, err
		}
	}
	obj[name] = json.RawMessage("true")
	return json.Marshal(obj)
}
