package boilerplate

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

type castFieldConfig struct {
	Cast bool `json:"cast"`
}

func (castFieldConfig) Validate() error              { return nil }
func (c castFieldConfig) CastToString() bool         { return c.Cast }
func (castFieldConfig) CastToStringProperty() string { return "cast" }

type columnType string

func (c columnType) String() string                  { return string(c) }
func (c columnType) Compatible(e ExistingField) bool { return e.Type == string(c) }
func (c columnType) CanMigrate(e ExistingField) bool {
	return (e.Type == "boolean" && c == "json") || (e.Type == "long" && (c == "json" || c == "double"))
}

// columnMaterializer maps fields to column types by their FlatType, and
// records the bindings it is given.
type columnMaterializer struct {
	*testMaterializer
	multipleType columnType

	created, updated, opened []columnBinding
}

type columnBinding = MappedBinding[testEndpointConfiger, testResourcer, columnType]

var _ Materializer[testEndpointConfiger, castFieldConfig, testResourcer, columnType] = (*columnMaterializer)(nil)

func (c *columnMaterializer) NewConstraint(pf.Projection, bool, castFieldConfig) pm.Response_Validated_Constraint {
	return pm.Response_Validated_Constraint{Type: pm.Response_Validated_Constraint_FIELD_OPTIONAL}
}

func (c *columnMaterializer) MapType(p Projection, fc castFieldConfig) (columnType, ElementConverter) {
	if fc.Cast && p.Inference.String_ != nil {
		// The request's collection must not be reachable from here.
		p.Inference.String_.Format = ""
	}
	switch p.FlatType.(type) {
	case FlatTypeString:
		return "string", nil
	case FlatTypeInteger, FlatTypeStringFormatInteger:
		return "long", nil
	case FlatTypeNumber, FlatTypeStringFormatNumber:
		return "double", nil
	case FlatTypeObject:
		return "json", nil
	default:
		return c.multipleType, nil
	}
}

func (c *columnMaterializer) CreateResource(_ context.Context, b columnBinding) (string, ActionApplyFn, error) {
	c.created = append(c.created, b)
	return "", nil, nil
}

func (c *columnMaterializer) UpdateResource(_ context.Context, _ []string, _ ExistingResource, u BindingUpdate[testEndpointConfiger, testResourcer, columnType]) (string, ActionApplyFn, error) {
	c.updated = append(c.updated, u.Binding)
	return "", nil, nil
}

func (c *columnMaterializer) NewTransactor(_ context.Context, _ pm.Request_Open, bindings []columnBinding, _ *m.BindingEvents) (m.Transactor, error) {
	c.opened = bindings
	return &testTransactor{}, nil
}

// TestFormattedNumericKeepsStringColumn checks that Validate, Apply and Open
// agree on the column type of a field that may hold formatted numerics, given
// the column that exists.
func TestFormattedNumericKeepsStringColumn(t *testing.T) {
	const field = "optionalVal1"
	ctx := context.Background()

	inference := func(format string, types ...string) pf.Inference {
		return pf.Inference{Types: types, Exists: pf.Inference_MAY, String_: &pf.Inference_String{Format: format}}
	}
	// load returns the base spec with field given an inference, along with the
	// destination's column of the given type.
	load := func(t *testing.T, inf pf.Inference, existing string) (*pf.MaterializationSpec, *InfoSchema) {
		spec := loadMaterializerSpec(t, "base.flow.proto")
		spec.Bindings[0].Collection.GetProjection(field).Inference = inf

		is := NewInfoSchema(
			func(p []string) []string { return p },
			func(s string) string { return s },
			func(s string) string { return s },
			false, false,
		)
		res := is.PushResource(spec.Bindings[0].ResourcePath...)
		for _, f := range spec.Bindings[0].FieldSelection.AllFields() {
			typ := "string"
			if f == field {
				typ = existing
			} else if f == "optionalVal2" {
				typ = "long"
			} else if f == "flow_document" {
				typ = "json"
			}
			res.PushField(ExistingField{Name: f, Type: typ, Nullable: true})
		}
		return spec, is
	}
	mapped := func(t *testing.T, b columnBinding) MappedProjection[columnType] {
		for _, p := range b.SelectedProjections() {
			if p.Field == field {
				return p
			}
		}
		t.Fatalf("field %q is not selected", field)
		return MappedProjection[columnType]{}
	}
	open := func(t *testing.T, mat *columnMaterializer, spec *pf.MaterializationSpec) {
		_, _, _, err := RunNewTransactor(ctx, pm.Request_Open{
			Materialization: spec,
			Version:         "v",
			Range:           &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		}, nil, mat.new)
		require.NoError(t, err)
	}

	for _, tt := range []struct {
		name         string
		inf          pf.Inference
		existing     string
		multipleType columnType
		want         columnType // Empty if incompatible.
	}{
		{"integer or number string", inference("number", "integer", "string"), "string", "string", "string"},
		{"number or number string", inference("number", "number", "string"), "string", "string", "string"},
		{"nullable", inference("number", "null", "number", "string"), "string", "string", "string"},
		{"number string", inference("number", "string"), "string", "json", "string"},
		{"integer string", inference("integer", "string"), "string", "json", "string"},
		{"integer or integer string", inference("integer", "integer", "string"), "string", "json", "string"},
		{"cast when multiple types aren't strings", inference("number", "number", "string"), "string", "json", "string"},
		{"existing JSON column", inference("number", "integer", "string"), "json", "json", "json"},
		{"existing JSON column after widening", inference("number", "number", "string"), "json", "json", "json"},
		{"existing numeric column", inference("number", "integer", "string"), "double", "string", "double"},
		{"existing column of another type", inference("number", "number", "string"), "boolean", "string", ""},
		{"existing column that migrated before", inference("number", "integer", "string"), "boolean", "json", "json"},
		{"integers migrate without losing precision", inference("number", "integer", "string"), "long", "json", "json"},
		{"integers migrate to numbers", inference("number", "number", "string"), "long", "json", "double"},
		{"existing numeric column with proposed string", inference("", "string"), "double", "string", ""},
		{"existing numeric column with proposed multiple", inference("", "number", "string"), "double", "string", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec, is := load(t, tt.inf, tt.existing)
			mat := &columnMaterializer{testMaterializer: &testMaterializer{calls: &testCalls{}, is: is}, multipleType: tt.multipleType}

			adapter := &constrainterAdapter[testEndpointConfiger, castFieldConfig, testResourcer, columnType]{m: mat}
			existing := is.GetResource(spec.Bindings[0].ResourcePath).GetField(field)
			compatible, err := adapter.Compatible(*existing, spec.Bindings[0].Collection.GetProjection(field), nil)
			require.NoError(t, err)
			require.Equal(t, tt.want != "", compatible)
			if tt.want == "" {
				return
			}

			_, err = RunApply(ctx, &pm.Request_Apply{
				Materialization: spec, Version: "v2", LastMaterialization: spec, LastVersion: "v1",
			}, mat.new)
			require.NoError(t, err)
			require.Len(t, mat.updated, 1)
			require.Equal(t, tt.want, mapped(t, mat.updated[0]).Mapped)

			open(t, mat, spec)
			require.Len(t, mat.opened, 1)
			require.Equal(t, tt.want, mapped(t, mat.opened[0]).Mapped)

			// The binding's own collection and field config map to the same type.
			b := mat.opened[0]
			var fc castFieldConfig
			if raw := b.FieldSelection.FieldConfigJsonMap[field]; raw != nil {
				require.NoError(t, json.Unmarshal(raw, &fc))
			}
			remapped, _ := mat.MapType(MapProjection(*b.Collection.GetProjection(field), fc), fc)
			require.Equal(t, tt.want, remapped)

			// The request's spec is left alone.
			require.Equal(t, tt.inf, spec.Bindings[0].Collection.GetProjection(field).Inference)
			require.Empty(t, spec.Bindings[0].FieldSelection.FieldConfigJsonMap)
		})
	}

	t.Run("bindings of one collection", func(t *testing.T) {
		inf := inference("integer", "integer", "string")
		spec, is := load(t, inf, "string")
		second := *spec.Bindings[0]
		second.ResourcePath = []string{"key_value_2"}
		second.StateKey = "key_value_2"
		spec.Bindings = append(spec.Bindings, &second)
		res := is.PushResource(second.ResourcePath...)
		for _, f := range is.GetResource(spec.Bindings[0].ResourcePath).AllFields() {
			if f.Name == field {
				f.Type = "long"
			}
			res.PushField(f)
		}

		mat := &columnMaterializer{testMaterializer: &testMaterializer{calls: &testCalls{}, is: is}, multipleType: "json"}
		open(t, mat, indirectSpec(spec))
		require.Len(t, mat.opened, 2)
		require.Equal(t, columnType("string"), mapped(t, mat.opened[0]).Mapped)
		require.Equal(t, columnType("long"), mapped(t, mat.opened[1]).Mapped)
	})

	t.Run("no lookup without column types", func(t *testing.T) {
		spec, is := load(t, inference("number", "integer", "string"), "string")
		mat := &columnMaterializer{testMaterializer: &testMaterializer{calls: &testCalls{}, is: is, cfg: MaterializeCfg{NoColumnTypes: true}}, multipleType: "string"}
		open(t, mat, spec)
		require.Equal(t, columnType("double"), mapped(t, mat.opened[0]).Mapped)
	})

	for _, inf := range []pf.Inference{
		inference("number", "integer", "string"),
		inference("number", "number", "string"),
	} {
		t.Run("new table is numeric", func(t *testing.T) {
			spec, _ := load(t, inf, "string")
			is := NewInfoSchema(func(p []string) []string { return p }, func(s string) string { return s }, func(s string) string { return s }, false, false)
			mat := &columnMaterializer{testMaterializer: &testMaterializer{calls: &testCalls{}, is: is}, multipleType: "string"}
			_, err := RunApply(ctx, &pm.Request_Apply{Materialization: spec, Version: "v1"}, mat.new)
			require.NoError(t, err)
			require.Len(t, mat.created, 1)
			require.Equal(t, columnType("double"), mapped(t, mat.created[0]).Mapped)
		})

		for _, tt := range []struct {
			name     string
			flags    string
			cfg      MaterializeCfg
			recreate bool
		}{
			{name: "backfill truncates and keeps the string column"},
			{name: "backfill retaining data keeps the string column", flags: "retain_existing_data_on_backfill"},
			{name: "backfill that always drops tables is numeric", flags: "always_drop_tables_on_backfill", recreate: true},
			{name: "backfill that can't truncate is numeric", cfg: MaterializeCfg{NoTruncateResources: true}, recreate: true},
		} {
			t.Run(tt.name, func(t *testing.T) {
				spec, is := load(t, inf, "string")
				next, _ := load(t, inf, "string")
				next.Bindings[0].Backfill++
				if tt.flags != "" {
					next.ConfigJson = json.RawMessage(`{"config":{"advanced":{"feature_flags":"` + tt.flags + `"}}}`)
				}
				mat := &columnMaterializer{testMaterializer: &testMaterializer{calls: &testCalls{}, is: is, cfg: tt.cfg}, multipleType: "string"}
				_, err := RunApply(ctx, &pm.Request_Apply{
					Materialization: next, Version: "v2", LastMaterialization: spec, LastVersion: "v1",
				}, mat.new)
				require.NoError(t, err)
				if tt.recreate {
					require.Len(t, mat.created, 1)
					require.Equal(t, columnType("double"), mapped(t, mat.created[0]).Mapped)
				} else {
					require.Empty(t, mat.created)
					require.Len(t, mat.updated, 1)
					require.Equal(t, columnType("string"), mapped(t, mat.updated[0]).Mapped)
				}
			})
		}
	}
}

func (c *columnMaterializer) new(context.Context, string, testEndpointConfiger, map[string]bool) (Materializer[testEndpointConfiger, castFieldConfig, testResourcer, columnType], error) {
	return c, nil
}
