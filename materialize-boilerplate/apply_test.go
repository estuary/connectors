package boilerplate

import (
	"embed"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

//go:generate ./testdata/generate-spec-proto.sh testdata/apply/base.flow.yaml
//go:generate ./testdata/generate-spec-proto.sh testdata/apply/remove-required.flow.yaml
//go:generate ./testdata/generate-spec-proto.sh testdata/apply/add-new-required.flow.yaml
//go:generate ./testdata/generate-spec-proto.sh testdata/apply/add-new-binding.flow.yaml
//go:generate ./testdata/generate-spec-proto.sh testdata/apply/replace-original-binding.flow.yaml
//go:generate ./testdata/generate-spec-proto.sh testdata/apply/make-nullable.flow.yaml

//go:embed testdata/apply/generated_specs
var applyFS embed.FS

func loadApplySpec(t *testing.T, path string) *pf.MaterializationSpec {
	t.Helper()

	specBytes, err := applyFS.ReadFile(filepath.Join("testdata/apply/generated_specs", path))
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(specBytes))

	return &spec
}

func TestComputeCommonUpdates(t *testing.T) {
	type testCase struct {
		name         string
		originalSpec *pf.MaterializationSpec
		newSpec      *pf.MaterializationSpec
		want         *computedUpdates
	}

	tests := []testCase{
		{
			name:         "new materialization",
			originalSpec: nil,
			newSpec:      loadApplySpec(t, "base.flow.proto"),
			want: &computedUpdates{
				newBindings:     []int{0},
				updatedBindings: map[int]updateBinding{},
			},
		},
		{
			name:         "remove required field",
			originalSpec: loadApplySpec(t, "base.flow.proto"),
			newSpec:      loadApplySpec(t, "remove-required.flow.proto"),
			want: &computedUpdates{
				updatedBindings: map[int]updateBinding{
					0: {
						newlyNullableFields: []ExistingField{{
							Name:               "requiredVal1_transformed",
							Nullable:           false,
							Type:               "string",
							CharacterMaxLength: 0,
							HasDefault:         false,
						}},
					},
				},
			},
		},
		{
			name:         "add required field",
			originalSpec: loadApplySpec(t, "base.flow.proto"),
			newSpec:      loadApplySpec(t, "add-new-required.flow.proto"),
			want: &computedUpdates{
				updatedBindings: map[int]updateBinding{
					0: {
						newProjections: []pf.Projection{{
							Ptr:   "/requiredVal2",
							Field: "requiredVal2",
							Inference: pf.Inference{
								Types:   []string{"string"},
								String_: &pf.Inference_String{},
								Exists:  pf.Inference_MUST,
							},
						}},
					},
				},
			},
		},
		{
			name:         "add binding",
			originalSpec: loadApplySpec(t, "base.flow.proto"),
			newSpec:      loadApplySpec(t, "add-new-binding.flow.proto"),
			want: &computedUpdates{
				newBindings:     []int{1},
				updatedBindings: map[int]updateBinding{0: {}},
			},
		},
		{
			name:         "replace binding",
			originalSpec: loadApplySpec(t, "base.flow.proto"),
			newSpec:      loadApplySpec(t, "replace-original-binding.flow.proto"),
			want: &computedUpdates{
				backfillBindings: []int{0},
				updatedBindings:  map[int]updateBinding{},
			},
		},
		{
			name:         "replace binding disabled -> enabled",
			originalSpec: specWithBindingsDisabled(loadApplySpec(t, "base.flow.proto")),
			newSpec:      loadApplySpec(t, "replace-original-binding.flow.proto"),
			want: &computedUpdates{
				backfillBindings: []int{0},
				updatedBindings:  map[int]updateBinding{},
			},
		},
		{
			name:         "field is newly nullable",
			originalSpec: loadApplySpec(t, "base.flow.proto"),
			newSpec:      loadApplySpec(t, "make-nullable.flow.proto"),
			want: &computedUpdates{
				updatedBindings: map[int]updateBinding{
					0: {
						newlyNullableFields: []ExistingField{{
							Name:               "requiredVal1_transformed",
							Nullable:           false,
							Type:               "string",
							CharacterMaxLength: 0,
							HasDefault:         false,
						}},
					},
				},
			},
		},
	}

	for _, tt := range tests {
		for _, form := range specForms {
			t.Run(tt.name+"/"+form.name, func(t *testing.T) {
				originalSpec, newSpec := form.last(tt.originalSpec), form.next(tt.newSpec)
				is := testInfoSchemaFromSpec(t, originalSpec, simpleTestTransform)
				got, err := computeCommonUpdates(originalSpec, newSpec, is)
				require.NoError(t, err)
				require.Equal(t, tt.want, got)
			})
		}
	}
}

// specForms are the combinations of inline and indirect form that a
// last-applied and a current spec may each arrive in.
var specForms = []struct {
	name       string
	last, next func(*pf.MaterializationSpec) *pf.MaterializationSpec
}{
	{"inline", inlineSpec, inlineSpec},
	{"indirect", indirectSpec, indirectSpec},
	{"inline last, indirect next", inlineSpec, indirectSpec},
	{"indirect last, inline next", indirectSpec, inlineSpec},
}

func inlineSpec(spec *pf.MaterializationSpec) *pf.MaterializationSpec { return spec }

// indirectSpec returns a copy of an inline spec in indirect form, where
// bindings of the same collection share one LinkedCollections entry.
func indirectSpec(spec *pf.MaterializationSpec) *pf.MaterializationSpec {
	if spec == nil {
		return nil
	}

	out := *spec
	indexOf := make(map[pf.Collection]uint32)
	convert := func(in []*pf.MaterializationSpec_Binding) []*pf.MaterializationSpec_Binding {
		var bindings []*pf.MaterializationSpec_Binding
		for _, b := range in {
			b := *b
			idx, ok := indexOf[b.Collection.Name]
			if !ok {
				idx = uint32(len(out.LinkedCollections))
				indexOf[b.Collection.Name] = idx
				out.LinkedCollections = append(out.LinkedCollections, b.Collection)
			}
			b.Collection = pf.CollectionSpec{}
			b.CollectionIndex = idx
			bindings = append(bindings, &b)
		}
		return bindings
	}
	out.Bindings = convert(spec.Bindings)
	out.InactiveBindings = convert(spec.InactiveBindings)

	return &out
}

// testInfoSchemaFromSpec constructs a mock InfoSchema from a spec that represents an existing table
// with all the fields from the field selection.
func testInfoSchemaFromSpec(t *testing.T, s *pf.MaterializationSpec, transform func(string) string) *InfoSchema {
	t.Helper()

	transformPath := func(in []string) []string {
		out := make([]string, 0, len(in))
		for _, p := range in {
			out = append(out, transform(p))
		}
		return out
	}

	is := NewInfoSchema(transformPath, transform, transform, false, false)

	if s == nil || len(s.Bindings)+len(s.InactiveBindings) == 0 {
		return is
	}

	for _, b := range append(s.Bindings, s.InactiveBindings...) {
		res := is.PushResource(transformPath(b.ResourcePath)...)
		for _, f := range b.FieldSelection.AllFields() {
			proj := *s.BindingCollection(b).GetProjection(f)

			res.PushField(ExistingField{
				Name:     transform(f),
				Nullable: proj.Inference.Exists != pf.Inference_MUST || slices.Contains(proj.Inference.Types, "null"),
				Type:     strings.Join(proj.Inference.Types, ","),
				CharacterMaxLength: func() int {
					if proj.Inference.String_ != nil {
						return int(proj.Inference.String_.MaxLength)
					}
					return 0
				}(),
			})
		}
	}

	return is
}

func simpleTestTransform(in string) string {
	return in + "_transformed"
}

func ambiguousTestTransform(in string) string {
	return strings.ToLower(in)
}
