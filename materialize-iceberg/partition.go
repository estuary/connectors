package connector

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
)

// partitionField is one field of a partition_by expression: a Flow field
// and the Iceberg transform applied to it.
type partitionField struct {
	Field string
	// Transform is Iceberg's name for the transform: identity, year, month,
	// day, hour, bucket[N] or truncate[W].
	Transform string
}

// partitionSpec is a parsed partition_by expression, in partition order.
type partitionSpec []partitionField

func (s partitionSpec) String() string {
	var parts []string
	for _, f := range s {
		parts = append(parts, f.String())
	}
	return strings.Join(parts, ", ")
}

func (f partitionField) String() string {
	field := f.Field
	if strings.ContainsAny(field, "(),`") || strings.ContainsFunc(field, unicode.IsSpace) {
		field = "`" + strings.ReplaceAll(field, "`", "``") + "`"
	}
	switch kind, width := transformKind(f.Transform); kind {
	case "identity":
		return field
	case "bucket", "truncate":
		return kind + "(" + width + ", " + field + ")"
	default:
		return kind + "s(" + field + ")"
	}
}

// parsePartitionBy parses a partition_by expression: a comma-separated list
// of items in Spark's PARTITIONED BY syntax, where an item is a field name,
// years|months|days|hours(field) or their singular forms,
// bucket(N, field), or truncate(W, field). A field name containing any of
// "(),`" or whitespace is quoted in backticks, with a backtick written as
// two.
func parsePartitionBy(expr string) (partitionSpec, error) {
	toks, err := tokenizePartitionBy(expr)
	if err != nil {
		return nil, err
	}

	var spec partitionSpec
	seen := map[partitionField]bool{}
	for len(toks) > 0 {
		var f partitionField
		if f, toks, err = parsePartitionItem(toks); err != nil {
			return nil, err
		} else if seen[f] {
			return nil, fmt.Errorf("partition_by lists %s(%s) more than once", f.Transform, f.Field)
		}
		seen[f] = true
		spec = append(spec, f)

		if len(toks) == 0 {
			break
		} else if toks[0].text != "," || toks[0].quoted {
			return nil, fmt.Errorf("partition_by: expected ',' before %q", toks[0].text)
		}
		toks = toks[1:]
		if len(toks) == 0 {
			return nil, fmt.Errorf("partition_by ends with ','")
		}
	}
	return spec, nil
}

type partitionToken struct {
	text   string
	quoted bool
}

func (t partitionToken) is(punct string) bool { return !t.quoted && t.text == punct }

func tokenizePartitionBy(expr string) ([]partitionToken, error) {
	var toks []partitionToken
	rs := []rune(expr)
	for i := 0; i < len(rs); {
		switch r := rs[i]; {
		case unicode.IsSpace(r):
			i++
		case r == '(' || r == ')' || r == ',':
			toks = append(toks, partitionToken{text: string(r)})
			i++
		case r == '`':
			var b strings.Builder
			for i++; ; i++ {
				if i == len(rs) {
					return nil, fmt.Errorf("partition_by has an unterminated backtick")
				} else if rs[i] == '`' && i+1 < len(rs) && rs[i+1] == '`' {
					b.WriteRune('`')
					i++
				} else if rs[i] == '`' {
					i++
					break
				} else {
					b.WriteRune(rs[i])
				}
			}
			if b.Len() == 0 {
				return nil, fmt.Errorf("partition_by has an empty quoted field name")
			}
			toks = append(toks, partitionToken{text: b.String(), quoted: true})
		default:
			start := i
			for i < len(rs) && !unicode.IsSpace(rs[i]) && !strings.ContainsRune("(),`", rs[i]) {
				i++
			}
			toks = append(toks, partitionToken{text: string(rs[start:i])})
		}
	}
	return toks, nil
}

// parsePartitionItem parses one item from the front of toks and returns the
// tokens after it.
func parsePartitionItem(toks []partitionToken) (partitionField, []partitionToken, error) {
	head := toks[0]
	if head.is("(") || head.is(")") || head.is(",") {
		return partitionField{}, nil, fmt.Errorf("partition_by: expected a field name or transform, got %q", head.text)
	} else if head.quoted || len(toks) == 1 || !toks[1].is("(") {
		return partitionField{Field: head.text, Transform: "identity"}, toks[1:], nil
	}

	// The item is a transform: collect its arguments up to the ')'.
	var args []partitionToken
	rest := toks[2:]
	for {
		if len(rest) == 0 {
			return partitionField{}, nil, fmt.Errorf("partition_by: %s( is missing its ')'", head.text)
		} else if rest[0].is(")") {
			rest = rest[1:]
			break
		} else if rest[0].is("(") {
			return partitionField{}, nil, fmt.Errorf("partition_by: unexpected '(' in the arguments of %s", head.text)
		}
		args = append(args, rest[0])
		rest = rest[1:]
	}

	fn := strings.ToLower(head.text)
	switch fn {
	case "year", "years", "month", "months", "day", "days", "hour", "hours":
		if len(args) != 1 || args[0].is(",") {
			return partitionField{}, nil, fmt.Errorf("partition_by: %s takes one field, as in %s(field)", head.text, fn)
		}
		return partitionField{Field: args[0].text, Transform: strings.TrimSuffix(fn, "s")}, rest, nil
	case "bucket", "truncate":
		if len(args) != 3 || !args[1].is(",") || args[0].quoted || args[2].is(",") {
			return partitionField{}, nil, fmt.Errorf("partition_by: %s takes a width and a field, as in %s(16, field)", head.text, fn)
		}
		// Iceberg defines the width as a 32-bit int.
		n, err := strconv.ParseInt(args[0].text, 10, 32)
		if err != nil || n < 1 {
			return partitionField{}, nil, fmt.Errorf("partition_by: the width of %s must be an integer from 1 to %d, got %q", head.text, math.MaxInt32, args[0].text)
		}
		return partitionField{Field: args[2].text, Transform: fmt.Sprintf("%s[%d]", fn, n)}, rest, nil
	default:
		return partitionField{}, nil, fmt.Errorf("partition_by: unknown transform %q; use years, months, days, hours, bucket or truncate", head.text)
	}
}

// partitionFieldName is the name of the partition field for a transform of
// a column, following Iceberg's own naming for an added partition field,
// except that an identity field is never named after its column. Iceberg
// refuses a spec with a field named after a column other than its source, so
// a column name in a spec would block a column of that name from replacing
// the source column.
func partitionFieldName(column, transform string) string {
	switch kind, width := transformKind(transform); kind {
	case "identity":
		return column + "_identity"
	case "bucket":
		return column + "_bucket_" + width
	case "truncate":
		return column + "_trunc_" + width
	default:
		return column + "_" + kind
	}
}

// transformKind splits a transform into its name and its width, if any.
func transformKind(transform string) (string, string) {
	kind, width, _ := strings.Cut(strings.TrimSuffix(transform, "]"), "[")
	return kind, width
}

// transformAccepts reports whether Iceberg allows the transform on a column
// of type t.
func transformAccepts(transform string, t iceberg.Type) bool {
	kind, _ := transformKind(transform)
	switch t.(type) {
	case iceberg.TimestampType, iceberg.TimestampTzType:
		return kind != "truncate"
	case iceberg.DateType:
		return kind != "truncate" && kind != "hour"
	case iceberg.Int32Type, iceberg.Int64Type, iceberg.DecimalType, iceberg.StringType, iceberg.BinaryType:
		return kind == "identity" || kind == "bucket" || kind == "truncate"
	case iceberg.BooleanType, iceberg.Float32Type, iceberg.Float64Type:
		return kind == "identity"
	default:
		return false
	}
}

// buildPartitionFields resolves a spec against the schema of a table about
// to be created. columnOf maps a Flow field to its column, and reports false
// for a field that isn't selected.
func buildPartitionFields(spec partitionSpec, sch *iceberg.Schema, columnOf func(field string) (string, bool)) ([]catalog.PartitionField, error) {
	var out []catalog.PartitionField
	for i, f := range spec {
		column, ok := columnOf(f.Field)
		if !ok {
			return nil, fmt.Errorf("partition_by field %q is not a selected field", f.Field)
		}
		sf, ok := sch.FindFieldByName(column)
		if !ok {
			return nil, fmt.Errorf("partition_by field %q has no column %q in the table schema", f.Field, column)
		} else if !transformAccepts(f.Transform, sf.Type) {
			return nil, fmt.Errorf("partition_by cannot apply %s to field %q, whose column type is %s", f.Transform, f.Field, sf.Type)
		}
		// Iceberg numbers partition fields from 1000.
		id := 1000 + i
		name := partitionFieldName(column, f.Transform)
		if _, ok := sch.FindFieldByName(name); ok {
			name = fmt.Sprintf("%s_%d", name, id)
		}
		out = append(out, catalog.PartitionField{
			Name:      name,
			Transform: f.Transform,
			SourceID:  sf.ID,
			FieldID:   id,
		})
	}
	return out, nil
}

// partitionByProperty is the table property holding the partition_by the
// connector last applied to the table, in its parsed form. A table without
// it has no partition_by applied.
const partitionByProperty = "estuary.partition-by"

// evolvePartitionSpec returns the requirements and updates that make a spec
// of the desired fields the default spec of a table that has specs, default
// spec defaultID, and last assigned partition field ID lastPartitionID. A
// field matching one of an earlier spec keeps that field's ID and name, as
// Iceberg requires, and a new field takes the next unassigned ID. A table
// whose specs already include the desired spec has it made the default
// again. It returns no updates if the desired spec is already the default.
func evolvePartitionSpec(specs []iceberg.PartitionSpec, defaultID, lastPartitionID int, desired []catalog.PartitionField) ([]catalog.TableRequirement, []catalog.TableUpdate) {
	next := lastPartitionID
	fields := make([]catalog.PartitionField, 0, len(desired))
	for _, d := range desired {
		f := d
		f.FieldID = 0
		for _, spec := range specs {
			for _, pf := range spec.Fields() {
				if f.FieldID == 0 && len(pf.SourceIDs) == 1 && pf.SourceIDs[0] == d.SourceID && pf.Transform.String() == d.Transform {
					f.FieldID, f.Name = pf.FieldID, pf.Name
				}
			}
		}
		if f.FieldID == 0 {
			next++
			f.FieldID = next
			if nameTaken(specs, f.Name) {
				f.Name = fmt.Sprintf("%s_%d", f.Name, f.FieldID)
			}
		}
		fields = append(fields, f)
	}

	reqs := []catalog.TableRequirement{
		catalog.AssertDefaultSpecID(defaultID),
		catalog.AssertLastAssignedPartitionID(lastPartitionID),
	}
	maxSpecID := 0
	for _, spec := range specs {
		maxSpecID = max(maxSpecID, spec.ID())
		if !specHasFields(spec, fields) {
			continue
		} else if spec.ID() == defaultID {
			return nil, nil
		}
		return reqs, []catalog.TableUpdate{catalog.SetDefaultSpecUpdate(spec.ID())}
	}
	return reqs, []catalog.TableUpdate{
		catalog.AddSpecUpdate(maxSpecID+1, fields),
		catalog.SetDefaultSpecUpdate(-1),
	}
}

// nameTaken reports whether a field of any of specs is named name. Iceberg
// requires a name to belong to one partition field ID across all of a
// table's specs.
func nameTaken(specs []iceberg.PartitionSpec, name string) bool {
	for _, spec := range specs {
		for _, f := range spec.Fields() {
			if f.Name == name {
				return true
			}
		}
	}
	return false
}

// specHasFields reports whether spec is exactly fields, in order.
func specHasFields(spec iceberg.PartitionSpec, fields []catalog.PartitionField) bool {
	if spec.NumFields() != len(fields) {
		return false
	}
	for i, f := range fields {
		pf := spec.Field(i)
		if pf.FieldID != f.FieldID || pf.Transform.String() != f.Transform || len(pf.SourceIDs) != 1 || pf.SourceIDs[0] != f.SourceID {
			return false
		}
	}
	return true
}

// partitionSources returns the IDs of the columns that any of a table's
// partition specs uses.
func partitionSources(md table.Metadata) []int {
	var out []int
	for _, spec := range md.PartitionSpecs() {
		for _, f := range spec.Fields() {
			out = append(out, f.SourceIDs...)
		}
	}
	return out
}
