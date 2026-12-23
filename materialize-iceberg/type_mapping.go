package connector

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
)

type fieldConfig struct {
	CastToString_ bool `json:"castToString"`
	Nullable      bool `json:"nullable"`
}

func (fc fieldConfig) Validate() error { return nil }

func (fc fieldConfig) CastToString() bool { return fc.CastToString_ }

func (fc fieldConfig) CastToStringProperty() string { return "castToString" }

type mapped struct {
	type_ iceberg.Type
	// Name of the table column, which may be different than the Flow field
	// name, depending on the materialization configuration. This is exported so
	// it can be used in templates.
	Name string
	// Nullable overrides the field's inferred nullability, forcing it to be
	// nullable even if the collection schema says it's always present and
	// non-null. Primary key fields are always required regardless of this flag.
	Nullable bool
}

func (m mapped) isVariant() bool { return m.type_.Equals(iceberg.VariantType{}) }

func (m mapped) String() string {
	return m.type_.String()
}

func (m mapped) Compatible(existing boilerplate.ExistingField) bool {
	return strings.EqualFold(existing.Type, m.type_.String())
}

func (m mapped) CanMigrate(existing boilerplate.ExistingField) bool {
	return allowedMigrations.CanMigrate(existing.Type, m.type_)
}

var allowedMigrations = boilerplate.TypeMigrations[iceberg.Type]{
	"long":                      {iceberg.DecimalTypeOf(38, 0), iceberg.Float64Type{}},
	"decimal(38, 0)":            {iceberg.Float64Type{}},
	"string":                    {iceberg.BinaryType{}},
	boilerplate.AnyExistingType: {iceberg.StringType{}, iceberg.VariantType{}},
}

func jsonColumnType(variant bool) iceberg.Type {
	if variant {
		return iceberg.VariantType{}
	}
	return iceberg.StringType{}
}

var migrateFieldSuffix = "_flow_tmp"

func mapProjection(p boilerplate.Projection, translateField boilerplate.TranslateFieldFn, variantColumns bool) (mapped, boilerplate.ElementConverter) {
	var m mapped
	var converter boilerplate.ElementConverter

	m.Name = translateField(p.Field)
	useVariant := variantColumns && !p.IsPrimaryKey

	switch ft := p.FlatType.(type) {
	case boilerplate.FlatTypeArray:
		// Arrays are always JSON text (or variant): reading typed lists out
		// of the staged CSV files would need per-type parsing in the queries.
		m.type_ = jsonColumnType(useVariant)
	case boilerplate.FlatTypeBinary:
		m.type_ = iceberg.BinaryType{}
	case boilerplate.FlatTypeBoolean:
		m.type_ = iceberg.BooleanType{}
	case boilerplate.FlatTypeInteger:
		if ft.InferenceNumeric.Minimum < math.MinInt64 || ft.InferenceNumeric.Maximum > math.MaxInt64 {
			m.type_ = iceberg.DecimalTypeOf(38, 0)
		} else {
			m.type_ = iceberg.Int64Type{}
		}
	case boilerplate.FlatTypeMultiple:
		m.type_ = jsonColumnType(useVariant)
	case boilerplate.FlatTypeNumber:
		m.type_ = iceberg.Float64Type{}
	case boilerplate.FlatTypeObject:
		m.type_ = jsonColumnType(useVariant)
	case boilerplate.FlatTypeString:
		switch ft.InferenceString.Format {
		case "date":
			m.type_ = iceberg.DateType{}
		case "date-time":
			m.type_ = iceberg.TimestampTzType{}
		default:
			m.type_ = iceberg.StringType{}
		}
	case boilerplate.FlatTypeStringFormatInteger:
		if ft.InferenceString.MaxLength > 38 {
			m.type_ = iceberg.StringType{}
		} else {
			m.type_ = iceberg.DecimalTypeOf(38, 0)
		}
	case boilerplate.FlatTypeStringFormatNumber:
		m.type_ = iceberg.Float64Type{}
		converter = func(te tuple.TupleElement) (any, error) {
			if v, ok := te.(string); ok {
				if v == "Infinity" || v == "-Infinity" {
					return nil, nil
				}
			}
			return te, nil
		}
	default:
		panic(fmt.Sprintf("unhandled flat type: %T", p.FlatType))
	}

	if m.isVariant() {
		converter = variantConverter
	}

	return m, converter
}

func variantConverter(te tuple.TupleElement) (any, error) {
	if s, ok := te.(string); ok {
		return json.Marshal(s)
	}
	return te, nil
}

func computeSchemaForNewTable(res boilerplate.MappedBinding[config, resource, mapped]) *iceberg.Schema {
	var fields []iceberg.NestedField

	// In Iceberg terms, identifier fields are the "keys" of a table.
	identifierFields, lastId := appendProjectionsAsFields(&fields, res.Keys, 0, false)
	_, lastId = appendProjectionsAsFields(&fields, res.Values, lastId, false)
	if p := res.Document; p != nil {
		appendProjectionsAsFields(&fields, []boilerplate.MappedProjection[mapped]{*p}, lastId, false)
	}

	if res.DeltaUpdates {
		identifierFields = nil
	}

	return iceberg.NewSchemaWithIdentifiers(1, identifierFields, fields...)
}

// retiredColumnName is the name a migration gives a column it replaces but
// cannot drop. The column's ID makes the name unique.
func retiredColumnName(f iceberg.NestedField) string {
	return fmt.Sprintf("%s_flow_retired_%d", f.Name, f.ID)
}

// retire renames f out of the way of its replacement and makes it optional,
// so that rows written after the migration may omit it.
func retire(f iceberg.NestedField) iceberg.NestedField {
	f.Name = retiredColumnName(f)
	f.Required = false
	return f
}

// computeSchemaForUpdatedTable returns the schema of update applied to
// current. A column of current that update removes is retired instead if
// partitioned reports its ID, because a partition spec of the table uses it
// and Iceberg readers need every spec's columns.
func computeSchemaForUpdatedTable(
	currentHighestID int,
	current *iceberg.Schema,
	update boilerplate.BindingUpdate[config, resource, mapped],
	partitioned func(id int) bool,
) *iceberg.Schema {
	var nextFields []iceberg.NestedField
	for _, f := range current.Fields() {
		if slices.ContainsFunc(update.FieldsToMigrate, func(upd boilerplate.MigrateField[mapped]) bool {
			return f.Name == upd.From.Name+migrateFieldSuffix
		}) {
			// Prune columns from a prior failed migrations of this spec update.
			// This prevents rare cases where a prior migration column type is
			// incompatible with a source field that has undergone further
			// schema evolution before the migration could be applied.
			if partitioned(f.ID) {
				nextFields = append(nextFields, retire(f))
			}
			continue
		}

		if slices.ContainsFunc(update.NewlyNullableFields, func(field boilerplate.ExistingField) bool {
			return field.Name == f.Name
		}) {
			f.Required = false
		}

		nextFields = append(nextFields, f)
	}

	var tempMigrateProjections []boilerplate.MappedProjection[mapped]
	for _, f := range update.FieldsToMigrate {
		temp := f.To
		temp.Mapped.Name += migrateFieldSuffix
		tempMigrateProjections = append(tempMigrateProjections, temp)
	}

	// S3 Tables' REST catalog rejects an add-schema update that introduces a
	// brand-new required column, even with initial-default/write-default set.
	// Columns newly appended to an existing table - ordinary new projections
	// and migration temp columns alike - are therefore always created
	// optional, matching how materialize-sql treats newly-added columns as
	// nullable regardless of MustExist and only enforces required-ness at
	// fresh table creation.
	_, lastId := appendProjectionsAsFields(&nextFields, update.NewProjections, currentHighestID, true)
	appendProjectionsAsFields(&nextFields, tempMigrateProjections, lastId, true)

	return iceberg.NewSchemaWithIdentifiers(current.ID+1, current.IdentifierFieldIDs, nextFields...)
}

// computeSchemaForCompletedMigrations returns current with each migrated
// column replaced by its temporary column. A replaced column is retired
// instead of dropped if partitioned reports its ID.
func computeSchemaForCompletedMigrations(current *iceberg.Schema, fieldsToMigrate []boilerplate.MigrateField[mapped], partitioned func(id int) bool) *iceberg.Schema {
	fieldWasMigrated := func(f iceberg.NestedField) bool {
		return slices.ContainsFunc(fieldsToMigrate, func(field boilerplate.MigrateField[mapped]) bool {
			return f.Name == field.From.Name
		})
	}

	// Sanity checks that we don't remove a column without also renaming one to
	// its original name.
	var fieldsRemoved []string
	var fieldsRenamedTo []string

	var nextFields []iceberg.NestedField
	for _, f := range current.Fields() {
		if fieldWasMigrated(f) {
			fieldsRemoved = append(fieldsRemoved, f.Name)
			if partitioned(f.ID) {
				nextFields = append(nextFields, retire(f))
			}
			continue
		} else if migrationIdx := slices.IndexFunc(fieldsToMigrate, func(field boilerplate.MigrateField[mapped]) bool {
			return f.Name == field.To.Mapped.Name+migrateFieldSuffix
		}); migrationIdx != -1 {
			f.Name = fieldsToMigrate[migrationIdx].From.Name
			fieldsRenamedTo = append(fieldsRenamedTo, f.Name)
		}

		nextFields = append(nextFields, f)
	}

	slices.Sort(fieldsRemoved)
	slices.Sort(fieldsRenamedTo)
	if !slices.Equal(fieldsRemoved, fieldsRenamedTo) {
		panic(fmt.Sprintf("application error: fields removed and renamed to are not equal: %s vs %s", fieldsRemoved, fieldsRenamedTo))
	}

	return iceberg.NewSchemaWithIdentifiers(current.ID+1, current.IdentifierFieldIDs, nextFields...)
}

func appendProjectionsAsFields(dst *[]iceberg.NestedField, ps []boilerplate.MappedProjection[mapped], startID int, forceOptional bool) ([]int, int) {
	id := startID
	var ids []int

	for _, p := range ps {
		id += 1
		if m, ok := p.Mapped.type_.(*iceberg.ListType); ok {
			m.ElementID = id
			id += 1
		}

		required := !forceOptional && ((p.MustExist && !p.Mapped.Nullable) || p.IsPrimaryKey)

		*dst = append(*dst, iceberg.NestedField{
			ID:       id,
			Name:     p.Mapped.Name,
			Type:     p.Mapped.type_,
			Required: required,
			Doc:      strings.ReplaceAll(p.Comment, "\n", " - "), // Glue catalogs don't support newlines in field comments
		})
		ids = append(ids, id)
	}

	return ids, id
}

// publishedAtColumn returns the Values projection that holds each document's
// publication time, which is /_meta/uuid projected as a date-time. The error
// is a clause stating why no column qualifies, suited for an operator to act
// on.
func publishedAtColumn(mb *boilerplate.MappedBinding[config, resource, mapped]) (*boilerplate.MappedProjection[mapped], error) {
	var reason error
	for i := range mb.Values {
		var p = &mb.Values[i]
		if p.Ptr != "/_meta/uuid" {
			continue
		}
		var err = boilerplate.PublishedAtMismatch(&p.Projection.Projection)
		if err != nil {
			reason = err
			continue
		}
		return p, nil
	}
	if reason == nil {
		reason = boilerplate.ErrPublishedAtExcluded
	}
	return nil, reason
}

// metaOpColumn returns the Values projection that holds each document's
// operation type, which is /_meta/op projected as a string. The error is a
// clause stating why no column qualifies, suited for an operator to act on.
func metaOpColumn(mb *boilerplate.MappedBinding[config, resource, mapped]) (*boilerplate.MappedProjection[mapped], error) {
	var reason error
	for i := range mb.Values {
		var p = &mb.Values[i]
		if p.Ptr != "/_meta/op" {
			continue
		}
		if err := boilerplate.MetaOpMismatch(&p.Projection.Projection); err != nil {
			reason = err
			continue
		}
		return p, nil
	}
	if reason == nil {
		reason = boilerplate.ErrMetaOpExcluded
	}
	return nil, reason
}

// setupInferredDeletes returns the columns that inferred deletes of mb need:
// the publication time, and with soft deletes the /_meta/op column, which is
// nil with hard deletes. The error is a clause stating why the binding can't
// apply inferred deletes, suited for an operator to act on.
func setupInferredDeletes(mb *boilerplate.MappedBinding[config, resource, mapped], hardDelete bool) (published, op *boilerplate.MappedProjection[mapped], err error) {
	published, err = publishedAtColumn(mb)
	if err != nil {
		return nil, nil, err
	}
	if hardDelete {
		return published, nil, nil
	}
	op, err = metaOpColumn(mb)
	if err != nil {
		return nil, nil, err
	}
	return published, op, nil
}
