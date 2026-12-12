package connector

import (
	"encoding/json"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestParsePartitionBy(t *testing.T) {
	for _, tt := range []struct {
		expr string
		want string
	}{
		{"", ""},
		{"  ", ""},
		{"region", "region"},
		{"days(created_at)", "days(created_at)"},
		{"DAY(created_at)", "days(created_at)"},
		{"years(ts), months(ts), days(ts)", "years(ts), months(ts), days(ts)"},
		{"hours( ts )", "hours(ts)"},
		{"bucket(16, id), truncate(4,name)", "bucket(16, id), truncate(4, name)"},
		{"bucket(2147483647, id)", "bucket(2147483647, id)"},
		{"_meta/op", "_meta/op"},
		{"`plain`", "plain"},
		{"days(`event time`)", "days(`event time`)"},
		{"`a,b`, `x``y`", "`a,b`, `x``y`"},
	} {
		t.Run(tt.expr, func(t *testing.T) {
			spec, err := parsePartitionBy(tt.expr)
			require.NoError(t, err)
			require.Equal(t, tt.want, spec.String())
			again, err := parsePartitionBy(spec.String())
			require.NoError(t, err)
			require.Equal(t, spec, again)
		})
	}

	for _, expr := range []string{
		"days(ts",
		"days(ts))",
		"days()",
		"days(a, b)",
		"bucket(id)",
		"bucket(0, id)",
		"bucket(x, id)",
		"bucket(2147483648, id)",
		"truncate(9223372036854775807, name)",
		"bucket(`16`, id)",
		"truncate(4 id)",
		"week(ts)",
		"a,",
		",a",
		"a b",
		"`unterminated",
		"``",
		"days(ts), days(ts)",
		// A quoted name is never a transform, so its '(' is out of place.
		"`days`(ts)",
	} {
		t.Run("invalid "+expr, func(t *testing.T) {
			_, err := parsePartitionBy(expr)
			require.Error(t, err)
		})
	}
}

func TestBuildPartitionFields(t *testing.T) {
	sch := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.StringType{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "created_at", Type: iceberg.TimestampTzType{}, Required: true},
		iceberg.NestedField{ID: 3, Name: "day", Type: iceberg.DateType{}},
		iceberg.NestedField{ID: 4, Name: "score", Type: iceberg.Float64Type{}},
		iceberg.NestedField{ID: 5, Name: "doc", Type: iceberg.VariantType{}},
	)
	// The Flow field names differ from the column names, as under a
	// field_name_case setting.
	columnOf := func(field string) (string, bool) {
		cols := map[string]string{"ID": "id", "CreatedAt": "created_at", "Day": "day", "Score": "score", "Doc": "doc"}
		c, ok := cols[field]
		return c, ok
	}

	spec, err := parsePartitionBy("days(CreatedAt), bucket(16, ID), Day, truncate(4, ID)")
	require.NoError(t, err)
	got, err := buildPartitionFields(spec, sch, columnOf)
	require.NoError(t, err)
	require.Equal(t, []catalog.PartitionField{
		{Name: "created_at_day", Transform: "day", SourceID: 2, FieldID: 1000},
		{Name: "id_bucket_16", Transform: "bucket[16]", SourceID: 1, FieldID: 1001},
		{Name: "day_identity", Transform: "identity", SourceID: 3, FieldID: 1002},
		{Name: "id_trunc_4", Transform: "truncate[4]", SourceID: 1, FieldID: 1003},
	}, got)

	// A field whose name is a column's takes its field ID as a suffix.
	withColumn := iceberg.NewSchema(0, append(sch.Fields(), iceberg.NestedField{ID: 6, Name: "created_at_day", Type: iceberg.DateType{}})...)
	spec, err = parsePartitionBy("days(CreatedAt)")
	require.NoError(t, err)
	got, err = buildPartitionFields(spec, withColumn, func(field string) (string, bool) { return map[string]string{"CreatedAt": "created_at"}[field], true })
	require.NoError(t, err)
	require.Equal(t, []catalog.PartitionField{{Name: "created_at_day_1000", Transform: "day", SourceID: 2, FieldID: 1000}}, got)

	for expr, msg := range map[string]string{
		"days(Missing)":          "not a selected field",
		"hours(Day)":             "cannot apply hour",
		"truncate(2, Day)":       "cannot apply truncate[2]",
		"days(ID)":               "cannot apply day",
		"bucket(4, Score)":       "cannot apply bucket[4]",
		"Doc":                    "cannot apply identity",
		"truncate(3, CreatedAt)": "cannot apply truncate[3]",
	} {
		spec, err := parsePartitionBy(expr)
		require.NoError(t, err)
		_, err = buildPartitionFields(spec, sch, columnOf)
		require.ErrorContains(t, err, msg, expr)
	}
}

func TestConstrainPartitionFields(t *testing.T) {
	binding := func(partitionBy string, backfill uint32) *pm.Request_Validate_Binding {
		b, err := json.Marshal(resource{Table: "t", PartitionBy: partitionBy})
		require.NoError(t, err)
		return &pm.Request_Validate_Binding{
			ResourceConfigJson: b,
			Backfill:           backfill,
			FieldConfigJsonMap: map[string]json.RawMessage{"cast": json.RawMessage(`{"castToString": true}`)},
		}
	}
	projection := func(field string, isKey bool, typ, format string) pf.Projection {
		p := pf.Projection{Field: field, Ptr: "/" + field, IsPrimaryKey: isKey, Inference: pf.Inference{Types: []string{typ}, Exists: pf.Inference_MUST}}
		if format != "" {
			p.Inference.String_ = &pf.Inference_String{Format: format}
		}
		return p
	}
	// The projections are sorted by field, as a collection's are.
	collection := &pf.CollectionSpec{Name: "c", Projections: []pf.Projection{
		projection("_meta/op", false, "string", ""),
		projection("cast", false, "object", ""),
		projection("doc", false, "object", ""),
		projection("id", true, "string", ""),
		projection("nothing", false, "string", ""),
		projection("score", false, "number", ""),
		projection("ts", false, "string", "date-time"),
	}}
	// validated is a binding whose fields carry the constraints NewConstraint
	// gives a key, scalar values, a metadata field and a forbidden field.
	validated := func() *pm.Response_Validated_Binding {
		pc := func(field string, typ pm.Response_Validated_Constraint_Type) *pm.Response_Validated_ProjectionConstraint {
			return &pm.Response_Validated_ProjectionConstraint{Field: field, Constraint: &pm.Response_Validated_Constraint{Type: typ}}
		}
		return &pm.Response_Validated_Binding{
			ResourcePath: []string{"ns", "t"},
			ProjectionConstraints: []*pm.Response_Validated_ProjectionConstraint{
				pc("id", pm.Response_Validated_Constraint_LOCATION_REQUIRED),
				pc("ts", pm.Response_Validated_Constraint_LOCATION_RECOMMENDED),
				pc("score", pm.Response_Validated_Constraint_LOCATION_RECOMMENDED),
				pc("doc", pm.Response_Validated_Constraint_FIELD_OPTIONAL),
				pc("cast", pm.Response_Validated_Constraint_FIELD_OPTIONAL),
				pc("_meta/op", pm.Response_Validated_Constraint_FIELD_OPTIONAL),
				pc("nothing", pm.Response_Validated_Constraint_FIELD_FORBIDDEN),
			},
		}
	}
	constraintOf := func(v *pm.Response_Validated_Binding, field string) pm.Response_Validated_Constraint_Type {
		for _, pc := range v.ProjectionConstraints {
			if pc.Field == field {
				return pc.Constraint.Type
			}
		}
		t.Fatalf("no constraint for %s", field)
		return 0
	}
	lastSpec := func(partitionBy string, backfill uint32) *pf.MaterializationSpec {
		return &pf.MaterializationSpec{Bindings: []*pf.MaterializationSpec_Binding{{
			ResourceConfigJson: binding(partitionBy, 0).ResourceConfigJson,
			ResourcePath:       []string{"ns", "t"},
			Backfill:           backfill,
		}}}
	}
	constrain := func(b *pm.Request_Validate_Binding, last *pf.MaterializationSpec, v *pm.Response_Validated_Binding) error {
		return constrainPartitionFields(b, collection, last, v)
	}

	t.Run("new binding requires its partition fields", func(t *testing.T) {
		v := validated()
		require.NoError(t, constrain(binding("days(ts), bucket(4, id), _meta/op, cast", 0), nil, v))
		for _, f := range []string{"ts", "id", "_meta/op", "cast"} {
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, constraintOf(v, f), f)
		}
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, constraintOf(v, "nothing"))
	})

	for expr, msg := range map[string]string{
		"days(missing)":    `"missing" is not a field`,
		"nothing":          `"nothing" cannot be materialized`,
		"days(id)":         "cannot apply day to field \"id\", whose column type is string",
		"bucket(4, score)": "cannot apply bucket[4] to field \"score\", whose column type is double",
		"doc":              `"doc", whose values are JSON documents`,
	} {
		t.Run("refuses "+expr, func(t *testing.T) {
			require.ErrorContains(t, constrain(binding(expr, 0), nil, validated()), msg)
			require.ErrorContains(t, constrain(binding(expr, 0), lastSpec("days(ts)", 0), validated()), msg)
		})
	}

	t.Run("changed", func(t *testing.T) {
		v := validated()
		require.NoError(t, constrain(binding("days(ts)", 0), lastSpec("months(ts)", 0), v))
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, constraintOf(v, "ts"))
		require.Equal(t, pm.Response_Validated_Constraint_LOCATION_REQUIRED, constraintOf(v, "id"))
	})

	t.Run("reformatted is unchanged", func(t *testing.T) {
		v := validated()
		require.NoError(t, constrain(binding("DAYS( ts )", 1), lastSpec("day(ts)", 1), v))
		require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, constraintOf(v, "ts"))
	})

	t.Run("unchanged with its field gone", func(t *testing.T) {
		require.NoError(t, constrain(binding("days(gone), nothing", 1), lastSpec("days(gone), nothing", 1), validated()))
	})

	t.Run("backfilled with its field gone", func(t *testing.T) {
		require.ErrorContains(t, constrain(binding("days(gone)", 2), lastSpec("days(gone)", 1), validated()), `"gone" is not a field`)
		require.ErrorContains(t, constrain(binding("nothing", 2), lastSpec("nothing", 1), validated()), `"nothing" cannot be materialized`)
	})
}

func TestEvolvesPartitionSpec(t *testing.T) {
	path := []string{"ns", "t"}
	binding := func(partitionBy string, backfill uint32) *pm.Request_Validate_Binding {
		b, err := json.Marshal(resource{Table: "t", PartitionBy: partitionBy})
		require.NoError(t, err)
		return &pm.Request_Validate_Binding{ResourceConfigJson: b, Backfill: backfill}
	}
	lastSpec := func(partitionBy string, backfill uint32) *pf.MaterializationSpec {
		return &pf.MaterializationSpec{Bindings: []*pf.MaterializationSpec_Binding{{
			ResourceConfigJson: binding(partitionBy, 0).ResourceConfigJson,
			ResourcePath:       path,
			Backfill:           backfill,
		}}}
	}
	for _, tt := range []struct {
		name string
		next *pm.Request_Validate_Binding
		last *pf.MaterializationSpec
		want bool
	}{
		{"new binding without partition_by", binding("", 0), nil, false},
		{"new binding with partition_by", binding("days(ts)", 0), nil, true},
		{"unchanged", binding("DAYS(ts)", 1), lastSpec("days(ts)", 1), false},
		{"changed", binding("hours(ts)", 1), lastSpec("days(ts)", 1), true},
		{"removed", binding("", 1), lastSpec("days(ts)", 1), true},
		{"changed with a backfill", binding("hours(ts)", 2), lastSpec("days(ts)", 1), false},
	} {
		got, err := evolvesPartitionSpec(tt.next, path, tt.last)
		require.NoError(t, err)
		require.Equal(t, tt.want, got, tt.name)
	}
}

func TestEvolvePartitionSpec(t *testing.T) {
	sch := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.StringType{}, Required: true},
		iceberg.NestedField{ID: 2, Name: "ts", Type: iceberg.TimestampTzType{}, Required: true},
	)
	day := iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "ts_day", Transform: iceberg.DayTransform{}}
	bucket := iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1001, Name: "id_bucket_4", Transform: iceberg.BucketTransform{NumBuckets: 4}}
	unpartitioned := iceberg.NewPartitionSpecID(0)
	spec1 := iceberg.NewPartitionSpecID(1, day)
	spec2 := iceberg.NewPartitionSpecID(2, day, bucket)
	fields := func(expr string) []catalog.PartitionField {
		spec, err := parsePartitionBy(expr)
		require.NoError(t, err)
		got, err := buildPartitionFields(spec, sch, func(f string) (string, bool) { return f, true })
		require.NoError(t, err)
		return got
	}
	asserts := func(defaultID, lastID int) []catalog.TableRequirement {
		return []catalog.TableRequirement{catalog.AssertDefaultSpecID(defaultID), catalog.AssertLastAssignedPartitionID(lastID)}
	}

	t.Run("partitions an unpartitioned table", func(t *testing.T) {
		reqs, upds := evolvePartitionSpec([]iceberg.PartitionSpec{unpartitioned}, 0, 999, fields("days(ts)"))
		require.Equal(t, asserts(0, 999), reqs)
		require.Equal(t, []catalog.TableUpdate{
			catalog.AddSpecUpdate(1, []catalog.PartitionField{{Name: "ts_day", Transform: "day", SourceID: 2, FieldID: 1000}}),
			catalog.SetDefaultSpecUpdate(-1),
		}, upds)
	})

	t.Run("unchanged", func(t *testing.T) {
		reqs, upds := evolvePartitionSpec([]iceberg.PartitionSpec{unpartitioned, spec1}, 1, 1000, fields("days(ts)"))
		require.Nil(t, reqs)
		require.Nil(t, upds)
	})

	t.Run("adds a field and keeps the existing one's ID", func(t *testing.T) {
		_, upds := evolvePartitionSpec([]iceberg.PartitionSpec{unpartitioned, spec1}, 1, 1000, fields("bucket(4, id), days(ts)"))
		require.Equal(t, []catalog.TableUpdate{
			catalog.AddSpecUpdate(2, []catalog.PartitionField{
				{Name: "id_bucket_4", Transform: "bucket[4]", SourceID: 1, FieldID: 1001},
				{Name: "ts_day", Transform: "day", SourceID: 2, FieldID: 1000},
			}),
			catalog.SetDefaultSpecUpdate(-1),
		}, upds)
	})

	t.Run("reuses an earlier spec", func(t *testing.T) {
		specs := []iceberg.PartitionSpec{unpartitioned, spec1, spec2}
		reqs, upds := evolvePartitionSpec(specs, 2, 1001, fields("days(ts)"))
		require.Equal(t, asserts(2, 1001), reqs)
		require.Equal(t, []catalog.TableUpdate{catalog.SetDefaultSpecUpdate(1)}, upds)

		_, upds = evolvePartitionSpec(specs, 2, 1001, nil)
		require.Equal(t, []catalog.TableUpdate{catalog.SetDefaultSpecUpdate(0)}, upds)
	})

	t.Run("renames a new field whose name an earlier spec uses", func(t *testing.T) {
		// The earlier spec's bucket field is on a column that a migration
		// has since replaced.
		replaced := iceberg.PartitionField{SourceIDs: []int{9}, FieldID: 1001, Name: "id_bucket_4", Transform: iceberg.BucketTransform{NumBuckets: 4}}
		specs := []iceberg.PartitionSpec{iceberg.NewPartitionSpecID(0, replaced)}
		_, upds := evolvePartitionSpec(specs, 0, 1001, fields("bucket(4, id)"))
		require.Equal(t, []catalog.TableUpdate{
			catalog.AddSpecUpdate(1, []catalog.PartitionField{{Name: "id_bucket_4_1002", Transform: "bucket[4]", SourceID: 1, FieldID: 1002}}),
			catalog.SetDefaultSpecUpdate(-1),
		}, upds)
	})

	t.Run("reuses a field's ID and name from an earlier spec", func(t *testing.T) {
		// The field was named by another writer, and the default spec has
		// dropped it.
		renamed := bucket
		renamed.Name = "id_b"
		specs := []iceberg.PartitionSpec{iceberg.NewPartitionSpecID(0, renamed), iceberg.NewPartitionSpecID(1, day)}
		_, upds := evolvePartitionSpec(specs, 1, 1001, fields("hours(ts), bucket(4, id)"))
		require.Equal(t, []catalog.TableUpdate{
			catalog.AddSpecUpdate(2, []catalog.PartitionField{
				{Name: "ts_hour", Transform: "hour", SourceID: 2, FieldID: 1002},
				{Name: "id_b", Transform: "bucket[4]", SourceID: 1, FieldID: 1001},
			}),
			catalog.SetDefaultSpecUpdate(-1),
		}, upds)
	})
}
