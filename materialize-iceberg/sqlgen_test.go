package connector

import (
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/bradleyjkemp/cupaloy"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

func TestTemplates(t *testing.T) {
	templates := parseTemplates()

	var snap strings.Builder

	makeProjection := func(field string) boilerplate.Projection {
		return boilerplate.Projection{
			Projection: pf.Projection{Field: field},
		}
	}

	keys := []boilerplate.MappedProjection[mapped]{
		{Projection: makeProjection("first-key"), Mapped: mapped{type_: iceberg.StringType{}, Name: "first-key"}},
		{Projection: makeProjection("second-key"), Mapped: mapped{type_: iceberg.BinaryType{}, Name: "second-key"}},
		{Projection: makeProjection("third-key"), Mapped: mapped{type_: iceberg.Int64Type{}, Name: "third-key"}},
	}

	values := []boilerplate.MappedProjection[mapped]{
		{Projection: makeProjection("first-val"), Mapped: mapped{type_: iceberg.StringType{}, Name: "first-val"}},
		{Projection: makeProjection("second-val"), Mapped: mapped{type_: iceberg.StringType{}, Name: "second-val"}},
		{Projection: makeProjection("third-val"), Mapped: mapped{type_: iceberg.BinaryType{}, Name: "third-val"}},
		{Projection: makeProjection("fourth-val"), Mapped: mapped{type_: iceberg.StringType{}, Name: "fourth-val"}},
	}

	doc := &boilerplate.MappedProjection[mapped]{Projection: makeProjection("flow_document"), Mapped: mapped{type_: iceberg.StringType{}, Name: "flow_document"}}

	input := templateInput{
		binding: binding{
			Idx: 0,
			Mapped: &boilerplate.MappedBinding[config, resource, mapped]{
				MaterializationSpec_Binding: pf.MaterializationSpec_Binding{
					ResourcePath: []string{"foo", "bar"},
				},
				Keys:     keys,
				Values:   values,
				Document: doc,
			},
		},
		Bounds: []mergeBound{
			{
				MappedProjection: keys[0],
				LiteralLower:     "1",
				LiteralUpper:     "10",
			},
			{
				MappedProjection: keys[1],
			},
			{
				MappedProjection: keys[2],
				LiteralLower:     "'aaaSomeString'",
				LiteralUpper:     "'zzzSomeString'",
			},
		},
	}

	mInput := migrateInput{
		ResourcePath: []string{"some", "table"},
		Migrations: []migrateColumn{
			{
				Name:       "long_to_decimal",
				FromType:   "long",
				TargetType: iceberg.DecimalTypeOf(38, 0),
			},
			{
				Name:       "datetime_to_string",
				FromType:   "timestamptz",
				TargetType: iceberg.StringType{},
			},
			{
				Name:       "binary_to_string",
				FromType:   "binary",
				TargetType: iceberg.StringType{},
			},
			{
				Name:       "string_to_variant",
				FromType:   "string",
				TargetType: iceberg.VariantType{},
			},
			{
				Name:       "variant_to_string",
				FromType:   "variant",
				TargetType: iceberg.StringType{},
			},
			{
				Name:       "binary_to_variant",
				FromType:   "binary",
				TargetType: iceberg.VariantType{},
			},
		},
	}

	// The same binding with variant columns: the merge view already yields
	// variant values for them, so only the document column's sentinel
	// comparison and the load's document output change.
	variantValues := []boilerplate.MappedProjection[mapped]{
		{Projection: makeProjection("first-val"), Mapped: mapped{type_: iceberg.VariantType{}, Name: "first-val"}},
		{Projection: makeProjection("second-val"), Mapped: mapped{type_: iceberg.VariantType{}, Name: "second-val"}},
		{Projection: makeProjection("third-val"), Mapped: mapped{type_: iceberg.BinaryType{}, Name: "third-val"}},
	}
	variantDoc := &boilerplate.MappedProjection[mapped]{Projection: makeProjection("flow_document"), Mapped: mapped{type_: iceberg.VariantType{}, Name: "flow_document"}}
	variantInput := templateInput{
		binding: binding{
			Idx: 1,
			Mapped: &boilerplate.MappedBinding[config, resource, mapped]{
				MaterializationSpec_Binding: pf.MaterializationSpec_Binding{
					ResourcePath: []string{"foo", "bar"},
				},
				Keys:     keys[:1],
				Values:   variantValues,
				Document: variantDoc,
			},
		},
		Bounds: []mergeBound{{MappedProjection: keys[0]}},
	}

	snap.WriteString("--- Begin load query ---\n")
	require.NoError(t, templates.loadQuery.Execute(&snap, input))
	snap.WriteString("--- End load query ---")

	snap.WriteString("\n\n")

	snap.WriteString("--- Begin merge query ---\n")
	require.NoError(t, templates.mergeQuery.Execute(&snap, input))
	snap.WriteString("--- End merge query ---")

	snap.WriteString("\n\n")

	inferredDeletesInp := inferredDeletesInput{
		binding:           input.binding,
		PublishedAtColumn: "flow_published_at",
		Boundary:          quoteLiteral(timestamptzLiteral(time.Date(2026, 9, 29, 12, 0, 0, 0, time.UTC))),
	}

	snap.WriteString("--- Begin inferred deletes query ---\n")
	require.NoError(t, templates.inferredDeletesQuery.Execute(&snap, inferredDeletesInp))
	snap.WriteString("--- End inferred deletes query ---")

	snap.WriteString("\n\n")

	inferredDeletesInp.MetaOpColumn = "_meta/op"
	snap.WriteString("--- Begin soft inferred deletes query ---\n")
	require.NoError(t, templates.inferredDeletesQuery.Execute(&snap, inferredDeletesInp))
	snap.WriteString("--- End soft inferred deletes query ---")

	snap.WriteString("\n\n")

	snap.WriteString("--- Begin migrate query ---\n")
	require.NoError(t, templates.migrateQuery.Execute(&snap, mInput))
	snap.WriteString("--- End migrate query ---")

	snap.WriteString("\n\n")

	snap.WriteString("--- Begin variant load query ---\n")
	require.NoError(t, templates.loadQuery.Execute(&snap, variantInput))
	snap.WriteString("--- End variant load query ---")

	snap.WriteString("\n\n")

	snap.WriteString("--- Begin variant merge query ---\n")
	require.NoError(t, templates.mergeQuery.Execute(&snap, variantInput))
	snap.WriteString("--- End variant merge query ---")

	cupaloy.SnapshotT(t, snap.String())

}
