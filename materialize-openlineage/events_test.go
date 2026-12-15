package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// specFrom parses a built spec whose model declares every binding it has, as
// the model of a task does until one of its bindings is removed.
func specFrom(t *testing.T, catalogType, buildID string, built any) *catalogSpec {
	t.Helper()
	return specWithModel(t, catalogType, buildID, built, modelOf(built))
}

func specWithModel(t *testing.T, catalogType, buildID string, built, model any) *catalogSpec {
	t.Helper()
	b, err := json.Marshal(built)
	require.NoError(t, err)
	m, err := json.Marshal(model)
	require.NoError(t, err)
	spec, err := parseCatalogSpec("test", &liveSpec{
		CatalogType: catalogType,
		LastBuildID: buildID,
		UpdatedAt:   "2026-08-01T00:00:00Z",
		Model:       m,
		BuiltSpec:   b,
	})
	require.NoError(t, err)
	return spec
}

// modelOf is the model a built spec would have come from: one binding for
// each of its bindings, active or not, carrying the resource path the control
// plane stamps on it.
func modelOf(built any) map[string]any {
	raw, _ := json.Marshal(built)
	var parsed struct {
		Bindings, InactiveBindings []struct {
			ResourcePath []string `json:"resourcePath"`
		}
	}
	_ = json.Unmarshal(raw, &parsed)
	bindings := []any{}
	for _, b := range append(parsed.Bindings, parsed.InactiveBindings...) {
		bindings = append(bindings, map[string]any{"resource": map[string]any{"_meta": map[string]any{"path": b.ResourcePath}}})
	}
	return map[string]any{"bindings": bindings}
}

// plainShape names datasets and columns as the OpenLineage naming spec does,
// which is what a destination with no spelling of its own would use.
func plainShape() eventShape {
	return eventShape{
		eventType: "COMPLETE",
		dataset:   func(r endpointRef) datasetID { return datasetID{Namespace: r.namespace, Name: r.name()} },
		column:    func(_ endpointRef, field string) string { return field },
		identity:  func(d datasetID) string { return d.Namespace + "\x00" + d.Name },
	}
}

// graphOf is the graph of one prefix's specs.
func graphOf(specs map[string]*catalogSpec, columnLevel bool) *catalogGraph {
	return buildGraph(prefixSpecs{specs: specs, columnLevel: columnLevel})
}

// testShape is Snowflake's shape, with datasets identified as they are named.
func testShape() eventShape { return snowflakeShape(plainShape().identity) }

func columnsOf(e edge) []string {
	var out []string
	for _, c := range e.Columns {
		out = append(out, c.Column)
	}
	return out
}

func ids(datasets []dataset) []string {
	var out []string
	for _, d := range datasets {
		out = append(out, d.Namespace+"|"+d.Name)
	}
	return out
}

// ordersBinding is a Snowflake materialization binding whose fields include
// names materialize-snowflake has to quote.
func ordersBinding(table string, backfill int) map[string]any {
	return map[string]any{
		"resourcePath": []string{table},
		"backfill":     backfill,
		"fieldSelection": map[string]any{
			"keys":   []string{"id"},
			"values": []string{"address/city", "flow_published_at", "order"},
		},
		"collection": map[string]any{
			"name": "acmeCo/prod/orders",
			"projections": []any{
				map[string]any{"field": "id", "ptr": "/id", "inference": map[string]any{"types": []string{"integer"}}},
				map[string]any{"field": "address/city", "ptr": "/address/city", "inference": map[string]any{"types": []string{"null", "string"}}},
				map[string]any{"field": "order", "ptr": "/order", "inference": map[string]any{"types": []string{"integer"}, "description": "Position in the queue."}},
				map[string]any{"field": "flow_published_at", "ptr": "/_meta/uuid", "inference": map[string]any{"types": []string{"string"}}},
				map[string]any{"field": "unselected", "ptr": "/unselected", "inference": map[string]any{"types": []string{"string"}}},
			},
		},
	}
}

func snowflakeMaterialization(bindings ...map[string]any) map[string]any {
	return map[string]any{
		"config": map[string]any{
			"image": "ghcr.io/estuary/materialize-snowflake:v4",
			// The real-world default: a host, and no account.
			"config": map[string]any{"host": "ab12345.snowflakecomputing.com", "database": "flow", "schema": "public"},
		},
		"bindings": bindings,
	}
}

// chainSpecs is hubspot -> companies -> (derivation) -> enriched -> Snowflake,
// with a second capture feeding the derivation's other input.
func chainSpecs(t *testing.T) map[string]*catalogSpec {
	return map[string]*catalogSpec{
		"acmeCo/prod/hubspot": specFrom(t, "capture", "b1", map[string]any{
			"config": map[string]any{"image": "ghcr.io/estuary/source-hubspot-native:v1"},
			"bindings": []any{map[string]any{
				"resourcePath": []string{"companies"},
				"collection":   map[string]any{"name": "acmeCo/prod/companies"},
			}},
		}),
		"acmeCo/prod/postgres": specFrom(t, "capture", "b1", map[string]any{
			"config": map[string]any{
				"image":  "ghcr.io/estuary/source-postgres:v3",
				"config": map[string]any{"address": "pg.example.com:5432", "database": "shop"},
			},
			// A paused capture still explains where its collection came from.
			"inactiveBindings": []any{map[string]any{
				"resourcePath": []string{"public", "regions"},
				"collection":   map[string]any{"name": "acmeCo/prod/regions"},
			}},
		}),
		"acmeCo/prod/enriched": specFrom(t, "collection", "b1", map[string]any{
			"derivation": map[string]any{"transforms": []any{
				map[string]any{"collection": map[string]any{"name": "acmeCo/prod/companies"}},
				map[string]any{"collection": map[string]any{"name": "acmeCo/prod/regions"}},
			}},
		}),
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(map[string]any{
			"resourcePath":   []string{"enriched"},
			"fieldSelection": map[string]any{"keys": []string{"id"}},
			"collection": map[string]any{
				"name":        "acmeCo/prod/enriched",
				"projections": []any{map[string]any{"field": "id", "ptr": "/id"}},
			},
		})),
	}
}

func TestEveryAncestorBecomesADirectInput(t *testing.T) {
	events := flattenedEvents(graphOf(chainSpecs(t), true), plainShape())
	require.Len(t, events, 1, "only the materialization binding is an event")

	ev := events[0]
	require.Equal(t, []string{
		"estuary|acmeCo/prod/enriched",
		"estuary|acmeCo/prod/companies",
		"estuary|acmeCo/prod/regions",
		"estuary-endpoint://source-hubspot-native|companies",
		"postgres://pg.example.com:5432|shop.public.regions",
	}, ids(ev.Inputs))
	require.Equal(t, []string{"snowflake://ab12345|flow.public.enriched"}, ids(ev.Outputs))

	// One edge per input, and column lineage only from the bound collection.
	require.Len(t, ev.edges, 5)
	require.Equal(t, []string{"id"}, columnsOf(ev.edges[0]))
	require.True(t, ev.edges[0].direct)
	require.Equal(t, datasetID{"snowflake://ab12345", "flow.public.enriched"}, ev.target)
	for _, e := range ev.edges[1:] {
		require.False(t, e.direct)
		require.Empty(t, e.Columns)
		require.Equal(t, datasetID{"snowflake://ab12345", "flow.public.enriched"}, e.Target)
	}
}

func TestAncestryWalkSurvivesACycle(t *testing.T) {
	g := graphOf(map[string]*catalogSpec{
		"acmeCo/a": specFrom(t, "collection", "b1", map[string]any{"derivation": map[string]any{
			"transforms": []any{map[string]any{"collection": map[string]any{"name": "acmeCo/b"}}},
		}}),
		"acmeCo/b": specFrom(t, "collection", "b1", map[string]any{"derivation": map[string]any{
			"transforms": []any{map[string]any{"collection": map[string]any{"name": "acmeCo/a"}}},
		}}),
	}, true)
	sources, collections := g.ancestors("acmeCo/a")
	require.Empty(t, sources)
	require.Equal(t, []string{"acmeCo/b"}, collections)
}

func TestBindingCollectionIndirectForm(t *testing.T) {
	spec := &builtSpec{
		LinkedCollections: []specCollection{{Name: "acmeCo/first"}, {Name: "acmeCo/second"}},
	}

	indirect := spec.bindingCollection(specBinding{CollectionIndex: 1})
	require.NotNil(t, indirect, "indirect form resolved to nothing")
	require.Equal(t, "acmeCo/second", indirect.Name)

	direct := spec.bindingCollection(specBinding{Collection: &specCollection{Name: "acmeCo/direct"}, CollectionIndex: 1})
	require.Equal(t, "acmeCo/direct", direct.Name)

	require.Nil(t, spec.bindingCollection(specBinding{CollectionIndex: 9}))
}

// Snowflake stores no lineage for a column whose name it cannot resolve, and
// says nothing about it.
func TestColumnsAreSpelledTheWayTheDestinationNamesThem(t *testing.T) {
	specs := map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0))),
	}
	events := flattenedEvents(graphOf(specs, true), testShape())
	require.Len(t, events, 1)
	out := events[0].Outputs[0]

	lineage := out.Facets["columnLineage"]["fields"].(map[string]any)
	require.ElementsMatch(t, []string{"id", `"address/city"`, `"order"`, "flow_published_at"}, keysOf(lineage))
	require.Equal(t, []string{`"address/city"`, `"order"`, "flow_published_at", "id"}, columnsOf(events[0].edges[0]))
	require.Equal(t, columnEdge{Field: "address/city", Column: `"address/city"`}, events[0].edges[0].Columns[0])

	// The input side keeps the collection's own field name.
	city := lineage[`"address/city"`].(map[string]any)["inputFields"].([]map[string]any)[0]
	require.Equal(t, "address/city", city["field"])
	require.Equal(t, "acmeCo/prod/orders", city["name"])
	require.Equal(t, flowNamespace, city["namespace"])
	// A field's name and location can differ.
	published := lineage["flow_published_at"].(map[string]any)["inputFields"].([]map[string]any)[0]
	require.Equal(t, "collection location /_meta/uuid", published["transformations"].([]map[string]any)[0]["description"])

	// The output's schema is the columns that were materialized, not every
	// projection of the collection.
	require.Equal(t, []schemaField{
		{Name: `"address/city"`, Type: "string", Description: "location: /address/city"},
		{Name: `"order"`, Type: "integer", Description: "Position in the queue."},
		{Name: "flow_published_at", Type: "string", Description: "location: /_meta/uuid"},
		{Name: "id", Type: "integer", Description: "location: /id"},
	}, out.Facets["schema"]["fields"])

	// The collection's schema is all of it, under its own names.
	in := events[0].Inputs[0].Facets["schema"]["fields"].([]schemaField)
	require.Len(t, in, 5)
	require.Equal(t, "address/city", in[0].Name)
}

func keysOf(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestColumnLineageCanBeSwitchedOff(t *testing.T) {
	specs := map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0))),
	}
	on := flattenedEvents(graphOf(specs, true), testShape())[0]
	off := flattenedEvents(graphOf(specs, false), testShape())[0]

	require.NotContains(t, off.Outputs[0].Facets, "columnLineage")
	require.Contains(t, off.Outputs[0].Facets, "schema")
	require.Empty(t, off.edges[0].Columns)
	require.NotEqual(t, on.digest(), off.digest(), "switching column lineage off must read as a change")
}

func TestFieldsWithNoProjectionAreNotedAndLeftOut(t *testing.T) {
	binding := ordersBinding("orders", 0)
	binding["fieldSelection"] = map[string]any{"keys": []string{"id"}, "values": []string{"ghost"}}
	g := graphOf(map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(binding)),
	}, true)
	require.Len(t, g.notes, 1)
	require.Contains(t, g.notes[0], "ghost")
	require.Equal(t, []string{"id"}, columnsOf(flattenedEvents(g, plainShape())[0].edges[0]))
}

// Each table is its own job, so that N tables are N edges.
func TestEachTableIsItsOwnEvent(t *testing.T) {
	disabled := ordersBinding("archived", 0)
	spec := snowflakeMaterialization(ordersBinding("orders", 0), ordersBinding("orders_copy", 0))
	spec["inactiveBindings"] = []any{disabled}

	events := flattenedEvents(graphOf(map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", spec),
	}, true), testShape())
	require.Len(t, events, 3)

	digests := map[[32]byte]bool{}
	for _, ev := range events {
		require.Len(t, ev.Outputs, 1)
		require.Equal(t, ev.target, ev.Outputs[0].id())
		require.Equal(t, "acmeCo/prod/to-sf:"+ev.Outputs[0].Name, ev.Job.Name)
		require.Equal(t, ev.Job.Name, ev.key)
		digests[ev.digest()] = true
	}
	require.Len(t, digests, 3, "tables shared a digest")

	// A disabled binding's table still holds what was written to it, so it
	// keeps its lineage, but is marked as one whose table may be gone.
	require.Equal(t, "flow.public.archived", events[0].Outputs[0].Name)
	require.False(t, events[0].active)
	require.True(t, events[1].active)
}

// The control plane keeps a removed binding in a built spec's inactive
// bindings, beside the disabled ones. Only the model tells them apart.
func TestARemovedBindingIsNotADisabledOne(t *testing.T) {
	spec := snowflakeMaterialization(ordersBinding("orders", 0))
	spec["inactiveBindings"] = []any{ordersBinding("paused", 0), ordersBinding("removed", 0)}
	model := map[string]any{"bindings": []any{
		map[string]any{"resource": map[string]any{"_meta": map[string]any{"path": []string{"orders"}}, "table": "orders"}},
		map[string]any{"resource": map[string]any{"_meta": map[string]any{"path": []string{"paused"}}, "table": "paused"}, "disable": true},
	}}

	parsed := specWithModel(t, "materialization", "b1", spec, model)
	require.Len(t, parsed.built.InactiveBindings, 1)
	require.Equal(t, []string{"paused"}, parsed.built.InactiveBindings[0].ResourcePath)

	events := flattenedEvents(graphOf(map[string]*catalogSpec{"acmeCo/prod/to-sf": parsed}, true), testShape())
	require.Len(t, events, 2)
	require.Equal(t, "flow.public.orders", events[0].target.Name)
	require.Equal(t, "flow.public.paused", events[1].target.Name)

	// A capture's removed binding stops explaining where its collection came
	// from, as when the capture is pointed at another source table.
	capture := map[string]any{
		"bindings":         []any{map[string]any{"resourcePath": []string{"public", "orders_v2"}, "collection": map[string]any{"name": "acmeCo/prod/orders"}}},
		"inactiveBindings": []any{map[string]any{"resourcePath": []string{"public", "orders"}, "collection": map[string]any{"name": "acmeCo/prod/orders"}}},
	}
	moved := specWithModel(t, "capture", "b1", capture, map[string]any{"bindings": []any{
		map[string]any{"resource": map[string]any{"_meta": map[string]any{"path": []string{"public", "orders_v2"}}}},
	}})
	require.Empty(t, moved.built.InactiveBindings)

	// A whole task that is disabled keeps every binding in its model.
	paused := map[string]any{"inactiveBindings": capture["bindings"]}
	require.Len(t, specFrom(t, "capture", "b1", paused).built.InactiveBindings, 1)

	// A model with no resource paths is matched on the resource config.
	legacy := map[string]any{"inactiveBindings": []any{
		map[string]any{"resourcePath": []string{"a"}, "resourceConfig": map[string]any{"table": "a", "delta": true}},
		map[string]any{"resourcePath": []string{"b"}, "resourceConfig": map[string]any{"table": "b"}},
	}}
	matched := specWithModel(t, "materialization", "b1", legacy, map[string]any{"bindings": []any{
		map[string]any{"resource": map[string]any{"delta": true, "table": "a"}},
	}})
	require.Len(t, matched.built.InactiveBindings, 1)
	require.Equal(t, []string{"a"}, matched.built.InactiveBindings[0].ResourcePath)

	// With no model at all, nothing says which it is. Reading it as removed
	// would delete the lineage of every disabled binding, so the spec is
	// refused and the poll reconciles nothing.
	_, err := parseCatalogSpec("acmeCo/prod/source", &liveSpec{CatalogType: "capture", BuiltSpec: json.RawMessage(`{"inactiveBindings":[{"resourcePath":["a"]}]}`)})
	require.ErrorContains(t, err, "did not return the spec of acmeCo/prod/source as it was written")
	// A spec with nothing inactive does not need one.
	_, err = parseCatalogSpec("x", &liveSpec{CatalogType: "capture", BuiltSpec: json.RawMessage(`{"bindings":[{"resourcePath":["a"]}]}`)})
	require.NoError(t, err)
}

// Two bindings that write one table are one account of where its data comes
// from. A destination holds one event's worth of lineage per table, so two
// events would each read as a change to the other.
func TestBindingsThatWriteOneTableShareAnEvent(t *testing.T) {
	second := ordersBinding("orders", 2)
	second["collection"].(map[string]any)["name"] = "acmeCo/prod/returns"
	second["fieldSelection"] = map[string]any{"keys": []string{"id"}}
	retired := snowflakeMaterialization()
	retired["inactiveBindings"] = []any{ordersBinding("orders", 1)}

	events := flattenedEvents(graphOf(map[string]*catalogSpec{
		"acmeCo/prod/old-sf": specFrom(t, "materialization", "b1", retired),
		"acmeCo/prod/to-sf":  specFrom(t, "materialization", "b1", snowflakeMaterialization(second)),
	}, true), testShape())
	require.Len(t, events, 1)

	ev := events[0]
	require.Equal(t, "acmeCo/prod/old-sf+acmeCo/prod/to-sf:flow.public.orders", ev.key)
	require.Equal(t, []string{"estuary|acmeCo/prod/orders", "estuary|acmeCo/prod/returns"}, ids(ev.Inputs))
	require.True(t, ev.active, "one of its bindings is running")
	require.EqualValues(t, 3, ev.backfill)

	// Both collections feed `id`.
	lineage := ev.Outputs[0].Facets["columnLineage"]["fields"].(map[string]any)
	require.Len(t, lineage["id"].(map[string]any)["inputFields"], 2)
	require.Equal(t, []string{"id"}, columnsOf(ev.edges[1]))
}

// The digest is what decides whether an event is published again.
func TestDigestFollowsWhatTheEventAsserts(t *testing.T) {
	build := func(buildID, updatedAt string, mutate func(map[string]any)) lineageEvent {
		spec := snowflakeMaterialization(ordersBinding("orders", 0))
		if mutate != nil {
			mutate(spec)
		}
		parsed := specFrom(t, "materialization", buildID, spec)
		parsed.updatedAt = updatedAt
		return flattenedEvents(graphOf(map[string]*catalogSpec{"acmeCo/prod/to-sf": parsed}, true), testShape())[0]
	}
	base := build("b1", "2026-08-01T00:00:00Z", nil)

	// A touch publication moves the build ID and the update time and nothing
	// else, and must not look like a change.
	touched := build("b2", "2026-09-01T00:00:00Z", nil)
	require.Equal(t, base.digest(), touched.digest())

	// Neither does anything a destination that stores edges would not keep. An
	// inferred type moves often.
	retyped := build("b2", "2026-08-01T00:00:00Z", func(s map[string]any) {
		projections := s["bindings"].([]map[string]any)[0]["collection"].(map[string]any)["projections"].([]any)
		projections[0].(map[string]any)["inference"] = map[string]any{"types": []string{"string"}}
	})
	require.Equal(t, base.digest(), retyped.digest())

	// A backfill asserts nothing new. It is carried beside the digest, since
	// the table may be dropped and re-created.
	backfilled := build("b2", "2026-08-01T00:00:00Z", func(s map[string]any) {
		s["bindings"].([]map[string]any)[0]["backfill"] = 1
	})
	require.Equal(t, base.digest(), backfilled.digest())
	require.NotEqual(t, base.backfill, backfilled.backfill)

	selection := build("b2", "2026-08-01T00:00:00Z", func(s map[string]any) {
		s["bindings"].([]map[string]any)[0]["fieldSelection"] = map[string]any{"keys": []string{"id"}}
	})
	require.NotEqual(t, base.digest(), selection.digest())
}

// Each observation is rendered as a COMPLETE seen now, for a run that began
// when this version of the task went live.
func TestBodyIsACompleteObservation(t *testing.T) {
	t.Setenv("CONNECTOR_VERSION", "v1-abc1234")
	ev := flattenedEvents(graphOf(chainSpecs(t), true), testShape())[0]
	ev.stamp = "5f0c9b1e-7a43-8d21-9e6b-0c1d2e3f4a5b"

	seen := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	body, err := ev.body(seen)
	require.NoError(t, err)

	var got struct {
		EventType string `json:"eventType"`
		EventTime string `json:"eventTime"`
		Producer  string `json:"producer"`
		SchemaURL string `json:"schemaURL"`
		Run       struct {
			RunID  string                    `json:"runId"`
			Facets map[string]map[string]any `json:"facets"`
		} `json:"run"`
		Job struct {
			Namespace string                    `json:"namespace"`
			Facets    map[string]map[string]any `json:"facets"`
		} `json:"job"`
		Outputs []struct {
			Facets map[string]map[string]any `json:"facets"`
		} `json:"outputs"`
	}
	require.NoError(t, json.Unmarshal(body, &got))

	require.Equal(t, "COMPLETE", got.EventType)
	require.Equal(t, "2026-11-30T12:00:00Z", got.EventTime)
	require.Equal(t, ev.stamp, got.Run.RunID, "the stamp is the run ID")
	require.Equal(t, "2026-08-01T00:00:00Z", got.Run.Facets["nominalTime"]["nominalStartTime"])
	require.Equal(t, "2026-11-30T12:00:00Z", got.Run.Facets["nominalTime"]["nominalEndTime"])
	require.Equal(t, "v1-abc1234", got.Run.Facets["processing_engine"]["version"])
	require.Equal(t, "STREAMING", got.Job.Facets["jobType"]["processingType"])

	// The core spec file defines the event and no dataset facet; each facet's
	// schema is a file of its own.
	require.Equal(t, "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent", got.SchemaURL)
	require.Equal(t, "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
		got.Outputs[0].Facets["schema"]["_schemaURL"])
	require.Equal(t, "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
		got.Outputs[0].Facets["columnLineage"]["_schemaURL"])

	// Rendering does not disturb the event it was rendered from.
	require.Empty(t, ev.EventTime)
	require.Empty(t, ev.Run.Facets)
}

// Captures only contribute where their collections came from, so the
// projections that make up most of their built specs are not kept.
func TestOnlyMaterializationsKeepTheirProjections(t *testing.T) {
	built := map[string]any{
		"bindings": []any{map[string]any{
			"resourcePath": []string{"orders"},
			"collection": map[string]any{
				"name":        "acmeCo/prod/orders",
				"projections": []any{map[string]any{"field": "id", "ptr": "/id"}},
			},
		}},
	}
	capture := specFrom(t, "capture", "b1", built)
	require.Equal(t, "acmeCo/prod/orders", capture.built.Bindings[0].Collection.Name)
	require.Empty(t, capture.built.Bindings[0].Collection.Projections)

	materialization := specFrom(t, "materialization", "b1", built)
	require.Len(t, materialization.built.Bindings[0].Collection.Projections, 1)

	// A spec with no built form contributes nothing, and is not an error.
	empty, err := parseCatalogSpec("x", &liveSpec{CatalogType: "capture", BuiltSpec: json.RawMessage(`null`)})
	require.NoError(t, err)
	require.Nil(t, empty.built)
	_, err = parseCatalogSpec("x", &liveSpec{CatalogType: "capture", BuiltSpec: json.RawMessage(`[]`)})
	require.Error(t, err)
}

// A standard-updates table stores the whole document in a column of its own,
// which is as much the collection's as any other.
func TestTheRootDocumentColumnHasLineage(t *testing.T) {
	binding := ordersBinding("orders", 0)
	binding["fieldSelection"] = map[string]any{"keys": []string{"id"}, "document": "flow_document"}
	collection := binding["collection"].(map[string]any)
	collection["projections"] = append(collection["projections"].([]any),
		map[string]any{"field": "flow_document", "ptr": "", "inference": map[string]any{"types": []string{"object"}}})

	ev := flattenedEvents(graphOf(map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(binding)),
	}, true), testShape())[0]

	require.Equal(t, []string{"flow_document", "id"}, columnsOf(ev.edges[0]))
	require.Equal(t, []schemaField{
		{Name: "flow_document", Type: "object", Description: "location: the whole document"},
		{Name: "id", Type: "integer", Description: "location: /id"},
	}, ev.Outputs[0].Facets["schema"]["fields"])
}
