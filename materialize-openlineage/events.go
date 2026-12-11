package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	// Part of every collection's dataset identity, so changing it orphans every
	// node already emitted.
	flowNamespace = "estuary"
	integration   = "ESTUARY"

	producer = "https://github.com/estuary/connectors/materialize-openlineage"

	// 2-0-2 is the newest RunEvent schema Snowflake has been seen to accept.
	// The core spec file defines no dataset facets; each facet has a file of its
	// own under spec/facets.
	schemaURL = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"

	schemaFacetURL        = "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
	columnLineageFacetURL = "https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet"
	jobTypeFacetURL       = "https://openlineage.io/spec/facets/2-0-3/JobTypeJobFacet.json#/$defs/JobTypeJobFacet"
	processingEngineURL   = "https://openlineage.io/spec/facets/1-1-1/ProcessingEngineRunFacet.json#/$defs/ProcessingEngineRunFacet"
	nominalTimeFacetURL   = "https://openlineage.io/spec/facets/1-0-0/NominalTimeRunFacet.json#/$defs/NominalTimeRunFacet"
)

// connectorVersion is reported in the processingEngine facet. The image build
// sets CONNECTOR_VERSION.
func connectorVersion() string {
	if v := os.Getenv("CONNECTOR_VERSION"); v != "" {
		return v
	}
	return "dev"
}

// datasetID is a dataset's identity exactly as it is sent to a destination.
type datasetID struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

func (d datasetID) String() string { return d.Namespace + " " + d.Name }

// edge is one source-to-target lineage relation an event asserts.
type edge struct {
	Source datasetID `json:"source"`
	Target datasetID `json:"target"`
	// Columns are the column-level relations the edge carries, ordered by
	// target column.
	Columns []columnEdge `json:"columns,omitempty"`
	// direct marks the edge from a bound collection to the dataset it is
	// written to, which is the only kind that can carry column lineage.
	direct bool
}

// columnEdge is one source field feeding one target column.
type columnEdge struct {
	Field  string `json:"field"`
	Column string `json:"column"`
}

type dataset struct {
	Namespace string           `json:"namespace"`
	Name      string           `json:"name"`
	Facets    map[string]facet `json:"facets,omitempty"`
}

func (d dataset) id() datasetID { return datasetID{Namespace: d.Namespace, Name: d.Name} }

// facet is an open map because each facet type has its own required fields on
// top of the _producer/_schemaURL pair every facet carries.
type facet map[string]any

type runEvent struct {
	EventType string `json:"eventType"`
	EventTime string `json:"eventTime"`
	Producer  string `json:"producer"`
	SchemaURL string `json:"schemaURL"`
	Run       struct {
		RunID  string           `json:"runId"`
		Facets map[string]facet `json:"facets,omitempty"`
	} `json:"run"`
	Job struct {
		Namespace string           `json:"namespace"`
		Name      string           `json:"name"`
		Facets    map[string]facet `json:"facets,omitempty"`
	} `json:"job"`
	Inputs  []dataset `json:"inputs"`
	Outputs []dataset `json:"outputs"`
}

// lineageEvent is the lineage of one target dataset, ready to publish.
type lineageEvent struct {
	runEvent
	// key names the subject in logs and errors. It is the job name.
	key string
	// target is the dataset the event writes to. A destination holds one
	// event's worth of lineage per target.
	target datasetID
	// active is false when every binding that writes the target is disabled in
	// the catalog, in which case the target may no longer exist.
	active bool
	// updatedAt is when the newest task writing the target last went live.
	updatedAt string
	// backfill adds up the backfill counters of the bindings that write the
	// target. A materialization may drop and re-create its table when one
	// moves, which takes the table's lineage with it.
	backfill uint32
	// edges are the relations the event asserts.
	edges []edge
	// stamp is set by the destination that rendered the event, and is sent as
	// the event's run ID. It changes when what the event asserts changes, it
	// is stored with the lineage, and the destination returns it when asked
	// what it holds.
	stamp string
	// trial is a second stamp, which no event the catalog asserts ever has.
	// An event that replaces lineage the destination already holds is sent
	// under it first: if the destination takes it, the old lineage is taken
	// apart and the event sent under its own stamp, and until then the target
	// still reads as changed.
	trial string

	// build is set only while flattenedEvents is assembling the event.
	build *eventBuilder
}

// eventFormat is part of every digest. Raising it publishes every event again,
// which a change to how lineage is expressed may need.
const eventFormat = 1

// digest fingerprints what an event asserts: its target, every edge into it,
// and the columns each edge carries. Nothing that varies with when the catalog
// was observed is covered, and neither is anything a destination that stores
// edges would not keep, such as a field's inferred type.
func (ev *lineageEvent) digest() [sha256.Size]byte {
	edges := append([]edge{}, ev.edges...)
	sort.Slice(edges, func(i, j int) bool {
		if edges[i].Source.Namespace != edges[j].Source.Namespace {
			return edges[i].Source.Namespace < edges[j].Source.Namespace
		}
		return edges[i].Source.Name < edges[j].Source.Name
	})
	b, err := json.Marshal(struct {
		Format int       `json:"format"`
		Target datasetID `json:"target"`
		Edges  []edge    `json:"edges"`
	}{eventFormat, ev.target, edges})
	if err != nil {
		panic(fmt.Sprintf("hashing a lineage event: %v", err))
	}
	return sha256.Sum256(b)
}

// writer names the materialization that writes the event's target.
func (ev *lineageEvent) writer() string {
	return strings.TrimSuffix(ev.key, ":"+ev.target.Name)
}

// asserts reports whether the event has an edge from the source, which key
// identifies the way the destination stores it.
func (ev *lineageEvent) asserts(source datasetID, key func(datasetID) string) bool {
	return slices.ContainsFunc(ev.edges, func(e edge) bool { return key(e.Source) == key(source) })
}

// asTrial is the event as it is sent ahead of what it replaces being deleted.
func (ev *lineageEvent) asTrial() *lineageEvent {
	trial := *ev
	trial.stamp = ev.trial
	return &trial
}

// body renders the event as observed at `now`. Each observation is a run of
// its own that starts when this version of the task went live and is seen at
// eventTime, which keeps it inside consumers' default time windows.
func (ev *lineageEvent) body(now time.Time) ([]byte, error) {
	when := now.UTC().Format(time.RFC3339Nano)
	start := ev.updatedAt
	if start == "" {
		start = when
	}

	out := ev.runEvent
	out.EventTime = when
	out.Run.RunID = ev.stamp
	// processing_engine is snake_case in the OpenLineage spec.
	out.Run.Facets = map[string]facet{
		"processing_engine": newFacet(processingEngineURL, map[string]any{"name": "estuary", "version": connectorVersion()}),
		"nominalTime":       newFacet(nominalTimeFacetURL, map[string]any{"nominalStartTime": start, "nominalEndTime": when}),
	}
	return json.Marshal(out)
}

func newFacet(schemaRef string, extra map[string]any) facet {
	f := facet{"_producer": producer, "_schemaURL": schemaRef}
	for k, v := range extra {
		f[k] = v
	}
	return f
}

// schemaField is one field of a SchemaDatasetFacet.
type schemaField struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description"`
}

func schemaFacet(fields []schemaField) facet {
	if len(fields) == 0 {
		return nil
	}
	sort.Slice(fields, func(i, j int) bool { return fields[i].Name < fields[j].Name })
	return newFacet(schemaFacetURL, map[string]any{"fields": fields})
}

// collectionSchema lists every projection of a collection.
func collectionSchema(coll *specCollection) facet {
	fields := make([]schemaField, 0, len(coll.Projections))
	for _, p := range coll.Projections {
		typ, desc := projectionType(p)
		fields = append(fields, schemaField{Name: p.Field, Type: typ, Description: desc})
	}
	return schemaFacet(fields)
}

// jobTypeFacet marks the job as STREAMING. Consumers default a job without it
// to BATCH.
func jobTypeFacet(jobType string) facet {
	return newFacet(jobTypeFacetURL, map[string]any{
		"processingType": "STREAMING",
		"integration":    integration,
		"jobType":        jobType,
	})
}

func newDataset(id datasetID, facets map[string]facet) dataset {
	d := dataset{Namespace: id.Namespace, Name: id.Name}
	for k, v := range facets {
		if v == nil {
			continue
		}
		if d.Facets == nil {
			d.Facets = map[string]facet{}
		}
		d.Facets[k] = v
	}
	return d
}

// eventShape holds the choices a destination makes about how lineage is
// expressed to it.
type eventShape struct {
	// eventType is the run state every observation is reported as.
	eventType string
	// dataset names an endpoint resource the way the destination resolves it.
	dataset func(endpointRef) datasetID
	// column spells a materialized field the way the destination names the
	// column it was written to in the output resource.
	column func(output endpointRef, field string) string
	// identity is the destination's key for a dataset. Bindings whose outputs
	// share one are the same target, however each spells it.
	identity func(datasetID) string
}

// flattenedEvents expresses a catalog's lineage as one event per materialized
// dataset, whose inputs are the collections bound to it and every transitive
// ancestor of those: the sources their captures read and the collections their
// derivations read. Captures and derivations get no events of their own.
//
// This suits a catalog that renders a single hop out from the objects it
// holds. One that walks a graph across external nodes would want an event per
// hop instead.
//
// Bindings that write the same dataset share one event, so that a destination
// holds a single account of where the dataset's data comes from. Every other
// dataset gets a job and a run of its own: a run shared across datasets would
// be read as one process whose N inputs and N outputs make N*N edges.
//
// The events carry no stamp. The destination sets it.
func flattenedEvents(g *catalogGraph, shape eventShape) []lineageEvent {
	var events []lineageEvent
	index := map[string]int{}

	for _, b := range g.materialized {
		out := shape.dataset(b.output)
		i, ok := index[shape.identity(out)]
		if !ok {
			i = len(events)
			index[shape.identity(out)] = i
			events = append(events, lineageEvent{target: out})
		}
		events[i].add(g, shape, b)
	}

	for i := range events {
		events[i].finish(shape)
	}
	return events
}

// eventBuilder is the working state of an event while bindings are added.
type eventBuilder struct {
	tasks   []string
	fields  map[string]schemaField
	lineage map[string][]map[string]any
	inputs  map[datasetID]dataset
}

// add folds one binding into the event for its output.
func (ev *lineageEvent) add(g *catalogGraph, shape eventShape, b materializedBinding) {
	if ev.build == nil {
		ev.build = &eventBuilder{fields: map[string]schemaField{}, lineage: map[string][]map[string]any{}, inputs: map[datasetID]dataset{}}
	}
	w := ev.build
	if len(w.tasks) == 0 || w.tasks[len(w.tasks)-1] != b.task {
		w.tasks = append(w.tasks, b.task)
	}
	ev.active = ev.active || b.active
	ev.backfill += b.backfill
	ev.updatedAt = max(ev.updatedAt, b.updatedAt)

	source := datasetID{Namespace: flowNamespace, Name: b.collection.Name}
	if _, ok := w.inputs[source]; !ok {
		ev.edges = append(ev.edges, edge{Source: source, Target: ev.target})
	}
	w.inputs[source] = newDataset(source, map[string]facet{"schema": collectionSchema(b.collection)})
	var direct *edge
	for i := range ev.edges {
		if ev.edges[i].Source == source {
			// It may already be there as another binding's ancestor.
			direct = &ev.edges[i]
			direct.direct = true
		}
	}

	// The output's schema is the columns the bindings materialize, under the
	// names they have in the destination.
	for _, c := range b.columns {
		name := shape.column(b.output, c.field)
		if _, ok := w.fields[name]; !ok {
			w.fields[name] = schemaField{Name: name, Type: c.typ, Description: c.description}
		}
		relation := columnEdge{Field: c.field, Column: name}
		if !b.columnLevel || slices.Contains(direct.Columns, relation) {
			continue
		}
		direct.Columns = append(direct.Columns, relation)
		w.lineage[name] = append(w.lineage[name], map[string]any{
			"namespace": source.Namespace,
			"name":      source.Name,
			"field":     c.field,
			"transformations": []map[string]any{{
				"type":        "DIRECT",
				"subtype":     "IDENTITY",
				"description": "collection location " + location(c.ptr),
				"masking":     false,
			}},
		})
	}
	sort.Slice(direct.Columns, func(i, j int) bool {
		a, b := direct.Columns[i], direct.Columns[j]
		if a.Column != b.Column {
			return a.Column < b.Column
		}
		return a.Field < b.Field
	})

	// Column lineage names only the collection, so each ancestor costs one
	// table-level edge.
	sources, collections := g.ancestors(b.collection.Name)
	var ancestors []datasetID
	for _, c := range collections {
		ancestors = append(ancestors, datasetID{Namespace: flowNamespace, Name: c})
	}
	for _, s := range sources {
		ancestors = append(ancestors, shape.dataset(s))
	}
	for _, a := range ancestors {
		if _, ok := w.inputs[a]; ok || a == ev.target {
			continue
		}
		w.inputs[a] = newDataset(a, nil)
		ev.edges = append(ev.edges, edge{Source: a, Target: ev.target})
	}
}

// finish turns what add collected into the event's body.
func (ev *lineageEvent) finish(shape eventShape) {
	w := ev.build
	ev.build = nil

	fields := make([]schemaField, 0, len(w.fields))
	for _, f := range w.fields {
		fields = append(fields, f)
	}
	outFacets := map[string]facet{"schema": schemaFacet(fields)}
	if len(w.lineage) > 0 {
		lineage := make(map[string]any, len(w.lineage))
		for column, inputs := range w.lineage {
			lineage[column] = map[string]any{"inputFields": inputs}
		}
		outFacets["columnLineage"] = newFacet(columnLineageFacetURL, map[string]any{"fields": lineage})
	}

	// The bound collections come first, then every ancestor, each group in
	// name order.
	sort.SliceStable(ev.edges, func(i, j int) bool {
		a, b := ev.edges[i], ev.edges[j]
		if a.direct != b.direct {
			return a.direct
		} else if a.Source.Namespace != b.Source.Namespace {
			return a.Source.Namespace < b.Source.Namespace
		}
		return a.Source.Name < b.Source.Name
	})
	inputs := make([]dataset, 0, len(ev.edges))
	for _, e := range ev.edges {
		inputs = append(inputs, w.inputs[e.Source])
	}

	ev.key = strings.Join(w.tasks, "+") + ":" + ev.target.Name
	ev.EventType = shape.eventType
	ev.Producer = producer
	ev.SchemaURL = schemaURL
	ev.Job.Namespace = flowNamespace
	ev.Job.Name = ev.key
	ev.Job.Facets = map[string]facet{"jobType": jobTypeFacet("MATERIALIZATION")}
	ev.Inputs = inputs
	ev.Outputs = []dataset{newDataset(ev.target, outFacets)}
}
