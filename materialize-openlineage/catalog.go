package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
)

// builtSpec is a built spec, narrowed to the fields lineage needs.
// fieldSelection, resourcePath and the inlined collection exist only here.
type builtSpec struct {
	Bindings []specBinding `json:"bindings"`
	// InactiveBindings holds every binding the task has had and does not run
	// now: every binding of a disabled task, which then has no `bindings` at
	// all, any individually disabled binding, and any binding that has been
	// removed, which the control plane carries forward from build to build.
	// parseCatalogSpec drops the removed ones.
	InactiveBindings  []specBinding    `json:"inactiveBindings"`
	LinkedCollections []specCollection `json:"linkedCollections"`
	Config            *endpointConfig  `json:"config"`
	Derivation        *specDerivation  `json:"derivation"`
}

type endpointConfig struct {
	Image string `json:"image"`
	// Connection fields such as address, database and schema are plaintext.
	// Credentials are sops-encrypted and never read.
	Config map[string]json.RawMessage `json:"config"`
}

type specBinding struct {
	Collection      *specCollection            `json:"collection"`
	CollectionIndex int                        `json:"collectionIndex"`
	ResourcePath    []string                   `json:"resourcePath"`
	ResourceConfig  map[string]json.RawMessage `json:"resourceConfig"`
	FieldSelection  *specFieldSelection        `json:"fieldSelection"`
	// Backfill counts the times the binding has been backfilled. A
	// materialization may drop and re-create its table when it moves.
	Backfill uint32 `json:"backfill"`
}

type specFieldSelection struct {
	Keys   []string `json:"keys"`
	Values []string `json:"values"`
	// Document is the field the root document is stored under, if it is.
	Document string `json:"document"`
}

type specCollection struct {
	Name        string           `json:"name"`
	Projections []specProjection `json:"projections"`
}

type specProjection struct {
	Field     string         `json:"field"`
	Ptr       string         `json:"ptr"`
	Inference *specInference `json:"inference"`
}

type specInference struct {
	Types       []string `json:"types"`
	Description string   `json:"description"`
}

type specDerivation struct {
	Transforms        []specTransform  `json:"transforms"`
	LinkedCollections []specCollection `json:"linkedCollections"`
}

type specTransform struct {
	Collection      *specCollection `json:"collection"`
	CollectionIndex int             `json:"collectionIndex"`
}

// specModel is the spec as its author wrote it, narrowed to what tells a
// disabled binding from a removed one.
type specModel struct {
	Bindings []modelBinding `json:"bindings"`
}

type modelBinding struct {
	// Resource is the binding's resource config. The control plane adds a
	// `_meta.path` to it, which is the resource path of the built binding.
	Resource map[string]json.RawMessage `json:"resource"`
}

// declares reports whether a model binding is the one a built binding was
// built from. They are matched on the resource path, and on the resource
// config itself for a model the control plane has not stamped with a path.
func (m modelBinding) declares(b specBinding) bool {
	var meta struct {
		Path []string `json:"path"`
	}
	if raw, ok := m.Resource["_meta"]; ok && json.Unmarshal(raw, &meta) == nil && len(meta.Path) > 0 {
		return slices.Equal(meta.Path, b.ResourcePath)
	}
	if len(m.Resource) == 0 {
		return false
	}
	for k, want := range m.Resource {
		if k == "_meta" {
			continue
		}
		var a, c any
		if json.Unmarshal(want, &a) != nil || json.Unmarshal(b.ResourceConfig[k], &c) != nil || !reflect.DeepEqual(a, c) {
			return false
		}
	}
	return true
}

// declaredBindings keeps the inactive bindings the model still declares, which
// are the disabled ones. One the model no longer lists has been removed from
// the task, and the catalog asserts nothing about it any more.
func declaredBindings(inactive []specBinding, model *specModel) []specBinding {
	var kept []specBinding
	for _, b := range inactive {
		if slices.ContainsFunc(model.Bindings, func(m modelBinding) bool { return m.declares(b) }) {
			kept = append(kept, b)
		}
	}
	return kept
}

// configString reads a plaintext string field out of an endpoint or resource
// config, tolerating a field that is absent, null, or sops-encrypted into an
// object.
func configString(m map[string]json.RawMessage, key string) string {
	raw, ok := m[key]
	if !ok {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

// bindingCollection resolves a binding's collection. A built spec may leave
// `collection` unset and address it by index into `linkedCollections` instead.
func (s *builtSpec) bindingCollection(b specBinding) *specCollection {
	return resolveCollection(b.Collection, b.CollectionIndex, s.LinkedCollections)
}

func (d *specDerivation) transformCollection(t specTransform) *specCollection {
	return resolveCollection(t.Collection, t.CollectionIndex, d.LinkedCollections)
}

func resolveCollection(direct *specCollection, index int, linked []specCollection) *specCollection {
	if direct != nil && direct.Name != "" {
		return direct
	}
	if index >= 0 && index < len(linked) {
		return &linked[index]
	}
	return nil
}

// catalogSpec is one live spec as the control plane last built it.
type catalogSpec struct {
	catalogType string
	buildID     string
	updatedAt   string
	// built is nil for a spec with no built form, which contributes nothing.
	built *builtSpec
}

func (s *catalogSpec) is(catalogType string) bool {
	return strings.EqualFold(s.catalogType, catalogType)
}

func parseCatalogSpec(name string, ls *liveSpec) (*catalogSpec, error) {
	out := &catalogSpec{catalogType: ls.CatalogType, buildID: ls.LastBuildID, updatedAt: ls.UpdatedAt}
	if len(ls.BuiltSpec) == 0 || string(ls.BuiltSpec) == "null" {
		return out, nil
	}
	var built builtSpec
	if err := json.Unmarshal(ls.BuiltSpec, &built); err != nil {
		return nil, fmt.Errorf("parsing the built spec of %s: %w", name, err)
	}
	var model *specModel
	if len(ls.Model) != 0 && string(ls.Model) != "null" {
		if err := json.Unmarshal(ls.Model, &model); err != nil {
			return nil, fmt.Errorf("parsing the model of %s: %w", name, err)
		}
	}
	if model == nil && len(built.InactiveBindings) > 0 {
		// Without the model, every disabled binding would read as removed, and
		// its lineage would be deleted.
		return nil, fmt.Errorf("the control plane did not return the spec of %s as it was written, which is what tells its disabled bindings from ones that were removed", name)
	}
	built.InactiveBindings = declaredBindings(built.InactiveBindings, model)
	// Only a materialization's lineage reads projections and field selections.
	// They are most of a built spec, and every spec stays cached for as long as
	// the task runs.
	if !out.is("materialization") {
		for _, bindings := range [][]specBinding{built.Bindings, built.InactiveBindings} {
			for i := range bindings {
				if bindings[i].Collection != nil {
					bindings[i].Collection.Projections = nil
				}
				bindings[i].FieldSelection = nil
			}
		}
		for i := range built.LinkedCollections {
			built.LinkedCollections[i].Projections = nil
		}
		if d := built.Derivation; d != nil {
			for i := range d.Transforms {
				if d.Transforms[i].Collection != nil {
					d.Transforms[i].Collection.Projections = nil
				}
			}
			for i := range d.LinkedCollections {
				d.LinkedCollections[i].Projections = nil
			}
		}
	}
	out.built = &built
	return out, nil
}

// catalogGraph is the lineage of the catalog prefixes a task publishes, in
// terms no destination owns: which tables their materializations write, from
// which collections, and what is upstream of each collection. A destination
// decides how to express it.
type catalogGraph struct {
	// materialized lists every materialization binding, ordered by task and then
	// by resource.
	materialized []materializedBinding
	// upstream maps a collection to its immediate upstreams.
	upstream map[string][]upstreamEdge
	// notes are observations worth logging.
	notes []string
}

// materializedBinding is one binding of a materialization: a collection
// written to a resource of the task's endpoint.
type materializedBinding struct {
	task string
	// updatedAt is when this version of the task went live.
	updatedAt string
	// active is false for a disabled binding, or any binding of a disabled
	// task. Its resource may no longer exist.
	active   bool
	backfill uint32
	output   endpointRef
	// collection is the bound collection, with all of its projections.
	collection *specCollection
	// columns are the fields the binding materializes.
	columns []columnMapping
	// columnLevel is whether the binding's prefix publishes column lineage.
	columnLevel bool
}

// upstreamEdge is one immediate upstream of a collection.
type upstreamEdge struct {
	// source is set for the endpoint resource a capture reads.
	source *endpointRef
	// collection is set when the upstream is itself a collection, which has
	// upstreams of its own.
	collection string
}

// columnMapping is one materialized column and the collection location it
// reads from. A field's name and location can differ: `flow_published_at` reads
// from `/_meta/uuid`.
type columnMapping struct {
	field       string
	ptr         string
	typ         string
	description string
}

// prefixSpecs is the specs under one configured prefix.
type prefixSpecs struct {
	specs       map[string]*catalogSpec
	columnLevel bool
}

// buildGraph resolves the lineage of the specs under every prefix together,
// so that a table's ancestry follows a collection into another prefix the task
// also publishes. A paused capture still explains where its collection's data
// came from, and a paused materialization's table still holds what was written
// to it, so disabled bindings count.
func buildGraph(prefixes ...prefixSpecs) *catalogGraph {
	g := &catalogGraph{upstream: map[string][]upstreamEdge{}}
	for _, p := range prefixes {
		g.add(p.specs, p.columnLevel)
	}

	sort.SliceStable(g.materialized, func(i, j int) bool {
		a, b := g.materialized[i], g.materialized[j]
		if a.task != b.task {
			return a.task < b.task
		}
		return a.output.name() < b.output.name()
	})
	return g
}

func (g *catalogGraph) add(specs map[string]*catalogSpec, columnLevel bool) {
	names := make([]string, 0, len(specs))
	for n := range specs {
		names = append(names, n)
	}
	sort.Strings(names)

	for _, name := range names {
		spec := specs[name]
		if spec == nil || spec.built == nil {
			continue
		}
		built := spec.built

		switch {
		case spec.is("capture"):
			for _, b := range append(append([]specBinding{}, built.Bindings...), built.InactiveBindings...) {
				if coll := built.bindingCollection(b); coll != nil {
					ref := endpointDataset(built, b)
					g.upstream[coll.Name] = append(g.upstream[coll.Name], upstreamEdge{source: &ref})
				}
			}

		case spec.is("collection"):
			if built.Derivation == nil {
				continue
			}
			for _, t := range built.Derivation.Transforms {
				if src := built.Derivation.transformCollection(t); src != nil {
					g.upstream[name] = append(g.upstream[name], upstreamEdge{collection: src.Name})
				}
			}

		case spec.is("materialization"):
			add := func(bindings []specBinding, active bool) {
				for _, b := range bindings {
					coll := built.bindingCollection(b)
					if coll == nil {
						continue
					}
					columns, unresolved := columnMappings(b, coll)
					if len(unresolved) > 0 {
						g.notes = append(g.notes, fmt.Sprintf("%s: %d field(s) had no projection: %v",
							name, len(unresolved), unresolved[:min(5, len(unresolved))]))
					}
					g.materialized = append(g.materialized, materializedBinding{
						task:        name,
						updatedAt:   spec.updatedAt,
						active:      active,
						backfill:    b.Backfill,
						output:      endpointDataset(built, b),
						collection:  coll,
						columns:     columns,
						columnLevel: columnLevel,
					})
				}
			}
			add(built.Bindings, true)
			add(built.InactiveBindings, false)
		}
	}
}

// ancestors returns every transitive upstream of a collection: the source
// resources of the captures that feed it and the collections its derivations
// read, deduplicated. A derivation graph may contain a cycle, so the walk
// tracks visited collections.
func (g *catalogGraph) ancestors(collection string) (sources []endpointRef, collections []string) {
	seenSource := map[string]bool{}
	visited := map[string]bool{collection: true}

	var walk func(string)
	walk = func(node string) {
		for _, e := range g.upstream[node] {
			if e.source != nil {
				if key := e.source.namespace + "\x00" + e.source.name(); !seenSource[key] {
					seenSource[key] = true
					sources = append(sources, *e.source)
				}
			} else if !visited[e.collection] {
				visited[e.collection] = true
				collections = append(collections, e.collection)
				walk(e.collection)
			}
		}
	}
	walk(collection)

	sort.Strings(collections)
	return sources, collections
}

// columnMappings joins a materialization binding's selected fields to their
// collection projections, and reports any field it could not resolve.
func columnMappings(b specBinding, coll *specCollection) ([]columnMapping, []string) {
	if b.FieldSelection == nil || coll == nil {
		return nil, nil
	}

	byField := make(map[string]specProjection, len(coll.Projections))
	for _, p := range coll.Projections {
		byField[p.Field] = p
	}

	fields := make([]string, 0, len(b.FieldSelection.Keys)+len(b.FieldSelection.Values)+1)
	fields = append(fields, b.FieldSelection.Keys...)
	fields = append(fields, b.FieldSelection.Values...)
	if b.FieldSelection.Document != "" {
		fields = append(fields, b.FieldSelection.Document)
	}

	var mappings []columnMapping
	var unresolved []string
	for _, f := range fields {
		p, ok := byField[f]
		if !ok {
			unresolved = append(unresolved, f)
			continue
		}
		typ, desc := projectionType(p)
		mappings = append(mappings, columnMapping{field: f, ptr: p.Ptr, typ: typ, description: desc})
	}
	return mappings, unresolved
}

// projectionType is a projection's first non-null inferred type, and its
// description. Its location stands in for a missing description.
func projectionType(p specProjection) (typ, description string) {
	typ = "any"
	if p.Inference != nil {
		for _, t := range p.Inference.Types {
			if t != "null" {
				typ = t
				break
			}
		}
		description = p.Inference.Description
	}
	if description == "" {
		description = "location: " + location(p.Ptr)
	}
	return typ, description
}

// location names a JSON pointer into a collection document. The empty pointer
// is the document itself.
func location(ptr string) string {
	if ptr == "" {
		return "the whole document"
	}
	return ptr
}
