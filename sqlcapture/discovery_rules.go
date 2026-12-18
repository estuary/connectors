package sqlcapture

import (
	"cmp"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	schemagen "github.com/estuary/connectors/go/schema-gen"
	"github.com/estuary/connectors/go/tableglob"
	"github.com/invopop/jsonschema"
)

const (
	DiscoveryActionInclude = "include"
	DiscoveryActionExclude = "exclude"
	DiscoveryActionMap     = "map"
)

// DiscoveryRule matches a source schema and table and changes either its
// inclusion in discovery or its recommended collection name.
type DiscoveryRule struct {
	Action     string  `json:"action"`
	Pattern    string  `json:"pattern" jsonschema:"minLength=1,description=Glob matching a table name or a schema-qualified table name." jsonschema_extras:"nonsensitive=true"`
	Collection *string `json:"collection,omitempty" jsonschema:"minLength=1,description=Destination collection name. Use {schema} and {table} to substitute source names." jsonschema_extras:"nonsensitive=true"`
}

func (DiscoveryRule) JSONSchema() *jsonschema.Schema {
	type fields DiscoveryRule // Reflect the fields without calling this method again.
	schema := schemagen.OneOfSchema("Discovery Rule", "", "action", DiscoveryActionInclude,
		schemagen.OneOfSubSchema("Include", fields{}, DiscoveryActionInclude),
		schemagen.OneOfSubSchema("Exclude", fields{}, DiscoveryActionExclude),
		schemagen.OneOfSubSchema("Map to Collection", fields{}, DiscoveryActionMap),
	)
	for _, branch := range schema.OneOf {
		branch.Version = ""
		branch.ID = ""
		branch.AdditionalProperties = jsonschema.FalseSchema
		action, _ := branch.Properties.Get("action")
		if action.Const == DiscoveryActionMap {
			branch.Required = append(branch.Required, "collection")
		} else {
			branch.Properties.Delete("collection")
		}
	}
	return schema
}

// DiscoveryRules run in configuration order over the tables that passed the
// connector's existing discovery filters. Rules match source schema and table
// names, so changing a destination has no effect on which rules match.
//
// The last matching include or exclude rule determines whether a table is
// included. The last matching map rule determines its destination. For
// example, a table can be excluded, mapped to a different collection, and
// included again. It will use the destination from the map rule.
//
// A map rule can specify a literal collection name or use {schema} and
// {table}. Substitutions use the same casing and sanitization as the
// corresponding components of a default collection name.
type DiscoveryRules []DiscoveryRule

func (rules DiscoveryRules) Validate() error {
	for i, rule := range rules {
		if _, err := rule.compile(); err != nil {
			return fmt.Errorf("discoveryFilters.rules[%d]: %w", i, err)
		}
	}
	return nil
}

var collectionNamePattern = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)

func (r DiscoveryRule) compile() (*tableglob.Pattern, error) {
	switch r.Action {
	case DiscoveryActionInclude, DiscoveryActionExclude:
		if r.Collection != nil {
			return nil, fmt.Errorf("action %q does not accept a collection", r.Action)
		}
	case DiscoveryActionMap:
		if r.Collection == nil {
			return nil, fmt.Errorf("map requires a collection")
		}
		// Use sample names to check the template's path before matching a table.
		// The evaluator substitutes actual names for each match.
		name := strings.NewReplacer("{schema}", "schema", "{table}", "table").Replace(*r.Collection)
		if !collectionNamePattern.MatchString(name) || name == "." || !fs.ValidPath(name) {
			return nil, fmt.Errorf("invalid collection template %q: expected a relative path using ASCII letters, digits, '.', '_', '-', '/' and optional {schema} and {table} substitutions", *r.Collection)
		}
	default:
		return nil, fmt.Errorf("unknown discovery action %q", r.Action)
	}
	return tableglob.Compile(r.Pattern)
}

type tableMapping struct {
	included   bool
	collection string
}

// apply returns an inclusion decision and a destination for every candidate
// table. Each starts included with its usual recommended collection name, so
// an empty rule list produces the default mapping.
//
// Excluded tables stay in the mapping throughout evaluation so later rules
// can still match them. The caller uses the final inclusion decisions to
// determine which tables to discover.
func (rules DiscoveryRules) apply(tables []TableID) (map[TableID]tableMapping, error) {
	mapping := make(map[TableID]tableMapping, len(tables))
	nameCounts := make(map[string]int, len(tables))
	for _, t := range tables {
		name := recommendedCatalogName(t.Schema, t.Table)
		nameCounts[name]++
		mapping[t] = tableMapping{included: true, collection: name}
	}
	// With case-sensitive stream IDs, tables that differ only by case would share a
	// lowercased name. Keep the original case for those so each gets its own collection.
	// Counting every candidate, not only included ones, keeps names stable when rules change.
	for t, entry := range mapping {
		if nameCounts[entry.collection] > 1 {
			entry.collection = caseSensitiveCatalogName(t.Schema, t.Table)
			mapping[t] = entry
		}
	}
	for i, rule := range rules {
		pattern, err := rule.compile()
		if err != nil {
			return nil, fmt.Errorf("discoveryFilters.rules[%d]: %w", i, err)
		}
		for t, entry := range mapping {
			if !pattern.MatchTable(t.Schema, t.Table) {
				continue
			}
			switch rule.Action {
			case DiscoveryActionInclude, DiscoveryActionExclude:
				entry.included = rule.Action == DiscoveryActionInclude
			case DiscoveryActionMap:
				// Sanitized identifiers contain no braces, so a substitution
				// cannot introduce another placeholder.
				name := strings.ReplaceAll(*rule.Collection, "{schema}", catalogNameComponent(t.Schema))
				entry.collection = strings.ReplaceAll(name, "{table}", catalogNameComponent(t.Table))
			}
			mapping[t] = entry
		}
	}
	return mapping, nil
}

type collectionGroup struct {
	name     string
	exemplar TableID
	members  []TableID
}

func (rules DiscoveryRules) groupTables(tableIDs []TableID) ([]collectionGroup, error) {
	// Sorting makes the choice of exemplar independent of database query order.
	slices.SortFunc(tableIDs, func(a, b TableID) int {
		return cmp.Or(strings.Compare(a.Schema, b.Schema), strings.Compare(a.Table, b.Table))
	})
	mapping, err := rules.apply(tableIDs)
	if err != nil {
		return nil, err
	}
	var groups []collectionGroup
	byName := make(map[string]int)
	streams := make(map[StreamID]TableID)
	for _, t := range tableIDs {
		entry := mapping[t]
		if !entry.included {
			continue
		}
		id := JoinStreamID(t.Schema, t.Table)
		if prev, ok := streams[id]; ok {
			return nil, fmt.Errorf("tables %q and %q have the same stream ID %q", StreamID(prev), StreamID(t), id)
		}
		streams[id] = t
		// With no rules, preserve one group per table even when two distinct
		// stream IDs sanitize to the same recommended collection name.
		if len(rules) != 0 {
			if idx, ok := byName[entry.collection]; ok {
				groups[idx].members = append(groups[idx].members, t)
				continue
			}
			byName[entry.collection] = len(groups)
		}
		groups = append(groups, collectionGroup{
			name:     entry.collection,
			exemplar: t,
			members:  []TableID{t},
		})
	}

	return groups, nil
}
