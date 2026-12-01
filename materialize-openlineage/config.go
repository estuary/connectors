package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"time"

	schemagen "github.com/estuary/connectors/go/schema-gen"
	"github.com/invopop/jsonschema"
)

const (
	defaultControlPlaneURL = "https://api.estuary.dev/api/graphql"
	defaultPollInterval    = "10m"
	minPollInterval        = time.Minute
)

type controlPlaneConfig struct {
	APIKey   string `json:"api_key" jsonschema:"title=Control-Plane API Key" jsonschema_extras:"secret=true,order=0"`
	Endpoint string `json:"endpoint,omitempty" jsonschema:"title=API Endpoint" jsonschema_extras:"advanced=true,order=1"`
}

func (controlPlaneConfig) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "APIKey":
		return "API key for a service account with read access to the prefixes you are publishing lineage for. Grant 'read' only: a service account with 'admin' over a prefix covering its own catalog name can mint and revoke its own keys."
	case "Endpoint":
		return "Estuary control-plane GraphQL endpoint, which must use https. Leave blank for the default."
	default:
		return ""
	}
}

func (c controlPlaneConfig) Validate() error {
	if c.APIKey == "" {
		return fmt.Errorf("missing api_key")
	}
	if c.Endpoint != "" {
		u, err := url.Parse(c.Endpoint)
		if err != nil {
			return fmt.Errorf("endpoint: %w", err)
		} else if u.Host == "" {
			return fmt.Errorf("endpoint must be an https URL, got %q", c.Endpoint)
		} else if u.Scheme == "http" && !isLoopback(u.Hostname()) {
			// The API key is sent as a bearer token, which plain http would expose.
			return fmt.Errorf("endpoint %q must use https: http is allowed only for localhost", c.Endpoint)
		} else if u.Scheme != "https" && u.Scheme != "http" {
			return fmt.Errorf("endpoint must be an https URL, got %q", c.Endpoint)
		}
	}
	return nil
}

func isLoopback(host string) bool {
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c controlPlaneConfig) endpointURL() string {
	if c.Endpoint == "" {
		return defaultControlPlaneURL
	}
	return c.Endpoint
}

// destinationConfig is the `destination` union, discriminated by `type` and
// decoded into whichever destinationKinds entry that names.
type destinationConfig struct {
	Type string
	spec destinationSpec
}

func (c *destinationConfig) UnmarshalJSON(b []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		return err
	}
	if raw, ok := fields["type"]; ok {
		if err := json.Unmarshal(raw, &c.Type); err != nil {
			return fmt.Errorf("type: %w", err)
		}
		delete(fields, "type")
	}

	kind, ok := lookupDestinationKind(c.Type)
	if !ok {
		return nil // Validate reports a missing or unknown type.
	}
	rest, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	spec := kind.spec()
	dec := json.NewDecoder(bytes.NewReader(rest))
	dec.DisallowUnknownFields()
	if err := dec.Decode(spec); err != nil {
		return fmt.Errorf("%s: %w", c.Type, err)
	}
	c.spec = spec
	return nil
}

func (c destinationConfig) Validate() error {
	if c.Type == "" {
		return fmt.Errorf("missing destination type")
	} else if c.spec == nil {
		return fmt.Errorf("unknown destination type %q", c.Type)
	}
	return c.spec.Validate()
}

func (c destinationConfig) open(owner string) (destination, error) { return c.spec.open(owner) }

func (destinationConfig) JSONSchema() *jsonschema.Schema {
	var subs []schemagen.OneOfSubSchemaT
	for _, k := range destinationKinds {
		subs = append(subs, schemagen.OneOfSubSchema(k.title, k.spec(), k.name))
	}
	schema := schemagen.OneOfSchema("Destination", destinationDescription, "type", destinationKinds[0].name, subs...)
	for i, k := range destinationKinds {
		schema.OneOf[i].Description = k.description
	}
	return schema
}

const destinationDescription = "The lineage catalog to publish events to."

type advancedConfig struct {
	PollInterval string `json:"poll_interval,omitempty" jsonschema:"title=Poll Interval,default=10m" jsonschema_extras:"pattern=^[0-9]+(m|h)$"`
}

func (advancedConfig) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "PollInterval":
		return "How often to check your catalog for changes, in whole minutes ('30m') or hours ('6h'). Minimum '1m'. The destination is only read when the catalog has changed, and a few times a day."
	default:
		return ""
	}
}

// prefixConfig is one catalog prefix whose lineage is published.
type prefixConfig struct {
	Prefix      string `json:"prefix" jsonschema:"title=Catalog Prefix"`
	ColumnLevel *bool  `json:"column_level_lineage,omitempty" jsonschema:"title=Column-Level Lineage,default=true"`
}

func (prefixConfig) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Prefix":
		return "Prefix whose lineage is published, for example 'acmeCo/prod/'. Must end in a trailing '/'."
	case "ColumnLevel":
		return "Publish column-level lineage for materializations under this prefix. Turn it off to conserve a destination's edge budget, such as Snowflake's per-account cap."
	default:
		return ""
	}
}

// JSONSchemaExtend gives the entries of the prefix list a title and a
// description of their own, which a struct tag on the list cannot.
func (prefixConfig) JSONSchemaExtend(schema *jsonschema.Schema) {
	schema.Title = "Catalog Prefix"
	schema.Description = "One catalog prefix to publish lineage for, and whether to publish it column by column."
}

func (p prefixConfig) Validate() error {
	if p.Prefix == "" {
		return fmt.Errorf("missing prefix")
	} else if !strings.HasSuffix(p.Prefix, "/") {
		return fmt.Errorf("prefix %q must end in a trailing '/'", p.Prefix)
	}
	return nil
}

func (p prefixConfig) columnLevel() bool {
	return p.ColumnLevel == nil || *p.ColumnLevel
}

type config struct {
	ControlPlane controlPlaneConfig `json:"control_plane" jsonschema:"title=Estuary Control Plane" jsonschema_extras:"order=0"`
	Prefixes     []prefixConfig     `json:"prefixes" jsonschema:"title=Catalog Prefixes" jsonschema_extras:"order=1"`
	Destination  destinationConfig  `json:"destination" jsonschema_extras:"order=2"`
	Advanced     advancedConfig     `json:"advanced,omitempty" jsonschema:"title=Advanced Options" jsonschema_extras:"advanced=true,order=3"`
}

func (config) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "ControlPlane":
		return "How the connector reads your catalog. It reads the specs under each prefix from the Estuary control plane, and never reads collection data."
	case "Prefixes":
		return "The catalog prefixes to publish lineage for. Prefixes must not overlap. Lineage this task published for a prefix you remove is deleted from the destination."
	case "Destination":
		return destinationDescription
	case "Advanced":
		return "Options for advanced users. You should not typically need to modify these."
	default:
		return ""
	}
}

func (c config) Validate() error {
	if err := c.ControlPlane.Validate(); err != nil {
		return fmt.Errorf("control_plane: %w", err)
	}
	var prefixes []string
	for i, p := range c.Prefixes {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("prefixes[%d]: %w", i, err)
		}
		prefixes = append(prefixes, p.Prefix)
	}
	if err := checkPrefixesDisjoint(prefixes); err != nil {
		return fmt.Errorf("prefixes: %w", err)
	}
	if err := c.Destination.Validate(); err != nil {
		return fmt.Errorf("destination: %w", err)
	}
	if _, err := c.pollInterval(); err != nil {
		return fmt.Errorf("advanced: %w", err)
	}
	return nil
}

func (c config) scopes() []scope {
	scopes := make([]scope, 0, len(c.Prefixes))
	for _, p := range c.Prefixes {
		scopes = append(scopes, scope{prefix: p.Prefix, columnLevel: p.columnLevel()})
	}
	return scopes
}

func (c config) pollInterval() (time.Duration, error) {
	raw := c.Advanced.PollInterval
	if raw == "" {
		raw = defaultPollInterval
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("poll_interval: %w", err)
	} else if d < minPollInterval {
		return 0, fmt.Errorf("poll_interval must be at least %s, got %s", minPollInterval, d)
	}
	return d, nil
}

// resource is the config of a binding. The connector takes no bindings: it
// reads the catalog from the control plane, and nothing from a collection.
// Validate rejects any binding, so this is never read.
//
// It has one field because the control plane registers a materialization
// connector only if its resource schema has a location annotated
// `x-collection-name`, which the web app fills with the name of a collection
// being added.
type resource struct {
	Collection string `json:"collection,omitempty" jsonschema:"title=Unused" jsonschema_extras:"x-collection-name=true"`
}

func (resource) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Collection":
		return "Not used. This connector takes no bindings, and a materialization that has one cannot be published."
	default:
		return ""
	}
}

const resourceDescription = "This connector takes no bindings. It publishes the lineage of the catalog prefixes in its endpoint config, and reads nothing from a collection."

// checkPrefixesDisjoint rejects a prefix listed twice, or listed alongside one
// that contains it. Each spec's lineage would otherwise be rendered twice, by
// entries that may disagree about column-level lineage.
func checkPrefixesDisjoint(prefixes []string) error {
	sorted := append([]string{}, prefixes...)
	sort.Strings(sorted)
	for i := 1; i < len(sorted); i++ {
		// Sorted, so a prefix that contains another directly precedes one it
		// contains.
		if sorted[i-1] == sorted[i] {
			return fmt.Errorf("prefix %q is listed twice: list each prefix once", sorted[i])
		} else if strings.HasPrefix(sorted[i], sorted[i-1]) {
			return fmt.Errorf("prefix %q is already covered by %q: list prefixes that do not overlap", sorted[i], sorted[i-1])
		}
	}
	return nil
}
