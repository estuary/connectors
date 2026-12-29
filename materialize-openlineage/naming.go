package main

import (
	"encoding/json"
	"strings"
)

// endpointRef names one resource of a task's endpoint, such as a table.
//
// A lineage node joins up with the rest of a catalog only if its name matches
// what the catalog already calls the object, so every name is fully qualified
// from the endpoint config plus the binding.
type endpointRef struct {
	// system is the kind of store, or empty for a connector that has no
	// OpenLineage naming.
	system    string
	namespace string
	// parts are the segments of the name, kept apart so that a destination can
	// spell them the way it resolves them.
	parts []string
	// host is the host a Snowflake endpoint is configured with, if it has one.
	// The namespace is derived from it, and a message that asks for a host to
	// be changed can give this one.
	host string
}

// The stores whose datasets are named as the OpenLineage naming spec gives.
// https://openlineage.io/docs/spec/naming
const (
	systemPostgres  = "postgres"
	systemSnowflake = "snowflake"
	systemBigQuery  = "bigquery"
	systemMySQL     = "mysql"
	systemSQLServer = "mssql"
)

// name is the dataset name in its plain OpenLineage form.
func (r endpointRef) name() string {
	if name := joinNonEmpty(r.parts); name != "" {
		return name
	}
	return "unknown"
}

// endpointDataset maps a task's endpoint config plus a binding onto a dataset.
//
// Stores the OpenLineage naming spec covers are named as it gives. Everything
// else, which is most SaaS connectors plus stores the spec leaves out such as
// MongoDB and MotherDuck, is named `estuary-endpoint://<connector>`, which
// stays addressable while being visibly non-canonical.
func endpointDataset(spec *builtSpec, b specBinding) endpointRef {
	var cfg map[string]json.RawMessage
	var image string
	if spec.Config != nil {
		cfg, image = spec.Config.Config, spec.Config.Image
	}

	switch {
	case strings.Contains(image, "postgres"):
		db := configStringOr(cfg, "database", "postgres")
		return endpointRef{
			system:    systemPostgres,
			namespace: endpointNamespace("postgres", configString(cfg, "address")),
			parts:     append([]string{db}, schemaQualified(spec, b)...),
		}

	case strings.Contains(image, "snowflake"):
		return endpointRef{
			system:    systemSnowflake,
			namespace: snowflakeNamespacePrefix + snowflakeAccountName(configString(cfg, "host"), configString(cfg, "account")),
			parts:     append([]string{configString(cfg, "database")}, snowflakeSchemaAndTable(spec, b)...),
			host:      configString(cfg, "host"),
		}

	case strings.Contains(image, "bigquery"):
		// A materialization's path is [project, dataset, table], and a capture's
		// is the table alone.
		parts := nonEmpty(b.ResourcePath)
		if len(parts) < 2 {
			parts = append([]string{firstNonEmpty(configString(b.ResourceConfig, "dataset"), configString(cfg, "dataset"))}, parts...)
		}
		if len(parts) < 3 {
			parts = append([]string{configStringOr(cfg, "project_id", "unknown")}, parts...)
		}
		return endpointRef{system: systemBigQuery, namespace: "bigquery", parts: parts}

	case strings.Contains(image, "mysql"):
		// A capture's path is [database, table], and a materialization's is the
		// table alone.
		parts := nonEmpty(b.ResourcePath)
		if len(parts) == 1 {
			parts = nonEmpty([]string{configString(cfg, "database"), parts[0]})
		}
		return endpointRef{
			system:    systemMySQL,
			namespace: endpointNamespace("mysql", configString(cfg, "address")),
			parts:     parts,
		}

	case strings.Contains(image, "sqlserver"):
		return endpointRef{
			system:    systemSQLServer,
			namespace: endpointNamespace("mssql", configString(cfg, "address")),
			parts:     append([]string{configString(cfg, "database")}, schemaQualified(spec, b)...),
		}
	}

	conn := image
	if i := strings.LastIndex(conn, "/"); i >= 0 {
		conn = conn[i+1:]
	}
	if i := strings.Index(conn, ":"); i >= 0 {
		conn = conn[:i]
	}
	if conn == "" {
		conn = "unknown"
	}
	return endpointRef{namespace: "estuary-endpoint://" + conn, parts: nonEmpty(b.ResourcePath)}
}

// schemaQualified qualifies a binding's resource path with its schema. A path
// of one segment is a table whose schema the path leaves out, so the effective
// schema (the binding's own, else the endpoint's) is prepended. A longer path
// already carries it.
func schemaQualified(spec *builtSpec, b specBinding) []string {
	parts := nonEmpty(b.ResourcePath)
	if len(parts) != 1 {
		return parts
	}

	schema := configString(b.ResourceConfig, "schema")
	if schema == "" && spec.Config != nil {
		schema = configString(spec.Config.Config, "schema")
	}
	if schema == "" {
		return parts
	}
	return []string{schema, parts[0]}
}

// snowflakeSchemaAndTable qualifies a Snowflake binding's resource path the
// way materialize-snowflake builds it: a lone segment is a table in the
// endpoint's schema, and two segments are a schema and a table.
func snowflakeSchemaAndTable(spec *builtSpec, b specBinding) []string {
	parts := nonEmpty(b.ResourcePath)
	if len(parts) != 1 || spec.Config == nil {
		return parts
	}
	if schema := configString(spec.Config.Config, "schema"); schema != "" {
		return []string{schema, parts[0]}
	}
	return parts
}

func configStringOr(m map[string]json.RawMessage, key, fallback string) string {
	if v := configString(m, key); v != "" {
		return v
	}
	return fallback
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func nonEmpty(parts []string) []string {
	var kept []string
	for _, p := range parts {
		if p != "" {
			kept = append(kept, p)
		}
	}
	return kept
}

func joinNonEmpty(parts []string) string {
	return strings.Join(nonEmpty(parts), ".")
}

// endpointNamespace builds an OpenLineage namespace of the form scheme://host:port
// from an endpoint address, which may be a bare "host:port" or a full connection
// URI. Userinfo, path and query are dropped: a namespace identifies the server,
// and a connection URI can contain "user:password@".
func endpointNamespace(scheme, address string) string {
	rest := address
	if i := strings.Index(rest, "://"); i >= 0 {
		rest = rest[i+3:]
	}
	// The authority ends at the first path, query or fragment delimiter.
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	// Within the authority, the host follows any userinfo.
	if i := strings.LastIndex(rest, "@"); i >= 0 {
		rest = rest[i+1:]
	}
	if rest == "" {
		rest = "unknown"
	}
	return scheme + "://" + rest
}

// snowflakeNamespacePrefix begins the namespace of every Snowflake dataset.
const snowflakeNamespacePrefix = "snowflake://"

// snowflakeAccountName names an account in a dataset namespace: the host
// without its snowflakecomputing.com suffix, else the account identifier.
// Lowercased, and with the periods of an org.account identifier as hyphens, so
// that the same account is spelled the same way from either source.
func snowflakeAccountName(host, account string) string {
	if host != "" {
		host = strings.ToLower(host)
		host = strings.TrimSuffix(host, ".snowflakecomputing.com")
		return strings.TrimSuffix(host, ".privatelink")
	} else if account != "" {
		return strings.ReplaceAll(strings.ToLower(account), ".", "-")
	}
	return "unknown"
}
