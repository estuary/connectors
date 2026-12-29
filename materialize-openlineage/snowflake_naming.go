package main

import (
	"regexp"
	"strings"
)

// snowflakeShape is how Snowflake's external lineage wants a catalog
// expressed.
//
// It accepts only COMPLETE events. It resolves a Snowflake object by its
// DB.SCHEMA.TABLE name, read the way SQL reads an identifier, so both table
// and column names are spelled as Snowflake identifiers. Datasets of other
// systems keep their plain OpenLineage names.
func snowflakeShape(identity func(datasetID) string) eventShape {
	return eventShape{
		eventType: "COMPLETE",
		identity:  identity,
		dataset: func(r endpointRef) datasetID {
			if r.system != systemSnowflake {
				return datasetID{Namespace: r.namespace, Name: r.name()}
			}
			name := snowflakeFQN(r.parts)
			if name == "" {
				name = "unknown"
			}
			return datasetID{Namespace: r.namespace, Name: name}
		},
		column: func(output endpointRef, field string) string {
			if output.system != systemSnowflake {
				return field
			}
			return snowflakeIdentifier(field)
		},
	}
}

// snowflakeIdentifier renders one identifier the way materialize-snowflake
// wrote it into its DDL.
func snowflakeIdentifier(s string) string {
	_, reserved := snowflakeReservedWords[strings.ToLower(s)]
	if simpleSnowflakeIdentifier.MatchString(s) && !reserved {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// snowflakeFQN joins path segments into a fully-qualified Snowflake name,
// quoting each only where required.
func snowflakeFQN(parts []string) string {
	var out []string
	for _, p := range parts {
		if p != "" {
			out = append(out, snowflakeIdentifier(p))
		}
	}
	return strings.Join(out, ".")
}

// snowflakeStoredNames splits a qualified name into the names Snowflake stores
// for its parts: a quoted part as written, and an unquoted one in upper case.
func snowflakeStoredNames(name string) []string {
	var parts []string
	var part strings.Builder
	quoted, wasQuoted := false, false
	flush := func() {
		if wasQuoted {
			parts = append(parts, part.String())
		} else {
			parts = append(parts, strings.ToUpper(part.String()))
		}
		part.Reset()
		wasQuoted = false
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c == '"' && quoted && i+1 < len(name) && name[i+1] == '"':
			part.WriteByte('"')
			i++
		case c == '"':
			quoted, wasQuoted = !quoted, true
		case c == '.' && !quoted:
			flush()
		default:
			part.WriteByte(c)
		}
	}
	flush()
	return parts
}

// snowflakeStoredFQN joins stored names into a qualified name that resolves to
// exactly them. A part is quoted unless Snowflake would read it unquoted as
// the same name, which keeps `FLOW.PUBLIC.ORDERS` readable in a log line.
func snowflakeStoredFQN(stored ...string) string {
	parts := make([]string, len(stored))
	for i, p := range stored {
		if _, reserved := snowflakeReservedWords[strings.ToLower(p)]; storedSnowflakeIdentifier.MatchString(p) && !reserved {
			parts[i] = p
		} else {
			parts[i] = `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
		}
	}
	return strings.Join(parts, ".")
}

// storedSnowflakeIdentifier matches a stored name that needs no quoting.
var storedSnowflakeIdentifier = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// simpleSnowflakeIdentifier and snowflakeReservedWords mirror how
// materialize-snowflake decides whether to quote an identifier (sqlgen.go and
// reserved_words.go). Snowflake resolves an unquoted identifier as uppercase and
// a quoted one verbatim, so a lineage name must quote exactly the segments that
// materialize-snowflake quoted when it created the object. That holds for
// columns as much as for tables: Snowflake accepts an event whose column names
// it cannot resolve, and silently stores no lineage for those columns.
var simpleSnowflakeIdentifier = regexp.MustCompile(`^[_A-Za-z]+[_0-9A-Za-z]*$`)

var snowflakeReservedWords = map[string]struct{}{
	"account":           {},
	"all":               {},
	"alter":             {},
	"and":               {},
	"any":               {},
	"as":                {},
	"between":           {},
	"by":                {},
	"case":              {},
	"cast":              {},
	"check":             {},
	"column":            {},
	"connect":           {},
	"connection":        {},
	"constraint":        {},
	"create":            {},
	"cross":             {},
	"current":           {},
	"current_date":      {},
	"current_time":      {},
	"current_timestamp": {},
	"current_user":      {},
	"database":          {},
	"delete":            {},
	"distinct":          {},
	"drop":              {},
	"dual":              {},
	"else":              {},
	"exists":            {},
	"false":             {},
	"following":         {},
	"for":               {},
	"from":              {},
	"full":              {},
	"grant":             {},
	"group":             {},
	"gscluster":         {},
	"having":            {},
	"ilike":             {},
	"in":                {},
	"increment":         {},
	"inner":             {},
	"insert":            {},
	"intersect":         {},
	"into":              {},
	"is":                {},
	"issue":             {},
	"join":              {},
	"lateral":           {},
	"left":              {},
	"like":              {},
	"localtime":         {},
	"localtimestamp":    {},
	"minus":             {},
	"natural":           {},
	"not":               {},
	"null":              {},
	"of":                {},
	"on":                {},
	"or":                {},
	"order":             {},
	"organization":      {},
	"qualify":           {},
	"regexp":            {},
	"revoke":            {},
	"right":             {},
	"rlike":             {},
	"row":               {},
	"rows":              {},
	"sample":            {},
	"schema":            {},
	"select":            {},
	"set":               {},
	"some":              {},
	"start":             {},
	"table":             {},
	"tablesample":       {},
	"then":              {},
	"to":                {},
	"trigger":           {},
	"true":              {},
	"try_cast":          {},
	"union":             {},
	"unique":            {},
	"update":            {},
	"using":             {},
	"values":            {},
	"view":              {},
	"when":              {},
	"whenever":          {},
	"where":             {},
	"with":              {},
}
