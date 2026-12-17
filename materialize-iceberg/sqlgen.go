package connector

import (
	"fmt"
	"strings"
	"text/template"

	"github.com/apache/iceberg-go"
)

type templates struct {
	loadQuery            *template.Template
	mergeQuery           *template.Template
	inferredDeletesQuery *template.Template
	migrateQuery         *template.Template
}

type templateInput struct {
	binding
	Bounds []mergeBound
}

// inferredDeletesInput renders a binding's inferred deletes. With soft deletes,
// rows already marked 'd' are left alone, so they aren't rewritten by later
// backfills.
type inferredDeletesInput struct {
	binding
	PublishedAtColumn string
	// MetaOpColumn is empty with hard deletes.
	MetaOpColumn string
	Boundary     string
}

type migrateColumn struct {
	Name       string
	FromType   string
	TargetType iceberg.Type
}

type migrateInput struct {
	ResourcePath []string
	Migrations   []migrateColumn
}

func quoteIdentifier(in string) string { return "`" + strings.ReplaceAll(in, "`", "``") + "`" }

// tableFQN is the fully qualified 3-part path of a table,
// `estuary`.`database`.`table`, under the catalog name the python scripts
// use. Queries use it to prevent ambiguity in case the database has the same
// name as the catalog.
func tableFQN(path []string) string {
	quotedParts := make([]string, 0, 3)
	quotedParts = append(quotedParts, "`estuary`")
	for _, part := range path {
		quotedParts = append(quotedParts, quoteIdentifier(part))
	}
	return strings.Join(quotedParts, ".")
}

func parseTemplates() templates {
	tpl := template.New("root").Funcs(template.FuncMap{
		"QuoteIdentifier": quoteIdentifier,
		"TableFQN":        tableFQN,
		"IsBinary":        func(m mapped) bool { return m.type_.Equals(iceberg.BinaryType{}) },
		// DocumentAsJSON is the document column of alias as JSON text: a
		// variant document is rendered through TO_JSON so that loaded
		// documents and the delete sentinel comparison see the same text a
		// string column holds.
		"DocumentAsJSON": func(alias string, m mapped) string {
			ident := alias + "." + quoteIdentifier(m.Name)
			if m.isVariant() {
				return fmt.Sprintf("TO_JSON(%s)", ident)
			}
			return ident
		},
		"MigrateColumnName": func(f string) string { return f + migrateFieldSuffix },
		"CastSQL": func(m migrateColumn) string {
			ident := quoteIdentifier(m.Name)
			if m.TargetType.Equals(iceberg.VariantType{}) {
				if m.FromType == "string" {
					// A string column that held an object, array, or the
					// root document holds JSON text; one that held a plain
					// string, or a multi-type field's string values, holds
					// bare text that becomes a variant string.
					return fmt.Sprintf("COALESCE(TRY_PARSE_JSON(%s), CAST(%s AS VARIANT))", ident, ident)
				}
				// Other primitives cast to the variant type of the same
				// kind: a timestamptz becomes a variant timestamp, a binary
				// a variant binary, and so on.
				return fmt.Sprintf("CAST(%s AS VARIANT)", ident)
			}
			switch m.FromType {
			case "variant":
				return fmt.Sprintf("TO_JSON(%s)", ident)
			case "binary":
				return fmt.Sprintf("BASE64(%s)", ident)
			case "timestamptz":
				// timestamptz columns have an internal storage representation
				// in UTC so this will always result in a Z timestamp string,
				// which is consistent with what you get if you read a
				// timestamptz column.
				return fmt.Sprintf(`DATE_FORMAT(%s, 'yyyy-MM-dd\'T\'HH:mm:ss.SSSSSS\'Z\'')`, ident)
			default:
				if m.TargetType.Equals(iceberg.BinaryType{}) {
					return fmt.Sprintf("UNBASE64(%s)", ident)
				}
				return fmt.Sprintf("CAST(%s AS %s)", ident, m.TargetType.Type())
			}
		},
	})

	parsed := template.Must(tpl.Parse(`
{{ define "maybe_unbase64_rhs" -}}
{{- if IsBinary $.Mapped -}}UNBASE64(r.{{ QuoteIdentifier $.Mapped.Name }}){{ else }}r.{{ QuoteIdentifier $.Mapped.Name }}{{ end }}
{{- end }}

{{ define "loadQuery" -}}
SELECT {{ $.Idx }}, {{ DocumentAsJSON "l" $.Mapped.Document.Mapped }}
FROM {{ TableFQN $.Mapped.ResourcePath }} AS l
JOIN load_view_{{ $.Idx }} AS r
{{- range $ind, $bound := $.Bounds }}
	{{ if $ind }} AND {{ else }} ON  {{ end -}}
	l.{{ QuoteIdentifier $bound.Mapped.Name }} = {{ template "maybe_unbase64_rhs" $bound }}
	{{- if $bound.LiteralLower }} AND l.{{ QuoteIdentifier $bound.Mapped.Name }} >= {{ $bound.LiteralLower }} AND l.{{ QuoteIdentifier $bound.Mapped.Name }} <= {{ $bound.LiteralUpper }}{{ end }}
{{- end }}
{{ end }}

{{ define "mergeQuery" -}}
MERGE INTO {{ TableFQN $.Mapped.ResourcePath }} AS l
USING merge_view_{{ $.Idx }} AS r
ON {{ range $ind, $bound := $.Bounds }}
	{{ if $ind -}} AND {{end -}}
	l.{{ QuoteIdentifier $bound.Mapped.Name }} = {{ template "maybe_unbase64_rhs" $bound }}
	{{- if $bound.LiteralLower }} AND l.{{ QuoteIdentifier $bound.Mapped.Name }} >= {{ $bound.LiteralLower }} AND l.{{ QuoteIdentifier $bound.Mapped.Name }} <= {{ $bound.LiteralUpper }}{{ end }}
{{- end}}
WHEN MATCHED AND {{ DocumentAsJSON "r" $.Mapped.Document.Mapped }} = '"delete"' THEN DELETE
WHEN MATCHED THEN UPDATE SET {{ range $ind, $proj := $.Mapped.SelectedProjections }}
	{{- if $ind }}, {{ end -}}
	l.{{ QuoteIdentifier $proj.Mapped.Name }} = {{ template "maybe_unbase64_rhs" $proj }}
{{- end }}
WHEN NOT MATCHED AND {{ DocumentAsJSON "r" $.Mapped.Document.Mapped }} != '"delete"' THEN INSERT (
{{- range $ind, $proj := $.Mapped.SelectedProjections }}
	{{- if $ind }}, {{ end -}}
	{{ QuoteIdentifier $proj.Mapped.Name -}}
{{- end -}}
) VALUES (
{{- range $ind, $proj := $.Mapped.SelectedProjections }}
	{{- if $ind }}, {{ end -}}
	{{ template "maybe_unbase64_rhs" $proj }}
{{- end -}}
)
{{ end }}

{{ define "inferredDeletesQuery" -}}
{{ if $.MetaOpColumn -}}
UPDATE {{ TableFQN $.Mapped.ResourcePath }}
SET {{ QuoteIdentifier $.MetaOpColumn }} = 'd'
WHERE {{ QuoteIdentifier $.PublishedAtColumn }} < {{ $.Boundary }} AND {{ QuoteIdentifier $.MetaOpColumn }} IS DISTINCT FROM 'd'
{{ else -}}
DELETE FROM {{ TableFQN $.Mapped.ResourcePath }}
WHERE {{ QuoteIdentifier $.PublishedAtColumn }} < {{ $.Boundary }}
{{ end -}}
{{ end }}

{{ define "migrateQuery" -}}
UPDATE {{ TableFQN $.ResourcePath }}
SET
{{- range $ind, $col := $.Migrations }}
	{{- if $ind }}, {{ end }}
	{{ QuoteIdentifier (MigrateColumnName $col.Name) }} = {{ CastSQL $col }}
{{- end }}
{{ end }}
`))

	return templates{
		loadQuery:            parsed.Lookup("loadQuery"),
		mergeQuery:           parsed.Lookup("mergeQuery"),
		inferredDeletesQuery: parsed.Lookup("inferredDeletesQuery"),
		migrateQuery:         parsed.Lookup("migrateQuery"),
	}
}
