package connector

import (
	"fmt"
	"slices"
	"strings"
	"text/template"

	sql "github.com/estuary/connectors/materialize-sql"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
)

func createDialect(featureFlags map[string]bool, caseInsensitiveResources bool) sql.Dialect {
	// Although the documentation states this limit as 1MB, via empirical
	// testing I have determined it to actually be 1 MiB.
	const maxFabricStringLength = 1024 * 1024

	checkedStringLength := func(conv sql.ElementConverter) sql.ElementConverter {
		return func(te tuple.TupleElement) (any, error) {
			var err error
			if conv != nil {
				te, err = conv(te)
				if err != nil {
					return nil, err
				}
			}

			if str, ok := te.(string); ok {
				if len(str) > maxFabricStringLength {
					return nil, fmt.Errorf("string byte size too large: %d vs maximum allowed by Fabric Warehouse %d", len(str), maxFabricStringLength)
				}
			}

			return te, nil
		}
	}

	primaryKeyTextType := sql.MapStatic("VARCHAR(MAX)", sql.AlsoCompatibleWith("VARCHAR"), sql.UsingConverter(checkedStringLength(nil)))

	// Define base date/time mappings without primary key wrapper
	dateMapping := sql.MapStatic("DATE", sql.UsingConverter(sql.ClampDate))
	datetimeMapping := sql.MapStatic("DATETIME2(6)", sql.AlsoCompatibleWith("DATETIME2"), sql.UsingConverter(sql.ClampDatetime))
	timeMapping := sql.MapStatic("TIME(6)", sql.AlsoCompatibleWith("TIME"), sql.UsingConverter(sql.StringCastConverter(normalizeTime)))

	// If feature flag is enabled, wrap with MapPrimaryKey to use string types for primary keys
	if featureFlags["datetime_keys_as_string"] {
		dateMapping = sql.MapPrimaryKey(primaryKeyTextType, dateMapping)
		datetimeMapping = sql.MapPrimaryKey(primaryKeyTextType, datetimeMapping)
		timeMapping = sql.MapPrimaryKey(primaryKeyTextType, timeMapping)
	}

	mapper := sql.NewDDLMapper(
		sql.FlatTypeMappings{
			sql.INTEGER: sql.MapSignedInt64(
				sql.MapStatic("BIGINT"),
				sql.MapStatic("DECIMAL(38,0)", sql.AlsoCompatibleWith("DECIMAL")),
			),
			sql.NUMBER:   sql.MapStatic("FLOAT"),
			sql.BOOLEAN:  sql.MapStatic("BIT"),
			sql.OBJECT:   sql.MapStatic("VARCHAR(MAX)", sql.AlsoCompatibleWith("VARCHAR"), sql.UsingConverter(checkedStringLength(sql.ToJsonString))),
			sql.ARRAY:    sql.MapStatic("VARCHAR(MAX)", sql.AlsoCompatibleWith("VARCHAR"), sql.UsingConverter(checkedStringLength(sql.ToJsonString))),
			sql.BINARY:   sql.MapStatic("VARBINARY(MAX)", sql.AlsoCompatibleWith("VARBINARY")),
			sql.MULTIPLE: sql.MapStatic("VARCHAR(MAX)", sql.AlsoCompatibleWith("VARCHAR"), sql.UsingConverter(checkedStringLength(sql.ToJsonString))),
			sql.STRING_INTEGER: sql.MapStringMaxLen(
				sql.MapStatic("DECIMAL(38,0)", sql.AlsoCompatibleWith("DECIMAL"), sql.UsingConverter(sql.StrToInt)),
				sql.MapStatic("VARCHAR(MAX)", sql.AlsoCompatibleWith("VARCHAR"), sql.UsingConverter(sql.ToStr)),
				// A 96-bit integer is 39 characters long, but not all 39 digit
				// integers will fit in one.
				38,
			),
			sql.STRING_NUMBER: sql.MapStatic("FLOAT", sql.UsingConverter(sql.StrToFloat(nil, nil, nil))),
			sql.STRING: sql.MapString(sql.StringMappings{
				Fallback: primaryKeyTextType,
				WithFormat: map[string]sql.MapProjectionFn{
					"date":      dateMapping,
					"date-time": datetimeMapping,
					"time":      timeMapping,
				},
			}),
		},
		// NB: We are not using NOT NULL text so that all columns are created as
		// nullable. This is necessary because Fabric Warehouse does not support
		// dropping a NOT NULL constraint, so we need to create columns as
		// nullable to preserve the ability to change collection schema fields
		// from required to not required or add/remove fields from the
		// materialization.
	)

	return sql.Dialect{
		MigratableTypes: sql.MigrationSpecs{
			"bigint":    {sql.NewMigrationSpec([]string{"FLOAT", "DECIMAL(38,0)", "VARCHAR(MAX)"})},
			"decimal":   {sql.NewMigrationSpec([]string{"FLOAT", "VARCHAR(MAX)"})},
			"float":     {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"})},
			"bit":       {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"}, sql.WithCastSQL(bitToStringCast))},
			"date":      {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"})},
			"datetime2": {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"})},
			"time":      {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"})},
			"varchar":   {sql.NewMigrationSpec([]string{"VARBINARY(MAX)"}, sql.WithCastSQL(stringToVarbinaryCast))},
			"varbinary": {sql.NewMigrationSpec([]string{"VARCHAR(MAX)"}, sql.WithCastSQL(varbinaryToStringCast))},
		},
		TableLocatorer: sql.TableLocatorFn(func(path []string) sql.InfoTableLocation {
			return sql.InfoTableLocation{TableSchema: path[1], TableName: path[2]}
		}),
		SchemaLocatorer: sql.SchemaLocatorFn(func(schema string) string { return schema }),
		ColumnLocatorer: sql.ColumnLocatorFn(func(field string) string { return field }),
		Identifierer: sql.IdentifierFn(sql.JoinTransform(".",
			sql.PassThroughTransform(
				func(s string) bool {
					return sql.IsSimpleIdentifier(s) && !slices.Contains(SQLSERVER_RESERVED_WORDS, strings.ToLower(s))
				},
				sql.QuoteTransform(`"`, `""`),
			))),
		Literaler: sql.ToLiteralFn(sql.QuoteTransform("'", "''")),
		Placeholderer: sql.PlaceholderFn(func(index int) string {
			// parameterIndex starts at 0, but sqlserver parameters start at @p1
			return fmt.Sprintf("@p%d", index+1)
		}),
		TypeMapper:               mapper,
		MaxColumnCharLength:      0,
		CaseInsensitiveColumns:   true,
		CaseInsensitiveResources: caseInsensitiveResources,
	}
}

func normalizeTime(str string) (any, error) {
	return strings.Replace(str, "z", "Z", 1), nil
}

func bitToStringCast(m sql.ColumnTypeMigration) string {
	return fmt.Sprintf(
		`CAST(CASE WHEN %s = 1 THEN 'true' WHEN %s = 0 THEN 'false' ELSE NULL END AS %s)`,
		m.Identifier, m.Identifier, m.BareDDL,
	)
}

// stringToVarbinaryCast decodes a base64-encoded VARCHAR column into native
// VARBINARY bytes. Used when the native_binary_column_type feature flag is
// enabled on a task that previously stored binary fields as base64 text.
func stringToVarbinaryCast(m sql.ColumnTypeMigration) string {
	return fmt.Sprintf(`BASE64_DECODE(%s)`, m.Identifier)
}

// varbinaryToStringCast encodes a VARBINARY column as a base64 VARCHAR, the
// canonical textual representation of binary data in Flow. Used when reverting
// from native binary back to base64 text storage.
func varbinaryToStringCast(m sql.ColumnTypeMigration) string {
	return fmt.Sprintf(`BASE64_ENCODE(%s)`, m.Identifier)
}

type queryParams struct {
	sql.Table
	URIs              []string
	StorageAccountKey string
	Bounds            []sql.MergeBound
}

// inferredDeletesParams renders the statement that removes the rows published
// before Boundary: deleting them, or with soft deletes setting their _meta/op
// to 'd'. Rows already marked 'd' are left alone, so they aren't rewritten or
// counted again by later backfills.
type inferredDeletesParams struct {
	sql.Table
	PublishedAtColumn *sql.Column
	OpColumn          *sql.Column
	Boundary          string
}

type migrateParams struct {
	SourceTable string
	TmpName     string
	Columns     []migrateColumn
}

type migrateColumn struct {
	Identifier string
	CastSQL    string
}

type templates struct {
	createTargetTable        *template.Template
	alterTableColumns        *template.Template
	createMigrationTable     *template.Template
	createLoadTable          *template.Template
	loadQuery                *template.Template
	loadQueryNoFlowDocument  *template.Template
	dropLoadTable            *template.Template
	createStoreTable         *template.Template
	storeDeleteQuery         *template.Template
	storeInsertQuery         *template.Template
	dropStoreTable           *template.Template
	storeCopyIntoDirectQuery *template.Template
	inferredDeletesQuery     *template.Template
	updateFence              *template.Template
}

func renderTemplates(dialect sql.Dialect) *templates {
	tplAll := sql.MustParseTemplate(dialect, "root", tplRoot)
	return &templates{
		createTargetTable:        tplAll.Lookup("createTargetTable"),
		alterTableColumns:        tplAll.Lookup("alterTableColumns"),
		createMigrationTable:     tplAll.Lookup("createMigrationTable"),
		createLoadTable:          tplAll.Lookup("createLoadTable"),
		loadQuery:                tplAll.Lookup("loadQuery"),
		loadQueryNoFlowDocument:  tplAll.Lookup("loadQueryNoFlowDocument"),
		dropLoadTable:            tplAll.Lookup("dropLoadTable"),
		createStoreTable:         tplAll.Lookup("createStoreTable"),
		storeDeleteQuery:         tplAll.Lookup("storeDeleteQuery"),
		storeInsertQuery:         tplAll.Lookup("storeInsertQuery"),
		dropStoreTable:           tplAll.Lookup("dropStoreTable"),
		storeCopyIntoDirectQuery: tplAll.Lookup("storeCopyIntoDirectQuery"),
		inferredDeletesQuery:     tplAll.Lookup("inferredDeletesQuery"),
		updateFence:              tplAll.Lookup("updateFence"),
	}
}

const tplRoot = `
{{ define "temp_name_load" -}}
flow_temp_table_load_{{ $.Binding }}
{{- end }}

{{ define "temp_name_store" -}}
flow_temp_table_store_{{ $.Binding }}
{{- end }}

{{ define "maybe_unbase64" -}}
{{- if eq $.DDL "VARBINARY(MAX)" -}}BASE64_DECODE({{$.Identifier}}){{ else }}{{$.Identifier}}{{ end }}
{{- end }}

{{ define "maybe_unbase64_lhs" -}}
{{- if eq $.DDL "VARBINARY(MAX)" -}}BASE64_DECODE(l.{{$.Identifier}}){{ else }}l.{{$.Identifier}}{{ end }}
{{- end }}

{{ define "createTargetTable" }}
CREATE TABLE {{$.Identifier}} (
{{- range $ind, $col := $.Columns }}
	{{- if $ind }},{{ end }}
	{{$col.Identifier}} {{$col.DDL}}
{{- end }}
);
{{ end }}

{{ define "alterTableColumns" }}
ALTER TABLE {{$.Identifier}} ADD
{{- range $ind, $col := $.AddColumns }}
	{{- if $ind }},{{ end }}
	{{$col.Identifier}} {{$col.NullableDDL}}
{{- end }};
{{ end }}

{{ define "createMigrationTable" }}
CREATE TABLE {{$.TmpName}} AS SELECT
{{- range $ind, $col := $.Columns }}
	{{- if $ind }},{{ end }}
	{{ if $col.CastSQL -}} {{ $col.CastSQL }} AS {{$col.Identifier}} {{- else -}} {{$col.Identifier}} {{- end }}
{{- end }}
	FROM {{$.SourceTable}};
{{ end }}

{{ define "createLoadTable" }}
CREATE TABLE {{ template "temp_name_load" $ }} (
{{- range $ind, $key := $.Keys }}
	{{- if $ind }},{{ end }}
	{{$key.Identifier}} {{- if eq $key.DDL "VARBINARY(MAX)" }} VARCHAR(MAX) {{- else }} {{$key.DDL}} {{- end }}
{{- end }}
);

COPY INTO {{ template "temp_name_load" $ }}
({{- range $ind, $key := $.Keys }}{{- if $ind }}, {{ end }}{{$key.Identifier}}{{- end }})
FROM {{ range $ind, $uri := $.URIs }}{{- if $ind }}, {{ end }}{{ Literal $uri }}{{- end }}
WITH (
	FILE_TYPE = 'CSV',
	COMPRESSION = 'Gzip',
	FIELDQUOTE = '{{ Backtick }}',
	CREDENTIAL = (IDENTITY='Storage Account Key', SECRET={{ Literal $.StorageAccountKey }})
);
{{ end }}

{{ define "loadQuery" }}
SELECT {{ $.Binding }}, r.{{$.Document.Identifier}}
FROM {{ template "temp_name_load" . }} AS l
JOIN {{ $.Identifier}} AS r
{{- range $ind, $bound := $.Bounds }}
	{{ if $ind }} AND {{ else }} ON  {{ end -}}
	{{ template "maybe_unbase64_lhs" $bound }} = r.{{ $bound.Identifier }}
	{{- if $bound.LiteralLower }} AND r.{{ $bound.Identifier }} >= {{ $bound.LiteralLower }} AND r.{{ $bound.Identifier }} <= {{ $bound.LiteralUpper }}{{ end }}
{{- end }}
{{ end }}

-- Templated query for no_flow_document feature flag - reconstructs JSON from root-level columns

{{ define "uncast" -}}
{{ $ident := printf "%s.%s" $.Alias $.Identifier }}
{{- if eq $.AsFlatType "string_integer" -}}
	CAST({{ $ident }} AS VARCHAR(MAX))
{{- else if eq $.AsFlatType "string_number" -}}
	CAST({{ $ident }} AS VARCHAR(MAX))
{{- else if and (eq $.AsFlatType "string") (eq $.Format "date") (not $.IsPrimaryKey) -}}
	FORMAT({{ $ident }}, 'yyyy-MM-dd')
{{- else if and (eq $.AsFlatType "string") (eq $.Format "date-time") (not $.IsPrimaryKey) -}}
	FORMAT({{ $ident }} AT TIME ZONE 'UTC', 'yyyy-MM-ddTHH:mm:ss.FFFFFF') + 'Z'
{{- else if and (eq $.AsFlatType "string") (eq $.Format "time") (not $.IsPrimaryKey) -}}
	FORMAT({{ $ident }}, 'HH:mm:ss.FFFFFF')
{{- else -}}
	{{ $ident }}
{{- end -}}
{{- end }}

{{ define "loadQueryNoFlowDocument" }}
SELECT {{ $.Binding }}, 
	JSON_OBJECT(
		{{- range $i, $col := $.RootPropertyColumns}}
			{{- if $i}},{{end}}
		{{Literal $col.RootProperty}}: {{ template "uncast" (ColumnWithAlias $col "r") }}
		{{- end}}
	) as flow_document
FROM {{ template "temp_name_load" . }} AS l
JOIN {{ $.Identifier}} AS r
{{- range $ind, $bound := $.Bounds }}
	{{ if $ind }} AND {{ else }} ON  {{ end -}}
	{{ template "maybe_unbase64_lhs" $bound }} = r.{{ $bound.Identifier }}
	{{- if $bound.LiteralLower }} AND r.{{ $bound.Identifier }} >= {{ $bound.LiteralLower }} AND r.{{ $bound.Identifier }} <= {{ $bound.LiteralUpper }}{{ end }}
{{- end }}
{{ end }}

{{ define "dropLoadTable" }}
DROP TABLE {{ template "temp_name_load" $ }};
{{- end }}

{{ define "createStoreTable" -}}
CREATE TABLE {{ template "temp_name_store" $ }} (
{{- range $ind, $col := $.Columns }}
	{{- if $ind }},{{ end }}
	{{$col.Identifier}} {{- if eq $col.DDL "VARBINARY(MAX)" }} VARCHAR(MAX) {{- else }} {{$col.DDL}} {{- end }}
{{- end }},
	_flow_delete BIT
);

COPY INTO {{ template "temp_name_store" $ }}
({{- range $ind, $col := $.Columns }}{{- if $ind }}, {{ end }}{{$col.Identifier}}{{- end }}, _flow_delete)
FROM {{ range $ind, $uri := $.URIs }}{{- if $ind }}, {{ end }}{{ Literal $uri }}{{- end }}
WITH (
	FILE_TYPE = 'CSV',
	COMPRESSION = 'Gzip',
	FIELDQUOTE = '{{ Backtick }}',
	CREDENTIAL = (IDENTITY='Storage Account Key', SECRET={{ Literal $.StorageAccountKey }})
);
{{- end }}

-- Azure Fabric Warehouse doesn't yet support an actual "merge" query,
-- so the best we can do is a delete followed by an insert. A true
-- merge query may eventually be supported and we should switch to using
-- that when it is. The staging table is also used when there is nothing
-- to merge but binary columns must be converted from the staged CSV
-- data, which is base64 encoded; the delete is skipped in that case.

{{ define "storeDeleteQuery" }}
DELETE r
FROM {{$.Identifier}} AS r
INNER JOIN {{ template "temp_name_store" $ }} AS l
{{- range $ind, $bound := $.Bounds }}
	{{ if $ind }} AND {{ else }} ON  {{ end -}}
	{{ template "maybe_unbase64_lhs" $bound }} = r.{{ $bound.Identifier }}
	{{- if $bound.LiteralLower }} AND r.{{ $bound.Identifier }} >= {{ $bound.LiteralLower }} AND r.{{ $bound.Identifier }} <= {{ $bound.LiteralUpper }}{{ end }}
{{- end }};
{{ end }}

{{ define "storeInsertQuery" }}
INSERT INTO {{$.Identifier}} ({{- range $ind, $col := $.Columns }}{{- if $ind }}, {{ end }}{{$col.Identifier}}{{- end }})
SELECT {{ range $ind, $col := $.Columns }}{{- if $ind }}, {{ end }}{{ template "maybe_unbase64" $col }}{{- end }}
FROM {{ template "temp_name_store" $ }}
WHERE _flow_delete = 0;
{{ end }}

{{ define "dropStoreTable" }}
DROP TABLE {{ template "temp_name_store" $ }};
{{- end }}

-- storeCopyIntoDirectQuery is used when there is no data to
-- merge and none of the columns are binary. In this case the
-- data can be loaded directly into the target table.

{{ define "storeCopyIntoDirectQuery" }}
COPY INTO {{$.Identifier}}
({{- range $ind, $col := $.Columns }}{{- if $ind }}, {{ end }}{{$col.Identifier}}{{- end }})
FROM {{ range $ind, $uri := $.URIs }}{{- if $ind }}, {{ end }}{{ Literal $uri }}{{- end }}
WITH (
	FILE_TYPE = 'CSV',
	COMPRESSION = 'Gzip',
	FIELDQUOTE = '{{ Backtick }}',
	CREDENTIAL = (IDENTITY='Storage Account Key', SECRET={{ Literal $.StorageAccountKey }})
);
{{ end }}

{{ define "inferredDeletesQuery" }}
{{- if $.OpColumn }}
UPDATE {{ $.Identifier }} SET {{ $.OpColumn.Identifier }} = 'd' WHERE {{ $.PublishedAtColumn.Identifier }} < {{ Literal $.Boundary }} AND ({{ $.OpColumn.Identifier }} IS NULL OR {{ $.OpColumn.Identifier }} <> 'd');
{{- else }}
DELETE FROM {{ $.Identifier }} WHERE {{ $.PublishedAtColumn.Identifier }} < {{ Literal $.Boundary }};
{{- end }}
{{ end }}

{{ define "updateFence" }}
UPDATE {{ Identifier $.TablePath }}
	SET   "checkpoint" = {{ Literal (Base64Std $.Checkpoint) }}
	WHERE materialization = {{ Literal $.Materialization.String }}
	AND   key_begin = {{ $.KeyBegin }}
	AND   key_end   = {{ $.KeyEnd }}
	AND   fence     = {{ $.Fence }};
{{ end }}
`
