package sql

import (
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

func TestPublishedAtColumn(t *testing.T) {
	var column = func(field, ptr string, str *pf.Inference_String, userDDL bool) Column {
		return Column{
			Projection: Projection{Projection: pf.Projection{
				Field:     field,
				Ptr:       ptr,
				Inference: pf.Inference{String_: str},
			}},
			MappedType: MappedType{UserDefinedDDL: userDDL},
		}
	}
	var timestamp = &pf.Inference_String{Format: "date-time", ContentEncoding: "uuid"}

	for _, tc := range []struct {
		name    string
		values  []Column
		field   string
		wantErr string
	}{
		{
			name:   "qualifying column",
			values: []Column{column("other", "/other", nil, false), column("flow_published_at", "/_meta/uuid", timestamp, false)},
			field:  "flow_published_at",
		},
		{
			name:    "field excluded",
			values:  []Column{column("other", "/other", nil, false)},
			wantErr: "the binding excludes the flow_published_at field, which must be included to apply inferred deletes",
		},
		{
			name:    "user-defined DDL",
			values:  []Column{column("flow_published_at", "/_meta/uuid", timestamp, true)},
			wantErr: `field "flow_published_at" has a user-defined DDL type`,
		},
		{
			name:    "not a string",
			values:  []Column{column("flow_published_at", "/_meta/uuid", nil, false)},
			wantErr: `field "flow_published_at" projects /_meta/uuid without a string type, where a date-time with uuid encoding is required`,
		},
		{
			name:    "unexpected format",
			values:  []Column{column("flow_published_at", "/_meta/uuid", &pf.Inference_String{Format: "uuid"}, false)},
			wantErr: `field "flow_published_at" projects /_meta/uuid with the unexpected format "uuid" and content encoding "", where a date-time with uuid encoding is required`,
		},
		{
			name:   "later qualifying column wins over earlier mismatch",
			values: []Column{column("custom", "/_meta/uuid", timestamp, true), column("flow_published_at", "/_meta/uuid", timestamp, false)},
			field:  "flow_published_at",
		},
		{
			name:    "last mismatch is reported",
			values:  []Column{column("custom", "/_meta/uuid", timestamp, true), column("flow_published_at", "/_meta/uuid", nil, false)},
			wantErr: `field "flow_published_at" projects /_meta/uuid without a string type, where a date-time with uuid encoding is required`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var table = Table{Values: tc.values}
			col, err := table.PublishedAtColumn()
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, col)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.field, col.Field)
		})
	}
}

func TestMetaOpColumn(t *testing.T) {
	var column = func(field, ptr string, inf pf.Inference, userDDL bool) Column {
		return Column{
			Projection: Projection{Projection: pf.Projection{
				Field:     field,
				Ptr:       ptr,
				Inference: inf,
			}},
			MappedType: MappedType{UserDefinedDDL: userDDL},
		}
	}
	var str = pf.Inference{Types: []string{"string"}}
	var nullableStr = pf.Inference{Types: []string{"null", "string"}}
	var untyped = pf.Inference{Types: []string{
		"array", "boolean", "integer", "null", "number", "object", "string",
	}}
	var integer = pf.Inference{Types: []string{"integer"}}
	var dateTime = pf.Inference{
		Types:   []string{"string"},
		String_: &pf.Inference_String{Format: "date-time"},
	}
	const notAStringErr = `field "_meta/op" projects /_meta/op with the types ` +
		`["integer"], where a string is required`

	for _, tc := range []struct {
		name    string
		values  []Column
		field   string
		wantErr string
	}{
		{
			name: "qualifying column",
			values: []Column{
				column("other", "/other", str, false),
				column("_meta/op", "/_meta/op", str, false),
			},
			field: "_meta/op",
		},
		{
			name:   "nullable string",
			values: []Column{column("_meta/op", "/_meta/op", nullableStr, false)},
			field:  "_meta/op",
		},
		{
			name:   "field excluded",
			values: []Column{column("other", "/other", str, false)},
			wantErr: "the binding excludes the _meta/op field, which must be included " +
				"to apply inferred deletes as soft deletes",
		},
		{
			name:    "user-defined DDL",
			values:  []Column{column("_meta/op", "/_meta/op", str, true)},
			wantErr: `field "_meta/op" has a user-defined DDL type`,
		},
		{
			name:   "untyped",
			values: []Column{column("_meta/op", "/_meta/op", untyped, false)},
			wantErr: `field "_meta/op" projects /_meta/op with the types ` +
				`["array" "boolean" "integer" "number" "object" "string"], ` +
				`where a string is required`,
		},
		{
			name:    "not a string",
			values:  []Column{column("_meta/op", "/_meta/op", integer, false)},
			wantErr: notAStringErr,
		},
		{
			name:   "formatted string",
			values: []Column{column("_meta/op", "/_meta/op", dateTime, false)},
			wantErr: `field "_meta/op" projects /_meta/op with the unexpected format ` +
				`"date-time" and content encoding "", where a plain string is required`,
		},
		{
			name: "later qualifying column wins over earlier mismatch",
			values: []Column{
				column("custom", "/_meta/op", str, true),
				column("_meta/op", "/_meta/op", str, false),
			},
			field: "_meta/op",
		},
		{
			name: "last mismatch is reported",
			values: []Column{
				column("custom", "/_meta/op", str, true),
				column("_meta/op", "/_meta/op", integer, false),
			},
			wantErr: notAStringErr,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var table = Table{Values: tc.values}
			col, err := table.MetaOpColumn()
			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				require.Nil(t, col)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.field, col.Field)
		})
	}
}
