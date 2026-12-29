package main

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/estuary/flow/go/protocols/fdb/tuple"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	infinityTimestamp               = "9999-12-31T23:59:59Z"
	negativeInfinityTimestamp       = "0000-01-01T00:00:00Z"
	infinityDate                    = "9999-12-31"
	negativeInfinityDate            = "0000-01-01"
	rfc3339TimeFormat               = "15:04:05.999999999Z07:00"
	truncateColumnThreshold         = 8 * 1024 * 1024 // Leave room for several large fields within the 64 MiB document limit.
	extendedTruncateColumnThreshold = 32 * 1024 * 1024
)

func (db *postgresDatabase) fieldTruncationThreshold() int {
	if db.featureFlags["extended_field_truncation_threshold"] {
		return extendedTruncateColumnThreshold
	}
	return truncateColumnThreshold
}

func registerDatatypeTweaks(ctx context.Context, conn *pgx.Conn, m *pgtype.Map) error {
	// Prefer text format for 'timestamptz' column results. This is important because the
	// text format is reported in the configured time zone of the server (since we haven't
	// set it on our session) while the binary format is always a Unix microsecond timestamp
	// in UTC and then Go's time.Unix() turns that into a local-time value. Thus without this
	// customization backfills and replication will report the same instant in time in different
	// time zones. The easiest way to make them consistent is to just ask for text here.
	// Register custom codecs for 'timestamp' and 'timestamptz' column types. There are two
	// reasons for this:
	//   1. The timestamptz text format communicates a time zone while the binary format doesn't,
	//      so for consistency with replication (which is always text format) we need to prefer
	//      text format for backfills as well.
	//   2. Both 'timestamp' and 'timestamptz' need to handle dates with years greater than 9999 or less than 0 AD,
	var tsType = &pgtype.Type{Name: "timestamp", OID: pgtype.TimestampOID, Codec: &customTimestampCodec{}}
	var tstzType = &pgtype.Type{Name: "timestamptz", OID: pgtype.TimestamptzOID, Codec: &customTimestamptzCodec{}}
	m.RegisterType(tsType)
	m.RegisterType(tstzType)

	// Also prefer text format for the endpoints of 'tsrange' and 'tstzrange' values for the same reason.
	m.RegisterType(&pgtype.Type{Name: "tsrange", OID: pgtype.TstzrangeOID, Codec: &preferTextCodec{&pgtype.RangeCodec{ElementType: tsType}}})
	m.RegisterType(&pgtype.Type{Name: "tstzrange", OID: pgtype.TstzrangeOID, Codec: &preferTextCodec{&pgtype.RangeCodec{ElementType: tstzType}}})

	// Decode array column types into the dimensioned `pgtype.Array[any]` type rather than
	// the default behavior of a flattened `[]any` list.
	//
	// List of array type OIDs taken from initDefaultMap() at pgtype_default.go:110
	//
	// TODO(wgd): How does this apply to arrays of user-defined data types like enums?
	var arrayTypeOIDs = []uint32{
		pgtype.ACLItemArrayOID, pgtype.BitArrayOID, pgtype.BoolArrayOID, pgtype.BoxArrayOID, pgtype.BPCharArrayOID, pgtype.ByteaArrayOID, pgtype.QCharArrayOID, pgtype.CIDArrayOID,
		pgtype.CIDRArrayOID, pgtype.CircleArrayOID, pgtype.DateArrayOID, pgtype.DaterangeArrayOID, pgtype.Float4ArrayOID, pgtype.Float8ArrayOID, pgtype.InetArrayOID, pgtype.Int2ArrayOID,
		pgtype.Int4ArrayOID, pgtype.Int4rangeArrayOID, pgtype.Int8ArrayOID, pgtype.Int8rangeArrayOID, pgtype.IntervalArrayOID, pgtype.JSONArrayOID, pgtype.JSONBArrayOID, pgtype.JSONPathArrayOID,
		pgtype.LineArrayOID, pgtype.LsegArrayOID, pgtype.MacaddrArrayOID, pgtype.NameArrayOID, pgtype.NumericArrayOID, pgtype.NumrangeArrayOID, pgtype.OIDArrayOID, pgtype.PathArrayOID,
		pgtype.PointArrayOID, pgtype.PolygonArrayOID, pgtype.RecordArrayOID, pgtype.TextArrayOID, pgtype.TIDArrayOID, pgtype.TimeArrayOID, pgtype.TimestampArrayOID, pgtype.TimestamptzArrayOID,
		pgtype.TsrangeArrayOID, pgtype.TstzrangeArrayOID, pgtype.UUIDArrayOID, pgtype.VarbitArrayOID, pgtype.VarcharArrayOID, pgtype.XIDArrayOID,
	}
	for _, oid := range arrayTypeOIDs {
		var typ, ok = m.TypeForOID(oid)
		if !ok {
			return fmt.Errorf("error adjusting array codec: OID %d not found", oid)
		}
		codec, ok := typ.Codec.(*pgtype.ArrayCodec)
		if !ok {
			return fmt.Errorf("error adjusting array codec: OID %d does not have array codec", oid)
		}
		m.RegisterType(&pgtype.Type{
			Name:  typ.Name,
			OID:   typ.OID,
			Codec: &customDecodingCodec{decodeDimensionedArray, &pgtype.ArrayCodec{ElementType: codec.ElementType}},
		})
	}

	// 'Decode' JSON and JSONB column values by directly turning the bytes into a json.RawMessage
	// rather than unmarshalling them as the normal DecodeValue implementation for these types would.
	m.RegisterType(&pgtype.Type{
		Name:  "json",
		OID:   pgtype.JSONOID,
		Codec: &customDecodingCodec{decodeRawJSON, &pgtype.JSONCodec{Marshal: json.Marshal, Unmarshal: json.Unmarshal}},
	})
	m.RegisterType(&pgtype.Type{
		Name:  "jsonb",
		OID:   pgtype.JSONBOID,
		Codec: &customDecodingCodec{decodeRawJSONB, &pgtype.JSONBCodec{Marshal: json.Marshal, Unmarshal: json.Unmarshal}},
	})

	// Newer PGX versions have dedicated codecs for these types, which decode them differently
	// (XML as bytes, tsvector as a struct, xid8 as an integer). Keep capturing them as the text
	// strings we've always produced, using the same codec as unknown OIDs get in the transcoders.
	for _, t := range []struct {
		name string
		oid  uint32
	}{
		{"xml", pgtype.XMLOID}, {"_xml", pgtype.XMLArrayOID},
		{"tsvector", pgtype.TSVectorOID}, {"_tsvector", pgtype.TSVectorArrayOID},
		{"xid8", pgtype.XID8OID}, {"_xid8", pgtype.XID8ArrayOID},
	} {
		m.RegisterType(&pgtype.Type{Name: t.name, OID: t.oid, Codec: &pgtype.TextCodec{}})
	}

	// Query pg_catalog.pg_type for specific extension types we support, and install the
	// appropriate scalar and array codecs for them.
	var queryExtensionTypes = `
		SELECT t.oid, n.nspname, t.typname, t.typarray
		  FROM pg_catalog.pg_type t
		  JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace
		  WHERE n.nspname = 'public' AND t.typname IN ('citext');
	`
	var extensionTypes, err = conn.Query(ctx, queryExtensionTypes)
	if err != nil {
		return fmt.Errorf("error querying extension types: %w", err)
	}
	defer extensionTypes.Close()
	for extensionTypes.Next() {
		var typeOID, arrayOID uint32
		var schemaName, typeName string
		if err := extensionTypes.Scan(&typeOID, &schemaName, &typeName, &arrayOID); err != nil {
			return fmt.Errorf("error querying extension types: %w", err)
		}

		// Map the type name to the appropriate codec. This right here is the bit we'll need to tweak
		// if/when we support an extension type that isn't just a glorified string.
		//
		// But for now 'citext' is the only one, and it's a string, so there's no need making this
		// more complicated than it needs to be.
		var typeCodec = pgtype.TextCodec{}

		// Register mappings for the type and also arrays of that type
		var baseType = &pgtype.Type{OID: typeOID, Name: typeName, Codec: typeCodec}
		m.RegisterType(baseType)
		if arrayOID != 0 {
			var arrayCodec = &customDecodingCodec{decodeDimensionedArray, &pgtype.ArrayCodec{ElementType: baseType}}
			m.RegisterType(&pgtype.Type{OID: arrayOID, Name: "_" + typeName, Codec: arrayCodec})
		}
	}
	if extensionTypes.Err() != nil {
		return fmt.Errorf("error querying extension types: %w", err)
	}
	return nil
}

// The custom codec we register for timestamp columns.
type customTimestampCodec struct{ inner pgtype.TimestampCodec }

func (c *customTimestampCodec) FormatSupported(f int16) bool { return c.inner.FormatSupported(f) }
func (c *customTimestampCodec) PreferredFormat() int16       { return c.inner.PreferredFormat() }
func (c *customTimestampCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	return c.inner.PlanEncode(m, oid, format, value)
}
func (c *customTimestampCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	return c.inner.PlanScan(m, oid, format, target)
}
func (c *customTimestampCodec) DecodeDatabaseSQLValue(m *pgtype.Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	return c.inner.DecodeDatabaseSQLValue(m, oid, format, src)
}
func (c *customTimestampCodec) DecodeValue(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	var val, err = c.inner.DecodeValue(m, oid, format, src)
	if _, ok := err.(*time.ParseError); ok {
		// PostgreSQL supports dates/timestamps with years greater than 9999 or less than 0 AD,
		// but Go time.Parse() doesn't and neither can they be represented as RFC3339 timestamps,
		// so we detect a parse error and replace it with a sentinel value that can.
		return negativeInfinityTimestamp, nil
	} else if err != nil {
		return nil, err
	}
	return val, nil
}

// The custom codec we register for timestamptz columns.
type customTimestamptzCodec struct{ inner pgtype.TimestamptzCodec }

func (c *customTimestamptzCodec) FormatSupported(f int16) bool { return c.inner.FormatSupported(f) }
func (c *customTimestamptzCodec) PreferredFormat() int16       { return pgtype.TextFormatCode }
func (c *customTimestamptzCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	return c.inner.PlanEncode(m, oid, format, value)
}
func (c *customTimestamptzCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	return c.inner.PlanScan(m, oid, format, target)
}
func (c *customTimestamptzCodec) DecodeDatabaseSQLValue(m *pgtype.Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	return c.inner.DecodeDatabaseSQLValue(m, oid, format, src)
}
func (c *customTimestamptzCodec) DecodeValue(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	var val, err = c.inner.DecodeValue(m, oid, format, src)
	if _, ok := err.(*time.ParseError); ok {
		// PostgreSQL supports dates/timestamps with years greater than 9999 or less than 0 AD,
		// but Go time.Parse() doesn't and neither can they be represented as RFC3339 timestamps,
		// so we detect a parse error and replace it with a sentinel value that can.
		return negativeInfinityTimestamp, nil
	} else if err != nil {
		return nil, err
	}
	return val, nil
}

// preferTextCodec wraps a PGX datatype codec to make it always report text as its preferred format if supported.
type preferTextCodec struct{ inner pgtype.Codec }

func (c *preferTextCodec) FormatSupported(f int16) bool { return c.inner.FormatSupported(f) }
func (c *preferTextCodec) PreferredFormat() int16 {
	if c.FormatSupported(pgtype.TextFormatCode) {
		return pgtype.TextFormatCode
	}
	return c.inner.PreferredFormat()
}
func (c *preferTextCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	return c.inner.PlanEncode(m, oid, format, value)
}
func (c *preferTextCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	return c.inner.PlanScan(m, oid, format, target)
}
func (c *preferTextCodec) DecodeDatabaseSQLValue(m *pgtype.Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	return c.inner.DecodeDatabaseSQLValue(m, oid, format, src)
}
func (c *preferTextCodec) DecodeValue(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	return c.inner.DecodeValue(m, oid, format, src)
}

// customDecodingCodec wraps an inner codec but overrides the DecodeValue function with a custom version.
type customDecodingCodec struct {
	decode func(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error)
	inner  pgtype.Codec
}

func (c *customDecodingCodec) FormatSupported(f int16) bool { return c.inner.FormatSupported(f) }
func (c *customDecodingCodec) PreferredFormat() int16       { return c.inner.PreferredFormat() }
func (c *customDecodingCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	return c.inner.PlanEncode(m, oid, format, value)
}
func (c *customDecodingCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	return c.inner.PlanScan(m, oid, format, target)
}
func (c *customDecodingCodec) DecodeDatabaseSQLValue(m *pgtype.Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	return c.inner.DecodeDatabaseSQLValue(m, oid, format, src)
}
func (c *customDecodingCodec) DecodeValue(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	return c.decode(m, oid, format, src)
}

// decodeDimensionedArray is a custom DecodeValue function which decodes into a `pgtype.Array[any]`
func decodeDimensionedArray(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}
	var dst pgtype.Array[any]
	err := m.PlanScan(oid, format, &dst).Scan(src, &dst)
	return dst, err
}

// decodeRawJSON is a custom DecodeValue function which turns the input bytes directly into a json.RawMessage.
func decodeRawJSON(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}
	fixUnpairedSurrogates(src)
	return json.RawMessage(src), nil
}

// decodeRawJSONB is a custom DecodeValue function which turns the input bytes directly into a json.RawMessage,
// but if the input format is binary it strips off a leading '0x01' prefix.
func decodeRawJSONB(m *pgtype.Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}
	if format == pgtype.BinaryFormatCode {
		if len(src) == 0 || src[0] != 1 {
			return nil, fmt.Errorf("invalid binary-format jsonb value: %#v", src)
		}
		src = src[1:]
	}
	return json.RawMessage(src), nil
}

// fixUnpairedSurrogates handles a very niche edge case. It is possible to store a JSON value into a JSON
// column in Postgres which contains a string with escapes like "\uD83D\u200B\uDE14". This specific example
// satisfies the formal grammar of JSON values but is not valid Unicode (it's a surrogate pair with a ZWSP
// slapped improperly in the middle), and per RFC 8259 "The behavior of software that receives JSON texts
// containing such values is unpredictable".
//
// When such a value occurs as a `json.RawMessage` the Go JSON marshaller will emit it unchanged, but the
// Rust serde_json parser will reject the document containing it as invalid JSON. So we need to translate
// any unpaired surrogate codepoints into U+FFFD replacement characters instead.
//
// As far as I'm aware, it is not possible for this to occur with the equivalent raw UTF-8 bytes, because
// PostgreSQL rejects that as invalid UTF-8 when you try to insert the value. Similarly it cannot occur in
// a JSONB column because the values are required to be valid Unicode text.
func fixUnpairedSurrogates(buf []byte) {
	var i = 0
	for i < len(buf) {
		// Jump to the next backslash, or return immediately if there isn't one
		if off := bytes.IndexByte(buf[i:], '\\'); off >= 0 {
			i += off
		} else {
			return
		}

		// If there's less than 6 bytes left it can't be a proper \uXXXX escape sequence so we're done
		if len(buf)-i < 6 {
			return
		}

		// Per RFC 8259, all valid escapes other than \uXXXX consist of a backslash followed by a
		// single byte so we can just skip ahead two bytes if it's not "\u" here.
		if buf[i+1] != 'u' {
			i += 2
			continue
		}

		// Parse the codepoint
		var codepoint = parseHex16(buf[i+2 : i+6])

		// High surrogates must be followed by low surrogate
		if 0xD800 <= codepoint && codepoint <= 0xDBFF {
			if i+12 <= len(buf) && buf[i+6] == '\\' && buf[i+7] == 'u' {
				// Low surrogate means the pair is valid
				var codepoint = parseHex16(buf[i+8 : i+12])
				if 0xDC00 <= codepoint && codepoint <= 0xDFFF {
					i += 12
					continue
				}
			}

			// High surrogate not followed by a Unicode escape, rewrite to U+FFFD
			buf[i+2], buf[i+3], buf[i+4], buf[i+5] = 'F', 'F', 'F', 'D'
			i += 6
			continue
		}

		// Low surrogates on their own are always invalid
		if 0xDC00 <= codepoint && codepoint <= 0xDFFF {
			buf[i+2], buf[i+3], buf[i+4], buf[i+5] = 'F', 'F', 'F', 'D'
			i += 6
			continue
		}

		// Not a surrogate, skip past it
		i += 6
	}
}

// parseHex16 parses four hex digits into the equivalent uint16 value
func parseHex16(buf []byte) uint16 {
	var val uint16
	for i := range 4 {
		val <<= 4
		switch {
		case buf[i] >= '0' && buf[i] <= '9':
			val |= uint16(buf[i] - '0')
		case buf[i] >= 'a' && buf[i] <= 'f':
			val |= uint16(buf[i] - 'a' + 10)
		case buf[i] >= 'A' && buf[i] <= 'F':
			val |= uint16(buf[i] - 'A' + 10)
		default:
			// This particular hex parsing function is used to decode \uXXXX escapes
			// and it shouldn't be possible to end up with a non-hex value here, so
			// if we do encounter one zero is the safest value because it won't match
			// one of the Unicode codepoint ranges of interest.
			return 0
		}
	}
	return val
}

func oversizePlaceholderJSON(orig []byte) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"flow_truncated":true,"original_size":%d}`, len(orig)))
}

// maxJSONDepth is the number of levels of a JSON value that truncateDeeplyNestedJSON
// keeps. Flow's runtime empties any object or array nested more than 126 levels deep
// in a document, and a column value in /_meta/before starts 3 levels down. So a
// placeholder at level 123 of the value is the deepest one that survives.
const maxJSONDepth = 122

// truncateDeeplyNestedJSON replaces each object or array nested more than maxDepth
// levels deep in value with `{"flow_truncated":true}`. It returns value itself if
// nothing is that deep.
func truncateDeeplyNestedJSON(value json.RawMessage, maxDepth int) json.RawMessage {
	// Each level takes at least an opening and a closing bracket.
	if len(value) < 2*(maxDepth+1) {
		return value
	}

	var out []byte // Stays nil until the first cut
	var copied = 0 // Bytes of value before this index are already in out or were cut
	var depth = 0  // Nesting level at the current byte
	var inString = false
	for i := 0; i < len(value); i++ {
		if inString {
			switch value[i] {
			case '\\':
				i++ // Skip the escaped byte, which might be a quote
			case '"':
				inString = false
			}
			continue
		}
		switch value[i] {
		case '"':
			inString = true
		case '{', '[':
			depth++
			if depth == maxDepth+1 {
				out = append(out, value[copied:i]...)
				out = append(out, `{"flow_truncated":true}`...)
			}
		case '}', ']':
			if depth == maxDepth+1 {
				copied = i + 1
			}
			depth--
		}
	}
	if out == nil {
		return value
	}
	return append(out, value[copied:]...)
}

// translateRecordField "translates" a value from the PostgreSQL driver into
// an appropriate JSON-encodeable output format. As a concrete example, the
// PostgreSQL `cidr` type becomes a `*net.IPNet`, but the default JSON
// marshalling of a `net.IPNet` isn't a great fit and we'd prefer to use
// the `String()` method to get the usual "192.168.100.0/24" notation.
func (db *postgresDatabase) translateRecordField(discoveredColumnType postgresTypeDescription, isPrimaryKey bool, val any) (any, error) {
	switch discoveredColumnType.TypeName() {
	case "timetz":
		if x, ok := val.(string); ok {
			var formats = []string{
				"15:04:05.999999999Z07:00",
				"15:04:05.999999999Z07",
				"15:04:05Z07:00",
				"15:04:05Z07",
			}
			for _, format := range formats {
				if t, err := time.Parse(format, x); err == nil {
					return t.Format(rfc3339TimeFormat), nil
				}
			}
		}
	case "time":
		if t, ok := val.(pgtype.Time); ok {
			if db.featureFlags["time_as_time"] {
				return time.UnixMicro(t.Microseconds).UTC().Format(rfc3339TimeFormat), nil
			} else {
				return t.Microseconds, nil // Historical behavior
			}
		} else if val == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected value for column of type %q: %#v", discoveredColumnType, val)
	case "date":
		if t, ok := val.(time.Time); ok {
			if db.featureFlags["date_as_date"] {
				if t.Year() < 0 || t.Year() > 9999 {
					// A valid `format: date` satisfies the RFC3339 full-date production rule, which only
					// permits a positive 4-digit year. Replace out-of-range dates with the zero date.
					t = time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC)
				}
				return t.Format("2006-01-02"), nil
			} else {
				return formatRFC3339(t) // Historical behavior
			}
		} else if x, ok := val.(pgtype.InfinityModifier); ok {
			if !db.featureFlags["date_as_date"] {
				if x == pgtype.Infinity {
					return infinityTimestamp, nil
				}
				return negativeInfinityTimestamp, nil
			}
			if x == pgtype.Infinity {
				return infinityDate, nil
			}
			return negativeInfinityDate, nil
		} else if val == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected value for column of type %q: %#v", discoveredColumnType, val)
	}
	var truncateColumnThreshold = db.fieldTruncationThreshold()
	switch x := val.(type) {
	case net.HardwareAddr: // column types 'macaddr' and 'macaddr8'
		return x.String(), nil
	case [16]uint8: // column type 'uuid'
		return uuid.UUID(x).String(), nil
	case string:
		if len(x) > truncateColumnThreshold {
			return x[:truncateColumnThreshold], nil
		}
		return x, nil
	case []byte:
		if len(x) > truncateColumnThreshold {
			return x[:truncateColumnThreshold], nil
		}
		return x, nil
	case float32:
		if str, ok := stringifySpecialFloats(float64(x)); ok {
			return str, nil
		}
		if isPrimaryKey {
			return strconv.FormatFloat(float64(x), 'f', -1, 32), nil
		}
	case float64:
		if str, ok := stringifySpecialFloats(x); ok {
			return str, nil
		}
		if isPrimaryKey {
			return strconv.FormatFloat(x, 'f', -1, 64), nil
		}
	case json.RawMessage:
		if len(x) > truncateColumnThreshold {
			return oversizePlaceholderJSON(x), nil
		}
		if db.featureFlags["truncate_deeply_nested_json"] {
			return truncateDeeplyNestedJSON(x, maxJSONDepth), nil
		}
		return x, nil
	case pgtype.Array[any]:
		return db.translateArray(discoveredColumnType, isPrimaryKey, x)
	case pgtype.Range[any]:
		return db.stringifyRange(x, isPrimaryKey)
	case pgtype.Text:
		if len(x.String) > truncateColumnThreshold {
			return x.String[:truncateColumnThreshold], nil
		}
		return x.String, nil
	case pgtype.InfinityModifier:
		// Postgres has special timestamp values for "infinity" and "-infinity" which it handles
		// internally for performing comparisions. We do our best to represent these as an RFC3339
		// timestamp string here, as the smallest possible timestamp in the case of negative
		// infinity and the largest possible for infinity. There is also a pgtype.None infinity
		// modifier which is being left unhandled currently as I don't know that it has any meaning
		// for a captured value.
		switch x {
		case pgtype.Infinity:
			return infinityTimestamp, nil
		case pgtype.NegativeInfinity:
			return negativeInfinityTimestamp, nil
		}
	case time.Time:
		return formatRFC3339(x)
	case pgtype.Numeric:
		return x.Value() // Happily the stringified representations of "NaN", "Infinity", and "-Infinity" exactly match what we need
	case pgtype.Bits:
		return x.Value() // The Value() method encodes to the desired "0101" text string
	case pgtype.Interval:
		return formatInterval(x), nil
	case pgtype.Line:
		return x.Value()
	case pgtype.Lseg:
		return x.Value()
	case pgtype.Box:
		return x.Value()
	case pgtype.Path:
		return x.Value()
	case pgtype.Polygon:
		return x.Value()
	case pgtype.Circle:
		return x.Value()
	}

	return val, nil
}

// stringifySpecialFloats replaces the legal IEEE-754 values NaN/Infinity/-Infinity (which
// don't have a defined JSON representation) with equivalent strings.
func stringifySpecialFloats(x float64) (string, bool) {
	if math.IsNaN(x) {
		return "NaN", true
	} else if math.IsInf(x, +1) {
		return "Infinity", true
	} else if math.IsInf(x, -1) {
		return "-Infinity", true
	}
	return "", false
}

// formatInterval reproduces the interval text encoding of PGX v5.6.0, quirks included,
// because intervals may be collection keys and so captured values must never change.
func formatInterval(x pgtype.Interval) any {
	if !x.Valid {
		return nil
	}
	var buf []byte
	if x.Months != 0 {
		buf = strconv.AppendInt(buf, int64(x.Months), 10)
		buf = append(buf, " mon "...)
	}
	if x.Days != 0 {
		buf = strconv.AppendInt(buf, int64(x.Days), 10)
		buf = append(buf, " day"...)
	}
	if x.Microseconds != 0 {
		buf = append(buf, ' ')
		var abs = x.Microseconds
		if abs < 0 {
			abs = -abs
			buf = append(buf, '-')
		}
		const usPerSecond, usPerMinute, usPerHour = 1_000_000, 60 * 1_000_000, 60 * 60 * 1_000_000
		buf = fmt.Appendf(buf, "%02d:%02d:%02d", abs/usPerHour, (abs%usPerHour)/usPerMinute, (abs%usPerMinute)/usPerSecond)
		if us := abs % usPerSecond; us != 0 {
			buf = fmt.Appendf(buf, ".%06d", us)
		}
	}
	return string(buf)
}

var unknownElementType = postgresBasicType{Name: "unknown-range-element-type"}

func (db *postgresDatabase) stringifyRange(r pgtype.Range[any], isPrimaryKey bool) (string, error) {
	if r.LowerType == pgtype.Empty || r.UpperType == pgtype.Empty {
		return "empty", nil
	}

	var buf = new(strings.Builder)
	switch r.LowerType {
	case pgtype.Inclusive:
		buf.WriteString("[")
	case pgtype.Exclusive, pgtype.Unbounded:
		buf.WriteString("(")
	}
	if r.LowerType == pgtype.Inclusive || r.LowerType == pgtype.Exclusive {
		if translated, err := db.translateRecordField(unknownElementType, isPrimaryKey, r.Lower); err != nil {
			fmt.Fprintf(buf, "%v", r.Lower)
		} else {
			fmt.Fprintf(buf, "%v", translated)
		}
	}
	buf.WriteString(",")
	if r.UpperType == pgtype.Inclusive || r.UpperType == pgtype.Exclusive {
		if translated, err := db.translateRecordField(unknownElementType, isPrimaryKey, r.Upper); err != nil {
			fmt.Fprintf(buf, "%v", r.Upper)
		} else {
			fmt.Fprintf(buf, "%v", translated)
		}
	}
	switch r.UpperType {
	case pgtype.Inclusive:
		buf.WriteString("]")
	case pgtype.Exclusive, pgtype.Unbounded:
		buf.WriteString(")")
	}
	return buf.String(), nil
}

func formatRFC3339(t time.Time) (any, error) {
	if t.Year() < 0 || t.Year() > 9999 {
		// We could in theory clamp excessively large years to positive infinity, but this
		// is of limited usefulness since these are never real dates, they're mostly just
		// dumb typos like `20221` and so we might as well normalize errors consistently.
		return negativeInfinityTimestamp, nil
	}
	return t.Format(time.RFC3339Nano), nil
}

func (db *postgresDatabase) translateArray(discoveredColumnType postgresTypeDescription, isPrimaryKey bool, x pgtype.Array[any]) (any, error) {
	// Extract the element type of the array
	var elementType postgresTypeDescription
	if t, ok := discoveredColumnType.(postgresArrayType); ok {
		elementType = t.Items
	} else {
		return nil, fmt.Errorf("unable to extract element type from array type %v", discoveredColumnType)
	}

	// Translate the values of x.Elements in place (since we're discarding the original
	// pgtype.Array value after this).
	for idx := range x.Elements {
		var translated, err = db.translateRecordField(elementType, isPrimaryKey, x.Elements[idx])
		if err != nil {
			return nil, err
		}
		x.Elements[idx] = translated
	}

	// If we're supposed to produce flat element arrays, just return the elements array now.
	if db.featureFlags["flatten_arrays"] && !db.featureFlags["multidimensional_arrays"] {
		return x.Elements, nil
	}

	var dims = make([]int, 0)
	for _, dim := range x.Dims {
		dims = append(dims, int(dim.Length))
	}

	// If we're supposed to output the old object representation, return that object now.
	if !db.featureFlags["flatten_arrays"] && !db.featureFlags["multidimensional_arrays"] {
		return map[string]any{
			"dimensions": dims,
			"elements":   x.Elements,
		}, nil
	}

	// Otherwise we need to un-flatten the elements array into the appropriate dimensionality.
	return unflattenArray(x.Elements, dims)
}

func unflattenArray(elements []any, dims []int) (any, error) {
	// Special cases
	if len(dims) == 0 {
		return []any{}, nil
	} else if len(dims) == 1 {
		return elements, nil
	}

	// Validate correct element count (should always be the case since it's
	// coming from PostgreSQL, but just in case we ought to pad it out with
	// nulls or something)
	var cardinality = dims[0]
	for _, d := range dims[1:] {
		cardinality *= d
	}
	if len(elements) != cardinality {
		elements = append(elements, make([]any, cardinality-len(elements))...)
	}

	// Iterate from last dimension to first, chunking up the elements into slices
	// of the appropriate length and then replacing the original elements array
	// with the new chunked version. We won't need to actually do anything with
	// the first dimension since the elements array will have the appropriate
	// length once we reach it.
	for dimensionIndex := len(dims) - 1; dimensionIndex > 0; dimensionIndex-- {
		var dimensionSize = dims[dimensionIndex]
		var chunks = make([]any, len(elements)/dimensionSize)
		for idx := range chunks {
			chunks[idx] = elements[idx*dimensionSize : (idx+1)*dimensionSize]
		}
		elements = chunks
	}
	return elements, nil
}

func encodeKeyFDB(key any) (tuple.TupleElement, error) {
	switch key := key.(type) {
	case [16]uint8:
		var id, err = uuid.FromBytes(key[:])
		if err != nil {
			return nil, fmt.Errorf("error parsing uuid: %w", err)
		}
		return id.String(), nil
	case net.HardwareAddr: // column types 'macaddr' and 'macaddr8'
		return key.String(), nil
	case time.Time:
		return key.Format(sortableRFC3339Nano), nil
	case pgtype.InfinityModifier: // infinite 'timestamp', 'timestamptz', and 'date' values
		// A finite value's string starts with a digit, so "-infinity" sorts before every
		// finite value and "infinity" after, the same as in Postgres.
		switch key {
		case pgtype.Infinity:
			return "infinity", nil
		case pgtype.NegativeInfinity:
			return "-infinity", nil
		default:
			return nil, fmt.Errorf("unexpected infinity modifier %v", key)
		}
	case pgtype.Numeric:
		return encodePgNumericKeyFDB(key)
	default:
		return key, nil
	}
}

func decodeKeyFDB(t tuple.TupleElement) (interface{}, error) {
	switch t := t.(type) {
	case tuple.Tuple:
		if d := maybeDecodePgNumericTuple(t); d != nil {
			return d, nil
		}

		return nil, errors.New("failed in decoding the fdb tuple")
	default:
		return t, nil
	}
}
