package writer

import (
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// ParquetSchema consists of ParquetSchemaElement which represent the column name, if the column is
// required, and what are representation of the data type should be.
type ParquetSchema []ParquetSchemaElement

type ParquetSchemaElement struct {
	Name     string
	DataType ParquetDataType
	Required bool
	FieldId  *int32
	Scale    int32 // only applicable to LogicalTypeDecimal

	// VariantStringType is the type given to string values of a
	// LogicalTypeVariant column, so that a string carrying a format annotation
	// is stored with the variant type it would have had as a column of its own.
	// Types with no variant counterpart, and the zero value, store the string
	// as a variant string.
	VariantStringType ParquetDataType
}

// ParquetDataType provides a mapping for the JSON types we support to an appropriate parquet data
// type. We make use a both primitive and logical types for this.
//
// Primitive types are the basic data types of Parquet. We don't have a use for the INT32 or FLOAT32
// primitive types as-is, and we don't use INT96 which has been deprecated, although it would be
// nice to store very large integers otherwise. Logical types extend primitive types with metadata
// annotations for indicating different kinds of values that are represented by the underlying
// primitive type.
//
// Time and Timestamp logical types annotate INT64 primitive types to represent microseconds since
// midnight and the Unix epoch, respectively. We use microseconds instead of nanoseconds to maximize
// compatibility, since nanosecond resolution is new to the parquet specification and not widely
// supported.
//
// UUIDs are the binary representation of a 16 byte UUID, an annotate a FIXED_LEN_BYTE_ARRAY of the
// requisite length.
//
// Decimals use a FIXED_LEN_BYTE_ARRAY of length 16. They always have a precision of 38, and the
// scale is configurable. Values should be provided using the decimal128 type exported by the
// arrow-go package. This data type is intended to allow storing large exact-precision numeric values,
// often integers that would overflow an int64, and for that case would use a scale of 0.
//
// Intervals use a FIXED_LEN_BYTE_ARRAY of length 12 to store as three little-endian unsigned
// integers that represent durations at different granularities of time. The first stores a number
// in months, the second stores a number in days, and the third stores a number in milliseconds.
//
// Variants store semi-structured data as an unshredded Parquet Variant V1 group of two required
// BYTE_ARRAY fields: metadata and value. Values must be provided as JSON, and are encoded to the
// variant binary form as they are written. Column statistics are not written for variant columns,
// since byte-wise min/max values of the binary encoding are meaningless and potentially large.
//
// Values for integers and numbers may be provided as strings, as long as those strings can be
// parsed into their numeric values, as with strings with numeric format annotations in their JSON
// schemas. Similarly, values for binary columns must be provided as base64-encoded strings. Date,
// time, timestamp, UUID, and interval should must be provided as strings in their respective
// formats.
type ParquetDataType int

const (
	PrimitiveTypeInteger      ParquetDataType = iota // INT64 primitive type
	PrimitiveTypeNumber                              // DOUBLE primitive type, which is a 64-bit float
	PrimitiveTypeBoolean                             // BOOLEAN primitive type
	PrimitiveTypeBinary                              // BYTE_ARRAY primitive type
	LogicalTypeString                                // Extends BYTE_ARRAY
	LogicalTypeJson                                  // Extends BYTE_ARRAY
	LogicalTypeDate                                  // Extends BYTE_ARRAY
	LogicalTypeTime                                  // Extends INT64
	LogicalTypeTimestamp                             // Extends INT64, microsecond precision
	LogicalTypeTimestampNanos                        // Extends INT64, nanosecond precision
	LogicalTypeUuid                                  // Extends FIXED_LEN_BYTE_ARRAY, with a length of 16 bytes
	LogicalTypeDecimal                               // Extends FIXED_LEN_BYTE_ARRAY, with a length of 16 bytes
	LogicalTypeInterval                              // Extends FIXED_LEN_BYTE_ARRAY, with a length of 12 bytes
	LogicalTypeVariant                               // Group of required BYTE_ARRAY metadata and value fields
	LogicalTypeUnknown                               // Must always be nil
)

// makeNode translates a ParquetSchemaElement into an actual parquet schema node.
func makeNode(e ParquetSchemaElement) schema.Node {
	repetition := parquet.Repetitions.Required
	if !e.Required {
		repetition = parquet.Repetitions.Optional
	}
	fieldId := int32(-1)
	if e.FieldId != nil {
		fieldId = *e.FieldId
	}

	switch e.DataType {
	case PrimitiveTypeInteger:
		return schema.NewInt64Node(e.Name, repetition, fieldId)
	case PrimitiveTypeNumber:
		return schema.NewFloat64Node(e.Name, repetition, fieldId)
	case PrimitiveTypeBoolean:
		return schema.NewBooleanNode(e.Name, repetition, fieldId)
	case PrimitiveTypeBinary:
		return schema.NewByteArrayNode(e.Name, repetition, fieldId)
	case LogicalTypeString:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.StringLogicalType{},
			parquet.Types.ByteArray,
			-1,
			fieldId,
		))
	case LogicalTypeUuid:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.UUIDLogicalType{},
			parquet.Types.FixedLenByteArray,
			16,
			fieldId,
		))
	case LogicalTypeJson:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.JSONLogicalType{},
			parquet.Types.ByteArray,
			-1,
			fieldId,
		))
	case LogicalTypeDate:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.DateLogicalType{},
			parquet.Types.Int32,
			-1,
			fieldId,
		))
	case LogicalTypeTime:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.NewTimeLogicalType(true, schema.TimeUnitMicros),
			parquet.Types.Int64,
			-1,
			fieldId,
		))
	case LogicalTypeTimestamp:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.NewTimestampLogicalType(true, schema.TimeUnitMicros),
			parquet.Types.Int64,
			-1,
			fieldId,
		))
	case LogicalTypeTimestampNanos:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.NewTimestampLogicalType(true, schema.TimeUnitNanos),
			parquet.Types.Int64,
			-1,
			fieldId,
		))
	case LogicalTypeVariant:
		// An unshredded Parquet Variant V1 group: the group node carries the
		// column's field ID, while the metadata and value sub-fields are part
		// of the variant encoding rather than columns of the table schema and
		// so carry no field IDs.
		return schema.Must(schema.NewGroupNodeLogical(
			e.Name,
			repetition,
			schema.FieldList{
				schema.MustPrimitive(schema.NewPrimitiveNode("metadata", parquet.Repetitions.Required, parquet.Types.ByteArray, -1, -1)),
				schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Required, parquet.Types.ByteArray, -1, -1)),
			},
			schema.VariantLogicalType{},
			fieldId,
		))
	case LogicalTypeInterval:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.IntervalLogicalType{},
			parquet.Types.FixedLenByteArray,
			12,
			fieldId,
		))
	case LogicalTypeUnknown:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.UnknownLogicalType{},
			parquet.Types.Undefined,
			-1,
			fieldId,
		))
	case LogicalTypeDecimal:
		return schema.Must(schema.NewPrimitiveNodeLogical(
			e.Name,
			repetition,
			schema.NewDecimalLogicalType(38, e.Scale),
			parquet.Types.FixedLenByteArray,
			16,
			fieldId,
		))
	default:
		panic(fmt.Sprintf("makeNode unknown type: %d", e.DataType))
	}
}

type parquetSchemaConfig struct {
	durationAsString   bool
	arrayAsString      bool
	objectAsString     bool
	timeAsString       bool
	uuidAsString       bool
	timestampAsNanos   bool
	jsonAsVariant      bool
	intStringsByBounds bool
}

// jsonDataType resolves the data type of a JSON-shaped location (array,
// object, or multiple types). Variant takes precedence over an as-string
// option: connectors that can't store the JSON logical type set both, and the
// variant encoding is only produced when explicitly requested.
func (cfg parquetSchemaConfig) jsonDataType(asString bool) ParquetDataType {
	if cfg.jsonAsVariant {
		return LogicalTypeVariant
	}
	return typeOrString(LogicalTypeJson, asString)
}

type ParquetSchemaOption func(*parquetSchemaConfig)

func WithParquetSchemaDurationAsString() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.durationAsString = true
	}
}

func WithParquetSchemaArrayAsString() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.arrayAsString = true
	}
}

func WithParquetSchemaObjectAsString() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.objectAsString = true
	}
}

func WithParquetTimeAsString() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.timeAsString = true
	}
}

func WithParquetUUIDAsString() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.uuidAsString = true
	}
}

func WithParquetTimestampAsNanoseconds() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.timestampAsNanos = true
	}
}

func WithParquetSchemaJSONAsVariant() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.jsonAsVariant = true
	}
}

// WithParquetIntegerStringsSizedByBounds sizes a `format: integer` string's
// column by its inferred bounds (x-str-minimum / x-str-maximum), as
// integerStringType describes.
func WithParquetIntegerStringsSizedByBounds() ParquetSchemaOption {
	return func(cfg *parquetSchemaConfig) {
		cfg.intStringsByBounds = true
	}
}

var (
	minInt64Big = big.NewInt(math.MinInt64)
	maxInt64Big = big.NewInt(math.MaxInt64)
	// A decimal(38, 0) can hold values whose absolute value is less than 10^38.
	maxDecimal38Exclusive = new(big.Int).Exp(big.NewInt(10), big.NewInt(38), nil)
)

// integerStringType returns the smallest column type for a `format: integer`
// string that holds its numeric-string bounds s: INT64 when they lie within
// int64, DECIMAL(38, 0) when they fit in 38 digits, and STRING otherwise.
//
// An unset bound is assumed to fit the smallest type, as a location without
// any bounds is assumed to fit INT64. A bound that doesn't parse as
// an integer leaves the column INT64.
func integerStringType(s *pf.Inference_String) ParquetDataType {
	lo, okLo := parseStrBound(s.StrMinimum)
	hi, okHi := parseStrBound(s.StrMaximum)
	if !okLo || !okHi {
		return PrimitiveTypeInteger
	}

	if fitsInt64(lo) && fitsInt64(hi) {
		return PrimitiveTypeInteger
	}
	if fitsDecimal38(lo) && fitsDecimal38(hi) {
		return LogicalTypeDecimal
	}
	return LogicalTypeString
}

// parseStrBound parses a numeric-string bound, returning nil for an unset one.
func parseStrBound(b string) (*big.Int, bool) {
	if b == "" {
		return nil, true
	}
	return m.ParseStringFormatInteger(b)
}

// fitsInt64 reports whether bound n, or an unset bound, lies within int64.
func fitsInt64(n *big.Int) bool {
	return n == nil || (n.Cmp(minInt64Big) >= 0 && n.Cmp(maxInt64Big) <= 0)
}

// fitsDecimal38 reports whether bound n, or an unset bound, fits in a
// DECIMAL(38, 0).
func fitsDecimal38(n *big.Int) bool {
	return n == nil || new(big.Int).Abs(n).Cmp(maxDecimal38Exclusive) < 0
}

func ProjectionToParquetSchemaElement(p pf.Projection, castToString bool, opts ...ParquetSchemaOption) ParquetSchemaElement {
	cfg := parquetSchemaConfig{}
	for _, o := range opts {
		o(&cfg)
	}

	out := ParquetSchemaElement{
		Name:     p.Field,
		Required: !slices.Contains(p.Inference.Types, "null") && (p.Inference.Exists == pf.Inference_MUST || p.Inference.DefaultJson != nil),
	}

	if castToString {
		out.DataType = LogicalTypeString
		return out
	}

	if numFormat, ok := m.AsFormattedNumeric(&p); ok {
		if numFormat == m.StringFormatInteger {
			if cfg.intStringsByBounds {
				out.DataType = integerStringType(p.Inference.String_)
			} else {
				out.DataType = PrimitiveTypeInteger
			}
		} else {
			out.DataType = PrimitiveTypeNumber
		}

		return out
	}

	hadType := false
	for _, t := range p.Inference.Types {
		if t == "null" {
			continue
		}

		if hadType {
			out.DataType = cfg.jsonDataType(cfg.objectAsString)
			break
		}

		hadType = true

		switch t {
		case "array":
			out.DataType = cfg.jsonDataType(cfg.arrayAsString)
		case "object":
			out.DataType = cfg.jsonDataType(cfg.objectAsString)
		case "boolean":
			out.DataType = PrimitiveTypeBoolean
		case "integer":
			out.DataType = PrimitiveTypeInteger
		case "number":
			out.DataType = PrimitiveTypeNumber
		case "string":
			out.DataType = cfg.stringDataType(p.Inference.String_)
		}
	}

	if !hadType {
		out.DataType = LogicalTypeUnknown
	}

	// A variant column stores its string values with the type they would have
	// had as a column of their own, which is the same resolution applied here
	// so that the connector's as-string options apply equally to both.
	if out.DataType == LogicalTypeVariant && p.Inference.String_ != nil {
		out.VariantStringType = cfg.stringDataType(p.Inference.String_)
	}

	return out
}

// stringDataType resolves the data type of a string location from its content
// encoding and format annotations.
func (cfg parquetSchemaConfig) stringDataType(s *pf.Inference_String) ParquetDataType {
	if s.ContentEncoding == "base64" {
		return PrimitiveTypeBinary
	}

	switch s.Format {
	case "date":
		return LogicalTypeDate
	case "date-time":
		if cfg.timestampAsNanos {
			return LogicalTypeTimestampNanos
		}
		return LogicalTypeTimestamp
	case "duration":
		return typeOrString(LogicalTypeInterval, cfg.durationAsString)
	case "time":
		return typeOrString(LogicalTypeTime, cfg.timeAsString)
	case "uuid":
		return typeOrString(LogicalTypeUuid, cfg.uuidAsString)
	default:
		return LogicalTypeString
	}
}

func typeOrString[T ParquetDataType](base T, shouldString bool) T {
	if shouldString {
		return T(LogicalTypeString)
	}
	return base
}
