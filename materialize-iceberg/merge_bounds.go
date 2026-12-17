// TODO(whb): This file is mostly copied from the equivalent file in
// materialize-sql. They should be consolidated once I figure out how to make
// this feature more general.

package connector

import (
	"fmt"
	"time"

	"github.com/apache/iceberg-go"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	sql "github.com/estuary/connectors/materialize-sql"
)

type mergeBound struct {
	boilerplate.MappedProjection[mapped]
	LiteralLower string
	LiteralUpper string
}

// mergeBounds are the bounds of each of a binding's key fields.
type mergeBounds []mergeBound

// ProfileFields describes the bounds as sql.MergeBounds does.
func (bounds mergeBounds) ProfileFields() map[string]any {
	var out = make(sql.MergeBounds, len(bounds))
	for i, b := range bounds {
		out[i].Field = b.Field
		out[i].LiteralLower, out[i].LiteralUpper = b.LiteralLower, b.LiteralUpper
	}
	return out.ProfileFields()
}

type mergeBoundsBuilder struct {
	keys      []boilerplate.MappedProjection[mapped]
	literaler func(any) string

	lower []any
	upper []any
	// unbounded marks key columns whose observed values can't be ordered,
	// such as a date-time that doesn't parse.
	unbounded []bool
}

func newMergeBoundsBuilder(keys []boilerplate.MappedProjection[mapped]) *mergeBoundsBuilder {
	return &mergeBoundsBuilder{
		keys:      keys,
		literaler: sql.ToLiteralFn(sql.QuoteTransformEscapedBackslash("'", "\\'")),
	}
}

// nextKey updates the observed minimum and maximum key for a transaction. A
// null key field is an error, because a null has no order among the other
// values.
func (b *mergeBoundsBuilder) nextKey(key []any) error {
	for idx, k := range key {
		if k == nil {
			return fmt.Errorf("key field %q is null", b.keys[idx].Field)
		}
	}
	if b.lower == nil {
		b.lower = append([]any(nil), key...)
		b.upper = append([]any(nil), key...)
		b.unbounded = make([]bool, len(key))
	}

	for idx, k := range key {
		if _, ok := b.keys[idx].Mapped.type_.(iceberg.TimestampTzType); ok {
			// Date-time strings order by their instant, which text order
			// doesn't follow across offsets and precisions.
			if lower, upper, _, ok := sql.MinMaxDatetime(b.lower[idx], b.upper[idx], k); ok {
				b.lower[idx], b.upper[idx] = lower, upper
			} else {
				b.unbounded[idx] = true
			}
			continue
		}
		b.lower[idx] = minKey(b.lower[idx], k)
		b.upper[idx] = maxKey(b.upper[idx], k)
	}

	return nil
}

func minKey(k1 any, k2 any) any {
	switch k1 := k1.(type) {
	case bool:
		// Booleans are not comparable.
		return false
	case string:
		return min(k1, k2.(string))
	case int64, uint64:
		if integerLess(k2, k1) {
			return k2
		}
		return k1
	case float64:
		return min(k1, k2.(float64))
	default:
		panic(fmt.Sprintf("minKey unhandled key type %T (value: %v)", k1, k1))
	}
}

// integerLess compares two integer keys, either of which may be an int64 or a
// uint64: a key above the largest int64 is decoded as a uint64, so one column
// can hold both.
func integerLess(k1 any, k2 any) bool {
	switch k1 := k1.(type) {
	case int64:
		switch k2 := k2.(type) {
		case int64:
			return k1 < k2
		case uint64:
			return k1 < 0 || uint64(k1) < k2
		}
	case uint64:
		switch k2 := k2.(type) {
		case int64:
			return k2 >= 0 && k1 < uint64(k2)
		case uint64:
			return k1 < k2
		}
	}
	panic(fmt.Sprintf("comparing integer key with %T and %T", k1, k2))
}

func maxKey(k1 any, k2 any) any {
	switch k1 := k1.(type) {
	case bool:
		// Booleans are not comparable.
		return false
	case string:
		return max(k1, k2.(string))
	case int64, uint64:
		if integerLess(k1, k2) {
			return k2
		}
		return k1
	case float64:
		return max(k1, k2.(float64))
	default:
		panic(fmt.Sprintf("maxKey unhandled key type %T (value: %v)", k1, k1))
	}
}

// timestamptzLiteral renders a date-time bound in UTC at microsecond
// precision. Spark casts this spelling, unlike some that parse as RFC3339, and
// truncates stored values to microseconds the same way.
func timestamptzLiteral(t time.Time) string {
	return t.UTC().Truncate(time.Microsecond).Format("2006-01-02T15:04:05.000000Z07:00")
}

// quoteLiteral renders a transformed value as a single-quoted SQL string
// literal, matching every other literal this package emits.
var quoteLiteral = sql.ToLiteralFn(sql.QuoteTransformEscapedBackslash("'", "\\'"))

func (b *mergeBoundsBuilder) build() []mergeBound {
	conditions := make([]mergeBound, len(b.lower))

	for idx, p := range b.keys {
		conditions[idx] = mergeBound{MappedProjection: p}

		switch p.Mapped.type_.(type) {
		case iceberg.BooleanType, iceberg.BinaryType:
			continue
		case iceberg.TimestampTzType:
			if b.unbounded[idx] {
				continue
			}
			lower, _ := sql.ParseDatetime(b.lower[idx])
			upper, _ := sql.ParseDatetime(b.upper[idx])
			conditions[idx].LiteralLower = b.literaler(timestamptzLiteral(lower))
			conditions[idx].LiteralUpper = b.literaler(timestamptzLiteral(upper))
			continue
		}

		conditions[idx].LiteralLower = b.literaler(b.lower[idx])
		conditions[idx].LiteralUpper = b.literaler(b.upper[idx])
	}

	// Reset for tracking the next transaction.
	b.lower = nil
	b.upper = nil
	b.unbounded = nil

	return conditions
}
