package connector

import (
	"fmt"
	"math/big"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
)

var (
	maxDecimal38 = decimal128.GetMaxValue(38)
	minDecimal38 = maxDecimal38.Negate()
)

// toDecimal128 is a boilerplate.ElementConverter that converts an integer
// value to the decimal128.Num the writer expects for a decimal(38, 0) column.
// Integer strings are parsed by materialize.ParseStringFormatInteger.
func toDecimal128(v tuple.TupleElement) (any, error) {
	var num decimal128.Num

	switch v := v.(type) {
	case nil:
		return nil, nil
	case int64:
		return decimal128.FromI64(v), nil
	case uint64:
		return decimal128.FromU64(v), nil
	case int:
		return decimal128.FromI64(int64(v)), nil
	case float64:
		n, err := decimal128.FromFloat64(v, 38, 0)
		if err != nil {
			return nil, fmt.Errorf("integer value %s does not fit in decimal(38, 0): %w", strconv.FormatFloat(v, 'f', -1, 64), err)
		}
		num = n
	case *big.Int:
		if v.BitLen() > 127 {
			return nil, fmt.Errorf("integer value %s does not fit in decimal(38, 0)", v.String())
		}
		num = decimal128.FromBigInt(v)
	case string:
		n, ok := m.ParseStringFormatInteger(v)
		if !ok {
			return nil, fmt.Errorf("unable to parse string %q as integer", v)
		}
		if n.BitLen() > 127 {
			return nil, fmt.Errorf("integer value %q does not fit in decimal(38, 0)", v)
		}
		num = decimal128.FromBigInt(n)
	default:
		return nil, fmt.Errorf("toDecimal128 unhandled type: %T", v)
	}

	if num.Greater(maxDecimal38) || num.Less(minDecimal38) {
		return nil, fmt.Errorf("integer value %v does not fit in decimal(38, 0)", v)
	}

	return num, nil
}
