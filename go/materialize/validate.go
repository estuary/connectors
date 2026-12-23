package materialize

import (
	"math/big"
	"slices"
	"strings"

	pf "github.com/estuary/flow/go/protocols/flow"
)

type StringWithNumericFormat string

const (
	StringFormatInteger StringWithNumericFormat = "stringFormatInteger"
	StringFormatNumber  StringWithNumericFormat = "stringFormatNumber"
)

func AsFormattedNumeric(projection *pf.Projection) (StringWithNumericFormat, bool) {
	typesMatch := func(actual, allowed []string) bool {
		for _, t := range actual {
			if !slices.Contains(allowed, t) {
				return false
			}
		}
		return true
	}

	if !projection.IsPrimaryKey && projection.Inference.String_ != nil {
		switch {
		case projection.Inference.String_.Format == "integer" && typesMatch(projection.Inference.Types, []string{"integer", "null", "string"}):
			return StringFormatInteger, true
		case projection.Inference.String_.Format == "number" && typesMatch(projection.Inference.Types, []string{"integer", "null", "number", "string"}):
			return StringFormatNumber, true
		default:
			// Fallthrough.
		}
	}

	// Not a formatted numeric field.
	return "", false
}

// ParseStringFormatInteger parses s, a `format: integer` string, as an
// integer. It reports false if s doesn't parse.
func ParseStringFormatInteger(s string) (*big.Int, bool) {
	// Strings ending in a 0 decimal part like "1.0" or "3.00" are considered
	// valid as integers per JSON specification so we must handle this
	// possibility here. Anything after the decimal is discarded on the
	// assumption that Estuary has validated the data and verified that the
	// decimal component is all 0's.
	if idx := strings.Index(s, "."); idx != -1 {
		s = s[:idx]
	}

	return new(big.Int).SetString(s, 10)
}
