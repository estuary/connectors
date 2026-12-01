package connector

import (
	sql "github.com/estuary/connectors/materialize-sql"
)

// mergeBoundLiterals is the serialized form of a key column's sql.MergeBound.
// Empty literals mean the column carries no bound.
type mergeBoundLiterals struct {
	Lower string `json:",omitempty"`
	Upper string `json:",omitempty"`
	// Ranges are the lower and upper literals of the bound's ranges.
	Ranges [][2]string `json:",omitempty"`
}

func boundsLiterals(bounds []sql.MergeBound) []mergeBoundLiterals {
	var out = make([]mergeBoundLiterals, len(bounds))
	for i, b := range bounds {
		out[i] = mergeBoundLiterals{Lower: b.LiteralLower, Upper: b.LiteralUpper}
		for _, r := range b.Ranges {
			out[i].Ranges = append(out[i].Ranges, [2]string{r.LiteralLower, r.LiteralUpper})
		}
	}
	return out
}
