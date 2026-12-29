package sql

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLoadConnections(t *testing.T) {
	var standard, delta = Table{}, Table{}
	delta.DeltaUpdates = true

	for _, tt := range []struct {
		name      string
		bindings  []Table
		limit     int
		wantCount int
		wantConns []int
	}{
		{"no bindings", nil, 3, 1, []int{}},
		{"delta updates only", []Table{delta, delta}, 3, 1, []int{0, 0}},
		{"one standard", []Table{standard}, 3, 1, []int{0}},
		{"fewer than the limit", []Table{standard, standard}, 3, 2, []int{0, 1}},
		{"more than the limit", []Table{standard, standard, standard, standard, standard}, 3, 3, []int{0, 1, 2, 0, 1}},
		{"delta updates take no turn", []Table{standard, delta, standard, delta, standard, standard}, 3, 3, []int{0, 0, 1, 0, 2, 0}},
		{"limit of zero", []Table{standard, standard}, 0, 1, []int{0, 0}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var count, conns = LoadConnections(tt.bindings, tt.limit)
			require.Equal(t, tt.wantCount, count)
			require.Equal(t, tt.wantConns, conns)
		})
	}
}
