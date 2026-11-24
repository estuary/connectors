package sqlcapture

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiscoveryRules(t *testing.T) {
	var rules DiscoveryRules
	require.NoError(t, json.Unmarshal([]byte(`[
		{"action":"exclude","pattern":"*"},
		{"action":"map","pattern":"tenant_*.*","collection":"{table}"},
		{"action":"include","pattern":"tenant_*.Orders"},
		{"action":"map","pattern":"tenant_sandbox.*","collection":"{schema}/{table}"}
	]`), &rules))
	tables := []TableID{{"tenant_A", "Orders"}, {"tenant_sandbox", "Orders"}, {"tenant_A", "Has Space"}, {"other", "Orders"}}
	defaults, err := DiscoveryRules(nil).apply(tables)
	require.NoError(t, err)
	require.Equal(t, tableMapping{true, "tenant_a/orders"}, defaults[tables[0]])
	mapping, err := rules.apply(tables)
	require.NoError(t, err)
	require.Equal(t, map[TableID]tableMapping{
		tables[0]: {true, "orders"},
		tables[1]: {true, "tenant_sandbox/orders"},
		tables[2]: {false, "has_space"},
		tables[3]: {false, "other/orders"},
	}, mapping)
}

func TestInvalidDiscoveryRules(t *testing.T) {
	for _, rule := range []string{
		`{"pattern":"*"}`,
		`{"action":"include"}`,
		`{"action":"exclude","pattern":"a.b.c"}`,
		`{"action":"include","pattern":"*","collection":""}`,
		`{"action":"map","pattern":"*"}`,
		`{"action":"map","pattern":"*","collection":""}`,
		`{"action":"map","pattern":"*","collection":"{typo}"}`,
		`{"action":"map","pattern":"*","collection":"../{table}"}`,
	} {
		var rules DiscoveryRules
		require.NoError(t, json.Unmarshal([]byte("["+rule+"]"), &rules))
		require.ErrorContains(t, rules.Validate(), "discoveryFilters.rules[0]", rule)
	}
}
