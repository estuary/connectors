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
		`{"action":"map","pattern":"*","collection":"ｏｒｄｅｒｓ"}`,
	} {
		var rules DiscoveryRules
		require.NoError(t, json.Unmarshal([]byte("["+rule+"]"), &rules))
		require.ErrorContains(t, rules.Validate(), "discoveryFilters.rules[0]", rule)
	}
}

func TestDiscoveryStreamIDCollision(t *testing.T) {
	tables := []TableID{{"public", "orders"}, {"public", "Orders"}}
	_, err := DiscoveryRules(nil).groupTables(tables)
	require.EqualError(t, err, `tables "public.Orders" and "public.orders" have the same stream ID "public.orders"`)

	rules := DiscoveryRules{{Action: DiscoveryActionExclude, Pattern: "public.Orders"}}
	groups, err := rules.groupTables(tables)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Equal(t, TableID{"public", "orders"}, groups[0].exemplar)
}
