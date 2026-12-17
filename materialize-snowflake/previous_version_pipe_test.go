package connector

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	sql "github.com/estuary/connectors/materialize-sql"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// TestAcknowledgeClearsPreviousVersionPipes covers a classic Snowpipe entry
// left under an earlier state key of a live binding. Acknowledge drops the
// entry's pipe once and clears the entry, even when the pipe's database or
// schema is gone, and leaves it alone when it is asked for other state keys
// or when no binding shares its unversioned key.
func TestAcknowledgeClearsPreviousVersionPipes(t *testing.T) {
	var cfg = mustGetCfg(t)
	const materializationName = "tests/previous-version-pipes"

	dsn, err := cfg.toURI(true, materializationName)
	require.NoError(t, err)
	db, err := stdsql.Open("snowflake", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	var ctx = t.Context()
	var suffix = strings.ToUpper(strings.ReplaceAll(uuid.NewString(), "-", "")[:12])
	var table = "PREVIOUS_VERSION_" + suffix
	t.Cleanup(func() { db.ExecContext(context.Background(), fmt.Sprintf("DROP TABLE IF EXISTS %s", table)) })
	for _, q := range []string{
		createStageSQL,
		fmt.Sprintf("CREATE TABLE %s (V VARIANT)", table),
	} {
		_, err := db.ExecContext(ctx, q)
		require.NoError(t, err)
	}

	var pipeName = func(catalog, schema, version string) string {
		var parts = pipeParts{
			Catalog:   catalog,
			Schema:    schema,
			Binding:   "145",
			KeyBegin:  "00000000",
			Version:   version,
			TableName: sanitizeAndAppendHash(table),
		}
		return parts.toQualifiedName()
	}
	var pipeExists = func(t *testing.T, name string) bool {
		t.Helper()
		var parts = strings.Split(name, ".")
		rows, err := db.QueryContext(ctx, fmt.Sprintf("SHOW PIPES LIKE '%s' IN SCHEMA %s.%s", parts[2], parts[0], parts[1]))
		require.NoError(t, err)
		defer rows.Close()
		var found = rows.Next()
		require.NoError(t, rows.Err())
		return found
	}

	var local = func(v string) string { return pipeName(cfg.Database, cfg.Schema, v) }
	var none = func(string) string { return "" }

	// entry is a classic Snowpipe entry the test puts in state. Its pipe
	// exists in Snowflake when it names the test's own schema, and survives
	// is whether the pipe must still exist after Acknowledge.
	type entry struct {
		stateKey, rangeKey, pipe string
		survives                 bool
	}

	for _, tt := range []struct {
		name    string
		entries func(version string) []entry
		// bindingKey and bindingPipe are the live binding's state key and
		// classic pipe name.
		bindingKey  string
		bindingPipe func(version string) string
		stateKeys   []string
		// cleared is the clearing patch Acknowledge returns, or "" for none.
		cleared string
	}{
		{
			name:        "binding on streaming v2",
			entries:     func(v string) []entry { return []entry{{"orders", fullRangeKey, local(v), false}} },
			bindingKey:  "orders.v1",
			bindingPipe: none,
			cleared:     `{"orders": {"00000000-ffffffff": {"snowpipeClassic@v1": null}}}`,
		},
		{
			name:        "binding on classic snowpipe",
			entries:     func(v string) []entry { return []entry{{"orders", fullRangeKey, local(v), false}} },
			bindingKey:  "orders.v1",
			bindingPipe: func(v string) string { return local(v + "0") },
			cleared:     `{"orders": {"00000000-ffffffff": {"snowpipeClassic@v1": null}}}`,
		},
		{
			name: "every range of the key",
			entries: func(v string) []entry {
				return []entry{{"orders", "00000000-7fffffff", local(v), false}, {"orders", "80000000-ffffffff", local(v + "1"), false}}
			},
			bindingKey:  "orders.v2",
			bindingPipe: none,
			cleared: `{"orders": {
				"00000000-7fffffff": {"snowpipeClassic@v1": null},
				"80000000-ffffffff": {"snowpipeClassic@v1": null}}}`,
		},
		{
			name: "database is gone",
			entries: func(v string) []entry {
				return []entry{{"orders", fullRangeKey, pipeName("NO_SUCH_DB_"+suffix, cfg.Schema, v), false}}
			},
			bindingKey:  "orders.v1",
			bindingPipe: none,
			cleared:     `{"orders": {"00000000-ffffffff": {"snowpipeClassic@v1": null}}}`,
		},
		{
			name: "schema is gone",
			entries: func(v string) []entry {
				return []entry{{"orders", fullRangeKey, pipeName(cfg.Database, "NO_SUCH_SCHEMA_"+suffix, v), false}}
			},
			bindingKey:  "orders.v1",
			bindingPipe: none,
			cleared:     `{"orders": {"00000000-ffffffff": {"snowpipeClassic@v1": null}}}`,
		},
		{
			name:        "apply of the binding's state key",
			entries:     func(v string) []entry { return []entry{{"orders", fullRangeKey, local(v), true}} },
			bindingKey:  "orders.v1",
			bindingPipe: none,
			stateKeys:   []string{"orders.v1"},
		},
		{
			name: "apply of another binding's state key",
			entries: func(v string) []entry {
				return []entry{{"orders", fullRangeKey, local(v), false}, {"orders.v1", fullRangeKey, local(v + "1"), true}}
			},
			bindingKey:  "orders.v1",
			bindingPipe: func(v string) string { return local(v + "1") },
			stateKeys:   []string{"customers"},
		},
		{
			name:        "no binding of the unversioned key",
			entries:     func(v string) []entry { return []entry{{"orders", fullRangeKey, local(v), true}} },
			bindingKey:  "customers.v1",
			bindingPipe: none,
		},
		{
			name:        "dotted key of another binding",
			entries:     func(v string) []entry { return []entry{{"my.schema%2Forders", fullRangeKey, local(v), true}} },
			bindingKey:  "my.schema%2Fcustomers",
			bindingPipe: none,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var version = strings.ToUpper(strings.ReplaceAll(uuid.NewString(), "-", "")[:8])
			var entries = tt.entries(version)
			var isLocal = func(pipe string) bool {
				return strings.HasPrefix(pipe, strings.ToUpper(cfg.Database+"."+cfg.Schema+"."))
			}

			var d = &transactor{
				materializationName: materializationName,
				db:                  db,
				be:                  m.NewBindingEvents(),
				_range:              &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
				rangeKey:            fullRangeKey,
				primary:             true,
				bindings: []*binding{{
					target: sql.Table{
						TableShape: sql.TableShape{Path: []string{table}, DeltaUpdates: true},
						Identifier: table,
						StateKey:   tt.bindingKey,
					},
					pipeName: tt.bindingPipe(version),
				}},
			}
			for _, e := range entries {
				if isLocal(e.pipe) {
					_, err := db.ExecContext(ctx, fmt.Sprintf("CREATE PIPE %s AS COPY INTO %s FROM @flow_v1/previous_version_%s",
						pipeIdentifier(e.pipe), table, strings.ToLower(suffix)))
					require.NoError(t, err)
					t.Cleanup(func() {
						db.ExecContext(context.Background(), fmt.Sprintf("DROP PIPE IF EXISTS %s", pipeIdentifier(e.pipe)))
					})
				}
				d.state.SnowpipeClassic.put(e.stateKey, e.rangeKey, &stateSnowpipeClassic{
					Table:     table,
					PipeName:  e.pipe,
					PipeFiles: []fileRecord{{Path: "previous_version/file.json", Size: 1}},
				})
			}

			patch, err := d.Acknowledge(ctx, nil, tt.stateKeys)
			require.NoError(t, err)

			if tt.cleared == "" {
				require.Nil(t, patch)
			} else {
				require.NotNil(t, patch)
				require.JSONEq(t, tt.cleared, string(patch.UpdatedJson))
			}
			for _, e := range entries {
				var cleared = d.state.SnowpipeClassic[e.stateKey][e.rangeKey] == nil
				require.Equal(t, tt.cleared != "", cleared, "entry %s %s", e.stateKey, e.rangeKey)
				if cleared && isLocal(e.pipe) {
					require.False(t, pipeExists(t, e.pipe), "pipe %s is dropped", e.pipe)
				}
				if e.survives {
					require.True(t, pipeExists(t, e.pipe), "pipe %s is kept", e.pipe)
				}
			}

			patch, err = d.Acknowledge(ctx, nil, tt.stateKeys)
			require.NoError(t, err)
			require.Nil(t, patch, "a second Acknowledge clears nothing")
		})
	}
}

func TestDropPreviousVersionPipes(t *testing.T) {
	type entry struct{ stateKey, rangeKey, pipe string }
	var bindingAt = func(stateKey, pipeName string) *binding {
		return &binding{target: sql.Table{StateKey: stateKey}, pipeName: pipeName}
	}

	for _, tt := range []struct {
		name      string
		entries   []entry
		bindings  []*binding
		stateKeys []string
		// dropped is the pipes dropped, and cleared the "stateKey rangeKey"
		// of the entries returned as dropped.
		dropped, cleared, current []string
	}{
		{
			name:     "binding on streaming v2",
			entries:  []entry{{"orders", fullRangeKey, "P0"}},
			bindings: []*binding{bindingAt("orders.v1", "")},
			dropped:  []string{"P0"},
			cleared:  []string{"orders " + fullRangeKey},
		},
		{
			name:     "binding on classic snowpipe",
			entries:  []entry{{"orders", fullRangeKey, "P0"}},
			bindings: []*binding{bindingAt("orders.v1", "P1")},
			dropped:  []string{"P0"},
			cleared:  []string{"orders " + fullRangeKey},
		},
		{
			name:     "every range of the key",
			entries:  []entry{{"orders", "00000000-7fffffff", "P0"}, {"orders", "80000000-ffffffff", "Q0"}},
			bindings: []*binding{bindingAt("orders.v2", "")},
			dropped:  []string{"P0", "Q0"},
			cleared:  []string{"orders 00000000-7fffffff", "orders 80000000-ffffffff"},
		},
		{
			name:     "earlier pipe of the binding's state key",
			entries:  []entry{{"orders.v1", fullRangeKey, "P0"}},
			bindings: []*binding{bindingAt("orders.v1", "P1")},
			dropped:  []string{"P0"},
			cleared:  []string{"orders.v1 " + fullRangeKey},
		},
		{
			name:     "the binding's own pipe",
			entries:  []entry{{"orders.v1", fullRangeKey, "P1"}},
			bindings: []*binding{bindingAt("orders.v1", "P1")},
			current:  []string{"P1"},
		},
		{
			name:      "apply of the binding's state key",
			entries:   []entry{{"orders", fullRangeKey, "P0"}},
			bindings:  []*binding{bindingAt("orders.v1", "")},
			stateKeys: []string{"orders.v1"},
		},
		{
			name:      "apply of another binding's state key",
			entries:   []entry{{"orders", fullRangeKey, "P0"}, {"orders.v1", fullRangeKey, "P1"}},
			bindings:  []*binding{bindingAt("orders.v1", "P1")},
			stateKeys: []string{"customers"},
			current:   []string{"P1"},
		},
		{
			name:      "apply of another binding's state key with an earlier pipe",
			entries:   []entry{{"orders.v1", fullRangeKey, "P0"}},
			bindings:  []*binding{bindingAt("orders.v1", "P1")},
			stateKeys: []string{"customers"},
		},
		{
			name:     "no binding of the unversioned key",
			entries:  []entry{{"orders", fullRangeKey, "P0"}},
			bindings: []*binding{bindingAt("customers.v1", "")},
			current:  []string{"P0"},
		},
		{
			name:     "dotted key of another binding",
			entries:  []entry{{"my.schema%2Forders", fullRangeKey, "P0"}},
			bindings: []*binding{bindingAt("my.schema%2Fcustomers", "")},
			current:  []string{"P0"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var entries shardedEntries[stateSnowpipeClassic]
			for _, e := range tt.entries {
				entries.put(e.stateKey, e.rangeKey, &stateSnowpipeClassic{PipeName: e.pipe})
			}

			var dropped []string
			cleared, current, err := dropPreviousVersionPipes(entries, tt.bindings, m.StateKeyFilter(tt.stateKeys),
				func(pipeName string) error { dropped = append(dropped, pipeName); return nil })
			require.NoError(t, err)

			var clearedKeys []string
			for stateKey, ranges := range cleared {
				for rangeKey := range ranges {
					clearedKeys = append(clearedKeys, stateKey+" "+rangeKey)
				}
			}
			slices.Sort(dropped)
			slices.Sort(clearedKeys)
			slices.Sort(current)
			require.Equal(t, tt.dropped, dropped, "dropped")
			require.Equal(t, tt.cleared, clearedKeys, "cleared")
			require.Equal(t, tt.current, current, "current")
		})
	}

	t.Run("failed drop", func(t *testing.T) {
		var entries shardedEntries[stateSnowpipeClassic]
		entries.put("orders", fullRangeKey, &stateSnowpipeClassic{PipeName: "P0"})
		var failure = errors.New("drop failed")

		cleared, _, err := dropPreviousVersionPipes(entries, []*binding{bindingAt("orders.v1", "")}, m.StateKeyFilter(nil),
			func(string) error { return failure })
		require.ErrorIs(t, err, failure)
		require.Empty(t, cleared)
	})
}

func TestUnversionedStateKey(t *testing.T) {
	for stateKey, want := range map[string]string{
		"orders":       "orders",
		"orders.v1":    "orders",
		"orders.v12":   "orders",
		"a.b%2Fc":      "a.b%2Fc",
		"orders.v1.v2": "orders.v1",
		"orders.v1x":   "orders.v1x",
	} {
		require.Equal(t, want, unversionedStateKey(stateKey), stateKey)
	}
}
