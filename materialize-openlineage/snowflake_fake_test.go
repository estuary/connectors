package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// fakeAccount stands in for a Snowflake account: the external-lineage endpoint
// and the SQL API, over one store of edges. It behaves the way the sandbox
// account was seen to on 2026-12-01:
//
//   - One edge per source and target. An event that asserts an edge again
//     replaces its run ID. An event that leaves an edge out leaves it be.
//   - An event is refused whole if it names a table that is not there.
//   - A DELETE with both dataset types removes one edge and its columns, and
//     is refused when there is no such edge. Without the source's type it
//     removes every edge into the target.
//   - GET_LINEAGE fails for an external node nothing has been published from,
//     for a table that is not there, and without a warehouse.
type fakeAccount struct {
	t  *testing.T
	mu sync.Mutex
	// tables are the tables that exist, by stored name: DB.SCHEMA.TABLE.
	tables map[string]bool
	// edges maps an edge to the run ID that last asserted it, and columns the
	// same for the column edges under it.
	edges   map[fakeEdge]string
	columns map[fakeEdge]map[string]string
	// warehouse is the user's default warehouse, and warehouses the ones a
	// request can name. An empty default is a user with none.
	warehouse  string
	warehouses map[string]bool
	// calls lists what was asked of the account, in order.
	calls []string
	// intercept, when it returns a handler, answers a request instead. kind is
	// "send", "remove" or "query".
	intercept func(kind string, r *http.Request) http.HandlerFunc
}

type fakeEdge struct {
	// source is an external node as `namespace name`, or a table as its
	// stored name.
	source, target string
}

func newFakeAccount(t *testing.T, tables ...string) *fakeAccount {
	t.Helper()
	f := &fakeAccount{
		t: t, tables: map[string]bool{},
		edges: map[fakeEdge]string{}, columns: map[fakeEdge]map[string]string{},
		warehouse: "LINEAGE_WH", warehouses: map[string]bool{"LINEAGE_WH": true},
	}
	for _, table := range tables {
		f.tables[table] = true
	}
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	useSnowflakeServer(t, srv)
	return f
}

// useSnowflakeServer routes every Snowflake account to a test server.
func useSnowflakeServer(t *testing.T, srv *httptest.Server) {
	t.Helper()
	old := snowflakeBaseURL
	snowflakeBaseURL = func(string) string { return srv.URL }
	t.Cleanup(func() { snowflakeBaseURL = old })
}

// take returns the calls made since it was last called. Reads are left out
// unless asked for. Calls of one kind that came together are sorted, since
// they are made several at a time: what is fixed is that deletes come before
// the event they make way for, and that a task's own node goes last.
func (f *fakeAccount) take(reads ...bool) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	kind := func(call string) string {
		if strings.HasPrefix(call, "REMOVE "+snowflakeOwnerNamespace) {
			return "REMOVE node"
		}
		if words := strings.SplitN(call, " ", 3); words[0] == "READ" {
			return words[0] + " " + words[1]
		} else {
			return words[0]
		}
	}
	var out []string
	start := 0
	for _, c := range f.calls {
		if len(reads) == 0 && strings.HasPrefix(c, "READ ") {
			continue
		}
		if len(out) > 0 && kind(out[len(out)-1]) != kind(c) {
			sort.Strings(out[start:])
			start = len(out)
		}
		out = append(out, c)
	}
	sort.Strings(out[start:])
	f.calls = nil
	return out
}

// lineage lists every edge into a table, with the first half of its run ID,
// which says who sent it.
func (f *fakeAccount) lineage(table string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for e, run := range f.edges {
		if e.target != table {
			continue
		}
		line := e.source
		if cols := f.columns[e]; len(cols) > 0 {
			names := make([]string, 0, len(cols))
			for c := range cols {
				names = append(names, c)
			}
			sort.Strings(names)
			line += " " + fmt.Sprint(names)
		}
		out = append(out, line+" by "+run[:snowflakeOwnerRunLength])
	}
	sort.Strings(out)
	return out
}

// publish stores an edge as another producer would, with a run ID of its own.
func (f *fakeAccount) publish(runID, source, table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.edges[fakeEdge{source, table}] = runID
}

func (f *fakeAccount) drop(table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tables, table)
	for e := range f.edges {
		if e.target == table {
			delete(f.edges, e)
			delete(f.columns, e)
		}
	}
}

func (f *fakeAccount) create(table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tables[table] = true
}

func (f *fakeAccount) fail(w http.ResponseWriter, status int, code, sqlState, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "sqlState": sqlState, "message": message})
}

// node resolves one end of an edge the way the lineage endpoint does: a
// dataset in a Snowflake namespace is a table of this account, by name alone.
func (f *fakeAccount) node(namespace, name string) (node string, table bool) {
	if strings.HasPrefix(namespace, snowflakeNamespacePrefix) {
		return strings.Join(snowflakeStoredNames(name), "."), true
	}
	return namespace + " " + name, false
}

func (f *fakeAccount) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	kind := "query"
	if strings.HasSuffix(r.URL.Path, "/external-lineage") {
		kind = map[string]string{http.MethodPost: "send", http.MethodDelete: "remove"}[r.Method]
	}
	if f.intercept != nil {
		if h := f.intercept(kind, r); h != nil {
			h(w, r)
			return
		}
	}
	if got := r.Header.Get("X-Snowflake-Authorization-Token-Type"); got != "KEYPAIR_JWT" {
		f.t.Errorf("token type = %q", got)
	}

	switch kind {
	case "send":
		f.send(w, r)
	case "remove":
		f.remove(w, r)
	case "query":
		f.query(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fakeAccount) send(w http.ResponseWriter, r *http.Request) {
	var ev struct {
		EventType string `json:"eventType"`
		Run       struct {
			RunID string `json:"runId"`
		} `json:"run"`
		Inputs []struct {
			Namespace, Name string
		} `json:"inputs"`
		Outputs []struct {
			Namespace, Name string
			Facets          struct {
				ColumnLineage struct {
					Fields map[string]struct {
						InputFields []struct {
							Namespace, Name, Field string
						} `json:"inputFields"`
					} `json:"fields"`
				} `json:"columnLineage"`
			} `json:"facets"`
		} `json:"outputs"`
	}
	body, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(body, &ev); err != nil {
		f.fail(w, 400, "390142", "", "Incoming request does not contain a valid payload.")
		return
	} else if ev.EventType == "" {
		f.fail(w, 400, snowflakeInvalidBody, "", "The request entity had the following errors: eventTime is required field")
		return
	} else if ev.EventType != "COMPLETE" || len(ev.Outputs) != 1 {
		f.fail(w, 400, "394902", "", "Unsupported event")
		return
	}

	out := ev.Outputs[0]
	target, _ := f.node(out.Namespace, out.Name)
	for _, d := range append(ev.Inputs, struct{ Namespace, Name string }{out.Namespace, out.Name}) {
		if n, table := f.node(d.Namespace, d.Name); table && !f.tables[n] {
			f.fail(w, 400, snowflakeUnresolved, "", fmt.Sprintf(
				"Snowflake entity could not be resolved: '%s' - SQL compilation error: Table '%s' does not exist or not authorized. Your primary role LINEAGE_ROLE must have at least one privilege granted on TABLE %s.", d.Name, n, n))
			return
		}
	}

	f.calls = append(f.calls, "SEND "+target)
	for _, in := range ev.Inputs {
		source, _ := f.node(in.Namespace, in.Name)
		f.edges[fakeEdge{source, target}] = ev.Run.RunID
	}
	for column, lineage := range out.Facets.ColumnLineage.Fields {
		for _, in := range lineage.InputFields {
			source, _ := f.node(in.Namespace, in.Name)
			e := fakeEdge{source, target}
			if f.columns[e] == nil {
				f.columns[e] = map[string]string{}
			}
			f.columns[e][column] = ev.Run.RunID
		}
	}
}

func (f *fakeAccount) remove(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	datasetType := map[bool]string{true: "TABLE", false: "External Node"}
	target, targetIsTable := f.node(q.Get("targetNamespace"), q.Get("targetName"))
	source, sourceIsTable := f.node(q.Get("sourceNamespace"), q.Get("sourceName"))
	if q.Get("targetDatasetType") == "" {
		f.fail(w, 400, "394906", "", "Missing input and output nodes")
		return
	}
	if q.Get("sourceDatasetType") == "" {
		// The source is ignored, and every edge into the target goes.
		f.calls = append(f.calls, "REMOVE * -> "+target)
		for e := range f.edges {
			if e.target == target {
				delete(f.edges, e)
				delete(f.columns, e)
			}
		}
		return
	}
	e := fakeEdge{source, target}
	_, held := f.edges[e]
	if !held || (targetIsTable && !f.tables[target]) ||
		q.Get("sourceDatasetType") != datasetType[sourceIsTable] || q.Get("targetDatasetType") != datasetType[targetIsTable] {
		f.fail(w, 400, snowflakeUnresolved, "", "Snowflake entity could not be resolved: {0}")
		return
	}
	f.calls = append(f.calls, "REMOVE "+source+" -> "+target)
	delete(f.edges, e)
	delete(f.columns, e)
}

func (f *fakeAccount) query(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Statement string `json:"statement"`
		Warehouse string `json:"warehouse"`
		Bindings  map[string]struct {
			Type, Value string
		} `json:"bindings"`
	}
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&req))
	binds := make([]string, len(req.Bindings))
	for i := range binds {
		binds[i] = req.Bindings[fmt.Sprint(i+1)].Value
	}

	// A warehouse that does not exist leaves the session with none.
	warehouse := f.warehouse
	if req.Warehouse != "" {
		warehouse = ""
		if f.warehouses[req.Warehouse] {
			warehouse = req.Warehouse
		}
	}
	noWarehouse := func() {
		f.fail(w, 422, snowflakeNoWarehouse, "57P03", "Unable to run the command. You must specify the warehouse to use by either setting the warehouse field in the body of the request or by setting the DEFAULT_NAMESPACE property for the current user.")
	}

	noSuchNode := func(name, namespace string) {
		f.fail(w, 422, "000005", "XX000", fmt.Sprintf("External node not found: name='%s', namespace='%s'.", name, namespace))
	}

	var rows [][]*string
	str := func(v string) *string { return &v }
	// nodeColumns is a node as GET_LINEAGE returns it: namespace, database,
	// schema and name.
	nodeColumns := func(node string) []*string {
		if f.tables[node] {
			parts := strings.SplitN(node, ".", 3)
			return []*string{nil, &parts[0], &parts[1], &parts[2]}
		}
		ns, name, _ := strings.Cut(node, " ")
		return []*string{&ns, nil, nil, &name}
	}
	switch {
	case strings.Contains(req.Statement, "CURRENT_WAREHOUSE"):
		if warehouse == "" {
			rows = append(rows, []*string{nil})
		} else {
			rows = append(rows, []*string{&warehouse})
		}

	case strings.Contains(req.Statement, "'DOWNSTREAM'"):
		require.Len(f.t, binds, 2)
		f.calls = append(f.calls, "READ published by "+binds[0])
		source := binds[1] + " " + binds[0]
		for e, run := range f.edges {
			if e.source == source {
				rows = append(rows, append(nodeColumns(e.target), str(run)))
			}
		}
		if len(rows) == 0 {
			noSuchNode(binds[0], binds[1])
			return
		} else if warehouse == "" {
			noWarehouse()
			return
		}

	case strings.Contains(req.Statement, "'UPSTREAM'"):
		// One call per dataset: a table by its name, or an external node by its
		// name and namespace.
		var names []string
		for _, call := range strings.Split(req.Statement, "UNION ALL") {
			if strings.Contains(call, "NAMESPACE => ?") {
				require.GreaterOrEqual(f.t, len(binds), 2)
				node := binds[1] + " " + binds[0]
				var held bool
				for e := range f.edges {
					held = held || e.target == node || e.source == node
				}
				if !held {
					noSuchNode(binds[0], binds[1])
					return
				}
				names, binds = append(names, node), binds[2:]
				continue
			}
			require.NotEmpty(f.t, binds)
			table := strings.Join(snowflakeStoredNames(binds[0]), ".")
			if !f.tables[table] {
				f.fail(w, 422, snowflakeNoSuchObject, "02000", fmt.Sprintf("SQL compilation error: Table '%s' does not exist or not authorized.", table))
				return
			}
			names, binds = append(names, table), binds[1:]
		}
		require.Empty(f.t, binds, "more binds than the statement takes")
		f.calls = append(f.calls, "READ held into "+strings.Join(names, ", "))
		if warehouse == "" {
			noWarehouse()
			return
		}
		for _, name := range names {
			for e, run := range f.edges {
				if e.target == name {
					rows = append(rows, append(append(nodeColumns(e.source), nodeColumns(e.target)...), str(run)))
				}
			}
		}

	default:
		f.t.Errorf("unexpected statement: %s", req.Statement)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"statementHandle":   "01c8c745-0000-0000-0000-000000000001",
		"data":              rows,
		"resultSetMetaData": map[string]any{"partitionInfo": []any{map[string]any{"rowCount": len(rows)}}},
	})
}
