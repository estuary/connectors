package main

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/materialize-boilerplate/testutil"
	sf "github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/require"
)

// sandboxConfig is the test account's config: testdata/config.yaml, encrypted
// with sops. Its key-pair user must hold INGEST LINEAGE and DELETE LINEAGE on
// its default role, and be able to create tables in the schema.
type sandboxConfig struct {
	Host        string               `json:"host"`
	Account     string               `json:"account"`
	Database    string               `json:"database"`
	Schema      string               `json:"schema"`
	Warehouse   string               `json:"warehouse"`
	Credentials snowflakeCredentials `json:"credentials"`
	// PrivateKeyFile stands in for credentials.private_key, so that a local
	// config can name a key on disk instead of carrying it.
	PrivateKeyFile string `json:"private_key_file"`
}

func (c sandboxConfig) snowflake() snowflakeConfig {
	return snowflakeConfig{Host: c.Host, Account: c.Account, Credentials: c.Credentials}
}

// sandboxConfigEnv names a config file to use in place of testdata/config.yaml.
// A plain JSON file is read as-is; anything else is decrypted with sops.
const sandboxConfigEnv = "OPENLINEAGE_SNOWFLAKE_CONFIG"

func mustGetSandbox(t *testing.T) sandboxConfig {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping test in short mode")
	}
	// CI runs every materialization's TestIntegration tests a second time to
	// exercise runtime v1. Nothing here drives a runtime.
	testutil.SkipRuntimeV1(t)

	path := os.Getenv(sandboxConfigEnv)
	if path == "" {
		path = "testdata/config.yaml"
	}

	var cfg sandboxConfig
	var probe map[string]json.RawMessage
	if raw, err := os.ReadFile(path); err == nil && json.Unmarshal(raw, &probe) == nil && probe["sops"] == nil {
		require.NoError(t, json.Unmarshal(raw, &cfg))
	} else {
		raw, err := exec.Command("sops", "--decrypt", "--output-type", "json", path).Output()
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &cfg))
	}

	if cfg.PrivateKeyFile != "" {
		key, err := os.ReadFile(cfg.PrivateKeyFile)
		require.NoError(t, err)
		cfg.Credentials.PrivateKey = string(key)
	}
	require.NoError(t, cfg.snowflake().Validate())
	return cfg
}

func openSandbox(t *testing.T, cfg sandboxConfig) *stdsql.DB {
	t.Helper()
	key, err := cfg.Credentials.parsePrivateKey()
	require.NoError(t, err)

	db := stdsql.OpenDB(sf.NewConnector(sf.SnowflakeDriver{}, sf.Config{
		Account:       cfg.Account,
		Host:          cfg.Host,
		User:          cfg.Credentials.User,
		Database:      cfg.Database,
		Schema:        cfg.Schema,
		Warehouse:     cfg.Warehouse,
		Authenticator: sf.AuthTypeJwt,
		PrivateKey:    key,
		Application:   "EstuaryFlow",
	}))
	t.Cleanup(func() { db.Close() })
	return db
}

// Each run writes lineage onto its own table, named itTablePrefix plus a run
// suffix. Snowflake keeps lineage for a year, so on a reused table GET_LINEAGE
// would also return edges from earlier runs, and a regression that stopped
// emitting one would go unnoticed. The upstream nodes are shared across runs,
// which is safe: an edge is only read back from the table it targets.
const (
	itTablePrefix = "openlineage_it_"
	itPrefix      = "estuary-test/openlineage-it/"
	itCapture     = itPrefix + "source-postgres"
	itMaterial    = itPrefix + "materialize-snowflake"
	itCollection  = itPrefix + "orders"
)

// The fixture's columns include every kind of name materialize-snowflake has
// to quote: a nested projection, a space, a reserved word and a leading
// underscore with a slash. Snowflake accepts an event whose column names it
// cannot resolve and stores nothing for them. The last is the column a
// standard-updates table keeps the whole document in.
var itColumns = []struct{ field, ptr, ddl string }{
	{"id", "/id", "id INTEGER"},
	{"address/city", "/address/city", `"address/city" TEXT`},
	{"first name", "/first name", `"first name" TEXT`},
	{"order", "/order", `"order" INTEGER`},
	{"_meta/op", "/_meta/op", `"_meta/op" TEXT`},
	{"amount", "/amount", "amount FLOAT"},
	{itDocument, "", itDocument + " VARIANT"},
}

const itDocument = "flow_document"

func itCaptureSpec(sourceTable string) map[string]any {
	return map[string]any{
		"config": map[string]any{
			"image":  "ghcr.io/estuary/source-postgres:v3",
			"config": map[string]any{"address": "pg.example.com:5432", "database": "shop", "schema": "public"},
		},
		"bindings": []any{map[string]any{
			"resourcePath": []string{"public", sourceTable},
			"collection":   map[string]any{"name": itCollection},
		}},
	}
}

func itMaterializationSpec(cfg sandboxConfig, table string) map[string]any {
	var values []string
	var projections []any
	for _, c := range itColumns {
		if c.field != "id" && c.field != itDocument {
			values = append(values, c.field)
		}
		projections = append(projections, map[string]any{
			"field": c.field, "ptr": c.ptr, "inference": map[string]any{"types": []string{"string"}},
		})
	}
	return map[string]any{
		"config": map[string]any{
			"image": "ghcr.io/estuary/materialize-snowflake:v4",
			// A host and no account, as materialize-snowflake specs have by default.
			"config": map[string]any{"host": cfg.Host, "database": cfg.Database, "schema": cfg.Schema},
		},
		"bindings": []any{map[string]any{
			"resourcePath":   []string{table},
			"fieldSelection": map[string]any{"keys": []string{"id"}, "values": values, "document": itDocument},
			"collection":     map[string]any{"name": itCollection, "projections": projections},
		}},
	}
}

// TestIntegrationSnowflake drives the engine against the sandbox account
// through the real destination, with the catalog served by the fake control
// plane, so it needs no Flow tenant. The engine reads back what it published
// through the SQL API, as a task does. The test checks what is stored through
// a driver connection of its own, since Snowflake answers 2xx to events it
// never resolves.
//
// It publishes a postgres -> collection -> Snowflake chain beside an edge from
// another producer, and snapshots the event sent and the edges stored. Then it
// restarts from nothing, changes the catalog three ways, and checks each time
// that what this task published follows the catalog and that the other
// producer's lineage is never touched.
func TestIntegrationSnowflake(t *testing.T) {
	cfg := mustGetSandbox(t)
	db := openSandbox(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	// External lineage resolves only onto objects that exist.
	run := fmt.Sprint(time.Now().UnixNano())
	table := itTablePrefix + run
	var ddl []string
	for _, c := range itColumns {
		ddl = append(ddl, c.ddl)
	}
	_, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (%s)`, table, strings.Join(ddl, ", ")))
	require.NoError(t, err)

	// Each run is a lineage task of its own, so that it finds only what it
	// published.
	task := itPrefix + "lineage-" + run
	real, err := newSnowflakeSink(cfg.snowflake(), task)
	require.NoError(t, err)
	namespace := snowflakeNamespacePrefix + snowflakeAccountName(cfg.Host, "")
	qualified := cfg.Database + "." + cfg.Schema + "." + table
	target := datasetID{Namespace: namespace, Name: qualified}

	// Delete before dropping, even when the test fails: a dropped table's edges
	// can no longer be deleted, and would stay stored against the account's cap.
	// Deleting by target alone removes every edge into the table, which is
	// right for a table this test created and for nothing else.
	t.Cleanup(func() {
		q := url.Values{"targetNamespace": {namespace}, "targetName": {qualified}, "targetDatasetType": {"TABLE"}}
		_, _ = real.do(context.Background(), http.MethodDelete, real.endpoint+"?"+q.Encode(), nil, nil)
		_, _ = db.Exec(fmt.Sprintf(`DROP TABLE IF EXISTS %s`, table))
	})

	require.NoError(t, real.check(ctx), "the sandbox credentials did not pass the check Validate makes")
	have, err := real.published(ctx)
	require.NoError(t, err)
	require.Empty(t, have, "a task that has published nothing was shown lineage")

	// Another producer's lineage into the same table, with a column edge.
	other := datasetID{Namespace: "s3://another-producer", Name: "raw/orders"}
	otherEvent, err := json.Marshal(map[string]any{
		"eventType": "COMPLETE",
		"eventTime": time.Now().UTC().Format(time.RFC3339Nano),
		"producer":  "https://example.com/another-producer",
		"schemaURL": schemaURL,
		"run":       map[string]any{"runId": "0b9e6f6e-5a0c-4c53-9f0b-6c7a1f1d2e3f"},
		"job":       map[string]any{"namespace": "another-producer", "name": "load_orders"},
		"inputs":    []any{map[string]any{"namespace": other.Namespace, "name": other.Name}},
		"outputs": []any{map[string]any{
			"namespace": namespace, "name": qualified,
			"facets": map[string]any{"columnLineage": map[string]any{
				"_producer": "https://example.com/another-producer", "_schemaURL": columnLineageFacetURL,
				"fields": map[string]any{"id": map[string]any{"inputFields": []any{
					map[string]any{"namespace": other.Namespace, "name": other.Name, "field": "id"},
				}}},
			}},
		}},
	})
	require.NoError(t, err)
	res, err := real.do(ctx, http.MethodPost, real.endpoint, otherEvent, nil)
	require.NoError(t, err)
	require.True(t, res.ok(), "%v", res)

	fake := newFakeControlPlane()
	fake.set(itCapture, "capture", "it-build-1", itCaptureSpec("orders"))
	fake.set(itMaterial, "materialization", "it-build-1", itMaterializationSpec(cfg, table))

	sink := &strictSink{snowflakeSink: real}
	// open starts the task with nothing but its config, as a restart does.
	open := func(columnLevel bool) *engine {
		return newEngine(fake.client(t), sink, []scope{{prefix: itPrefix, columnLevel: columnLevel}}, time.Minute)
	}
	// sync runs one poll, and requires that Snowflake accepted everything it
	// was sent. It returns what was sent and deleted.
	sync := func(e *engine) (sent, removed int) {
		t.Helper()
		before := len(sink.bodies)
		require.NoError(t, e.cycle(ctx))
		require.Empty(t, sink.take(), "Snowflake did not accept every request")
		removed, sink.removed = sink.removed, 0
		return len(sink.bodies) - before, removed
	}

	object := strings.ToUpper(qualified)
	tableEdges := lineageQuery{name: object, domain: "TABLE", direction: "UPSTREAM"}
	columnEdges := func(column string) lineageQuery {
		return lineageQuery{name: object + "." + snowflakeColumn(column), domain: "COLUMN", direction: "UPSTREAM"}
	}
	const (
		fromCollection = "EXTERNAL estuary " + itCollection
		fromOther      = "EXTERNAL s3://another-producer raw/orders"
		fromPostgres   = "EXTERNAL postgres://pg.example.com:5432 shop.public."
	)
	fromTask := "EXTERNAL " + snowflakeOwnerNamespace + " " + task
	to := " -> TABLE " + object
	column := func(from, field string, c string) string {
		return strings.Replace(from, "EXTERNAL", "EXTERNAL_COLUMN", 1) + " [" + field + "]" + to + " [" + c + "]"
	}

	// 1. Publish. Every column resolves, quoted or not.
	e := open(true)
	sent, removed := sync(e)
	require.Equal(t, 1, sent, "expected one event: the materialized table")
	require.Zero(t, removed)
	var event map[string]any
	require.NoError(t, json.Unmarshal(sink.bodies[0], &event))
	runID := event["run"].(map[string]any)["runId"].(string)
	require.True(t, real.owns(runID))

	stored := []string{strings.Join(edges(awaitLineage(ctx, t, db, tableEdges,
		fromCollection+to, fromPostgres+"orders"+to, fromOther+to, fromTask+to)), "\n")}
	for _, c := range itColumns {
		want := []string{column(fromCollection, c.field, storedColumn(c.field))}
		if c.field == "id" {
			want = append(want, column(fromOther, "id", "ID"))
		}
		rows := awaitLineage(ctx, t, db, columnEdges(c.field), want...)
		for _, r := range rows {
			if strings.Contains(r.edge, itCollection) {
				// Snowflake answers 2xx for events it never resolves.
				require.Equal(t, runID, r.runID, "edge %q was not stored by this run's event", r.edge)
			}
		}
		stored = append(stored, strings.Join(edges(rows), "\n"))
	}

	redact := strings.NewReplacer(
		// The qualified name first, then its parts: a schema such as LINEAGE
		// would otherwise also match inside OPENLINEAGE.
		qualified, "<DATABASE>.<SCHEMA>.<TABLE>",
		object, "<DATABASE>.<SCHEMA>.<TABLE>",
		namespace, "snowflake://<ACCOUNT>",
		task, "<LINEAGE_TASK>",
		runID, "<RUN_ID>",
	)
	cupaloy.SnapshotT(t, redact.Replace(strings.Join(append([]string{redactedEvent(t, event)}, stored...), "\n---\n")))

	// What the task reads back is what it published: the table, under the run
	// ID it sent, and of the edges into it, every one but the other producer's.
	have, err = real.published(ctx)
	require.NoError(t, err)
	require.Len(t, have, 1)
	require.Equal(t, runID, have[real.key(target)].stamp)
	held, err := real.held(ctx, []datasetID{have[real.key(target)].target})
	require.NoError(t, err)
	var owned, anchors []string
	for _, h := range held[real.key(target)] {
		if h.owned {
			owned = append(owned, h.Source.String())
		}
		if h.anchor {
			anchors = append(anchors, h.Source.Name)
		}
	}
	sort.Strings(owned)
	require.Equal(t, []string{"estuary " + itCollection, snowflakeOwnerNamespace + " " + task, "postgres://pg.example.com:5432 shop.public.orders"}, owned)
	require.Equal(t, []string{task}, anchors)
	require.Len(t, held[real.key(target)], 4)

	// Another lineage task on the same account is shown none of it.
	stranger, err := newSnowflakeSink(cfg.snowflake(), task+"-stranger")
	require.NoError(t, err)
	theirs, err := stranger.published(ctx)
	require.NoError(t, err)
	require.Empty(t, theirs)
	require.False(t, stranger.owns(runID))

	// 2. A restart keeps nothing, finds it all in Snowflake, and sends nothing.
	e = open(true)
	sent, removed = sync(e)
	require.Zero(t, sent, "a restart with nothing changed published again")
	require.Zero(t, removed)

	// 3. The capture moves to another source table. The new edge appears and
	// the old one is deleted. A later event never removes an edge it leaves
	// out, so only the delete can have done that.
	fake.set(itCapture, "capture", "it-build-2", itCaptureSpec("orders_v2"))
	sent, removed = sync(e)
	require.Equal(t, 2, sent, "the event under its trial run ID, then under its own")
	require.Equal(t, 2, removed, "the old source's edge, and the collection's to be sent again")
	awaitLineage(ctx, t, db, tableEdges, fromCollection+to, fromPostgres+"orders_v2"+to, fromOther+to, fromTask+to)
	awaitLineage(ctx, t, db, columnEdges("id"), column(fromCollection, "id", "ID"), column(fromOther, "id", "ID"))
	awaitLineage(ctx, t, db, columnEdges("address/city"), column(fromCollection, "address/city", "address/city"))
	// The table now reads as up to date, to this engine and to a new one.
	sent, removed = sync(open(true))
	require.Zero(t, sent, "a table that had just been brought in line was sent again")
	require.Zero(t, removed)

	// 4. Column-level lineage is switched off for the prefix, which restarts
	// the task. This task's column edges go; the other producer's stays.
	e = open(false)
	sent, removed = sync(e)
	require.Equal(t, 2, sent)
	require.Equal(t, 1, removed)
	awaitLineage(ctx, t, db, tableEdges, fromCollection+to, fromPostgres+"orders_v2"+to, fromOther+to, fromTask+to)
	awaitLineage(ctx, t, db, columnEdges("id"), column(fromOther, "id", "ID"))
	awaitLineage(ctx, t, db, columnEdges("address/city"))

	// 5. The binding is removed from the materialization. The control plane
	// keeps it among the built spec's inactive bindings, and the model drops
	// it. Everything this task published goes, and nothing else.
	removedBinding := itMaterializationSpec(cfg, table)
	removedBinding["inactiveBindings"], removedBinding["bindings"] = removedBinding["bindings"], []any{}
	fake.set(itMaterial, "materialization", "it-build-3", removedBinding)
	fake.setModel(itMaterial, map[string]any{"bindings": []any{}})
	sent, removed = sync(e)
	require.Zero(t, sent)
	require.Equal(t, 3, removed)
	awaitLineage(ctx, t, db, tableEdges, fromOther+to)
	awaitLineage(ctx, t, db, columnEdges("id"), column(fromOther, "id", "ID"))
	have, err = real.published(ctx)
	require.NoError(t, err)
	require.Empty(t, have, "the task still lists a table it has cleared")

	// Remove the other producer's edge the same way, and check that it took.
	require.NoError(t, real.remove(ctx, edge{Source: other, Target: target}))
	awaitLineage(ctx, t, db, tableEdges)
}

// snowflakeColumn spells a field as GET_LINEAGE wants a column named.
func snowflakeColumn(field string) string {
	if id := snowflakeIdentifier(field); id != field {
		return id
	}
	return strings.ToUpper(field)
}

// storedColumn is the name Snowflake stores for the column a field was
// materialized to.
func storedColumn(field string) string {
	if snowflakeIdentifier(field) != field {
		return field
	}
	return strings.ToUpper(field)
}

// redactedEvent renders an event with the fields that vary per run replaced.
func redactedEvent(t *testing.T, ev map[string]any) string {
	t.Helper()
	ev["eventTime"] = "<EVENT_TIME>"
	facets := ev["run"].(map[string]any)["facets"].(map[string]any)
	if nt, ok := facets["nominalTime"].(map[string]any); ok {
		nt["nominalEndTime"] = "<EVENT_TIME>"
	}
	if pe, ok := facets["processing_engine"].(map[string]any); ok {
		pe["version"] = "<CONNECTOR_VERSION>"
	}
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	require.NoError(t, enc.Encode(ev))
	return strings.TrimSpace(b.String())
}

// strictSink records every event sent and every refusal. The engine carries on
// past an event the destination rejects, which would otherwise let this test
// pass with nothing published.
type strictSink struct {
	*snowflakeSink
	mu     sync.Mutex
	bodies [][]byte
	errs   []error
	// removed counts the edges deleted.
	removed int
}

func (s *strictSink) send(ctx context.Context, ev *lineageEvent, now time.Time) error {
	err := s.snowflakeSink.send(ctx, ev, now)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.errs = append(s.errs, err)
	} else if body, bodyErr := ev.body(now); bodyErr == nil {
		s.bodies = append(s.bodies, body)
	}
	return err
}

func (s *strictSink) remove(ctx context.Context, e edge) error {
	err := s.snowflakeSink.remove(ctx, e)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.errs = append(s.errs, fmt.Errorf("deleting %s -> %s: %w", e.Source, e.Target, err))
	} else {
		s.removed++
	}
	return err
}

func (s *strictSink) take() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.errs
	s.errs = nil
	return out
}

type lineageQuery struct {
	name, domain, direction string
}

type lineageRow struct {
	edge  string
	runID string
}

func edges(rows []lineageRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.edge)
	}
	return out
}

// awaitLineage polls GET_LINEAGE until it returns exactly the wanted edges,
// since neither ingestion nor deletion is synchronous with the 2xx.
func awaitLineage(ctx context.Context, t *testing.T, db *stdsql.DB, q lineageQuery, want ...string) []lineageRow {
	t.Helper()
	sort.Strings(want)
	deadline := time.Now().Add(3 * time.Minute)
	for {
		rows := queryLineage(ctx, t, db, q)
		if got := edges(rows); fmt.Sprint(got) == fmt.Sprint(want) {
			return rows
		} else if time.Now().After(deadline) || ctx.Err() != nil {
			require.Equal(t, want, got, "GET_LINEAGE(%s, %s)", q.name, q.domain)
		}
		select {
		case <-ctx.Done():
		case <-time.After(5 * time.Second):
		}
	}
}

// queryLineage returns an object's immediate edges in one direction, sorted.
func queryLineage(ctx context.Context, t *testing.T, db *stdsql.DB, q lineageQuery) []lineageRow {
	t.Helper()
	// An external node's namespace is only in the DETAILS columns.
	//
	// GET_LINEAGE requires constant arguments, so these are literals. Every value
	// is the test's own.
	lit := func(v string) string { return "'" + strings.ReplaceAll(v, "'", "''") + "'" }
	query := fmt.Sprintf(`SELECT
		SOURCE_OBJECT_DOMAIN, SOURCE_DETAILS:namespace::STRING, SOURCE_OBJECT_DATABASE, SOURCE_OBJECT_SCHEMA, SOURCE_OBJECT_NAME, SOURCE_COLUMN_NAME,
		TARGET_OBJECT_DOMAIN, TARGET_DETAILS:namespace::STRING, TARGET_OBJECT_DATABASE, TARGET_OBJECT_SCHEMA, TARGET_OBJECT_NAME, TARGET_COLUMN_NAME,
		PROCESS:query_id::STRING
		FROM TABLE(SNOWFLAKE.CORE.GET_LINEAGE(OBJECT_NAME => %s, OBJECT_DOMAIN => %s, DIRECTION => %s, MAX_DISTANCE => 1))`,
		lit(q.name), lit(q.domain), lit(q.direction))

	rows, err := db.QueryContext(ctx, query)
	require.NoError(t, err)
	defer rows.Close()

	var out []lineageRow
	for rows.Next() {
		var cols [13]stdsql.NullString
		ptrs := make([]any, len(cols))
		for i := range cols {
			ptrs[i] = &cols[i]
		}
		require.NoError(t, rows.Scan(ptrs...))
		out = append(out, lineageRow{
			edge:  lineageNode(cols[:6]) + " -> " + lineageNode(cols[6:12]),
			runID: cols[12].String,
		})
	}
	require.NoError(t, rows.Err())
	sort.Slice(out, func(i, j int) bool { return out[i].edge < out[j].edge })
	return out
}

// lineageNode renders one side of a GET_LINEAGE row: domain, namespace,
// database, schema, name and column.
func lineageNode(c []stdsql.NullString) string {
	name := c[4].String
	if c[2].Valid {
		name = c[2].String + "." + c[3].String + "." + name
	}
	if c[1].Valid {
		name = c[1].String + " " + name
	}
	if c[5].Valid {
		name += " [" + c[5].String + "]"
	}
	return c[0].String + " " + name
}

// TestLiveEndToEnd runs the poll-and-publish cycle against a live tenant's
// catalog, publishing to the sandbox account. It is skipped unless a Flow token
// and prefix are given:
//
//	FLOW_TOKEN=$(python3 -c "import json;print(json.load(open('$HOME/Library/Application Support/flowctl/default.json'))['user_access_token'])") \
//	LINEAGE_PREFIX=acmeCo/ \
//	go test ./materialize-openlineage/ -run TestLiveEndToEnd -v
//
// Point LINEAGE_PREFIX at a tenant you own. Never at a customer's.
func TestLiveEndToEnd(t *testing.T) {
	token := os.Getenv("FLOW_TOKEN")
	prefix := os.Getenv("LINEAGE_PREFIX")
	if token == "" || prefix == "" {
		t.Skip("set FLOW_TOKEN and LINEAGE_PREFIX to run the live end-to-end test")
	}
	cfg := mustGetSandbox(t)

	real, err := newSnowflakeSink(cfg.snowflake(), "estuary-test/openlineage-live/lineage")
	require.NoError(t, err)
	sink := &strictSink{snowflakeSink: real}
	open := func() *engine {
		return newEngine(newControlPlane(controlPlaneConfig{APIKey: token}), sink,
			[]scope{{prefix: prefix, columnLevel: true}}, time.Hour)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	require.NoError(t, open().cycle(ctx))
	t.Logf("first poll: %d published, %d deleted, %d refused", len(sink.bodies), sink.removed, len(sink.take()))

	// An unchanged catalog must publish nothing, from a task that remembers
	// nothing.
	published := len(sink.bodies)
	require.NoError(t, open().cycle(ctx))
	require.Len(t, sink.bodies, published, "a second poll of an unchanged catalog published again")
}

// TestLiveFlattenedCost reports the edge count a live catalog would cost against
// Snowflake's 20,000-edge account cap. Emits nothing; same env gate as above.
func TestLiveFlattenedCost(t *testing.T) {
	token := os.Getenv("FLOW_TOKEN")
	prefix := os.Getenv("LINEAGE_PREFIX")
	if token == "" || prefix == "" {
		t.Skip("set FLOW_TOKEN and LINEAGE_PREFIX to measure edge cost against a live catalog")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	cp := newControlPlane(controlPlaneConfig{APIKey: token})
	discovered, err := cp.discover(ctx, prefix)
	require.NoError(t, err)

	names := make([]string, 0, len(discovered))
	for n := range discovered {
		names = append(names, n)
	}
	detail, err := cp.detail(ctx, names)
	require.NoError(t, err)

	specs := map[string]*catalogSpec{}
	for name, ls := range detail {
		specs[name], err = parseCatalogSpec(name, ls)
		require.NoError(t, err)
	}
	sink, err := newSnowflakeSink(mustGetSandbox(t).snowflake(), "estuary-test/openlineage-live/lineage")
	require.NoError(t, err)
	rendered := sink.render(graphOf(specs, true))
	events, withheld := rendered.events, rendered.withheld

	var tables, columns int
	for _, ev := range events {
		for _, e := range ev.edges {
			tables++
			columns += len(e.Columns)
		}
	}

	total := tables + columns
	t.Logf("%d events (%d withheld as naming no table in the account), %d table edges, %d column edges",
		len(events), withheld, tables, columns)
	t.Logf("total edges: %d (%.1f%% of the 20,000 cap)", total, 100*float64(total)/20000)
}
