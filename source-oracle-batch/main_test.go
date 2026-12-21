package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/common"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

var (
	// Config file for tests. Files with ".sops." in the name are decrypted with sops;
	// others are read as plaintext YAML. Default is testdata/config.local.yaml for local Docker testing.
	dbConfig = flag.String("db_config", "testdata/config.local.yaml", "Path to database config file (use .sops. in name for encrypted configs)")
)

func TestMain(m *testing.M) {
	flag.Parse()
	if logLevel := os.Getenv("LOG_LEVEL"); logLevel != "" {
		level, err := log.ParseLevel(logLevel)
		if err != nil {
			log.WithField("level", logLevel).Fatal("invalid log level")
		}
		log.SetLevel(level)
	}
	os.Exit(m.Run())
}

func TestSpec(t *testing.T) {
	response, err := oracleDriver.Spec(context.Background(), &pc.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

func TestValidateTemplateCursorUse(t *testing.T) {
	const incremental = `{{if .IsFirstQuery}}SELECT * FROM "DB"."T" ORDER BY "UPDATED_AT"{{else}}SELECT * FROM "DB"."T" WHERE "UPDATED_AT" > :1 ORDER BY "UPDATED_AT"{{end}}`
	for _, tc := range []struct {
		Name     string
		Resource Resource
		WantErr  string
	}{
		{Name: "IncrementalNoCursor", Resource: Resource{Name: "t", Template: incremental}, WantErr: "no cursor columns are set"},
		{Name: "PlaceholderTextInBothBranches", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 'cost :5' AS note FROM t{{else}}SELECT 'cost :5' AS note FROM t ORDER BY id{{end}}`}},
		{Name: "PlaceholderTextOnlyInLaterBranch", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT 'cost :5' AS note FROM t{{end}}`}, WantErr: "no cursor columns are set"},
		{Name: "PlaceholderTextRepeatedInLaterBranch", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 'cost :5' AS note FROM t{{else}}SELECT 'cost :5' AS note FROM t WHERE x > :5{{end}}`}, WantErr: "no cursor columns are set"},
		{Name: "LaterBranchRenderError", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT {{index .CursorFields 0}} FROM t{{end}}`}, WantErr: "error generating query"},
		{Name: "SCNTemplateNoCursor", Resource: Resource{Name: "t", Owner: "db", TableName: "t", Template: tableQueryTemplateSCN}, WantErr: "no cursor columns are set"},
		{Name: "IncrementalWithCursor", Resource: Resource{Name: "t", Template: incremental, Cursor: []string{"updated_at"}}},
		{Name: "DefaultTemplateNoCursor", Resource: Resource{Name: "t", Owner: "db", TableName: "t", Template: tableQueryTemplateCursor}},
		{Name: "PlainQueryNoCursor", Resource: Resource{Name: "t", Template: `SELECT * FROM "DB"."T"`}},
		{Name: "NoTemplateNoCursor", Resource: Resource{Name: "t", Owner: "db", TableName: "t"}},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			var err = validateTemplateCursorUse(tc.Resource)
			if tc.WantErr != "" {
				require.ErrorContains(t, err, tc.WantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// If Validate stops calling validateTemplateCursorUse, the unit test above still
// passes, so this test checks the call. It needs a database because Validate
// connects first.
func TestValidateRejectsTemplateWithoutCursor(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	resourceJSON, err := json.Marshal(Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT 1 FROM t WHERE x > :1{{end}}`})
	require.NoError(t, err)
	cs.Bindings = []*pf.CaptureSpec_Binding{{ResourceConfigJson: resourceJSON}}
	_, err = cs.Validate(ctx, t)
	require.ErrorContains(t, err, "no cursor columns are set")
}

func TestBasicCapture(t *testing.T) {
	documentsPerCheckpoint = 50
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "826935"
	var tableName = fmt.Sprintf("c##flow_test_batch.basic_capture_%s", uniqueID)

	// Ignore SourcedSchema updates as their precise position in the change stream is
	// unpredictable when we're restarting the capture in parallel with changes.
	cs.Validator = &st.OrderedCaptureValidator{IncludeSourcedSchemas: false}

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, data VARCHAR(200)) ROWDEPENDENCIES", tableName))

	// Discover the table and verify discovery snapshot
	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		// Spawn a worker thread which will insert 50 rows of data in parallel with the
		// capture. It reports its outcome over a channel.
		var insertResult = make(chan error, 1)
		go func() {
			for i := 0; i < 250; i++ {
				time.Sleep(100 * time.Millisecond)
				var query = fmt.Sprintf("INSERT INTO %s VALUES (:1, :2)", tableName)
				if _, err := control.ExecContext(ctx, query, i, fmt.Sprintf("Value for row %d", i)); err != nil {
					insertResult <- fmt.Errorf("inserting row %d: %w", i, err)
					return
				}
				log.WithField("i", i).Debug("inserted row")
			}
			time.Sleep(1 * time.Second)
			insertResult <- nil
		}()

		var ids = make(map[string]bool)
		// Run the capture over and over for 5 seconds each time until all inserts have finished, then verify results.
		var insertErr error
		var insertsDone bool
		for !insertsDone {
			var captureCtx, cancelCapture = context.WithCancel(ctx)
			time.AfterFunc(5*time.Second, cancelCapture)
			cs.Capture(captureCtx, t, func(data json.RawMessage) {
				if !strings.Contains(string(data), "bindingStateV1") {
					var d doc
					err := json.Unmarshal(data, &d)
					require.NoError(t, err)
					if d.Id != "" {
						ids[d.Id] = true
					}
				}
			})

			select {
			case insertErr = <-insertResult:
				insertsDone = true
			default:
			}
		}
		// Fail fast if the inserting goroutine reports an error.
		require.NoError(t, insertErr)

		require.Equal(t, 250, len(ids))
		cupaloy.SnapshotT(t, cs.Summary())
	})

	documentsPerCheckpoint = 1000
}

// doc picks the ID out of data passed to a capture callback. The callback
// also receives checkpoints, which unmarshal with an empty ID.
type doc struct {
	Id string `json:"ID"`
}

func TestCaptureCheckpointSCN(t *testing.T) {
	documentsPerCheckpoint = 10
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "216995"
	var tableName = fmt.Sprintf("c##flow_test_batch.check_scn_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, data VARCHAR(200))", tableName))

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))

	t.Run("Capture", func(t *testing.T) {
		// Insert 600 documents in 20 transactions
		for i := 0; i < 20; i++ {
			time.Sleep(100 * time.Millisecond)
			// INSERT 30 documents as part of a single transaction so they share a ROWSCN
			executeControlQuery(ctx, t, control, fmt.Sprintf(`BEGIN
        FOR i IN (%d*30) .. (((%d+1)*30)-1)
        LOOP
          INSERT INTO %s VALUES (i, 'value for row ' || i);
        END LOOP;
      END;`, i, i, tableName))
			log.WithField("i", i).Debug("inserted batch of rows")
		}

		var captureCtx, cancelCapture = context.WithCancel(ctx)
		var ids = make(map[string]bool)

		// On first run, capture until checkpoint. We checkpoint early by having changed `documentsPerCheckpoint` so that we don't capture all documents
		// of the same ROWSCN in one run
		cs.Capture(captureCtx, t, func(data json.RawMessage) {
			if strings.Contains(string(data), "bindingStateV1") {
				log.Info("cancelling capture")
				cancelCapture()
			} else {
				var d doc
				err := json.Unmarshal(data, &d)
				require.NoError(t, err)
				if d.Id != "" {
					ids[d.Id] = true
				}
			}
		})
		time.Sleep(5 * time.Second)

		// Then run the capture again and see if we capture all documents
		captureCtx, cancelCapture = context.WithCancel(ctx)
		time.AfterFunc(5*time.Second, cancelCapture)
		cs.Capture(captureCtx, t, func(data json.RawMessage) {
			if !strings.Contains(string(data), "bindingStateV1") {
				var d doc
				err := json.Unmarshal(data, &d)
				require.NoError(t, err)
				if d.Id != "" {
					ids[d.Id] = true
				}
			}
		})

		require.Equal(t, 600, len(ids))
	})

	documentsPerCheckpoint = 1000
}

func TestBasicDatatypes(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "13111208"
	var tableName = fmt.Sprintf("c##flow_test_batch.basic_datatypes_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, a_int INTEGER, a_bool NUMBER(1), a_date DATE, a_ts TIMESTAMP, a_tstz TIMESTAMP WITH TIME ZONE)", tableName))

	// Discover the table and verify discovery snapshot
	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s(id, a_int, a_bool, a_date, a_ts, a_tstz) VALUES (100, -12.34, 1, DATE '2024-02-26', TIMESTAMP '2024-02-26 12:34:56', TIMESTAMP '2024-02-26 12:34:56.00+00:00')", tableName))

		// Run the capture for 5 seconds, which should be plenty to pull down a few rows.
		var captureCtx, cancelCapture = context.WithCancel(ctx)
		time.AfterFunc(5*time.Second, cancelCapture)
		cs.Capture(captureCtx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

func TestDecimals(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "75319739"
	var tableName = fmt.Sprintf("c##flow_test_batch.decimals_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, x NUMERIC(6, 4), y NUMERIC(38, 16))", tableName))

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))

	var insertQuery = fmt.Sprintf("INSERT INTO %s VALUES (:1,:2,:3)", tableName)
	executeControlQuery(ctx, t, control, insertQuery, 0, 12.3456, 1234567890)
	executeControlQuery(ctx, t, control, insertQuery, 1, 98.7654, "123456789101112.123456789101112")

	// Run the capture for 5 seconds, which should be plenty to pull down a few rows.
	var captureCtx, cancelCapture = context.WithCancel(ctx)
	time.AfterFunc(5*time.Second, cancelCapture)
	cs.Capture(captureCtx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

func TestFloatNaNs(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "10511"
	var tableName = fmt.Sprintf("c##flow_test_batch.float_nans_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, a_double BINARY_DOUBLE, a_float BINARY_FLOAT)", tableName))

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))

	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		executeControlQuery(ctx, t, control, fmt.Sprintf(`INSERT INTO %s VALUES (0, 2.0, 0f/0f)`, tableName))
		executeControlQuery(ctx, t, control, fmt.Sprintf(`INSERT INTO %s VALUES (1, 0f/0f, 3.0)`, tableName))
		executeControlQuery(ctx, t, control, fmt.Sprintf(`INSERT INTO %s VALUES (2, 1f/0f, -1f/0f)`, tableName))

		// Run the capture for 5 seconds, which should be plenty to pull down a few rows.
		var captureCtx, cancelCapture = context.WithCancel(ctx)
		time.AfterFunc(5*time.Second, cancelCapture)
		cs.Capture(captureCtx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

func TestSchemaFilter(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "22492"
	var tableName = fmt.Sprintf("c##flow_test_batch.schema_filtering_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(id INTEGER PRIMARY KEY, data VARCHAR(200))", tableName))

	// Run discovery with several schema filters and snapshot the results
	t.Run("Unfiltered", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{}
		snapshotBindings(t, discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID)))
	})
	t.Run("FilteredOut", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{"foo", "bar"}
		snapshotBindings(t, discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID)))
	})
	t.Run("FilteredIn", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{"foo", "C##FLOW_TEST_BATCH"}
		snapshotBindings(t, discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID)))
	})
}

func TestKeyDiscovery(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var uniqueID = "329932"
	var tableName = fmt.Sprintf("c##flow_test_batch.key_discovery_%s", uniqueID)

	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s(k_smallint SMALLINT, k_int INTEGER, k_bool NUMBER(1), k_str VARCHAR(8), data VARCHAR(200), PRIMARY KEY (k_smallint, k_bool, k_int, k_str))", tableName))

	cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{"C##FLOW_TEST_BATCH"}
	snapshotBindings(t, discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID)))
}

func testConfig(ctx context.Context, t testing.TB) *Config {
	t.Helper()
	if os.Getenv("TEST_DATABASE") != "yes" {
		t.Skipf("skipping %q capture: ${TEST_DATABASE} != \"yes\"", t.Name())
	}

	var configJSON []byte
	var configFile = *dbConfig

	if strings.Contains(configFile, ".sops.") {
		// Use sops to decrypt config file to JSON
		var sops = exec.CommandContext(ctx, "sops", "--decrypt", "--output-type", "json", configFile)
		var configRaw, err = sops.Output()
		require.NoError(t, err)
		// Strip _sops suffix from keys
		var jq = exec.CommandContext(ctx, "jq", `walk( if type == "object" then with_entries(.key |= rtrimstr("_sops")) else . end)`)
		jq.Stdin = bytes.NewReader(configRaw)
		configJSON, err = jq.Output()
		require.NoError(t, err)
	} else {
		// Read plaintext YAML config and convert to JSON
		var configRaw, err = os.ReadFile(configFile)
		require.NoError(t, err)
		var generic map[string]any
		err = yaml.Unmarshal(configRaw, &generic)
		require.NoError(t, err)
		configJSON, err = json.Marshal(generic)
		require.NoError(t, err)
	}

	var config Config
	err := json.Unmarshal(configJSON, &config)
	require.NoError(t, err)

	if err := config.Validate(); err != nil {
		t.Fatalf("error validating capture config: %v", err)
	}
	config.SetDefaults()

	return &config
}

func testControlClient(ctx context.Context, t testing.TB) *sql.DB {
	t.Helper()

	var config = testConfig(ctx, t)

	// Open control connection
	db, err := connectOracle(ctx, config)
	t.Logf("opening control connection: addr=%q, user=%q", config.Address, config.User)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	return db
}

func testTableName(t *testing.T, uniqueID string) (name, id string) {
	t.Helper()
	var baseName = strings.ToLower(strings.TrimPrefix(t.Name(), "Test"))
	for _, str := range []string{"/", "=", "(", ")"} {
		baseName = strings.ReplaceAll(baseName, str, "_")
	}
	return fmt.Sprintf("c##flow_test_batch.%s_%s", baseName, uniqueID), uniqueID
}

func uniqueTableID(t testing.TB, extra ...string) string {
	t.Helper()
	var h = sha256.New()
	h.Write([]byte(t.Name()))
	for _, x := range extra {
		h.Write([]byte{':'})
		h.Write([]byte(x))
	}
	var x = binary.BigEndian.Uint32(h.Sum(nil)[0:4])
	return fmt.Sprintf("%d", (x%900000)+100000)
}

func createTestTable(ctx context.Context, t testing.TB, control *sql.DB, tableName, definition string) {
	t.Helper()
	executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName))
	executeControlQuery(ctx, t, control, fmt.Sprintf("CREATE TABLE %s %s", tableName, definition))
	t.Cleanup(func() { executeControlQuery(ctx, t, control, fmt.Sprintf("DROP TABLE %s", tableName)) })
}

func executeControlQuery(ctx context.Context, t testing.TB, client *sql.DB, query string, args ...interface{}) {
	t.Helper()
	log.WithFields(log.Fields{"query": query, "args": args}).Info("executing setup query")
	var _, err = client.ExecContext(ctx, query, args...)
	if err != nil && strings.Contains(err.Error(), "ORA-00942") {
		// table or view does not exist error, ignore
		return
	}
	require.NoError(t, err)
}

func setShutdownAfterQuery(t testing.TB, setting bool) {
	t.Helper()
	var oldSetting = TestShutdownAfterQuery
	TestShutdownAfterQuery = setting
	t.Cleanup(func() { TestShutdownAfterQuery = oldSetting })
}

func setDocumentsPerCheckpoint(t testing.TB, setting int) {
	t.Helper()
	var oldSetting = documentsPerCheckpoint
	documentsPerCheckpoint = setting
	t.Cleanup(func() { documentsPerCheckpoint = oldSetting })
}

func testCaptureSpec(t testing.TB) *st.CaptureSpec {
	TestShutdownAfterQuery = true

	t.Helper()
	if os.Getenv("TEST_DATABASE") != "yes" {
		t.Skipf("skipping %q capture: ${TEST_DATABASE} != \"yes\"", t.Name())
	}

	var ctx = context.Background()
	var endpointSpec = testConfig(ctx, t)
	endpointSpec.Advanced.PollSchedule = "200ms"

	var sanitizers = make(map[string]*regexp.Regexp)
	sanitizers[`"polled":"<TIMESTAMP>"`] = regexp.MustCompile(`"polled":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]+:[0-9]+)"`)
	sanitizers[`"LastPolled":"<TIMESTAMP>"`] = regexp.MustCompile(`"LastPolled":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]+:[0-9]+)"`)
	sanitizers[`"index":999`] = regexp.MustCompile(`"index":[0-9]+`)
	sanitizers[`"TXID":"999999"`] = regexp.MustCompile(`"TXID":"[0-9]+"`)
	sanitizers[`"CursorNames":["TXID"],"CursorValues":[999999]`] = regexp.MustCompile(`"CursorNames":\["TXID"\],"CursorValues":\["[0-9]+\"]`)

	return &st.CaptureSpec{
		Driver:       oracleDriver,
		EndpointSpec: endpointSpec,
		Validator:    &st.OrderedCaptureValidator{IncludeSourcedSchemas: true},
		Sanitizers:   sanitizers,
	}
}

func discoverStreams(ctx context.Context, t testing.TB, cs *st.CaptureSpec, matchers ...*regexp.Regexp) []*pf.CaptureSpec_Binding {
	t.Helper()

	var discovery = cs.Discover(ctx, t, matchers...)
	var bindings []*pf.CaptureSpec_Binding
	for _, discovered := range discovery {
		var res Resource
		require.NoError(t, json.Unmarshal(discovered.ResourceConfigJson, &res))
		bindings = append(bindings, &pf.CaptureSpec_Binding{
			ResourceConfigJson: discovered.ResourceConfigJson,
			Collection: pf.CollectionSpec{
				Name:           pf.Collection("acmeCo/test/" + discovered.RecommendedName),
				ReadSchemaJson: discovered.DocumentSchemaJson,
				Key:            discovered.Key,
			},
			ResourcePath: []string{res.Name},
			StateKey:     res.Name,
		})
	}
	return bindings
}

func snapshotBindings(t testing.TB, bindings []*pf.CaptureSpec_Binding) {
	var summary = new(strings.Builder)
	for idx, binding := range bindings {
		fmt.Fprintf(summary, "Binding %d:\n", idx)
		bs, err := json.MarshalIndent(binding, "  ", "  ")
		require.NoError(t, err)
		io.Copy(summary, bytes.NewReader(bs))
		fmt.Fprintf(summary, "\n")
	}
	if len(bindings) == 0 {
		fmt.Fprintf(summary, "(no bindings)")
	}
	cupaloy.SnapshotT(t, summary.String())
}

// TestFeatureFlagEmitSourcedSchemas runs a capture with the `emit_sourced_schemas` feature flag set.
func TestFeatureFlagEmitSourcedSchemas(t *testing.T) {
	var ctx = context.Background()
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR(32))`)

	executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (1, 'hello')", tableName))
	executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (2, 'world')", tableName))

	for _, tc := range []struct {
		name string
		flag string
	}{
		{"Default", ""},
		{"Enabled", "emit_sourced_schemas"},
		{"Disabled", "no_emit_sourced_schemas"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cs = testCaptureSpec(t)
			cs.EndpointSpec.(*Config).Advanced.FeatureFlags = tc.flag
			cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
			setShutdownAfterQuery(t, true)

			cs.Capture(ctx, t, nil)
			cupaloy.SnapshotT(t, cs.Summary())
		})
	}
}

func setResourceCursor(t testing.TB, binding *pf.CaptureSpec_Binding, cursor ...string) {
	t.Helper()
	var res Resource
	require.NoError(t, json.Unmarshal(binding.ResourceConfigJson, &res))
	res.Cursor = cursor
	var bs, err = json.Marshal(res)
	require.NoError(t, err)
	binding.ResourceConfigJson = bs
}

// TestCaptureWithCustomCursor exercises a capture using a single-column custom cursor.
func TestCaptureWithCustomCursor(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(200), seq_num INTEGER)`)

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SEQ_NUM")

	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		for i := 0; i < 10; i++ {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (:1, :2, :3)", tableName),
				i, fmt.Sprintf("Value for row %d", i), i+1)
		}
		cs.Capture(ctx, t, nil)

		for i := 10; i < 20; i++ {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (:1, :2, :3)", tableName),
				i, fmt.Sprintf("Value for row %d", i), i+1)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithTwoColumnCursor exercises a capture using a two-column compound cursor.
func TestCaptureWithTwoColumnCursor(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, major INTEGER, minor INTEGER, data VARCHAR2(200))`)

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "MAJOR", "MINOR")

	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		// First batch with lower version numbers
		for _, row := range [][]any{
			{0, 1, 1, "v1.1"}, {1, 1, 2, "v1.2"}, {2, 1, 3, "v1.3"},
			{3, 2, 1, "v2.1"}, {4, 2, 2, "v2.2"}, {5, 2, 3, "v2.3"},
		} {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (:1, :2, :3, :4)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)

		// Second batch: rows with major=0 or (major=2, minor<=3) should be excluded
		// because the cursor is at (2, 3) after the first capture.
		for _, row := range [][]any{
			{6, 0, 9, "Ignored: major too small"},
			{7, 2, 0, "Ignored: minor too small"},
			{8, 3, 1, "v3.1"}, {9, 3, 2, "v3.2"}, {10, 3, 3, "v3.3"},
			{11, 4, 1, "v4.1"}, {12, 4, 2, "v4.2"}, {13, 4, 3, "v4.3"},
		} {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (:1, :2, :3, :4)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithDateTimeCursor captures a table twice for each date and time
// cursor type. The second capture starts from the checkpoint of the first, which
// holds the cursor value as text.
func TestCaptureWithDateTimeCursor(t *testing.T) {
	// The driver gives the session this process's time zone, which must not change
	// the rows a cursor returns. A zone east of UTC is where comparing a DATE or
	// TIMESTAMP column with a zoned value would skip rows.
	var local = time.Local
	time.Local = time.FixedZone("", 5*60*60+30*60)
	t.Cleanup(func() { time.Local = local })

	var ctx = context.Background()
	var control = testControlClient(ctx, t)
	for _, tc := range []struct {
		name       string
		columnType string
		value      string // The cursor value of row %d
	}{
		{"Date", "DATE", "DATE '2026-01-01' + %d / 24"},
		{"Timestamp", "TIMESTAMP(6)", "TIMESTAMP '2026-01-01 00:00:00' + NUMTODSINTERVAL(%d / 1000000, 'SECOND')"},
		{"TimestampTZ", "TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP '2026-01-01 00:00:00 America/New_York' + NUMTODSINTERVAL(%d / 1000000, 'SECOND')"},
		{"TimestampLTZ", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "TIMESTAMP '2026-01-01 00:00:00 America/New_York' + NUMTODSINTERVAL(%d / 1000000, 'SECOND')"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tableName, uniqueID = testTableName(t, uniqueTableID(t))
			createTestTable(ctx, t, control, tableName, fmt.Sprintf(`(id INTEGER PRIMARY KEY, updated_at %s NOT NULL)`, tc.columnType))

			var cs = testCaptureSpec(t)
			cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
			setResourceCursor(t, cs.Bindings[0], "UPDATED_AT")

			for i := 0; i < 3; i++ {
				executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (%d, "+tc.value+")", tableName, i, i))
			}
			cs.Capture(ctx, t, nil)

			for i := 3; i < 5; i++ {
				executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s VALUES (%d, "+tc.value+")", tableName, i, i))
			}
			cs.Capture(ctx, t, nil)
			cupaloy.SnapshotT(t, cs.Summary())
		})
	}
}

// TestCaptureWithNullCursor exercises the handling of NULL values in cursor columns.
func TestCaptureWithNullCursor(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(200), sort_col INTEGER)`)

	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "SORT_COL")

	t.Run("Discovery", func(t *testing.T) { snapshotBindings(t, cs.Bindings) })

	t.Run("Capture", func(t *testing.T) {
		// First batch with mix of NULL and non-NULL cursor values
		for _, row := range []string{
			"(0, 'Value with NULL cursor', NULL)",
			"(1, 'Value with cursor 10', 10)",
			"(2, 'Another NULL cursor', NULL)",
			"(3, 'Value with cursor 20', 20)",
			"(4, 'Third NULL cursor', NULL)",
		} {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES %s", tableName, row))
		}
		cs.Capture(ctx, t, nil)

		// Second batch testing NULL handling after initial cursor
		for _, row := range []string{
			"(5, 'Late NULL cursor', NULL)",   // Will not be captured
			"(6, 'Value with cursor 15', 15)", // Will not be captured (cursor 20 is already seen)
			"(7, 'Value with cursor 25', 25)",
			"(8, 'Another late NULL', NULL)", // Will not be captured
			"(9, 'Final value cursor 30', 30)",
		} {
			executeControlQuery(ctx, t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES %s", tableName, row))
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// streamCheckpoint is the state of a binding as of one checkpoint, with the number
// of documents the capture had sent by then.
type streamCheckpoint struct {
	state     streamState
	documents int
}

// captureStreamCheckpoints runs a capture and returns its first binding's state as
// of each checkpoint which has cursor values, and the total number of documents.
func captureStreamCheckpoints(ctx context.Context, t *testing.T, cs *st.CaptureSpec) ([]streamCheckpoint, int) {
	t.Helper()
	var checkpoints []streamCheckpoint
	var documents int
	cs.Capture(ctx, t, func(data json.RawMessage) {
		var output struct {
			Meta    json.RawMessage                       `json:"_meta"`
			Streams map[boilerplate.StateKey]*streamState `json:"bindingStateV1"`
		}
		require.NoError(t, json.Unmarshal(data, &output))
		if output.Meta != nil {
			documents++
			return
		}
		var stream = output.Streams[boilerplate.StateKey(cs.Bindings[0].StateKey)]
		if stream != nil && len(stream.CursorValues) > 0 {
			checkpoints = append(checkpoints, streamCheckpoint{state: *stream, documents: documents})
		}
	})
	require.Empty(t, cs.Errors)
	return checkpoints, documents
}

// TestNullCursorNotCheckpointedMidQuery verifies that a partial-progress checkpoint
// never persists a NULL cursor value, and that a capture resumed from one captures
// every row the checkpoint doesn't cover.
func TestNullCursorNotCheckpointedMidQuery(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, major INTEGER, minor INTEGER)`)
	cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "MAJOR", "MINOR")
	setDocumentsPerCheckpoint(t, 50)

	// The default template sorts NULL first, so the rows with a NULL major are read
	// before the others. Each of them has a distinct minor, so every one is a boundary
	// between cursor values and a partial-progress checkpoint comes due among them.
	// Without the check, that checkpoint would save a NULL major.
	const nullRows, nonNullRows = 75, 75
	executeControlQuery(ctx, t, control, fmt.Sprintf(`BEGIN
      FOR i IN 0 .. %[2]d LOOP INSERT INTO %[1]s VALUES (i, NULL, i); END LOOP;
      FOR i IN 0 .. %[3]d LOOP INSERT INTO %[1]s VALUES (%[4]d + i, i, 0); END LOOP;
    END;`, tableName, nullRows-1, nonNullRows-1, nullRows))

	var checkpoints, totalDocuments = captureStreamCheckpoints(ctx, t, cs)
	require.Equal(t, nullRows+nonNullRows, totalDocuments)

	var partialCheckpoints []streamCheckpoint
	for _, checkpoint := range checkpoints {
		if checkpoint.documents == totalDocuments {
			continue // The end of the query, which no query resumes from
		}
		require.NotContains(t, checkpoint.state.CursorValues, nil, "persisted a NULL cursor value partway through the query")
		partialCheckpoints = append(partialCheckpoints, checkpoint)
	}
	require.NotEmpty(t, partialCheckpoints, "expected a partial-progress checkpoint as well as the final one")

	var resumeFrom = partialCheckpoints[0]
	var checkpointJSON, err = marshalStreamState(boilerplate.StateKey(cs.Bindings[0].StateKey), &resumeFrom.state)
	require.NoError(t, err)
	cs.Checkpoint = checkpointJSON
	var _, resumedDocuments = captureStreamCheckpoints(ctx, t, cs)
	require.Equal(t, totalDocuments-resumeFrom.documents, resumedDocuments, "rows captured after resuming from cursor %v", resumeFrom.state.CursorValues)
}

// TestCursorNullsFirst verifies which cursor columns of the default template sort
// NULLS FIRST, which depends on the columns Oracle reports as NOT NULL.
func TestCursorNullsFirst(t *testing.T) {
	var ctx, cs = context.Background(), testCaptureSpec(t)
	var control = testControlClient(ctx, t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, required INTEGER NOT NULL, optional INTEGER)`)
	var res Resource
	require.NoError(t, json.Unmarshal(discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))[0].ResourceConfigJson, &res))

	for _, tt := range []struct {
		name         string
		cursor       []string
		cursorValues []any
		want         []bool
	}{
		{"first query on a primary key", []string{"ID"}, nil, []bool{false}},
		{"first query on a NOT NULL column", []string{"REQUIRED"}, nil, []bool{false}},
		{"first query on a nullable column", []string{"OPTIONAL"}, nil, []bool{true}},
		{"first query on a NOT NULL then a nullable column", []string{"REQUIRED", "OPTIONAL"}, nil, []bool{false, true}},
		{"later query on a nullable column", []string{"OPTIONAL"}, []any{1}, []bool{false}},
		{"later query on a nullable then a NOT NULL column", []string{"OPTIONAL", "REQUIRED"}, []any{1, 2}, []bool{false, false}},
		{"later query on a NOT NULL then a nullable column", []string{"REQUIRED", "OPTIONAL"}, []any{1, 2}, []bool{false, true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			res.Cursor = tt.cursor
			var state = &streamState{CursorNames: tt.cursor, CursorValues: tt.cursorValues}
			var got, err = cursorNullsFirst(ctx, control, &res, state)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}

	// Nothing is known about the columns of a table which isn't found, so each of
	// them might be NULL.
	t.Run("first query on a table which isn't found", func(t *testing.T) {
		var missing = res
		missing.TableName, missing.Cursor = "NO_SUCH_TABLE", []string{"ID"}
		var got, err = cursorNullsFirst(ctx, control, &missing, &streamState{CursorNames: missing.Cursor})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, got)
	})
}

func TestShouldEmitBackfillSignals(t *testing.T) {
	// Creation dates on either side of the emit_backfill_signals cutoff.
	const beforeCutoff, afterCutoff = "2026-01-01", "2099-01-01"
	for _, tt := range []struct {
		name      string
		createdAt string
		flags     string
		template  string
		want      bool
	}{
		{"default template", afterCutoff, "", "", true},
		{"task created before the cutoff", beforeCutoff, "", "", false},
		{"task created before the cutoff with emit_backfill_signals", beforeCutoff, "emit_backfill_signals", "", true},
		{"template override", afterCutoff, "", "SELECT * FROM t WHERE x > 0", false},
		{"template override with ignore_config_for_backfill_signals", afterCutoff, "ignore_config_for_backfill_signals", "SELECT * FROM t WHERE x > 0", true},
		{"default template with no_emit_backfill_signals", afterCutoff, "no_emit_backfill_signals", "", false},
		{"template override with both flags", afterCutoff, "no_emit_backfill_signals,ignore_config_for_backfill_signals", "SELECT * FROM t WHERE x > 0", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var createdAt, err = common.ParseCreatedAt(tt.createdAt)
			require.NoError(t, err)
			var cfg = &Config{Advanced: advancedConfig{FeatureFlags: tt.flags}}
			cfg.resolveFeatureFlags(createdAt)
			var res = &Resource{Name: "t", Owner: "s", TableName: "t", Template: tt.template}
			require.Equal(t, tt.want, shouldEmitBackfillSignals(cfg, res))
		})
	}
}

// TestBackfillSignals exercises backfill signals with emit_backfill_signals set.
// Each capture sends its sourced schemas right before its first BackfillBegin, and
// the test harness fails the capture if a signal doesn't stand alone in its
// checkpoint.
func TestBackfillSignals(t *testing.T) {
	var ctx = context.Background()
	var control = testControlClient(ctx, t)

	var backfillSignalsCaptureSpec = func(t *testing.T) *st.CaptureSpec {
		var cs = testCaptureSpec(t)
		cs.EndpointSpec.(*Config).Advanced.FeatureFlags = "emit_backfill_signals"
		cs.Validator = &st.OrderedCaptureValidator{IncludeBackfillMarkers: true, PrettyDocuments: true}
		setShutdownAfterQuery(t, true)
		return cs
	}
	var insertRows = func(t *testing.T, tableName string, from, to int) {
		executeControlQuery(ctx, t, control, fmt.Sprintf(`BEGIN
          FOR i IN %d .. %d LOOP INSERT INTO %s VALUES (i, 'Value for row ' || i); END LOOP;
        END;`, from, to-1, tableName))
	}
	var midBackfillCheckpoint = func(cs *st.CaptureSpec) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(
			`{"bindingStateV1":{%q:{"CursorNames":["ID"],"CursorValues":["4"],"IsAwaitingBackfillComplete":true}}}`,
			cs.Bindings[0].StateKey,
		))
	}

	// Every poll of a full-refresh binding is a complete restatement.
	t.Run("FullRefresh", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100))`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0])

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		executeControlQuery(ctx, t, control, fmt.Sprintf("DELETE FROM %s WHERE id IN (1, 3)", tableName))
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// Only the first poll of a binding with the discovered ORA_ROWSCN cursor is a
	// complete restatement.
	t.Run("RowSCN", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		// Each row is inserted by its own transaction into a table which tracks
		// ORA_ROWSCN by row, so every row has its own SCN and the rows are read in
		// the order they were inserted.
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100)) ROWDEPENDENCIES`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))

		for i := range 5 {
			insertRows(t, tableName, i, i+1)
		}
		cs.Capture(ctx, t, nil)
		for i := 5; i < 10; i++ {
			insertRows(t, tableName, i, i+1)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// Only the first poll of an incremental binding is a complete restatement.
	t.Run("Incremental", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100))`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "ID")

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		insertRows(t, tableName, 5, 10)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// An incremental backfill resumed partway through must complete without
	// beginning again. A second BackfillBegin would mark the rows captured before
	// the resume as stale, and BackfillComplete would then delete them.
	t.Run("IncrementalResume", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100))`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "ID")

		insertRows(t, tableName, 0, 10)
		cs.Checkpoint = midBackfillCheckpoint(cs)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A template override added partway through a backfill means the backfill may
	// not capture the whole table, so it must never send BackfillComplete, even
	// after the override is removed again.
	t.Run("RuleFailsMidBackfill", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100))`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "ID")

		var setTemplate = func(tmpl string) {
			var res Resource
			require.NoError(t, json.Unmarshal(cs.Bindings[0].ResourceConfigJson, &res))
			res.Template = tmpl
			var bs, err = json.Marshal(res)
			require.NoError(t, err)
			cs.Bindings[0].ResourceConfigJson = bs
		}

		insertRows(t, tableName, 0, 10)
		cs.Checkpoint = midBackfillCheckpoint(cs)
		setTemplate(fmt.Sprintf(`SELECT * FROM %s WHERE id > :1 AND id < 8 ORDER BY id`, tableName))
		cs.Capture(ctx, t, nil)

		setTemplate("")
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A backfill whose query can't run must not send BackfillBegin, which would
	// mark the collection's documents as stale with nothing to replace them.
	t.Run("QueryFails", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(ctx, t, control, tableName, `(id INTEGER PRIMARY KEY, data VARCHAR2(100))`)
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverStreams(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "UPDATED_AT") // Nonexistent column

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		require.Len(t, cs.Errors, 1)
		require.ErrorContains(t, cs.Errors[0], "error executing query")
		require.NotContains(t, cs.Summary(), "backfillBegin")
	})
}

// TestQueryTemplates exercises the selection and execution of query templates
// for various combinations of resource spec and stream state.
func TestQueryTemplates(t *testing.T) {
	var testCases = []struct {
		name         string
		cursor       []string
		cursorValues []any
		nullsFirst   []bool   // As cursorNullsFirst returns for the cursor columns
		cursorTypes  []string // As cursorDateTimeTypes returns for the cursor columns
	}{
		{name: "SCNFirstQuery", cursor: []string{"TXID"}},
		{name: "SCNSubsequentQuery", cursor: []string{"TXID"}, cursorValues: []any{12345}},
		{name: "SingleCursorFirstQuery", cursor: []string{"AUDIT_ID"}, nullsFirst: []bool{false}},
		{name: "SingleCursorFirstQueryNullsFirst", cursor: []string{"AUDIT_ID"}, nullsFirst: []bool{true}},
		{name: "SingleCursorSubsequentQuery", cursor: []string{"AUDIT_ID"}, cursorValues: []any{100}, nullsFirst: []bool{false}},
		{name: "MultiCursorFirstQuery", cursor: []string{"AUDIT_ID", "TIMESTAMP"}, nullsFirst: []bool{false, false}},
		{name: "MultiCursorFirstQueryNullsFirst", cursor: []string{"AUDIT_ID", "TIMESTAMP"}, nullsFirst: []bool{true, true}},
		{name: "MultiCursorSubsequentQuery", cursor: []string{"AUDIT_ID", "TIMESTAMP"}, cursorValues: []any{100, "2024-01-01"}, nullsFirst: []bool{false, false}},
		{name: "MultiCursorSubsequentQueryNullsFirst", cursor: []string{"AUDIT_ID", "TIMESTAMP"}, cursorValues: []any{100, "2024-01-01"}, nullsFirst: []bool{false, true}},
		{name: "DateCursorSubsequentQuery", cursor: []string{"UPDATED_AT"}, cursorValues: []any{"2024-01-01T00:00:00Z"}, nullsFirst: []bool{false}, cursorTypes: []string{"DATE"}},
		{name: "TimestampCursorSubsequentQuery", cursor: []string{"UPDATED_AT"}, cursorValues: []any{"2024-01-01T00:00:00Z"}, nullsFirst: []bool{false}, cursorTypes: []string{"TIMESTAMP(6)"}},
		{name: "TimestampTZCursorSubsequentQuery", cursor: []string{"UPDATED_AT"}, cursorValues: []any{"2024-01-01T00:00:00Z"}, nullsFirst: []bool{false}, cursorTypes: []string{"TIMESTAMP(6) WITH TIME ZONE"}},
		{name: "TimestampLTZCursorSubsequentQuery", cursor: []string{"UPDATED_AT"}, cursorValues: []any{"2024-01-01T00:00:00Z"}, nullsFirst: []bool{false}, cursorTypes: []string{"TIMESTAMP(6) WITH LOCAL TIME ZONE"}},
		{name: "MultiCursorDateTimeSubsequentQuery", cursor: []string{"CREATED_ON", "UPDATED_AT"}, cursorValues: []any{"2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z"}, nullsFirst: []bool{false, false}, cursorTypes: []string{"DATE", "TIMESTAMP(6)"}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var resource = &Resource{
				Name:      "test_foobar",
				Owner:     "TEST",
				TableName: "foobar",
				Cursor:    tc.cursor,
			}
			var state = &streamState{
				CursorNames:  tc.cursor,
				CursorValues: tc.cursorValues,
			}
			var cursorTypes = tc.cursorTypes
			if cursorTypes == nil {
				cursorTypes = make([]string, len(tc.cursor))
			}
			var query, err = oracleDriver.buildQuery(resource, state, tc.nullsFirst, cursorTypes)
			require.NoError(t, err)
			cupaloy.SnapshotT(t, query)
		})
	}
}

// TestCursorArgValue checks the text bound for a DATE or TIMESTAMP cursor value,
// both as a running capture holds it and as a checkpoint does.
func TestCursorArgValue(t *testing.T) {
	var west = time.FixedZone("", -8*60*60)
	for _, tc := range []struct {
		name     string
		dataType string
		val      any
		want     any
	}{
		{"OtherTypeText", "", "2026-01-01T02:00:00Z", "2026-01-01T02:00:00Z"},
		{"OtherTypeNumber", "", 100, 100},
		{"Null", "DATE", nil, nil},
		{"DateTime", "DATE", time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC), "2026-01-01T02:00:00"},
		{"DateCheckpoint", "DATE", "2026-01-01T02:00:00Z", "2026-01-01T02:00:00"},
		{"DateKeepsItsOwnTime", "DATE", time.Date(2026, 1, 1, 2, 0, 0, 0, west), "2026-01-01T02:00:00"},
		{"TimestampTime", "TIMESTAMP(6)", time.Date(2026, 1, 1, 0, 0, 0, 4000, time.UTC), "2026-01-01T00:00:00.000004000"},
		{"TimestampCheckpoint", "TIMESTAMP(6)", "2026-01-01T00:00:00.000004Z", "2026-01-01T00:00:00.000004000"},
		{"TimestampNanoseconds", "TIMESTAMP(9)", "2026-01-01T00:00:00.123456789Z", "2026-01-01T00:00:00.123456789"},
		{"TimestampTZTime", "TIMESTAMP(6) WITH TIME ZONE", time.Date(2026, 1, 1, 0, 0, 0, 4000, west), "2026-01-01T08:00:00.000004000"},
		{"TimestampTZCheckpoint", "TIMESTAMP(6) WITH TIME ZONE", "2026-01-01T00:00:00.000004-05:00", "2026-01-01T05:00:00.000004000"},
		{"TimestampLTZTime", "TIMESTAMP(6) WITH LOCAL TIME ZONE", time.Date(2026, 1, 1, 0, 0, 0, 4000, west), "2026-01-01T08:00:00.000004000"},
		{"TimestampLTZCheckpoint", "TIMESTAMP(6) WITH LOCAL TIME ZONE", "2026-01-01T05:00:00.000004Z", "2026-01-01T05:00:00.000004000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got, err = cursorArgValue(tc.val, tc.dataType)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		name string
		val  any
	}{
		{"TextIsNotATimestamp", "2026-01-01"},
		{"NumberIsNotATimestamp", 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var _, err = cursorArgValue(tc.val, "DATE")
			require.ErrorContains(t, err, "isn't a timestamp")
		})
	}
}
