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
	"math"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/common"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	st "github.com/estuary/connectors/source-boilerplate/testing"
	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

var (
	dbAddress     = flag.String("db_address", "localhost:5432", "The database server address to use for tests")
	dbName        = flag.String("db_name", "postgres", "Use the named database for tests")
	dbControlUser = flag.String("db_control_user", "postgres", "The user for test setup/control operations")
	dbControlPass = flag.String("db_control_pass", "postgres", "The password the the test setup/control user")
	dbCaptureUser = flag.String("db_capture_user", "flow_capture", "The user to perform captures as")
	dbCapturePass = flag.String("db_capture_pass", "secret1234", "The password for the capture user")

	testFeatureFlags = flag.String("feature_flags", "", "Feature flags to apply to all test captures.")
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
	// Some tested behaviors (TestDateAndTimeTypes) are timezone-sensitive. This
	// is arguably a bug, but the goal of the current work is just to document
	// via test snapshots the current behavior. So we set the timezone to a known
	// value to avoid test failures due to timezone differences, especially in CI.
	os.Setenv("TZ", "America/New_York")
	os.Exit(m.Run())
}

func testCaptureSpec(t testing.TB) *st.CaptureSpec {
	t.Helper()
	if os.Getenv("TEST_DATABASE") != "yes" {
		t.Skipf("skipping %q capture: ${TEST_DATABASE} != \"yes\"", t.Name())
	}

	var endpointSpec = &Config{
		Address:  *dbAddress,
		User:     *dbCaptureUser,
		Password: *dbCapturePass,
		Database: *dbName,
		Advanced: advancedConfig{
			PollSchedule: "200ms",
			// Test captures have no creation date, so they resolve flags as a capture
			// created today would. Without this emit_backfill_signals would turn on in
			// every test on its cutoff date and change their snapshots.
			FeatureFlags: "no_emit_backfill_signals," + *testFeatureFlags,
		},
	}

	var sanitizers = make(map[string]*regexp.Regexp)
	sanitizers[`"polled":"<TIMESTAMP>"`] = regexp.MustCompile(`"polled":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]+:[0-9]+)"`)
	sanitizers[`"LastPolled":"<TIMESTAMP>"`] = regexp.MustCompile(`"LastPolled":"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]+:[0-9]+)"`)
	sanitizers[`"BaseXID":999999`] = regexp.MustCompile(`"BaseXID":[0-9]+`)
	sanitizers[`"txid":999999`] = regexp.MustCompile(`"txid":[0-9]+`)
	sanitizers[`"CursorNames":["txid"],"CursorValues":[999999]`] = regexp.MustCompile(`"CursorNames":\["txid"\],"CursorValues":\[[0-9]+\]`)

	return &st.CaptureSpec{
		Driver:       postgresDriver,
		EndpointSpec: endpointSpec,
		Validator:    &st.OrderedCaptureValidator{IncludeSourcedSchemas: true, PrettyDocuments: true},
		Sanitizers:   sanitizers,
	}
}

func discoverBindings(ctx context.Context, t testing.TB, cs *st.CaptureSpec, matchers ...*regexp.Regexp) []*pf.CaptureSpec_Binding {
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

func testControlClient(t testing.TB) *sql.DB {
	t.Helper()
	if os.Getenv("TEST_DATABASE") != "yes" {
		t.Skipf("skipping %q capture: ${TEST_DATABASE} != \"yes\"", t.Name())
	}

	var controlUser = *dbControlUser
	if controlUser == "" {
		controlUser = *dbCaptureUser
	}
	var controlPass = *dbControlPass
	if controlPass == "" {
		controlPass = *dbCapturePass
	}
	var controlURI = fmt.Sprintf(`postgres://%s:%s@%s/%s`, controlUser, controlPass, *dbAddress, *dbName)
	t.Logf("opening control connection: uri=%q", controlURI)
	var conn, err = sql.Open("pgx", controlURI)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	require.NoError(t, conn.Ping())
	return conn
}

func testTableName(t *testing.T, uniqueID string) (name, id string) {
	t.Helper()
	const testSchemaName = "test"
	var baseName = strings.ToLower(strings.TrimPrefix(t.Name(), "Test"))
	for _, str := range []string{"/", "=", "(", ")"} {
		baseName = strings.ReplaceAll(baseName, str, "_")
	}
	return fmt.Sprintf("%s.%s_%s", testSchemaName, baseName, uniqueID), uniqueID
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

func createTestTable(t testing.TB, control *sql.DB, tableName, definition string) {
	t.Helper()
	executeControlQuery(t, control, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName))
	executeControlQuery(t, control, fmt.Sprintf("CREATE TABLE %s %s", tableName, definition))
	t.Cleanup(func() { executeControlQuery(t, control, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)) })
}

func summarizeBindings(t testing.TB, bindings []*pf.CaptureSpec_Binding) string {
	t.Helper()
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
	return summary.String()
}

func executeControlQuery(t testing.TB, client *sql.DB, query string, args ...interface{}) {
	t.Helper()
	log.WithFields(log.Fields{"query": query, "args": args}).Debug("executing setup query")
	var _, err = client.Exec(query, args...)
	require.NoError(t, err)
}

func setShutdownAfterQuery(t testing.TB, setting bool) {
	t.Helper()
	var oldSetting = TestShutdownAfterQuery
	TestShutdownAfterQuery = setting
	t.Cleanup(func() { TestShutdownAfterQuery = oldSetting })
}

func setResourceCursor(t testing.TB, binding *pf.CaptureSpec_Binding, cursor ...string) {
	var res Resource
	require.NoError(t, json.Unmarshal(binding.ResourceConfigJson, &res))
	res.Cursor = cursor
	var bs, err = json.Marshal(res)
	require.NoError(t, err)
	binding.ResourceConfigJson = bs
}

// TestSpec verifies the connector's response to the Spec RPC against a snapshot.
func TestSpec(t *testing.T) {
	response, err := postgresDriver.Spec(context.Background(), &pc.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

func TestValidateTemplateCursorUse(t *testing.T) {
	const incremental = `{{if .IsFirstQuery}}SELECT * FROM "db"."t" ORDER BY "updated_at";{{else}}SELECT * FROM "db"."t" WHERE "updated_at" > $1 ORDER BY "updated_at";{{end}}`
	for _, tc := range []struct {
		Name     string
		Resource Resource
		WantErr  string
	}{
		{Name: "IncrementalNoCursor", Resource: Resource{Name: "t", Template: incremental}, WantErr: "no cursor columns are set"},
		{Name: "PlaceholderTextInBothBranches", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 'cost $5' AS note FROM t{{else}}SELECT 'cost $5' AS note FROM t ORDER BY id{{end}}`}},
		{Name: "PlaceholderTextOnlyInLaterBranch", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT 'cost $5' AS note FROM t{{end}}`}, WantErr: "no cursor columns are set"},
		{Name: "PlaceholderTextRepeatedInLaterBranch", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 'cost $5' AS note FROM t{{else}}SELECT 'cost $5' AS note FROM t WHERE x > $5{{end}}`}, WantErr: "no cursor columns are set"},
		{Name: "LaterBranchRenderError", Resource: Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT {{index .CursorFields 0}} FROM t{{end}}`}, WantErr: "error generating query"},
		{Name: "XMINTemplateNoCursor", Resource: Resource{Name: "t", SchemaName: "db", TableName: "t", Template: tableQueryTemplateXMIN}, WantErr: "no cursor columns are set"},
		{Name: "IncrementalWithCursor", Resource: Resource{Name: "t", Template: incremental, Cursor: []string{"updated_at"}}},
		{Name: "DefaultTemplateNoCursor", Resource: Resource{Name: "t", SchemaName: "db", TableName: "t", Template: tableQueryTemplateCursor}},
		{Name: "PlainQueryNoCursor", Resource: Resource{Name: "t", Template: `SELECT * FROM "db"."t";`}},
		{Name: "NoTemplateNoCursor", Resource: Resource{Name: "t", SchemaName: "db", TableName: "t"}},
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
	resourceJSON, err := json.Marshal(Resource{Name: "t", Template: `{{if .IsFirstQuery}}SELECT 1 FROM t{{else}}SELECT 1 FROM t WHERE x > $1{{end}}`})
	require.NoError(t, err)
	cs.Bindings = []*pf.CaptureSpec_Binding{{ResourceConfigJson: resourceJSON}}
	_, err = cs.Validate(ctx, t)
	require.ErrorContains(t, err, "no cursor columns are set")
}

// TestSimpleCapture exercises the simplest use-case of a capture first doing an initial
// backfill and subsequently capturing new rows using the default XMIN cursor.
func TestSimpleCapture(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for i := 0; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2)", tableName), i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)
		for i := 10; i < 20; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2)", tableName), i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestAsyncCapture performs a capture with periodic restarts, in parallel with a bunch of inserts.
func TestAsyncCapture(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")

	// Ignore SourcedSchema updates as their precise position in the change stream is
	// unpredictable when we're restarting the capture in parallel with changes.
	cs.Validator = &st.OrderedCaptureValidator{IncludeSourcedSchemas: false, PrettyDocuments: true}

	// Have to sanitize the index within the polling interval because we're running
	// the capture in parallel with changes.
	cs.Sanitizers[`"index":999`] = regexp.MustCompile(`"index":[0-9]+`)

	// Discover the table and verify discovery snapshot
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		// Spawn a worker thread which will insert 50 rows of data in parallel with the
		// capture. It reports its outcome over a channel.
		var insertResult = make(chan error, 1)
		go func() {
			for i := 0; i < 250; i++ {
				time.Sleep(100 * time.Millisecond)
				var query = fmt.Sprintf("INSERT INTO %s VALUES ($1, $2)", tableName)
				if _, err := control.Exec(query, i, fmt.Sprintf("Value for row %d", i)); err != nil {
					insertResult <- fmt.Errorf("inserting row %d: %w", i, err)
					return
				}
				log.WithField("i", i).Debug("inserted row")
			}
			time.Sleep(1 * time.Second)
			insertResult <- nil
		}()

		// Run the capture over and over for 5 seconds each time until all inserts have finished, then verify results.
		var insertErr error
		var insertsDone bool
		for !insertsDone {
			var captureCtx, cancelCapture = context.WithCancel(ctx)
			time.AfterFunc(5*time.Second, cancelCapture)
			cs.Capture(captureCtx, t, nil)

			select {
			case insertErr = <-insertResult:
				insertsDone = true
			default:
			}
		}
		// Fail fast if the inserting goroutine reports an error.
		require.NoError(t, insertErr)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestKeyDiscovery exercises the connector's ability to discover types of primary key columns.
func TestKeyDiscovery(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
		k_smallint SMALLINT,
		k_int INTEGER,
		k_bigint BIGINT,
		k_bool BOOLEAN,
		k_str VARCHAR(8),
		data TEXT,
		PRIMARY KEY (k_smallint, k_int, k_bigint, k_bool, k_str)
	)`)
	cupaloy.SnapshotT(t, summarizeBindings(t, discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))))
}

// TestSchemaFilter exercises the 'discover_schemas' advanced option.
func TestSchemaFilter(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")

	// Run discovery with several schema filters and snapshot the results
	t.Run("Unfiltered", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{}
		cupaloy.SnapshotT(t, summarizeBindings(t, discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))))
	})
	t.Run("FilteredOut", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{"foo", "bar"}
		cupaloy.SnapshotT(t, summarizeBindings(t, discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))))
	})
	t.Run("FilteredIn", func(t *testing.T) {
		cs.EndpointSpec.(*Config).Advanced.DiscoverSchemas = []string{"foo", "test"}
		cupaloy.SnapshotT(t, summarizeBindings(t, discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))))
	})
}

// TestIntegerTypes exercises discovery and capture of the integer types
// INTEGER, SMALLINT, BIGINT, SERIAL, SMALLSERIAL, BIGSERIAL, and OID.
func TestIntegerTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        int_col INTEGER,
        smallint_col SMALLINT,
        bigint_col BIGINT,
        serial_col SERIAL,
        smallserial_col SMALLSERIAL,
        bigserial_col BIGSERIAL,
        oid_col OID
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			{0, 42, 42, 42, 42, 42, 42, 42},                                                                 // Regular row with normal values
			{1, -2147483648, -32768, -9223372036854775808, 1, 1, 1, 0},                                      // Minimum values
			{2, 2147483647, 32767, 9223372036854775807, 2147483647, 32767, 9223372036854775807, 4294967295}, // Maximum values
			{3, 0, 0, 0, 0, 0, 0, 0},                                                                        // Zero values
			{4, nil, nil, nil, 5, 5, 5, nil},                                                                // Null values (except for SERIAL columns which can't be null)
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, int_col, smallint_col, bigint_col, serial_col, smallserial_col, bigserial_col, oid_col) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestNumericTypes exercises discovery and capture of the numeric types
// REAL, DOUBLE PRECISION, DECIMAL, NUMERIC, NUMERIC(200, 100), and MONEY.
func TestNumericTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        real_col REAL,
        double_col DOUBLE PRECISION,
        decimal_col DECIMAL(10,2),
        numeric_col NUMERIC(10,2),
        numeric_large_col NUMERIC(200,100),
        money_col MONEY
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Regular values
			{0, 123.456, 123.456, 123.45, 123.45, 123.45, 123.45},

			// Minimum/maximum values
			{1, -3.4e38, -1.7e308, -999999.99, -999999.99,
				"-9.999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999e+99",
				"-92233720368547758.08"},
			{2, 3.4e38, 1.7e308, 999999.99, 999999.99,
				"9.999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999999e+99",
				"92233720368547758.07"},

			// Special floating point values
			{3, float32(math.NaN()), math.NaN(), 0.0, 0.0, 0.0, 0.0},
			{4, float32(math.Inf(1)), math.Inf(1), 1.0, 1.0, 1.0, 1.0},
			{5, float32(math.Inf(-1)), math.Inf(-1), -1.0, -1.0, -1.0, -1.0},

			// Zero values
			{6, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0},

			// Null values
			{7, nil, nil, nil, nil, nil, nil},

			// Very precise decimal number
			{8, 0.0, 0.0, 0.0, 0.0,
				"9876543210987654321098765432109876543210987654321098765432109876543210987654321098765432109876543210.0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789",
				0.0},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, real_col, double_col, decimal_col, numeric_col, 
                    numeric_large_col, money_col
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestBinaryTypes exercises discovery and capture of the binary types
// BOOLEAN, BIT, BIT(3), BIT VARYING, BIT VARYING(5), and BYTEA.
func TestBinaryTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        bool_col BOOLEAN,
        bit_col BIT,
        bit3_col BIT(3),
        bitvar_col BIT VARYING,
        bitvar5_col BIT VARYING(5),
        bytea_col BYTEA
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			{0, true, "1", "101", "1010", "10101", []byte("Hello")},
			{1, false, "0", "000", "0", "00000", []byte{0, 0, 0}},
			{2, true, "1", "111", "111111", "11111", []byte{255, 255, 255}},
			{3, true, "0", "110", "1100", "10110", []byte{0xAA, 0xBB, 0xCC}},
			{4, false, "0", "000", "", "", []byte{}},
			{5, nil, nil, nil, nil, nil, nil},
			{6, true, "1", "101", "1010", "10101", []byte{0, 1, 2, 3, 4, 5, 0xFF}},
			{7, false, "0", "010", "0101", "01010", []byte("Hello 世界")},
			{8, true, "1", "111", "1111", "11111",
				[]byte{0x00, 0xFF, 0x7F, 0x80, 0x01, 0x23, 0x45, 0x67, 0x89, 0xAB, 0xCD, 0xEF}},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, bool_col, bit_col, bit3_col, bitvar_col, 
                    bitvar5_col, bytea_col
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestStringTypes exercises discovery and capture of the string types
// VARCHAR(16), CHAR(16), BPCHAR, and TEXT.
func TestStringTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        varchar_col VARCHAR(16),
        char_col CHAR(16),
        bpchar_col BPCHAR,
        text_col TEXT
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			{0, "Hello", "Hello", "Hello", "Hello"},
			{1, "A", "B", "C", "D"},
			{2, "1234567890123456", "1234567890123456", "1234567890123456", "1234567890123456"},
			{3, "Hello 世界", "Hello 世界", "Hello 世界", "Hello 世界"},
			{4, "Tab\tNewline\n", "Tab\tNewline\n", "Tab\tNewline\n", "Tab\tNewline\n"},
			{5, "", "", "", ""},
			{6, nil, nil, nil, nil},
			{7, "  trim test  ", "  trim test  ", "  trim test  ", "  trim test  "},
			{8, "Short", "Short", "Short", strings.Repeat("Long text ", 1000)},
			{9, `Special "quotes"`, `Special "quotes"`, `Special "quotes"`, `Special "quotes" and \backslashes\`},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, varchar_col, char_col, bpchar_col, text_col
                ) VALUES ($1, $2, $3, $4, $5)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestFieldLengthDiscovery verifies that char/binary columns with declared field lengths
// have those lengths reflected in the discovered JSON schema as maxLength/minLength constraints.
func TestFieldLengthDiscovery(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        char_5 CHAR(5),
        varchar_100 VARCHAR(100),
        varchar_unlimited VARCHAR,
        bpchar_15 BPCHAR(15),
        text_col TEXT,
        bytea_col BYTEA,
        numeric_10_2 NUMERIC(10, 2),
        numeric_18_4 NUMERIC(18, 4)
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings))
}

// TestDateAndTimeTypes exercises discovery and capture of the date and time types
// DATE, TIMESTAMP, TIMESTAMP WITH TIME ZONE, TIME, TIME WITH TIME ZONE, and INTERVAL.
func TestDateAndTimeTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        date_col DATE,
        ts_col TIMESTAMP,
        tstz_col TIMESTAMP WITH TIME ZONE,
        time_col TIME,
        timetz_col TIME WITH TIME ZONE,
        interval_col INTERVAL
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		var tokyo, _ = time.LoadLocation("Asia/Tokyo")
		for _, row := range [][]any{
			{0, "2025-02-14", "2025-02-14 14:44:29",
				time.Date(2025, 2, 14, 14, 44, 29, 0, tokyo),
				"14:44:29", "14:44:29-05:00", "1 year 2 months 3 days 4 hours 5 minutes 6 seconds"},
			{1, "1969-07-20", "1969-07-20 20:17:00",
				time.Date(1969, 7, 20, 20, 17, 0, 0, time.UTC),
				"20:17:00", "20:17:00-04:00", "50 years"},
			{2, "2077-07-20", "2077-07-20 15:30:00",
				time.Date(2077, 7, 20, 15, 30, 0, 0, tokyo),
				"15:30:00", "15:30:00+09:00", "100 years"},
			{3, "0001-01-01", "0001-01-01 00:00:00",
				time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
				"00:00:00", "00:00:00Z", "1 microsecond"},
			{4, "9999-12-31", "9999-12-31 23:59:59.999999",
				time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC),
				"23:59:59.999999", "23:59:59.999999Z", "1000 years"},
			{5, "2024-02-14", "2024-02-14 15:30:45",
				time.Date(2024, 2, 14, 15, 30, 45, 0, time.UTC),
				"15:30:45", "15:30:45Z", "-178000000 years"},
			{6, "2024-02-14", "2024-02-14 15:30:45",
				time.Date(2024, 2, 14, 15, 30, 45, 0, time.UTC),
				"15:30:45", "15:30:45Z", "178000000 years"},
			{7, "2024-02-14", "2024-02-14 15:30:45.123456",
				time.Date(2024, 2, 14, 15, 30, 45, 123456000, time.UTC),
				"15:30:45.123456", "15:30:45.123456Z", "1.123456 seconds"},
			{8, "2024-02-14", "2024-02-14 15:30:45",
				time.Date(2024, 2, 14, 15, 30, 45, 0, time.UTC),
				"15:30:45", "15:30:45Z",
				"2 years 3 months 4 days 12 hours 30 minutes 45.123456 seconds"},
			{9, nil, nil, nil, nil, nil, nil},
			{10, "22024-02-14", "22024-02-14 15:30:45",
				time.Date(22024, 2, 14, 15, 30, 45, 0, time.UTC),
				nil, nil, nil},
			{11, "500-02-14 BC", "500-02-14 BC 15:30:45",
				time.Date(-499, 2, 14, 15, 30, 45, 0, time.UTC),
				nil, nil, nil},
			{12, "infinity", "infinity", "infinity", nil, nil, nil},
			{13, "-infinity", "-infinity", "-infinity", nil, nil, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, date_col, ts_col, tstz_col, time_col, 
                    timetz_col, interval_col
                ) VALUES ($1, $2, $3, $4, $5, $6, $7)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestGeometricTypes exercises discovery and capture of the geometric types
// POINT, LINE, LSEG, BOX, PATH, POLYGON, and CIRCLE.
func TestGeometricTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        point_col POINT,
        line_col LINE,
        lseg_col LSEG,
        box_col BOX,
        path_col PATH,
        polygon_col POLYGON,
        circle_col CIRCLE
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Regular geometric values
			{0,
				"(1,2)",               // POINT: (x,y)
				"{1,-1,0}",            // LINE: {A,B,C} where Ax + By + C = 0
				"[(1,1),(2,2)]",       // LSEG: segment from point 1 to point 2
				"((1,1),(2,2))",       // BOX: upper right and lower left corners
				"((1,1),(2,2),(3,3))", // PATH: series of points forming a path
				"((1,1),(2,2),(3,3))", // POLYGON: series of points forming a polygon
				"<(0,0),1>",           // CIRCLE: center point and radius
			},

			// Complex shapes
			{1,
				"(0,0)",
				"{0,1,-1}",
				"[(0,0),(100,100)]",
				"((100,100),(-100,-100))",
				"((0,0),(1,1),(2,0),(1,-1),(0,0))", // Closed path
				"((0,0),(2,0),(2,2),(0,2))",        // Square
				"<(5,5),5>",
			},

			// Negative coordinates
			{2,
				"(-1,-1)",
				"{1,1,0}",
				"[(-1,-1),(-2,-2)]",
				"((-1,-1),(-2,-2))",
				"((-1,-1),(-2,-2),(-3,-3))",
				"((-1,-1),(-1,1),(1,1),(1,-1))",
				"<(-5,-5),3>",
			},

			// Decimal coordinates
			{3,
				"(1.5,2.5)",
				"{1.5,-2.5,3.5}",
				"[(1.1,1.1),(2.2,2.2)]",
				"((1.5,1.5),(2.5,2.5))",
				"((1.1,1.1),(2.2,2.2),(3.3,3.3))",
				"((0.0,0.0),(1.5,1.5),(3.0,0.0))",
				"<(2.5,2.5),1.5>",
			},

			// Large coordinates
			{4,
				"(1000000,-1000000)",
				"{1000,2000,3000}",
				"[(9999,9999),(-9999,-9999)]",
				"((9999,9999),(-9999,-9999))",
				"((1000,1000),(2000,2000),(3000,3000))",
				"((1000,1000),(2000,2000),(3000,1000))",
				"<(0,0),999999>",
			},

			// Special cases
			{5,
				"(0,0)",               // Origin point
				"{1,0,0}",             // Vertical line x=0
				"[(0,0),(0,1)]",       // Vertical segment
				"((0,0),(0,0))",       // Box with zero area
				"[(0,0)]",             // Single point path (square brackets for open path)
				"((0,0),(0,1),(1,0))", // Triangle
				"<(0,0),0>",           // Circle with zero radius
			},

			// Null values
			{6, nil, nil, nil, nil, nil, nil, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, point_col, line_col, lseg_col, box_col,
                    path_col, polygon_col, circle_col
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestNetworkTypes exercises discovery and capture of the network address types
// INET, CIDR, MACADDR, and MACADDR8.
func TestNetworkTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        inet_col INET,
        cidr_col CIDR,
        macaddr_col MACADDR,
        macaddr8_col MACADDR8
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Regular values
			{0, "192.168.1.1", "192.168.1.0/24", "08:00:2b:01:02:03", "08:00:2b:01:02:03:04:05"},

			// IPv4 addresses and networks
			{1, "127.0.0.1", "127.0.0.1/32", "00:00:00:00:00:00", "00:00:00:00:00:00:00:00"},
			{2, "0.0.0.0", "0.0.0.0/0", "ff:ff:ff:ff:ff:ff", "ff:ff:ff:ff:ff:ff:ff:ff"},
			{3, "255.255.255.255", "255.255.255.0/24", "02:42:ac:11:00:02", "02:42:ac:11:00:02:00:00"},

			// IPv6 addresses and networks
			{4, "::1", "::/128", "08:00:2b:01:02:03", "08:00:2b:01:02:03:04:05"},
			{5, "2001:db8::1", "2001:db8::/32", "00:11:22:33:44:55", "00:11:22:33:44:55:66:77"},
			{6, "fe80::1", "fe80::/10", "52:54:00:ff:fe:01", "52:54:00:ff:fe:01:00:00"},

			// INET with explicit subnet masks
			{7, "192.168.1.5/24", "10.0.0.0/8", "aa:bb:cc:dd:ee:ff", "aa:bb:cc:dd:ee:ff:00:11"},
			{8, "2001:db8::1/64", "172.16.0.0/12", "f0:0d:ca:fe:be:ef", "f0:0d:ca:fe:be:ef:00:00"},

			// Null values
			{9, nil, nil, nil, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, inet_col, cidr_col, macaddr_col, macaddr8_col
                ) VALUES ($1, $2, $3, $4, $5)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestJSONTypes exercises discovery and capture of the JSON types
// JSON, JSONB, and JSONPATH.
func TestJSONTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        json_col JSON,
        jsonb_col JSONB,
        jsonpath_col JSONPATH
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Simple values
			{0, `{"number": 42, "string": "hello"}`,
				`{"number": 42, "string": "hello"}`,
				`$.number`},

			// Complex nested structure
			{1, `{
                "object": {"nested": true},
                "array": [1,2,3],
                "null": null,
                "number": 123.456,
                "string": "test",
                "boolean": false
            }`, `{
                "object": {"nested": true},
                "array": [1,2,3],
                "null": null,
                "number": 123.456,
                "string": "test",
                "boolean": false
            }`, `$.object.nested`},

			// Array with mixed types
			{2, `[1, "two", true, null, {"key": "value"}]`,
				`[1, "two", true, null, {"key": "value"}]`,
				`$[4].key`},

			// Special characters
			{3, `{"special\nchars": "tab\there\nand\"quotes\""}`,
				`{"special\nchars": "tab\there\nand\"quotes\""}`,
				`$."special\nchars"`},

			// Very large structure
			{4, fmt.Sprintf(`{"key": "%s"}`, strings.Repeat("long string ", 1000)),
				fmt.Sprintf(`{"key": "%s"}`, strings.Repeat("long string ", 1000)),
				`$.key`},

			// Unicode content
			{5, `{"unicode": "Hello 世界 🌍"}`,
				`{"unicode": "Hello 世界 🌍"}`,
				`$.unicode`},

			// Complex JSONPATH expressions
			{6, `{"a": [{"b": 1}, {"b": 2}, {"b": 3}]}`,
				`{"a": [{"b": 1}, {"b": 2}, {"b": 3}]}`,
				`$.a[*].b ? (@ > 1)`},

			// Empty objects and arrays
			{7, `{"empty_obj": {}, "empty_arr": []}`,
				`{"empty_obj": {}, "empty_arr": []}`,
				`$.empty_arr[*]`},

			// Numeric edge cases
			{8, `{
                "int_max": 2147483647,
                "int_min": -2147483648,
                "big_num": 1.23456789e+300,
                "small_num": 1.23456789e-300
            }`, `{
                "int_max": 2147483647,
                "int_min": -2147483648,
                "big_num": 1.23456789e+300,
                "small_num": 1.23456789e-300
            }`, `$.big_num`},

			// Null values
			{9, nil, nil, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, json_col, jsonb_col, jsonpath_col
                ) VALUES ($1, $2, $3, $4)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestUUIDType exercises discovery and capture of the UUID type.
func TestUUIDType(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        uuid_col UUID
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Standard UUID v4 format (random)
			{0, "d36af820-6ac3-4052-ad19-7eba916a020b"},

			// UUID with all characters as same value
			{1, "11111111-1111-1111-1111-111111111111"},
			{2, "00000000-0000-0000-0000-000000000000"},
			{3, "ffffffff-ffff-ffff-ffff-ffffffffffff"},

			// Different versions of UUID
			{4, "a0eebc99-9c0b-11eb-a8b3-0242ac130003"}, // v1 time-based
			{5, "a0eebc99-9c0b-21eb-a8b3-0242ac130003"}, // v2 DCE security
			{6, "a0eebc99-9c0b-31eb-a8b3-0242ac130003"}, // v3 name-based MD5
			{7, "a0eebc99-9c0b-41eb-a8b3-0242ac130003"}, // v4 random
			{8, "a0eebc99-9c0b-51eb-a8b3-0242ac130003"}, // v5 name-based SHA-1
			{9, "018df60a-0040-7000-a000-0242ac130003"}, // v7 time-ordered

			// Null value
			{10, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (id, uuid_col) VALUES ($1, $2)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestXMLType exercises discovery and capture of the XML type.
func TestXMLType(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        xml_col XML
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Simple XML
			{0, "<root><element>Hello</element></root>"},

			// Complex nested structure
			{1, `<library>
                <book id="1">
                    <title>Sample Book</title>
                    <author>John Doe</author>
                    <published>2024</published>
                    <genres>
                        <genre>Fiction</genre>
                        <genre>Adventure</genre>
                    </genres>
                </book>
            </library>`},

			// XML with attributes
			{2, `<user id="123" active="true">
                <name>Alice</name>
                <email>alice@example.com</email>
            </user>`},

			// XML with special characters
			{3, `<text><![CDATA[Special & <characters> " ' in CDATA]]></text>`},

			// XML with namespaces
			{4, `<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope">
                <soap:Header><auth>token123</auth></soap:Header>
                <soap:Body><message>Hello World</message></soap:Body>
            </soap:Envelope>`},

			// XML with unicode characters
			{5, `<greeting language="multi">Hello 世界 🌍</greeting>`},

			// Empty elements
			{6, `<empty/>`},

			// Self-closing tags
			{7, `<document><header/><body/><footer/></document>`},

			// Large XML document
			{8, fmt.Sprintf(`<root><content>%s</content></root>`,
				strings.Repeat("This is a long text content. ", 100))},

			// Well-formed XML with mixed content
			{9, `<article>
                <title>Mixed Content</title>
                <para>This is <emphasis>important</emphasis> text with <link href="#ref">links</link>.</para>
            </article>`},

			// Null value
			{10, nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (id, xml_col) VALUES ($1, $2)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestArrayTypes exercises discovery and capture of the array types
// INTEGER[], REAL[], TEXT[], and UUID[].
func TestArrayTypes(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        int_array INTEGER[],
        real_array REAL[],
        text_array TEXT[],
        uuid_array UUID[]
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for _, row := range [][]any{
			// Simple one-dimensional arrays
			{0,
				"{1,2,3}",
				"{1.1,2.2,3.3}",
				"{\"one\",\"two\",\"three\"}",
				"{550e8400-e29b-41d4-a716-446655440000,6ba7b810-9dad-11d1-80b4-00c04fd430c8}",
			},

			// Empty arrays
			{1,
				"{}",
				"{}",
				"{}",
				"{}",
			},

			// Arrays with NULL elements
			{2,
				"{1,NULL,3}",
				"{1.1,NULL,3.3}",
				"{\"one\",NULL,\"three\"}",
				"{550e8400-e29b-41d4-a716-446655440000,NULL}",
			},

			// Multi-dimensional arrays
			{3,
				"{{1,2},{3,4}}",
				"{{1.1,2.2},{3.3,4.4}}",
				"{{\"a\",\"b\"},{\"c\",\"d\"}}",
				"{{550e8400-e29b-41d4-a716-446655440000},{6ba7b810-9dad-11d1-80b4-00c04fd430c8}}",
			},

			// Arrays with special values
			{4,
				"{2147483647,-2147483648}",
				"{Infinity,-Infinity,NaN}",
				"{\"line\\nbreak\",\"tab\\there\",\"quote\\\"mark\"}",
				"{00000000-0000-0000-0000-000000000000,ffffffff-ffff-ffff-ffff-ffffffffffff}",
			},

			// Large arrays
			{5,
				fmt.Sprintf("{%s}", strings.Join(strings.Fields(strings.Repeat("42 ", 100)), ",")),
				fmt.Sprintf("{%s}", strings.Join(strings.Fields(strings.Repeat("3.14 ", 100)), ",")),
				fmt.Sprintf("{%s}", strings.Join(strings.Fields(strings.Repeat("\"text\" ", 100)), ",")),
				fmt.Sprintf("{%s}", strings.Join(strings.Fields(strings.Repeat("550e8400-e29b-41d4-a716-446655440000 ", 10)), ",")),
			},

			// Arrays with quoted strings and special characters
			{6,
				"{1234,5678}",
				"{1.234,5.678}",
				"{\"Hello, World!\",\"Contains \\\"quotes\\\"\",\"Special chars: @#$%\"}",
				"{550e8400-e29b-41d4-a716-446655440000}",
			},

			// Arrays with Unicode content
			{7,
				"{789,012}",
				"{7.89,0.12}",
				"{\"Hello 世界\",\"Привет мир\",\"🌍🌎🌏\"}",
				"{6ba7b810-9dad-11d1-80b4-00c04fd430c8}",
			},

			// NULL arrays
			{8, nil, nil, nil, nil},

			// Single-element arrays
			{9,
				"{42}",
				"{3.14159}",
				"{\"single element\"}",
				"{550e8400-e29b-41d4-a716-446655440000}",
			},
		} {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (
                    id, int_array, real_array, text_array, uuid_array
                ) VALUES ($1, $2, $3, $4, $5)`, tableName),
				row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestModificationsAndDeletions exercises the capture of modified and deleted rows
// by performing a series of INSERT, UPDATE, and DELETE operations.
func TestModificationsAndDeletions(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        version INTEGER,
        description TEXT
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// Initial inserts
		for i := 0; i < 5; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (id, version, description)
                VALUES ($1, $2, $3)`, tableName),
				i, 1, fmt.Sprintf("Initial version of row %d", i))
		}
		cs.Capture(ctx, t, nil)

		// Modify some rows
		executeControlQuery(t, control, fmt.Sprintf(`
            UPDATE %s SET version = version + 1,
            description = description || ' (updated)'
            WHERE id IN (1, 3)`, tableName))
		cs.Capture(ctx, t, nil)

		// Delete some rows (not captured because we're using XMIN)
		executeControlQuery(t, control, fmt.Sprintf(`
            DELETE FROM %s WHERE id IN (2, 4)`, tableName))
		cs.Capture(ctx, t, nil)

		// Insert new rows with reused IDs
		executeControlQuery(t, control, fmt.Sprintf(`
            INSERT INTO %s (id, version, description)
            VALUES ($1, $2, $3), ($4, $5, $6)`, tableName),
			2, 1, "Reused ID 2",
			4, 1, "Reused ID 4")
		cs.Capture(ctx, t, nil)

		// Final update to all remaining rows
		executeControlQuery(t, control, fmt.Sprintf(`
            UPDATE %s SET version = version + 1,
            description = description || ' (final update)'`, tableName))
		cs.Capture(ctx, t, nil)

		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithEmptyPoll exercises the scenario where a polling interval finds no new rows.
func TestCaptureWithEmptyPoll(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        data TEXT
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// First batch of rows
		for i := 0; i < 5; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (id, data) VALUES ($1, $2)`, tableName),
				i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)

		// No changes - this capture should find no rows
		cs.Capture(ctx, t, nil)

		// Second batch of rows
		for i := 5; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (id, data) VALUES ($1, $2)`, tableName),
				i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)

		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestFullRefresh exercises the scenario of a table without a configured cursor,
// which causes the capture to perform a full refresh every time it runs.
func TestFullRefresh(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0]) // Empty cursor means full refresh behavior

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		for i := 0; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2)", tableName),
				i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)

		for i := 10; i < 20; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2)", tableName),
				i, fmt.Sprintf("Value for row %d", i))
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithUpdatedAtCursor exercises the use-case of a capture using
// an updated_at timestamp column as the cursor.
func TestCaptureWithUpdatedAtCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        data TEXT,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "updated_at")

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		baseTime := time.Date(2025, 2, 13, 12, 0, 0, 0, time.UTC)

		for i := 0; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2, $3)", tableName),
				i, fmt.Sprintf("Value for row %d", i), baseTime.Add(time.Duration(i)*time.Minute))
		}
		cs.Capture(ctx, t, nil)

		for i := 10; i < 20; i++ {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2, $3)", tableName),
				i, fmt.Sprintf("Value for row %d", i), baseTime.Add(time.Duration(i)*time.Minute))
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithTwoColumnCursor exercises the use-case of a capture using
// a multiple-column compound cursor.
func TestCaptureWithTwoColumnCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(
        id INTEGER PRIMARY KEY,
        major INTEGER,
        minor INTEGER,
        data TEXT
    )`)

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "major", "minor")

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// First batch with lower version numbers
		for _, row := range [][]any{
			{0, 1, 1, "v1.1"}, {1, 1, 2, "v1.2"}, {2, 1, 3, "v1.3"},
			{3, 2, 1, "v2.1"}, {4, 2, 2, "v2.2"}, {5, 2, 3, "v2.3"},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2, $3, $4)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)

		// Second batch with higher version numbers
		for _, row := range [][]any{
			{6, 0, 9, "Value ignored because major is too small"},
			{7, 2, 0, "Value ignored because minor is too small"},
			{8, 3, 1, "v3.1"}, {9, 3, 2, "v3.2"}, {10, 3, 3, "v3.3"},
			{11, 4, 1, "v4.1"}, {12, 4, 2, "v4.2"}, {13, 4, 3, "v4.3"},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES ($1, $2, $3, $4)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestCaptureWithNullCursor exercises the handling of NULL values in cursor columns.
func TestCaptureWithNullCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT, sort_col INTEGER)")

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "sort_col")
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		// First batch with mix of NULL and non-NULL cursor values
		for _, row := range [][]any{
			{0, "Value with NULL cursor", nil},
			{1, "Value with cursor 10", 10},
			{2, "Another NULL cursor", nil},
			{3, "Value with cursor 20", 20},
			{4, "Third NULL cursor", nil},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES ($1, $2, $3)", tableName), row...)
		}
		cs.Capture(ctx, t, nil)

		// Second batch testing NULL handling after initial cursor
		for _, row := range [][]any{
			{5, "Late NULL cursor", nil},    // Will not be captured
			{6, "Value with cursor 15", 15}, // Will not be captured (cursor 20 is already seen)
			{7, "Value with cursor 25", 25},
			{8, "Another late NULL", nil}, // Will not be captured
			{9, "Final value cursor 30", 30},
		} {
			executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data, sort_col) VALUES ($1, $2, $3)", tableName), row...)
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
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, major INTEGER, minor INTEGER)")
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "major", "minor")
	setShutdownAfterQuery(t, true)

	// The default template sorts NULL first, so the rows with a NULL major are read
	// before the others. Each of them has a distinct minor, so every one is a boundary
	// between cursor values and a partial-progress checkpoint comes due among them.
	// Without the check, that checkpoint would save a NULL major.
	const nullRows, nonNullRows = documentsPerCheckpoint + 500, documentsPerCheckpoint + 500
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s SELECT i, NULL, i FROM generate_series(0, $1::int - 1) i", tableName), nullRows)
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s SELECT $1::int + i, i, 0 FROM generate_series(0, $2::int - 1) i", tableName), nullRows, nonNullRows)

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
// NULLS FIRST, which depends on the columns notNullColumnsQuery lists.
func TestCursorNullsFirst(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, required INTEGER NOT NULL, optional INTEGER)")
	var res Resource
	require.NoError(t, json.Unmarshal(discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))[0].ResourceConfigJson, &res))

	for _, tt := range []struct {
		name         string
		cursor       []string
		cursorValues []any
		want         []bool
	}{
		{"first query on a primary key", []string{"id"}, nil, []bool{false}},
		{"first query on a NOT NULL column", []string{"required"}, nil, []bool{false}},
		{"first query on a nullable column", []string{"optional"}, nil, []bool{true}},
		{"first query on a NOT NULL then a nullable column", []string{"required", "optional"}, nil, []bool{false, true}},
		{"later query on a nullable column", []string{"optional"}, []any{1}, []bool{false}},
		{"later query on a nullable then a NOT NULL column", []string{"optional", "required"}, []any{1, 2}, []bool{false, false}},
		{"later query on a NOT NULL then a nullable column", []string{"required", "optional"}, []any{1, 2}, []bool{false, true}},
		{"full refresh", nil, nil, []bool{}},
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
		missing.TableName, missing.Cursor = "no_such_table", []string{"id"}
		var got, err = cursorNullsFirst(ctx, control, &missing, &streamState{CursorNames: missing.Cursor})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, got)
	})

	// A child table could drop a NOT NULL constraint it inherited before
	// PostgreSQL 18, so a parent's rows might have a NULL.
	t.Run("first query on a table with an inheritance child", func(t *testing.T) {
		var childName = tableName + "_child"
		executeControlQuery(t, control, fmt.Sprintf("CREATE TABLE %s () INHERITS (%s)", childName, tableName))
		t.Cleanup(func() { executeControlQuery(t, control, fmt.Sprintf("DROP TABLE IF EXISTS %s", childName)) })
		res.Cursor = []string{"required"}
		var got, err = cursorNullsFirst(ctx, control, &res, &streamState{CursorNames: res.Cursor})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, got)
	})

	// A NOT VALID constraint was never checked against the rows older than it.
	t.Run("first query on a column with a NOT VALID constraint", func(t *testing.T) {
		var versionNum int
		require.NoError(t, control.QueryRowContext(ctx, "SELECT current_setting('server_version_num')::int").Scan(&versionNum))
		if versionNum < 180000 {
			t.Skipf("NOT NULL constraints can't be NOT VALID before PostgreSQL 18 (server is %d)", versionNum)
		}
		var unvalidatedName, _ = testTableName(t, uniqueTableID(t, "unvalidated"))
		createTestTable(t, control, unvalidatedName, "(id INTEGER PRIMARY KEY, unvalidated INTEGER)")
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s VALUES (1, NULL)", unvalidatedName))
		executeControlQuery(t, control, fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT unvalidated_not_null NOT NULL unvalidated NOT VALID", unvalidatedName))
		var unvalidated = Resource{Name: "unvalidated", SchemaName: "test", TableName: strings.TrimPrefix(unvalidatedName, "test."), Cursor: []string{"unvalidated"}}
		var got, err = cursorNullsFirst(ctx, control, &unvalidated, &streamState{CursorNames: unvalidated.Cursor})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, got)
	})
}

// TestQueryTemplates exercises the selection and execution of query templates
// for various combinations of resource spec and stream state.
func TestQueryTemplates(t *testing.T) {
	var testCases = []struct {
		name         string
		cursor       []string
		cursorValues []any
		nullsFirst   []bool // As cursorNullsFirst returns for the cursor columns
	}{
		{name: "XMinFirstQuery", cursor: []string{"txid"}},
		{name: "XMinSubsequentQuery", cursor: []string{"txid"}, cursorValues: []any{12345}},
		{name: "SingleCursorFirstQuery", cursor: []string{"updated_at"}, nullsFirst: []bool{false}},
		{name: "SingleCursorFirstQueryNullsFirst", cursor: []string{"updated_at"}, nullsFirst: []bool{true}},
		{name: "SingleCursorSubsequentQuery", cursor: []string{"updated_at"}, cursorValues: []any{"2024-02-20 12:00:00"}, nullsFirst: []bool{false}},
		{name: "MultiCursorFirstQuery", cursor: []string{"major", "minor"}, nullsFirst: []bool{false, false}},
		{name: "MultiCursorFirstQueryNullsFirst", cursor: []string{"major", "minor"}, nullsFirst: []bool{true, true}},
		{name: "MultiCursorSubsequentQuery", cursor: []string{"major", "minor"}, cursorValues: []any{1, 2}, nullsFirst: []bool{false, false}},
		{name: "MultiCursorSubsequentQueryNullsFirst", cursor: []string{"major", "minor"}, cursorValues: []any{1, 2}, nullsFirst: []bool{false, true}},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var resource = &Resource{
				Name:       "test_foobar",
				SchemaName: "test",
				TableName:  "foobar",
				Cursor:     tc.cursor,
			}
			var state = &streamState{
				CursorNames:  tc.cursor,
				CursorValues: tc.cursorValues,
			}
			var query, err = postgresDriver.buildQuery(resource, state, tc.nullsFirst)
			require.NoError(t, err)
			cupaloy.SnapshotT(t, query)
		})
	}
}

// TestCaptureFromView exercises discovery and capture from a view with an updated_at cursor.
func TestCaptureFromView(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var baseTableName, tableID = testTableName(t, uniqueTableID(t))
	var viewName, viewID = testTableName(t, uniqueTableID(t, "view"))

	// Create base table and view
	createTestTable(t, control, baseTableName, `(
		id INTEGER PRIMARY KEY,
		name TEXT,
		visible BOOLEAN,
		updated_at TIMESTAMP
	)`)
	executeControlQuery(t, control, fmt.Sprintf(`
		CREATE VIEW %s AS
		SELECT id, name, updated_at
		FROM %s
		WHERE visible = true`, viewName, baseTableName))
	t.Cleanup(func() { executeControlQuery(t, control, fmt.Sprintf("DROP VIEW IF EXISTS %s", viewName)) })

	// By default views should not be discovered.
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(tableID), regexp.MustCompile(viewID))
	t.Run("DiscoveryWithoutViews", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	// Enable view discovery and re-discover bindings, then set a cursor for capturing the view.
	cs.EndpointSpec.(*Config).Advanced.DiscoverViews = true
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(tableID), regexp.MustCompile(viewID))
	t.Run("DiscoveryWithViews", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })
	setResourceCursor(t, cs.Bindings[1], "updated_at")

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		baseTime := time.Date(2025, 2, 13, 12, 0, 0, 0, time.UTC)

		// First batch: Insert rows into base table, some visible in view
		for i := 0; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`INSERT INTO %s VALUES ($1, $2, $3, $4)`, baseTableName),
				i, fmt.Sprintf("Row %d", i), i%2 == 0, // Even numbered rows are visible
				baseTime.Add(time.Duration(i)*time.Minute))
		}
		cs.Capture(ctx, t, nil)

		// Second batch: More rows with later timestamps
		for i := 10; i < 20; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`INSERT INTO %s VALUES ($1, $2, $3, $4)`, baseTableName),
				i, fmt.Sprintf("Row %d", i), i%2 == 0, // Even numbered rows are visible
				baseTime.Add(time.Duration(i)*time.Minute))
		}
		cs.Capture(ctx, t, nil)

		// Update some rows to change their visibility
		executeControlQuery(t, control, fmt.Sprintf(`
			UPDATE %s SET visible = NOT visible, updated_at = $1
			WHERE id IN (2, 3, 4)`, baseTableName),
			baseTime.Add(20*time.Minute))
		cs.Capture(ctx, t, nil)

		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestKeylessCapture exercises discovery and capture from a table without
// a defined primary key, but using the default XMIN cursor behavior.
func TestKeylessCapture(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(data TEXT, value INTEGER)`) // Intentionally no PRIMARY KEY

	// Set REPLICA IDENTITY FULL to permit updates/deletions, just in case there's a
	// FOR ALL TABLES publication on the test database.
	executeControlQuery(t, control, fmt.Sprintf(`ALTER TABLE %s REPLICA IDENTITY FULL`, tableName))

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// Initial batch of data
		for i := 0; i < 5; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (data, value) VALUES ($1, $2)`, tableName),
				fmt.Sprintf("Initial row %d", i), i)
		}
		cs.Capture(ctx, t, nil)

		// Add more rows
		for i := 5; i < 10; i++ {
			executeControlQuery(t, control, fmt.Sprintf(`
                INSERT INTO %s (data, value) VALUES ($1, $2)`, tableName),
				fmt.Sprintf("Additional row %d", i), i)
		}
		cs.Capture(ctx, t, nil)

		// Update some rows
		executeControlQuery(t, control, fmt.Sprintf(`
            UPDATE %s SET data = data || ' (updated)'
            WHERE value >= 3 AND value <= 7`, tableName))
		cs.Capture(ctx, t, nil)

		// Delete and reinsert rows to ensure XMIN tracking works
		executeControlQuery(t, control, fmt.Sprintf(`
            DELETE FROM %s WHERE value = 4 OR value = 6`, tableName))
		executeControlQuery(t, control, fmt.Sprintf(`
            INSERT INTO %s (data, value) VALUES ($1, $2), ($3, $4)`, tableName),
			"Reinserted row 4", 4,
			"Reinserted row 6", 6)
		cs.Capture(ctx, t, nil)

		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestKeylessFullRefreshCapture exercises discovery and capture from a table
// without a defined primary key, and with the cursor explicitly unset to test
// full-refresh behavior. In real use-cases this is more likely to occur when
// capturing a view, but there's no reason to include the extra complexity in
// this test setup.
func TestKeylessFullRefreshCapture(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(data TEXT, value INTEGER)`) // No PRIMARY KEY

	// Set REPLICA IDENTITY FULL to permit updates/deletions, just in case there's a
	// FOR ALL TABLES publication on the test database.
	executeControlQuery(t, control, fmt.Sprintf(`ALTER TABLE %s REPLICA IDENTITY FULL`, tableName))

	// Discover the table and verify discovery snapshot
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

	// Empty cursor forces full refresh behavior
	setResourceCursor(t, cs.Bindings[0])

	t.Run("Discovery", func(t *testing.T) {
		cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings))
	})

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)

		// Initial batch of data
		for i := 0; i < 5; i++ {
			executeControlQuery(t, control,
				fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2)", tableName),
				fmt.Sprintf("Initial row %d", i), i)
		}
		cs.Capture(ctx, t, nil)

		// Add more rows - these should appear in the next full refresh
		for i := 5; i < 10; i++ {
			executeControlQuery(t, control,
				fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2)", tableName),
				fmt.Sprintf("Additional row %d", i), i)
		}
		cs.Capture(ctx, t, nil)

		// Modify some existing rows - changes should appear in next full refresh
		executeControlQuery(t, control, fmt.Sprintf(
			"UPDATE %s SET data = data || ' (updated)' WHERE value >= 3 AND value <= 7",
			tableName))
		cs.Capture(ctx, t, nil)

		// Delete some rows and add new ones - changes should appear in next full refresh
		executeControlQuery(t, control,
			fmt.Sprintf("DELETE FROM %s WHERE value = 4 OR value = 6", tableName))
		executeControlQuery(t, control,
			fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2), ($3, $4)", tableName),
			"New row A", 20, "New row B", 21)
		cs.Capture(ctx, t, nil)

		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestNestedPartitions captures a table whose partitions are partitioned
// themselves, so that only the partitions of its partitions hold rows.
func TestNestedPartitions(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, data TEXT) PARTITION BY RANGE (id)`)
	executeControlQuery(t, control, fmt.Sprintf(`CREATE TABLE %[1]s_low PARTITION OF %[1]s FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id)`, tableName))
	executeControlQuery(t, control, fmt.Sprintf(`CREATE TABLE %[1]s_low_a PARTITION OF %[1]s_low FOR VALUES FROM (0) TO (50)`, tableName))
	executeControlQuery(t, control, fmt.Sprintf(`CREATE TABLE %[1]s_low_b PARTITION OF %[1]s_low FOR VALUES FROM (50) TO (100)`, tableName))
	executeControlQuery(t, control, fmt.Sprintf(`CREATE TABLE %[1]s_high PARTITION OF %[1]s FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (id)`, tableName))
	executeControlQuery(t, control, fmt.Sprintf(`CREATE TABLE %[1]s_high_a PARTITION OF %[1]s_high FOR VALUES FROM (100) TO (200)`, tableName))
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s SELECT i, 'Value for row ' || i FROM generate_series(0, 199, 25) i", tableName))

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setShutdownAfterQuery(t, true)
	cs.Capture(ctx, t, nil)
	cupaloy.SnapshotT(t, cs.Summary())
}

// TestFeatureFlagKeylessRowID exercises discovery and capture from a keyless
// full-refresh table (as in TestKeylessFullRefreshCapture), but with the
// keyless_row_id feature flag explicitly set to true and false in distinct
// subtests.
func TestFeatureFlagKeylessRowID(t *testing.T) {
	for _, tc := range []struct {
		name string
		flag string
	}{
		{"Enabled", "keyless_row_id"},
		{"Disabled", "no_keyless_row_id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ctx, control = context.Background(), testControlClient(t)
			var tableName, uniqueID = testTableName(t, uniqueTableID(t))
			createTestTable(t, control, tableName, `(data TEXT, value INTEGER)`) // No PRIMARY KEY

			// Set REPLICA IDENTITY FULL for safety with publications
			executeControlQuery(t, control, fmt.Sprintf(`ALTER TABLE %s REPLICA IDENTITY FULL`, tableName))

			// Create capture spec with specific feature flag
			var cs = testCaptureSpec(t)
			cs.EndpointSpec.(*Config).Advanced.FeatureFlags += "," + tc.flag

			// Discover the table and verify discovery snapshot
			cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

			// Empty cursor forces full refresh behavior
			setResourceCursor(t, cs.Bindings[0])

			t.Run("Discovery", func(t *testing.T) {
				cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings))
			})

			t.Run("Capture", func(t *testing.T) {
				setShutdownAfterQuery(t, true)

				// Initial data batch
				for i := 0; i < 5; i++ {
					executeControlQuery(t, control,
						fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2)", tableName),
						fmt.Sprintf("Initial row %d", i), i)
				}
				cs.Capture(ctx, t, nil)

				// Add more rows
				for i := 5; i < 10; i++ {
					executeControlQuery(t, control,
						fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2)", tableName),
						fmt.Sprintf("Additional row %d", i), i)
				}
				cs.Capture(ctx, t, nil)

				// Modify some existing rows
				executeControlQuery(t, control, fmt.Sprintf(
					"UPDATE %s SET data = data || ' (updated)' WHERE value >= 3 AND value <= 7",
					tableName))
				cs.Capture(ctx, t, nil)

				// Delete and add new rows
				executeControlQuery(t, control,
					fmt.Sprintf("DELETE FROM %s WHERE value = 4 OR value = 6", tableName))
				executeControlQuery(t, control,
					fmt.Sprintf("INSERT INTO %s (data, value) VALUES ($1, $2)", tableName),
					"New row A", 20)
				cs.Capture(ctx, t, nil)

				cupaloy.SnapshotT(t, cs.Summary())
			})
		})
	}
}

// TestFeatureFlagEmitSourcedSchemas runs a capture with the `emit_sourced_schemas` feature flag set.
func TestFeatureFlagEmitSourcedSchemas(t *testing.T) {
	var ctx, control = context.Background(), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, data TEXT)`)

	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data) VALUES (1, 'hello'), (2, 'world')", tableName))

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
			cs.EndpointSpec.(*Config).Advanced.FeatureFlags += "," + tc.flag
			cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
			setShutdownAfterQuery(t, true)

			cs.Capture(ctx, t, nil)
			cupaloy.SnapshotT(t, cs.Summary())
		})
	}
}

// TestBackfillSignals exercises backfill signals with emit_backfill_signals set.
// The test harness fails the capture if a signal doesn't stand alone in its
// checkpoint.
func TestBackfillSignals(t *testing.T) {
	var ctx, control = context.Background(), testControlClient(t)

	var backfillSignalsCaptureSpec = func(t *testing.T) *st.CaptureSpec {
		var cs = testCaptureSpec(t)
		cs.EndpointSpec.(*Config).Advanced.FeatureFlags = "emit_backfill_signals"
		cs.Validator = &st.OrderedCaptureValidator{IncludeBackfillMarkers: true, PrettyDocuments: true}
		setShutdownAfterQuery(t, true)
		return cs
	}
	var insertRows = func(t *testing.T, tableName string, from, to int) {
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s SELECT i, 'Value for row ' || i FROM generate_series($1::int, $2::int - 1) i", tableName), from, to)
	}
	var midBackfillCheckpoint = func(cs *st.CaptureSpec) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(
			`{"bindingStateV1":{%q:{"Mode":"Custom Query","CursorNames":["id"],"CursorValues":[4],"DocumentCount":5,"IsAwaitingBackfillComplete":true}}}`,
			cs.Bindings[0].StateKey,
		))
	}

	// Every poll of a full-refresh binding is a complete restatement.
	t.Run("FullRefresh", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0])

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		executeControlQuery(t, control, fmt.Sprintf("DELETE FROM %s WHERE id IN (1, 3)", tableName))
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// Only the first poll of an incremental binding is a complete restatement.
	t.Run("Incremental", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "id")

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
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "id")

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
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "id")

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
		setTemplate(fmt.Sprintf(`SELECT * FROM %s WHERE id > $1 AND id < 8 ORDER BY id`, tableName))
		cs.Capture(ctx, t, nil)

		setTemplate("")
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A backfill whose query can't run must not send BackfillBegin, which would
	// mark the collection's documents as stale with nothing to replace them.
	t.Run("QueryFails", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		setResourceCursor(t, cs.Bindings[0], "updated_at") // Nonexistent column

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		require.Len(t, cs.Errors, 1)
		require.ErrorContains(t, cs.Errors[0], "error executing query")
		require.NotContains(t, cs.Summary(), "backfillBegin")
	})

	// The first sweep of a binding with the discovered xmin cursor is its backfill.
	// The poll after it captures what changed in the meantime and completes it, and
	// later polls send no signals.
	t.Run("XMIN", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		insertRows(t, tableName, 5, 7)
		executeControlQuery(t, control, fmt.Sprintf("UPDATE %s SET data = data || ' (updated)' WHERE id = 2", tableName))
		cs.Capture(ctx, t, nil)
		insertRows(t, tableName, 7, 9)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A table with no pages has no chunks to query, and its backfill still has to
	// send both signals so that the rows it used to have are deleted.
	t.Run("XMINEmptyTable", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		cs.Capture(ctx, t, nil)
		cs.Capture(ctx, t, nil)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A sweep reads the table in chunks, and never captures a row which is updated
	// before the sweep reaches it. Here the sweep resumes from the fourth page, and
	// a row on a later page has been updated since the sweep began. BackfillComplete
	// must wait until that row has been captured too, or materializations would
	// delete it.
	t.Run("XMINRowUpdatedDuringSweep", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		const rows, resumeAfterCTID = 2000, "(3,0)"
		insertRows(t, tableName, 0, rows)
		var sweepXID, unreadRows, updatedID int
		require.NoError(t, control.QueryRowContext(ctx, "SELECT txid_snapshot_xmin(txid_current_snapshot())").Scan(&sweepXID))
		require.NoError(t, control.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*), max(id) FROM %s WHERE ctid > $1", tableName), resumeAfterCTID).Scan(&unreadRows, &updatedID))
		require.Greater(t, unreadRows, 1, "expected the table to span more pages than the sweep has read")
		executeControlQuery(t, control, fmt.Sprintf("UPDATE %s SET data = data || ' (updated)' WHERE id = $1", tableName), updatedID)
		var schemaName, unqualifiedName, _ = strings.Cut(tableName, ".")
		filenodes, err := queryTableFilenodes(ctx, control, schemaName, unqualifiedName)
		require.NoError(t, err)

		var validator = &sentCaptureValidator{t: t}
		cs.Validator = validator
		cs.Checkpoint = json.RawMessage(fmt.Sprintf(
			`{"bindingStateV1":{%q:{"Mode":"Incremental (XMIN)","CursorNames":["txid"],"ScanTID":%q,"NextXID":%d,"DocumentCount":%d,"IsAwaitingBackfillComplete":true,"BackfillFilenodes":%q}}}`,
			cs.Bindings[0].StateKey, resumeAfterCTID, sweepXID, rows-unreadRows, filenodes,
		))
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Len(t, validator.sent, unreadRows-1, "the rest of the sweep captures every unread row except the updated one")
		require.NotContains(t, validator.sent, fmt.Sprint(updatedID))
		require.NotContains(t, validator.sent, "backfillBegin")
		require.NotContains(t, validator.sent, "backfillComplete")

		validator.Reset()
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Equal(t, []string{fmt.Sprint(updatedID), "backfillComplete"}, validator.sent)
	})

	// A table which takes several chunks to read begins its backfill once, at the
	// first chunk, and the poll which completes it reads every chunk in one snapshot.
	t.Run("XMINSeveralChunks", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		// Rows of about 500 bytes, on enough pages for three chunks.
		const rows = 80000
		executeControlQuery(t, control, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN data SET STORAGE PLAIN", tableName))
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s SELECT i, repeat('x', 500) FROM generate_series(0, $1::int - 1) i", tableName), rows)
		var pages int
		require.NoError(t, control.QueryRowContext(ctx, "SELECT pg_relation_size($1::regclass) / current_setting('block_size')::int", tableName).Scan(&pages))
		var pagesPerChunk = (&postgresTableStatistics{PartitionCount: 1}).PagesPerChunk()
		require.Greater(t, pages, 2*int(pagesPerChunk), "expected the table to span more than two chunks")

		var validator = &sentCaptureValidator{t: t}
		cs.Validator = validator
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Len(t, validator.sent, 1+rows)
		require.Equal(t, "backfillBegin", validator.sent[0])
		require.NotContains(t, validator.sent[1:], "backfillBegin")

		// Rows on the first, a middle and the last page change, and one is deleted.
		executeControlQuery(t, control, fmt.Sprintf("UPDATE %s SET data = repeat('y', 500) WHERE id IN (0, $1, $2)", tableName), rows/2, rows-1)
		executeControlQuery(t, control, fmt.Sprintf("DELETE FROM %s WHERE id = 1", tableName))
		insertRows(t, tableName, rows, rows+1)
		validator.Reset()
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Len(t, validator.sent, 5)
		require.ElementsMatch(t, []string{"0", fmt.Sprint(rows / 2), fmt.Sprint(rows - 1), fmt.Sprint(rows)}, validator.sent[:4])
		require.Equal(t, "backfillComplete", validator.sent[4])

		validator.Reset()
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Empty(t, validator.sent)
	})

	// A backfill which can't be finished in one transaction never sends
	// BackfillComplete, and the binding goes back to ordinary sweeps.
	t.Run("XMINFinishFails", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		executeControlQuery(t, control, fmt.Sprintf("REVOKE SELECT ON %s FROM %s", tableName, *dbCaptureUser))
		cs.Capture(ctx, t, nil)
		require.Len(t, cs.Errors, 1)
		require.ErrorContains(t, cs.Errors[0], "permission denied")
		cs.Errors = nil

		executeControlQuery(t, control, fmt.Sprintf("GRANT SELECT ON %s TO %s", tableName, *dbCaptureUser))
		insertRows(t, tableName, 5, 7)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})

	// A backfill whose first query can't run must not send BackfillBegin either.
	t.Run("XMINQueryFails", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

		insertRows(t, tableName, 0, 5)
		executeControlQuery(t, control, fmt.Sprintf("REVOKE SELECT ON %s FROM %s", tableName, *dbCaptureUser))
		cs.Capture(ctx, t, nil)
		require.Len(t, cs.Errors, 1)
		require.ErrorContains(t, cs.Errors[0], "permission denied")
		require.NotContains(t, cs.Summary(), "backfillBegin")
	})

	// A statement timeout before the backfill's first query has started doesn't
	// fail the task, and the poll is tried again. The retry is still the start of
	// the backfill, so it sends BackfillBegin.
	t.Run("XMINStatementTimeout", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		cs.EndpointSpec.(*Config).Advanced.StatementTimeout = "1s"
		insertRows(t, tableName, 0, 5)

		// The lock holds up the poll's queries until the statement timeout cancels them.
		var tx, err = control.BeginTx(ctx, nil)
		require.NoError(t, err)
		t.Cleanup(func() { tx.Rollback() })
		_, err = tx.ExecContext(ctx, fmt.Sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE", tableName))
		require.NoError(t, err)
		time.AfterFunc(3*time.Second, func() { tx.Rollback() })

		var validator = &sentCaptureValidator{t: t}
		cs.Validator = validator
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Equal(t, []string{"backfillBegin", "0", "1", "2", "3", "4"}, validator.sent)
	})

	// A command which rewrites the table moves its rows to other pages, and a rewrite
	// during the sweep can move rows the sweep hasn't read to pages it has. The
	// backfill can't tell whether that happened, so it doesn't send BackfillComplete,
	// and the next poll is an ordinary sweep.
	t.Run("XMINTableRewritten", func(t *testing.T) {
		var tableName, uniqueID = testTableName(t, uniqueTableID(t))
		createTestTable(t, control, tableName, "(id INTEGER PRIMARY KEY, data TEXT)")
		var cs = backfillSignalsCaptureSpec(t)
		cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
		var validator = &sentCaptureValidator{t: t}
		cs.Validator = validator

		insertRows(t, tableName, 0, 5)
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Equal(t, []string{"backfillBegin", "0", "1", "2", "3", "4"}, validator.sent)

		executeControlQuery(t, control, fmt.Sprintf("VACUUM FULL %s", tableName))
		insertRows(t, tableName, 5, 7)
		validator.Reset()
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Equal(t, []string{"5", "6"}, validator.sent)

		insertRows(t, tableName, 7, 8)
		validator.Reset()
		cs.Capture(ctx, t, nil)
		require.Empty(t, cs.Errors)
		require.Equal(t, []string{"7"}, validator.sent)
		require.NotContains(t, string(cs.Checkpoint), "IsAwaitingBackfillComplete")
		require.NotContains(t, string(cs.Checkpoint), "BackfillFilenodes")
	})
}

// sentCaptureValidator is a CaptureValidator which records, in order, the id of
// each document and the kind of each backfill signal a capture sends. It keeps
// nothing else, so it suits captures too large to summarize.
type sentCaptureValidator struct {
	t    testing.TB
	sent []string
}

func (v *sentCaptureValidator) Output(_ string, data json.RawMessage) {
	var doc struct {
		ID int `json:"id"`
	}
	require.NoError(v.t, json.Unmarshal(data, &doc))
	v.sent = append(v.sent, fmt.Sprint(doc.ID))
}

func (v *sentCaptureValidator) BackfillMarker(_ string, kind string) {
	v.sent = append(v.sent, kind)
}

func (v *sentCaptureValidator) Checkpoint(json.RawMessage)            {}
func (v *sentCaptureValidator) SourcedSchema(string, json.RawMessage) {}
func (v *sentCaptureValidator) Summarize(io.Writer) error             { return nil }
func (v *sentCaptureValidator) Reset()                                { v.sent = nil }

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
			var res = &Resource{Name: "t", SchemaName: "s", TableName: "t", Template: tt.template}
			require.Equal(t, tt.want, shouldEmitBackfillSignals(cfg, res))
		})
	}
}

// TestNonexistentCursor exercises the situation of a capture whose configured
// cursor column doesn't actually exist.
func TestNonexistentCursor(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, data TEXT)`)
	executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data) VALUES (1, 'hello'), (2, 'world')", tableName))

	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))
	setResourceCursor(t, cs.Bindings[0], "updated_at") // Nonexistent column

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

// TestSourceTag verifies the output of a capture with /advanced/source_tag set
func TestSourceTag(t *testing.T) {
	var ctx, cs, control = context.Background(), testCaptureSpec(t), testControlClient(t)
	var tableName, uniqueID = testTableName(t, uniqueTableID(t))
	createTestTable(t, control, tableName, `(id INTEGER PRIMARY KEY, data TEXT)`)
	cs.EndpointSpec.(*Config).Advanced.SourceTag = "example_source_tag_1234"
	cs.Bindings = discoverBindings(ctx, t, cs, regexp.MustCompile(uniqueID))

	t.Run("Discovery", func(t *testing.T) { cupaloy.SnapshotT(t, summarizeBindings(t, cs.Bindings)) })

	t.Run("Capture", func(t *testing.T) {
		setShutdownAfterQuery(t, true)
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data) VALUES (1, 'one'), (2, 'two')", tableName))
		cs.Capture(ctx, t, nil)
		executeControlQuery(t, control, fmt.Sprintf("INSERT INTO %s (id, data) VALUES (3, 'three'), (4, 'four')", tableName))
		cs.Capture(ctx, t, nil)
		cupaloy.SnapshotT(t, cs.Summary())
	})
}

func TestTLSServerHost(t *testing.T) {
	var tunnel = &networkTunnel.TunnelConfig{SSHForwarding: &networkTunnel.SSHForwardingConfig{SSHEndpoint: "ssh://user@bastion"}}
	for _, tc := range []struct {
		address string
		tunnel  *networkTunnel.TunnelConfig
		want    string
	}{
		// Without a tunnel pgx checks each host against its own name.
		{"db.example.com:5432", nil, ""},
		{"pg1.example.com:5432,pg2.example.com:5432", nil, ""},
		// With a tunnel pgx dials localhost, so the configured host is used.
		{"db.example.com:5432", tunnel, "db.example.com"},
		{"db.example.com", tunnel, "db.example.com"},
	} {
		var cfg = Config{Address: tc.address, NetworkTunnel: tc.tunnel}
		require.Equal(t, tc.want, cfg.tlsServerHost(), tc.address)
	}
}
