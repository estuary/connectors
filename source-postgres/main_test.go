package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	"github.com/estuary/connectors/go/capture/blackbox"
	networkTunnel "github.com/estuary/connectors/go/network-tunnel"
	"github.com/estuary/connectors/sqlcapture"
	"github.com/estuary/flow/go/protocols/flow"
	"github.com/jackc/pgx/v5/pgxpool"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

var (
	dbName = flag.String("db_name", "postgres", "Use the named database for tests")

	dbControlAddress = flag.String("db_control_address", "localhost:5432", "The database server address to use for test setup/control operations")
	dbControlUser    = flag.String("db_control_user", "postgres", "The user for test setup/control operations")
	dbControlPass    = flag.String("db_control_pass", "postgres", "The password the the test setup/control user")

	dbCaptureAddress = flag.String("db_capture_address", "localhost:5432", "The database server address to use for test captures")
	dbCaptureUser    = flag.String("db_capture_user", "flow_capture", "The user to perform captures as")
	dbCapturePass    = flag.String("db_capture_pass", "secret1234", "The password for the capture user")

	readOnlyCapture = flag.Bool("read_only_capture", false, "When true, run test captures in read-only mode")

	testFeatureFlags = flag.String("feature_flags", "", "Feature flags to apply to all test captures.")
)

const testSchemaName = "test"

var documentSanitizers = []blackbox.JSONSanitizer{
	{Matcher: regexp.MustCompile(`"txid":[0-9]+`), Replacement: `"txid":"REDACTED"`},
	{Matcher: regexp.MustCompile(`"loc":\[(-1|[0-9]+),[0-9]+,[0-9]+\]`), Replacement: `"loc":"REDACTED"`},
	{Matcher: regexp.MustCompile(`"ts_ms":[0-9]+`), Replacement: `"ts_ms":"REDACTED"`},
}

var checkpointSanitizers = []blackbox.JSONSanitizer{
	{Matcher: regexp.MustCompile(`"cursor":"[0-9A-F]+/[0-9A-F]+"`), Replacement: `"cursor":"REDACTED"`},
}

const (
	// transactionCountBaseline is the number of transactions output by a typical
	// test capture with `SHUTDOWN_AFTER_POLLING=yes` and nothing to backfill. These
	// correspond to State Initialization, Catchup Streaming, Sourced Schemas, and
	// finally a Shutdown checkpoint.
	//
	// Backfills with default 50k chunk-size will add one transaction per table,
	// since a single backfill query is enough to read out all data from a test
	// table and also observe that we've reached the end.
	//
	// Backfills with a lower chunk size will incur <tableRows>/<chunkSize> more
	// transactions, plus one more query when <tableRows> is an integer multiple
	// of <chunkSize> (since we need a zero-result query in that case to know we
	// are at the end).
	transactionCountBaseline = 4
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

	// Set a 900MiB memory limit, same as we use in production.
	debug.SetMemoryLimit(900 * 1024 * 1024)

	os.Exit(runTests(m))
}

// connectorBinary is the path to the connector built by runTests, which every capture in
// this package is pointed at.
var connectorBinary string

// runTests builds the connector once and runs the suite against that binary. Each test
// performs many flowctl invocations and each one spawns the connector, so building here
// avoids paying `go run`'s link step hundreds of times over. It also keeps `go run`'s
// `exit status 1` line from intermittently appearing in snapshots of connector failures.
//
// Split out from TestMain because os.Exit would skip deferred cleanup of the build.
func runTests(m *testing.M) int {
	buildDir, err := os.MkdirTemp("", "source-postgres-build-*")
	if err != nil {
		log.WithField("err", err).Error("error creating build directory")
		return 1
	}
	defer os.RemoveAll(buildDir)

	connectorBinary = buildDir + "/connector"
	var build = exec.Command("go", "build", "-o", connectorBinary, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		log.WithField("err", err).Error("error building connector for tests")
		return 1
	}
	return m.Run()
}

func blackboxTestSetup(t testing.TB) (*postgresTestDatabase, *blackbox.TranscriptCapture) {
	t.Helper()

	// TODO(wgd): Probably scoping this to just flowctl invocations would be cleaner, but this works
	os.Setenv("SHUTDOWN_AFTER_POLLING", "yes")
	t.Cleanup(func() { os.Unsetenv("SHUTDOWN_AFTER_POLLING") })

	// Setup: Unique filter ID and full table name
	var uniqueID = uniqueTableID(t)
	var baseName = strings.TrimPrefix(t.Name(), "Test") + "_" + uniqueID
	for _, str := range []string{"/", "=", "(", ")"} {
		baseName = strings.ReplaceAll(baseName, str, "_")
	}
	baseName = strings.ToLower(baseName)
	var fullName = testSchemaName + "." + baseName

	// Setup: Create black-box test capture
	tc, err := blackbox.NewWithTranscript("testdata/flow.yaml")
	require.NoError(t, err)
	tc.Capture.Logger = t.Log
	tc.Capture.DiscoveryFilter = regexp.MustCompile(uniqueID)
	require.NoError(t, tc.Capture.SetLocalCommand(connectorBinary))
	require.NoError(t, tc.Capture.EditConfig("address", *dbCaptureAddress))
	tc.DocumentSanitizers = documentSanitizers
	tc.CheckpointSanitizers = checkpointSanitizers

	// Setup: Connect to target database
	var controlURI = fmt.Sprintf(`postgres://%s:%s@%s/%s`, *dbControlUser, *dbControlPass, *dbControlAddress, *dbName)
	t.Logf("opening control connection: addr=%q, user=%q", *dbControlAddress, *dbControlUser)
	pool, err := pgxpool.New(context.Background(), controlURI)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	// Setup: Create database interface with <NAME> templating
	var db = &postgresTestDatabase{
		conn: pool,
		vars: map[string]string{
			"<SCHEMA>": testSchemaName,
			"<NAME>":   fullName,
			"<ID>":     uniqueID,
		},
		transcript: tc.Transcript,
	}

	return db, tc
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

type postgresTestDatabase struct {
	conn       *pgxpool.Pool     // The control connection to use for test DB operations
	vars       map[string]string // Map of string replacements like <NAME> to a fully qualified table name
	transcript *strings.Builder  // Transcript builder to log SQL query execution to
}

func (db *postgresTestDatabase) Expand(s string) string {
	for key, val := range db.vars {
		s = strings.ReplaceAll(s, key, val)
	}
	return s
}

func (db *postgresTestDatabase) Exec(t testing.TB, query string) {
	t.Helper()
	query = db.Expand(query)
	if db.transcript != nil {
		fmt.Fprintf(db.transcript, "sql> %s\n", query)
	}
	if _, err := db.conn.Exec(context.Background(), query); err != nil {
		t.Fatalf("error executing control query %q: %v", query, err)
	}
}

func (db *postgresTestDatabase) QuietExec(t testing.TB, query string) {
	t.Helper()
	query = db.Expand(query)
	if _, err := db.conn.Exec(context.Background(), query); err != nil {
		t.Fatalf("error executing control query %q: %v", query, err)
	}
}

// QueryRow executes a query and scans results into dest. Does not log to transcript.
func (db *postgresTestDatabase) QueryRow(t testing.TB, query string, dest ...any) {
	t.Helper()
	query = db.Expand(query)
	if err := db.conn.QueryRow(context.Background(), query).Scan(dest...); err != nil {
		t.Fatalf("error querying %q: %v", query, err)
	}
}

func (db *postgresTestDatabase) CreateTable(t testing.TB, name, defs string) {
	t.Helper()
	db.QuietExec(t, `DROP TABLE IF EXISTS `+name)
	db.Exec(t, `CREATE TABLE `+name+` `+defs)
	t.Cleanup(func() { db.QuietExec(t, `DROP TABLE IF EXISTS `+name) })
}

func setShutdownAfterCaughtUp(t testing.TB, setting bool) {
	t.Helper()
	var prevSetting = sqlcapture.TestShutdownAfterCaughtUp
	sqlcapture.TestShutdownAfterCaughtUp = setting
	t.Cleanup(func() { sqlcapture.TestShutdownAfterCaughtUp = prevSetting })
}

func setResourceBackfillMode(t *testing.T, binding *flow.CaptureSpec_Binding, mode sqlcapture.BackfillMode) {
	t.Helper()
	require.NotNil(t, binding)
	var res sqlcapture.Resource
	require.NoError(t, json.Unmarshal(binding.ResourceConfigJson, &res))
	res.Mode = mode
	var bs, err = json.Marshal(&res)
	require.NoError(t, err)
	binding.ResourceConfigJson = bs
}

func TestCapitalizedTables(t *testing.T) {
	var db, tc = blackboxTestSetup(t)

	// Create table with quoted capitalized name (outside of template system)
	db.QuietExec(t, `DROP TABLE IF EXISTS "<SCHEMA>"."USERS"`)
	db.Exec(t, `CREATE TABLE "<SCHEMA>"."USERS" (id INTEGER PRIMARY KEY, data TEXT NOT NULL)`)
	t.Cleanup(func() { db.QuietExec(t, `DROP TABLE IF EXISTS "<SCHEMA>"."USERS"`) })

	// Override discovery filter to match "USERS" table
	tc.Capture.DiscoveryFilter = regexp.MustCompile(`(?i:users)`)
	tc.Discover("Discover Tables")
	db.Exec(t, `INSERT INTO "<SCHEMA>"."USERS" VALUES (1, 'Alice'), (2, 'Bob')`)
	tc.Run("Initial Backfill", transactionCountBaseline+1)
	db.Exec(t, `INSERT INTO "<SCHEMA>"."USERS" VALUES (3, 'Carol'), (4, 'Dave')`)
	tc.Run("Replication", transactionCountBaseline)
	cupaloy.SnapshotT(t, tc.Transcript.String())
}

func TestConfigURI(t *testing.T) {
	for name, cfg := range map[string]Config{
		"Basic": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
		},
		"RequireSSL": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
			Advanced: advancedConfig{
				SSLMode: "verify-full",
			},
		},
		"IncorrectSSL": {
			Address:  "example.com",
			User:     "will",
			Password: "secret1234",
			Database: "somedb",
			Advanced: advancedConfig{
				SSLMode: "whoops-this-isnt-right",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var valid = "config valid"
			if err := cfg.Validate(); err != nil {
				valid = err.Error()
			}
			cfg.SetDefaults()
			var uri, err = cfg.ToURI(context.Background())
			require.NoError(t, err)
			cupaloy.SnapshotT(t, fmt.Sprintf("%s\n%s", uri, valid))
		})
	}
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

func TestAWSIAMTokenAddress(t *testing.T) {
	for _, tc := range []struct {
		rdsEndpoint string
		want        string
	}{
		{"", "lb.example.com:6000"},
		{"db.cluster-abc.us-east-1.rds.amazonaws.com", "db.cluster-abc.us-east-1.rds.amazonaws.com:5432"},
		{"db.cluster-abc.us-east-1.rds.amazonaws.com:5433", "db.cluster-abc.us-east-1.rds.amazonaws.com:5433"},
	} {
		var rawConfig = fmt.Sprintf(`{
			"address": "lb.example.com:6000",
			"user": "flow_capture",
			"database": "postgres",
			"credentials": {
				"auth_type": "AWSIAM",
				"aws_region": "us-east-1",
				"aws_role_arn": "arn:aws:iam::123456789012:role/flow-capture",
				"aws_rds_endpoint": %q,
				"aws_access_key_id": "AKIDEXAMPLE",
				"aws_secret_access_key": "secret",
				"aws_session_token": "session"
			}
		}`, tc.rdsEndpoint)
		var cfg Config
		require.NoError(t, flow.UnmarshalStrict(json.RawMessage(rawConfig), &cfg))
		cfg.SetDefaults()
		var token, err = cfg.EffectivePassword(context.Background())
		require.NoError(t, err)
		signed, err := url.Parse("https://" + token)
		require.NoError(t, err)
		require.Equal(t, tc.want, signed.Host, tc.rdsEndpoint)
	}
}
