package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	protoio "github.com/gogo/protobuf/io"
	"github.com/stretchr/testify/require"
)

// The tests below run the connector as the runtime does: as a process of its
// own, spoken to over stdin and stdout, under the shared main loop. The test
// binary stands in for the connector's when connectorEnv is set, with every
// Snowflake account routed to the test's fake.
const (
	connectorEnv = "OPENLINEAGE_TEST_RUN_CONNECTOR"
	snowflakeEnv = "OPENLINEAGE_TEST_SNOWFLAKE_URL"
)

func TestMain(m *testing.M) {
	if os.Getenv(connectorEnv) != "" {
		snowflakeBaseURL = func(string) string { return os.Getenv(snowflakeEnv) }
		main()
		return
	}
	os.Exit(m.Run())
}

// connectorProcess is the connector running as a child process.
type connectorProcess struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	send   protoio.Writer
	recv   protoio.ReadCloser
	stderr *lockedBuffer
}

// lockedBuffer is a buffer that can be read while the process writes to it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// status is a status the process reported, as the log line it wrote.
type status struct {
	EventType string    `json:"eventType"`
	Msg       string    `json:"msg"`
	Time      time.Time `json:"time"`
}

// statuses lists the statuses the process has reported, in the order it wrote
// them to its log.
func (p *connectorProcess) statuses() []status {
	var out []status
	for _, line := range strings.Split(p.stderr.String(), "\n") {
		var s status
		if json.Unmarshal([]byte(line), &s) == nil && s.EventType == "connectorStatus" {
			out = append(out, s)
		}
	}
	return out
}

func startConnector(t *testing.T, snowflakeURL string) *connectorProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), connectorEnv+"=1", snowflakeEnv+"="+snowflakeURL, "LOG_FORMAT=json", "FLOW_RUNTIME_CODEC=proto")
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	p := &connectorProcess{t: t, cmd: cmd, stdin: stdin, stderr: &lockedBuffer{}}
	cmd.Stderr = p.stderr
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	p.send = protoio.NewUint32DelimitedWriter(stdin, binary.LittleEndian)
	p.recv = protoio.NewUint32DelimitedReader(bufio.NewReader(stdout), binary.LittleEndian, 1<<24)
	return p
}

// exchange sends one request and returns the connector's response to it.
func (p *connectorProcess) exchange(req *pm.Request) *pm.Response {
	p.t.Helper()
	require.NoError(p.t, p.send.WriteMsg(req))
	var res pm.Response
	require.NoError(p.t, p.recv.ReadMsg(&res), "the connector's stderr: %s", p.stderr)
	return &res
}

// wait returns the process's exit code, however it ends.
func (p *connectorProcess) wait() int {
	p.t.Helper()
	done := make(chan error, 1)
	go func() { done <- p.cmd.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			return 0
		}
		var exit *exec.ExitError
		require.ErrorAs(p.t, err, &exit)
		return exit.ExitCode()
	case <-time.After(20 * time.Second):
		p.t.Fatalf("the connector did not exit. Its stderr: %s", p.stderr)
		return -1
	}
}

// Spec, Validate, Open and the one Acknowledge of a task with no bindings, in
// one session, as the runtime sends them. Lineage is published while the
// runtime sends nothing more, and the process ends cleanly when it hangs up.
func TestTheConnectorProcessWithNoBindings(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	account := newFakeAccount(t, ordersTable)
	p := startConnector(t, snowflakeBaseURL(""))

	spec := p.exchange(&pm.Request{Spec: &pm.Request_Spec{ConnectorType: pf.MaterializationSpec_IMAGE}})
	require.NotNil(t, spec.Spec)
	require.Contains(t, string(spec.Spec.ConfigSchemaJson), `"prefixes"`)

	validated := p.exchange(&pm.Request{Validate: validateRequest(t, cp.URL, "acmeCo/prod/")})
	require.NotNil(t, validated.Validated)
	require.Empty(t, validated.Validated.Bindings)
	require.Empty(t, account.take())

	open := openRequest(t, cp.URL, "acmeCo/prod/")
	applied := p.exchange(&pm.Request{Apply: &pm.Request_Apply{Materialization: open.Materialization, Version: "v1"}})
	require.NotNil(t, applied.Applied)

	opened := p.exchange(&pm.Request{Open: open})
	require.NotNil(t, opened.Opened)
	acknowledged := p.exchange(&pm.Request{Acknowledge: &pm.Request_Acknowledge{}})
	require.NotNil(t, acknowledged.Acknowledged)
	require.Nil(t, acknowledged.Acknowledged.State)

	require.Eventually(t, func() bool { return len(account.lineage(ordersTable)) == 3 }, 10*time.Second, 10*time.Millisecond,
		"the lineage was not published with the task idle. The connector's stderr: %s", p.stderr)

	require.NoError(t, p.stdin.Close())
	require.Zero(t, p.wait(), "the connector's stderr: %s", p.stderr)

	// Its status went out as a log line the control plane reads as one.
	require.Contains(t, p.stderr.String(), `"eventType":"connectorStatus"`)
	require.Contains(t, p.stderr.String(), "\"msg\":\"Lineage for 1 table under `acmeCo/prod/` is published to Snowflake (ab12345.snowflakecomputing.com).\"")
}

// A binding fails Validate, which ends the process with what to do about it.
func TestTheConnectorProcessRefusesABinding(t *testing.T) {
	cp := httptest.NewServer(ordersCatalog().handler(t))
	defer cp.Close()
	newFakeAccount(t, ordersTable)
	p := startConnector(t, snowflakeBaseURL(""))

	// A collection as the control plane builds one, bound the way the web app
	// would bind it: its name in the resource config's one field.
	raw, err := os.ReadFile("../materialize-boilerplate/testdata/validate_apply_test_cases/generated_specs/base.flow.proto")
	require.NoError(t, err)
	var built pf.MaterializationSpec
	require.NoError(t, built.Unmarshal(raw))
	collection := built.Bindings[0].Collection

	bound := validateRequest(t, cp.URL, "acmeCo/prod/")
	bound.Bindings = []*pm.Request_Validate_Binding{{
		ResourceConfigJson: []byte(`{"collection":"` + collection.Name.String() + `"}`),
		Collection:         collection,
	}}
	require.NoError(t, p.send.WriteMsg(&pm.Request{Validate: bound}))
	require.NotZero(t, p.wait())
	require.Contains(t, p.stderr.String(), "takes no bindings, and was given one for collection \""+collection.Name.String())
	require.Contains(t, p.stderr.String(), "remove every binding")
}

// An idle task whose configuration Snowflake refuses exits with an error that
// says what to fix. Nothing prompts it: the runtime sent its last message
// before the problem was found.
func TestTheConnectorProcessFailsWhileIdle(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	account := newFakeAccount(t, ordersTable)
	account.intercept = func(kind string, r *http.Request) http.HandlerFunc {
		if kind == "send" {
			return snowflakeError(403, "", "Insufficient privileges to operate on account")
		}
		return nil
	}
	p := startConnector(t, snowflakeBaseURL(""))

	require.NotNil(t, p.exchange(&pm.Request{Open: openRequest(t, cp.URL, "acmeCo/prod/")}).Opened)
	require.NotNil(t, p.exchange(&pm.Request{Acknowledge: &pm.Request_Acknowledge{}}).Acknowledged)

	require.NotZero(t, p.wait(), "the connector exited cleanly. Its stderr: %s", p.stderr)
	require.Contains(t, p.stderr.String(), "check that the user's default role holds INGEST LINEAGE on the account")
}

// What a data plane showed: a minute after the Acknowledge, the shared loop
// reports that the task is waiting for collection data, of which a task with
// no bindings has none, and the control plane showed that until the next poll.
// The task's own status now follows it within seconds. This waits out the
// shared loop's minute, so a short run leaves it out;
// TestTheSharedLoopsStatusDoesNotReplaceTheTasks covers the same in less time
// with another of the loop's statuses.
func TestTheConnectorProcessKeepsItsStatus(t *testing.T) {
	if testing.Short() {
		t.Skip("waits a minute for the shared loop to report")
	}
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	newFakeAccount(t, ordersTable)
	p := startConnector(t, snowflakeBaseURL(""))

	// With the default poll interval, the next poll is nine minutes after the
	// shared loop reports.
	open := openRequest(t, cp.URL, "acmeCo/prod/")
	require.Contains(t, string(open.Materialization.ConfigJson), `"poll_interval":"1m"`)
	open.Materialization.ConfigJson = []byte(strings.Replace(string(open.Materialization.ConfigJson), `"poll_interval":"1m"`, `"poll_interval":"10m"`, 1))
	require.NotNil(t, p.exchange(&pm.Request{Open: open}).Opened)
	require.NotNil(t, p.exchange(&pm.Request{Acknowledge: &pm.Request_Acknowledge{}}).Acknowledged)

	isWaiting := func(s status) bool { return strings.HasPrefix(s.Msg, "Waiting, no new collection data since ") }
	var got []status
	require.Eventually(t, func() bool {
		got = p.statuses()
		at := slices.IndexFunc(got, isWaiting)
		return at >= 0 && len(got) > at+1
	}, 90*time.Second, 250*time.Millisecond, "the shared loop did not report, or the task did not answer it. The connector's stderr: %s", p.stderr)

	const published = "Lineage for 1 table under `acmeCo/prod/` is published to Snowflake (ab12345.snowflakecomputing.com)."
	at := slices.IndexFunc(got, isWaiting)
	require.Equal(t, published, got[at+1].Msg)
	// The control plane goes by a status's time, so the task's is the later
	// of the two, and by seconds.
	after := got[at+1].Time.Sub(got[at].Time)
	require.Greater(t, after, time.Duration(0))
	require.LessOrEqual(t, after, 5*time.Second)

	require.NoError(t, p.stdin.Close())
	require.Zero(t, p.wait(), "the connector's stderr: %s", p.stderr)
	got = p.statuses()
	require.Equal(t, published, got[len(got)-1].Msg)
	require.Equal(t, 1, len(got)-1-at, "the task answered more than once: %v", got)
}
