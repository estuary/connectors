package main

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	pc "github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
)

func driverConfig(t *testing.T, controlPlaneURL string, prefixes ...string) json.RawMessage {
	t.Helper()
	list := []any{}
	for _, p := range prefixes {
		list = append(list, map[string]any{"prefix": p})
	}
	raw, err := json.Marshal(map[string]any{
		"control_plane": map[string]any{"api_key": "test-key", "endpoint": controlPlaneURL},
		"prefixes":      list,
		"destination": map[string]any{
			"type":    "snowflake",
			"host":    "ab12345.snowflakecomputing.com",
			"account": "ab12345",
			"credentials": map[string]any{
				"auth_type": "jwt", "user": "LINEAGE_SVC", "private_key": testPrivateKey,
			},
		},
		"advanced": map[string]any{"poll_interval": "1m"},
	})
	require.NoError(t, err)
	return raw
}

func validateRequest(t *testing.T, controlPlaneURL string, prefixes ...string) *pm.Request_Validate {
	t.Helper()
	return &pm.Request_Validate{Name: testTask, ConfigJson: driverConfig(t, controlPlaneURL, prefixes...)}
}

// A task is its endpoint config and nothing else.
func TestValidateTakesNoBindings(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	account := newFakeAccount(t, ordersTable)

	res, err := driver{}.Validate(context.Background(), validateRequest(t, cp.URL, "acmeCo/prod/", "acmeCo/dev/"))
	require.NoError(t, err)
	require.Empty(t, res.Bindings)
	require.Empty(t, account.take(), "Validate changed something in the destination")

	// A binding would do nothing, so it is turned away with what to do instead.
	bound := validateRequest(t, cp.URL, "acmeCo/prod/")
	bound.Bindings = []*pm.Request_Validate_Binding{{
		ResourceConfigJson: json.RawMessage(`{}`),
		Collection:         pf.CollectionSpec{Name: "acmeCo/prod/orders"},
	}}
	_, err = driver{}.Validate(context.Background(), bound)
	require.ErrorContains(t, err, `takes no bindings, and was given one for collection "acmeCo/prod/orders": remove every binding`)

	for name, tc := range map[string]struct {
		prefixes []string
		want     string
	}{
		"a prefix needs its trailing slash": {[]string{"acmeCo/prod"}, "trailing"},
		"a prefix listed twice":             {[]string{"acmeCo/prod/", "acmeCo/prod/"}, "listed twice"},
		"a prefix inside another":           {[]string{"acmeCo/prod/", "acmeCo/"}, "already covered"},
	} {
		_, err := driver{}.Validate(context.Background(), validateRequest(t, cp.URL, tc.prefixes...))
		require.ErrorContains(t, err, tc.want, name)
	}
}

// Validate runs on every publication of the task, including ones nobody asked
// for, so it fails only for what cannot pass on a later attempt.
func TestValidateFailsOnlyOnDefiniteErrors(t *testing.T) {
	old := liveCheckTimeout
	liveCheckTimeout = 200 * time.Millisecond
	defer func() { liveCheckTimeout = old }()

	badGateway := func(w http.ResponseWriter, r *http.Request) { http.Error(w, "bad gateway", http.StatusBadGateway) }
	hang := func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}
	// queries answers the SQL API with h, and leaves the lineage endpoint be.
	queries := func(h http.HandlerFunc) func(string, *http.Request) http.HandlerFunc {
		return func(kind string, r *http.Request) http.HandlerFunc {
			if kind == "query" {
				return h
			}
			return nil
		}
	}
	always := func(h http.HandlerFunc) func(string, *http.Request) http.HandlerFunc {
		return func(string, *http.Request) http.HandlerFunc { return h }
	}

	for _, tc := range []struct {
		name string
		// Each may replace what the control plane or Snowflake answers.
		controlPlane http.HandlerFunc
		snowflake    func(string, *http.Request) http.HandlerFunc
		// noWarehouse leaves the Snowflake user without a default warehouse.
		noWarehouse          bool
		prefixes             []string
		wantErr, wantWarning string
	}{{
		name:     "everything in order",
		prefixes: []string{"acmeCo/prod/"},
	}, {
		name: "a rejected API key",
		controlPlane: func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "invalid, expired, or unknown credential", http.StatusUnauthorized)
		},
		prefixes: []string{"acmeCo/prod/"}, wantErr: "check control_plane.api_key",
	}, {
		name: "a prefix the key cannot read",
		controlPlane: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"PermissionDenied: svc is not authorized to access prefix or name 'acmeCo/prod/' with required capability read"}]}`))
		},
		prefixes: []string{"acmeCo/prod/"}, wantErr: `prefix "acmeCo/prod/"`,
	}, {
		name:         "the control plane is down",
		controlPlane: badGateway,
		prefixes:     []string{"acmeCo/prod/"}, wantWarning: "Could not check prefix `acmeCo/prod/` against the Estuary control plane, skipping this check",
	}, {
		name:         "the control plane does not answer in time",
		controlPlane: hang,
		prefixes:     []string{"acmeCo/prod/"}, wantWarning: "Could not check prefix `acmeCo/prod/` against the Estuary control plane, skipping this check",
	}, {
		name:     "a prefix with nothing under it yet",
		prefixes: []string{"acmeCo/typo/"}, wantWarning: "There are no captures, collections or materializations under prefix `acmeCo/typo/`",
	}, {
		name:     "a prefix with no materialization yet",
		prefixes: []string{"acmeCo/captures-only/"}, wantWarning: "Prefix `acmeCo/captures-only/` has no materializations",
	}, {
		// How a task is retired, and worth a word in case it is a mistake.
		name:        "no prefixes",
		wantWarning: "No catalog prefixes are configured: this task will publish no lineage",
	}, {
		name:      "a rejected Snowflake key",
		snowflake: always(snowflakeError(401, "390144", "JWT token is invalid. null")),
		prefixes:  []string{"acmeCo/prod/"}, wantErr: "Snowflake refused the credentials",
	}, {
		// Probably a wrong host, but not a refusal of anything.
		name:      "Snowflake answers 404",
		snowflake: always(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }),
		prefixes:  []string{"acmeCo/prod/"}, wantWarning: "Could not check the connection to Snowflake (ab12345.snowflakecomputing.com), so this publication goes ahead without that check",
	}, {
		name:      "Snowflake is down",
		snowflake: always(badGateway),
		prefixes:  []string{"acmeCo/prod/"}, wantWarning: "Could not check the connection to Snowflake (ab12345.snowflakecomputing.com), so this publication goes ahead without that check",
	}, {
		name:      "Snowflake does not answer in time",
		snowflake: always(hang),
		prefixes:  []string{"acmeCo/prod/"}, wantWarning: "Could not check the connection to Snowflake (ab12345.snowflakecomputing.com), so this publication goes ahead without that check",
	}, {
		name:        "no warehouse to read lineage back with",
		noWarehouse: true,
		prefixes:    []string{"acmeCo/prod/"}, wantErr: "Snowflake has no warehouse to read lineage back with",
	}, {
		name:      "a role that may not read lineage",
		snowflake: queries(snowflakeState(422, "003001", "42501", "SQL access control error: Insufficient privileges to operate on function 'GET_LINEAGE'")),
		prefixes:  []string{"acmeCo/prod/"}, wantErr: "VIEW LINEAGE",
	}, {
		name:      "the SQL API is down",
		snowflake: queries(badGateway),
		prefixes:  []string{"acmeCo/prod/"}, wantWarning: "Could not check the connection to Snowflake (ab12345.snowflakecomputing.com), so this publication goes ahead without that check",
	}, {
		name:      "the SQL API does not answer in time",
		snowflake: queries(hang),
		prefixes:  []string{"acmeCo/prod/"}, wantWarning: "Could not check the connection to Snowflake (ab12345.snowflakecomputing.com), so this publication goes ahead without that check",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := ordersCatalog()
			catalog.set("acmeCo/captures-only/source", "capture", "b1", pgCapture("orders"))
			catalog.fail = tc.controlPlane
			cp := httptest.NewServer(catalog.handler(t))
			defer cp.Close()
			account := newFakeAccount(t, ordersTable)
			account.intercept = tc.snowflake
			if tc.noWarehouse {
				account.warehouse = ""
			}

			logged := captureWarnings(t)
			_, err := driver{}.Validate(context.Background(), validateRequest(t, cp.URL, tc.prefixes...))
			warnings := logged()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			if tc.wantWarning == "" {
				require.Empty(t, warnings)
			} else {
				require.Contains(t, strings.Join(warnings, "\n"), tc.wantWarning)
			}
		})
	}
}

func TestValidateReportsAllDeniedPrefixes(t *testing.T) {
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Variables struct{ Prefix string } }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		switch req.Variables.Prefix {
		case "acmeCo/prod/":
			io.WriteString(w, `{"data":null,"errors":[{"message":"PermissionDenied"}]}`)
		case "acmeCo/dev/":
			http.Error(w, "bad gateway", http.StatusBadGateway)
		case "acmeCo/test/":
			io.WriteString(w, `{"data":{"liveSpecs":{"edges":[{"node":{"catalogName":"acmeCo/test/private","liveSpec":null,"userCapability":null}}]}}}`)
		}
	}))
	defer cp.Close()
	account := newFakeAccount(t, ordersTable)
	logged := captureWarnings(t)
	req := validateRequest(t, cp.URL, "acmeCo/prod/", "acmeCo/dev/", "acmeCo/test/")
	_, err := driver{}.Validate(context.Background(), req)
	require.ErrorContains(t, err, `prefix "acmeCo/prod/"`)
	require.ErrorContains(t, err, `prefix "acmeCo/test/"`)
	require.ErrorContains(t, err, "acmeCo/test/private")
	require.NotContains(t, err.Error(), "acmeCo/dev/")
	require.Contains(t, strings.Join(logged(), "\n"), "acmeCo/dev/")
	require.Empty(t, account.take(true))
}

func TestValidateStopsOnRejectedAPIKey(t *testing.T) {
	var calls int
	cp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "invalid, expired, or unknown credential", http.StatusUnauthorized)
	}))
	_, err := driver{}.Validate(context.Background(), validateRequest(t, cp.URL, "acmeCo/prod/", "acmeCo/dev/"))
	cp.Close()
	require.ErrorContains(t, err, "check control_plane.api_key")
	require.Equal(t, 1, calls)
}

func snowflakeState(status int, code, sqlState, message string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "sqlState": sqlState, "message": message})
	}
}

// Validate reads what an existing task has published, to try the path the
// task will use. That read changes nothing.
func TestValidateReadsWithoutWriting(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	account := published(t, catalog)

	_, err := driver{}.Validate(context.Background(), validateRequest(t, cp.URL, "acmeCo/dev/"))
	require.NoError(t, err)
	require.Equal(t, []string{readPublished}, account.take(true))
}

// openRequest is the Open of a task with no bindings. The shard and journal
// templates come from a spec the control plane built, since the runtime's loop
// validates them.
func openRequest(t *testing.T, controlPlaneURL string, prefixes ...string) *pm.Request_Open {
	t.Helper()
	raw, err := os.ReadFile("../materialize-boilerplate/testdata/validate_apply_test_cases/generated_specs/base.flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(raw))
	spec.Name = testTask
	spec.ConfigJson = driverConfig(t, controlPlaneURL, prefixes...)
	spec.Bindings = nil
	return &pm.Request_Open{
		Materialization: &spec,
		Range:           &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
		Version:         "v1",
	}
}

func TestOpenTakesNoBindingsAndKeepsNoState(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	newFakeAccount(t, ordersTable)

	open := openRequest(t, cp.URL, "acmeCo/prod/", "acmeCo/dev/")
	tr, opened, _, err := driver{}.NewTransactor(context.Background(), *open, nil)
	require.NoError(t, err)
	require.NotNil(t, opened)
	engine := tr.(*transactor).engine
	require.Equal(t, []scope{{prefix: "acmeCo/prod/", columnLevel: true}, {prefix: "acmeCo/dev/", columnLevel: true}}, engine.scopes)
	require.Equal(t, time.Minute, engine.pollInterval)
	require.Equal(t, testTask, engine.dest.(*snowflakeSink).owner.Name, "lineage is published as the task")

	// Whatever state the runtime holds is ignored, and none is ever returned.
	require.NoError(t, tr.UnmarshalState(json.RawMessage(`{"claims":{"left":"over"}}`)))
	// Destroy can come before the first Acknowledge, when the engine has not
	// started.
	tr.Destroy()

	bound := *open.Materialization
	bound.Bindings = []*pf.MaterializationSpec_Binding{{Collection: pf.CollectionSpec{Name: "acmeCo/prod/orders"}}}
	open.Materialization = &bound
	_, _, _, err = driver{}.NewTransactor(context.Background(), *open, nil)
	require.ErrorContains(t, err, "takes no bindings")
}

// scriptedStream plays a fixed sequence of runtime requests, then holds the
// session open until released, as the runtime does for a task with nothing to
// read.
type scriptedStream struct {
	mu        sync.Mutex
	requests  []pm.Request
	responses []pm.Response
	release   chan struct{}
}

func (s *scriptedStream) Send(m *pm.Response) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responses = append(s.responses, *m)
	return nil
}

func (s *scriptedStream) RecvMsg(m *pm.Request) error {
	s.mu.Lock()
	if len(s.requests) == 0 {
		s.mu.Unlock()
		<-s.release
		return io.EOF
	}
	*m = s.requests[0]
	s.requests = s.requests[1:]
	s.mu.Unlock()
	return nil
}

// runTask runs the connector under the shared transaction loop the way the
// runtime runs a task with no bindings: Open, the one Acknowledge that follows
// it, and then nothing.
func runTask(t *testing.T, open *pm.Request_Open, more ...pm.Request) (stream *scriptedStream, done chan error) {
	t.Helper()
	stream = &scriptedStream{
		release:  make(chan struct{}),
		requests: append([]pm.Request{{Acknowledge: &pm.Request_Acknowledge{}}}, more...),
	}
	done = make(chan error, 1)
	go func() {
		done <- m.RunTransactions(context.Background(), driver{}, stream, open, logrus.InfoLevel)
	}()
	return stream, done
}

// The whole connector under the shared transaction loop, with no bindings and
// no documents: lineage is published, and no state is returned.
func TestTheRuntimeLoopWithNoBindings(t *testing.T) {
	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	account := newFakeAccount(t, ordersTable)

	// The runtime has no documents to send a task with no bindings. If it ran
	// an empty transaction all the same, nothing would come of it.
	stream, done := runTask(t, openRequest(t, cp.URL, "acmeCo/prod/"),
		pm.Request{Flush: &pm.Request_Flush{}},
		pm.Request{StartCommit: &pm.Request_StartCommit{RuntimeCheckpoint: &pc.Checkpoint{}}},
		pm.Request{Acknowledge: &pm.Request_Acknowledge{}},
	)
	require.Eventually(t, func() bool { return len(account.lineage(ordersTable)) == 3 }, 10*time.Second, 5*time.Millisecond,
		"the lineage was not published with the task idle")
	require.Equal(t, []string{"SEND " + ordersTable}, account.take())

	// The runtime ends the session.
	close(stream.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("RunTransactions did not return")
	}

	stream.mu.Lock()
	defer stream.mu.Unlock()
	require.Len(t, stream.responses, 5)
	require.NotNil(t, stream.responses[0].Opened)
	require.NotNil(t, stream.responses[1].Acknowledged)
	require.Nil(t, stream.responses[1].Acknowledged.State)
	require.NotNil(t, stream.responses[2].Flushed)
	require.NotNil(t, stream.responses[3].StartedCommit)
	require.Nil(t, stream.responses[3].StartedCommit.State)
	require.NotNil(t, stream.responses[4].Acknowledged)
	require.Nil(t, stream.responses[4].Acknowledged.State)
}

// lingering is the connector with an Acknowledge that takes a while to return,
// as a connector's does when it has a commit to finish from before a restart.
type lingering struct {
	driver
	wait time.Duration
}

func (d lingering) NewTransactor(ctx context.Context, open pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	tr, opened, options, err := d.driver.NewTransactor(ctx, open, be)
	if err != nil {
		return nil, nil, nil, err
	}
	return &lingeringTransactor{Transactor: tr, wait: d.wait}, opened, options, nil
}

type lingeringTransactor struct {
	m.Transactor
	wait time.Duration
}

func (l *lingeringTransactor) Acknowledge(ctx context.Context, states []json.RawMessage, keys []string) (*pf.ConnectorState, error) {
	state, err := l.Transactor.Acknowledge(ctx, states, keys)
	time.Sleep(l.wait)
	return state, err
}

// The shared loop's own status tracker reports while the task runs, and the
// task's status is the one left showing. The tracker's statuses come a minute
// into a stage, except that of the recovery commit, which it reports at its
// next one-second tick. So the first Acknowledge is made to outlast a tick:
// the engine has started by then, and the tracker reports over it.
func TestTheSharedLoopsStatusDoesNotReplaceTheTasks(t *testing.T) {
	defer func(old timings) { defaultTimings = old }(defaultTimings)
	defaultTimings.statusHold = 50 * time.Millisecond

	catalog := ordersCatalog()
	cp := httptest.NewServer(catalog.handler(t))
	defer cp.Close()
	newFakeAccount(t, ordersTable)
	statuses := captureStatuses(t)

	stream := &scriptedStream{release: make(chan struct{}), requests: []pm.Request{{Acknowledge: &pm.Request_Acknowledge{}}}}
	done := make(chan error, 1)
	go func() {
		done <- m.RunTransactions(context.Background(), lingering{wait: 1500 * time.Millisecond}, stream, openRequest(t, cp.URL, "acmeCo/prod/"), logrus.InfoLevel)
	}()

	const recovery = "Recovery commit: finishing the transaction that was in progress when the task last stopped"
	var got []string
	require.Eventually(t, func() bool {
		got = append(got, statuses()...)
		at := slices.Index(got, recovery)
		return at >= 0 && len(got) > at+1
	}, 10*time.Second, 5*time.Millisecond, "the shared loop did not report its recovery commit, or the task did not answer it")
	// The task answers once, and its answer prompts nothing further.
	time.Sleep(500 * time.Millisecond)
	got = append(got, statuses()...)
	require.Equal(t, []string{
		"Starting up: connecting to the destination",
		testStarting,
		testPublished,
		recovery,
		testPublished,
	}, got)

	close(stream.release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("RunTransactions did not return")
	}
}

// A task with no documents to read has no transaction to fail, and the loop
// it runs under is blocked reading a message that will not come. It fails by
// ending the process with its error; process_test.go watches that happen.
// Here the error is caught on its way out.
func TestAnIdleTaskFailsWhenItsConfigurationIsRefused(t *testing.T) {
	failed := make(chan error, 1)
	defer func(old func(error)) { failTask = old }(failTask)
	failTask = func(err error) { failed <- err }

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

	stream, done := runTask(t, openRequest(t, cp.URL, "acmeCo/prod/"))
	select {
	case err := <-failed:
		require.ErrorContains(t, err, "check that the user's default role holds INGEST LINEAGE on the account")
	case <-time.After(10 * time.Second):
		t.Fatal("the task did not fail while idle")
	}
	close(stream.release)
	require.NoError(t, <-done)
}
