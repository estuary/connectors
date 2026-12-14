package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// testSink is a snowflakeSink pointed at a test server, keeping the real
// signing path.
func testSink(t *testing.T, handler http.HandlerFunc) *snowflakeSink {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	useSnowflakeServer(t, srv)

	return newTestSink(t, testTask)
}

// testTask is the lineage task the tests run as.
const testTask = "acmeCo/ops/lineage"

func newTestSink(t *testing.T, task string) *snowflakeSink {
	t.Helper()
	s, err := newSnowflakeSink(snowflakeConfigForTest(), task)
	require.NoError(t, err)
	return s
}

func snowflakeError(status int, code, message string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": message})
	}
}

func testEvent(t *testing.T) *lineageEvent {
	t.Helper()
	specs := map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0))),
	}
	events := newTestSink(t, testTask).render(graphOf(specs, true)).events
	return &events[0]
}

func TestSnowflakeSinkSignsAndLabelsItsJWT(t *testing.T) {
	var gotAuth, gotType, gotPath, gotMethod string
	var gotBody []byte
	s := testSink(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotType = r.Header.Get("X-Snowflake-Authorization-Token-Type")
		gotPath, gotMethod = r.URL.Path, r.Method
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})

	require.NoError(t, s.send(context.Background(), testEvent(t), time.Now()))
	require.True(t, strings.HasPrefix(gotAuth, "Bearer ey"), "expected a signed JWT, got %q", gotAuth)
	// Without this header Snowflake treats the bearer as an OAuth token.
	require.Equal(t, "KEYPAIR_JWT", gotType)
	require.Equal(t, "/api/v2/lineage/external-lineage", gotPath)
	require.Equal(t, http.MethodPost, gotMethod)

	// One event object per request: the endpoint takes no arrays.
	var ev map[string]any
	require.NoError(t, json.Unmarshal(gotBody, &ev))
	require.Equal(t, "COMPLETE", ev["eventType"])
}

func TestSnowflakeSinkCachesItsToken(t *testing.T) {
	s := newTestSink(t, testTask)

	first, err := s.bearer()
	require.NoError(t, err)
	second, err := s.bearer()
	require.NoError(t, err)
	require.Equal(t, first, second, "re-signed a JWT that had not expired")

	// Within five minutes of expiry it re-signs. The new token can be
	// byte-identical, since JWT timestamps have second granularity, so check the
	// expiry instead.
	s.expiry = time.Now().Add(time.Minute)
	_, err = s.bearer()
	require.NoError(t, err)
	require.Greater(t, time.Until(s.expiry), 50*time.Minute, "the JWT was not re-signed")
}

// Snowflake rejects a JWT whose account identifier contains a period.
func TestSnowflakeJWTNormalisesAccountIdentifier(t *testing.T) {
	dest := snowflakeConfigForTest()
	dest.Account = "myorg.myaccount"

	s, err := newSnowflakeSink(dest, testTask)
	require.NoError(t, err)

	tok, err := s.bearer()
	require.NoError(t, err)

	parts := strings.Split(tok, ".")
	require.Len(t, parts, 3, "expected a three-part JWT")
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)

	var claims struct {
		Issuer  string `json:"iss"`
		Subject string `json:"sub"`
	}
	require.NoError(t, json.Unmarshal(raw, &claims))

	require.Equal(t, "MYORG-MYACCOUNT.LINEAGE_SVC", claims.Subject,
		"periods in the account identifier must become hyphens")
	require.True(t, strings.HasPrefix(claims.Issuer, "MYORG-MYACCOUNT.LINEAGE_SVC.SHA256:"),
		"issuer must be <account>.<user>.SHA256:<fingerprint>, got %q", claims.Issuer)
}

// The responses are the ones the sandbox account returned, except where noted.
func TestSnowflakeClassifiesWhatItIsTold(t *testing.T) {
	const unresolved = "Snowflake entity could not be resolved: 'FLOW.PUBLIC.orders' - SQL compilation error:\nTable 'FLOW.PUBLIC.ORDERS' does not exist or not authorized. Your primary role LINEAGE_ROLE must have at least one privilege granted on TABLE FLOW.PUBLIC.ORDERS."

	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		check   func(t *testing.T, err error)
	}{{
		name:    "accepted",
		handler: func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) },
		check:   func(t *testing.T, err error) { require.NoError(t, err) },
	}, {
		name:    "a table that is missing or hidden rejects that event only",
		handler: snowflakeError(400, "394919", unresolved),
		check: func(t *testing.T, err error) {
			var rejected rejectedError
			require.ErrorAs(t, err, &rejected)
			require.True(t, rejected.unresolved)
			// Snowflake's own words say which grant is missing.
			require.ErrorContains(t, err, "Your primary role LINEAGE_ROLE must have at least one privilege")
		},
	}, {
		name:    "a malformed event rejects that event only",
		handler: snowflakeError(400, "390400", "The request entity had the following errors: job is required field (was '')"),
		check: func(t *testing.T, err error) {
			var rejected rejectedError
			require.ErrorAs(t, err, &rejected)
			require.False(t, rejected.unresolved)
		},
	}, {
		name:    "a refused key fails the account",
		handler: snowflakeError(401, "390144", "JWT token is invalid. null"),
		check: func(t *testing.T, err error) {
			require.ErrorAs(t, err, &accountError{})
			require.ErrorContains(t, err, "public key is registered")
		},
	}, {
		// Not seen from the sandbox, whose role holds the privilege.
		name:    "a forbidden request names the privilege",
		handler: snowflakeError(403, "", "Forbidden"),
		check: func(t *testing.T, err error) {
			require.ErrorAs(t, err, &accountError{})
			require.ErrorContains(t, err, "INGEST LINEAGE")
		},
	}, {
		// Not seen from the sandbox either.
		name:    "insufficient privileges in any status fails the account",
		handler: snowflakeError(400, "003001", "SQL access control error: Insufficient privileges to operate on account 'AB12345'"),
		check: func(t *testing.T, err error) {
			require.ErrorAs(t, err, &accountError{})
			require.ErrorContains(t, err, "INGEST LINEAGE")
		},
	}, {
		// A wrong host answers for some other service, or for an account without
		// lineage. It is not a problem with the event.
		name:    "a missing endpoint fails the account",
		handler: func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) },
		check: func(t *testing.T, err error) {
			require.ErrorAs(t, err, &accountError{})
			require.ErrorContains(t, err, "check the destination's host")
		},
	}, {
		name: "throttling carries Retry-After",
		handler: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(http.StatusTooManyRequests)
		},
		check: func(t *testing.T, err error) {
			var throttled throttledError
			require.ErrorAs(t, err, &throttled)
			require.Equal(t, 7*time.Second, throttled.after)
		},
	}, {
		name: "an overloaded server carries Retry-After too",
		handler: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusServiceUnavailable)
		},
		check: func(t *testing.T, err error) {
			var throttled throttledError
			require.ErrorAs(t, err, &throttled)
			require.Equal(t, 3*time.Second, throttled.after)
		},
	}, {
		name:    "a server error is transient",
		handler: func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) },
		check: func(t *testing.T, err error) {
			require.Error(t, err)
			require.NotErrorAs(t, err, &rejectedError{})
			require.NotErrorAs(t, err, &accountError{})
			require.NotErrorAs(t, err, &throttledError{})
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			s := testSink(t, tc.handler)
			tc.check(t, s.send(context.Background(), testEvent(t), time.Now()))
		})
	}
}

// Snowflake ignores a source that comes without its dataset type, and then
// deletes every edge into the target, whoever published it.
func TestSnowflakeDeletesExactlyOneEdge(t *testing.T) {
	var got url.Values
	var method string
	s := testSink(t, func(w http.ResponseWriter, r *http.Request) {
		got, method = r.URL.Query(), r.Method
		w.WriteHeader(http.StatusOK)
	})
	table := datasetID{Namespace: "snowflake://ab12345", Name: `flow.public."my orders"`}

	require.NoError(t, s.remove(context.Background(), edge{
		Source: datasetID{Namespace: "estuary", Name: "acmeCo/prod/orders"},
		Target: table,
	}))
	require.Equal(t, http.MethodDelete, method)
	require.Equal(t, url.Values{
		"sourceNamespace":   {"estuary"},
		"sourceName":        {"acmeCo/prod/orders"},
		"sourceDatasetType": {"External Node"},
		"targetNamespace":   {"snowflake://ab12345"},
		"targetName":        {`flow.public."my orders"`},
		"targetDatasetType": {"TABLE"},
	}, got)

	// A table of this account is a TABLE at either end, and anything else an
	// external node.
	require.NoError(t, s.remove(context.Background(), edge{
		Source: table,
		Target: datasetID{Namespace: "postgres://db:5432", Name: "shop.public.orders"},
	}))
	require.Equal(t, "TABLE", got.Get("sourceDatasetType"))
	require.Equal(t, "External Node", got.Get("targetDatasetType"))

	got = nil
	for _, incomplete := range []edge{
		{Target: table},
		{Source: datasetID{Namespace: "estuary"}, Target: table},
		{Source: datasetID{Namespace: "estuary", Name: "acmeCo/prod/orders"}},
	} {
		require.ErrorAs(t, s.remove(context.Background(), incomplete), &rejectedError{})
	}
	require.Nil(t, got, "sent a DELETE that did not name both ends")
}

func TestSnowflakeClassifiesDeletes(t *testing.T) {
	e := edge{
		Source: datasetID{Namespace: "estuary", Name: "acmeCo/prod/orders"},
		Target: datasetID{Namespace: "snowflake://ab12345", Name: "flow.public.orders"},
	}

	// What Snowflake says for an edge that is not there, and for a target it
	// can no longer resolve.
	s := testSink(t, snowflakeError(400, "394919", "Snowflake entity could not be resolved: {0}"))
	require.ErrorIs(t, s.remove(context.Background(), e), errNothingToRemove)

	s = testSink(t, snowflakeError(403, "", "Forbidden"))
	err := s.remove(context.Background(), e)
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "DELETE LINEAGE")

	s = testSink(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	err = s.remove(context.Background(), e)
	require.Error(t, err)
	require.NotErrorIs(t, err, errNothingToRemove)
	require.NotErrorAs(t, err, &accountError{})
}

// check authenticates with an empty event, which Snowflake refuses as invalid
// only once the credentials have passed, and then tries the read path.
func TestSnowflakeCheckChangesNothing(t *testing.T) {
	account := newFakeAccount(t)
	require.NoError(t, newTestSink(t, testTask).check(context.Background()))
	require.Empty(t, account.take(), "the check must store nothing, and delete nothing")
	require.Empty(t, account.edges)

	err := testSink(t, snowflakeError(401, "390144", "JWT token is invalid. null")).check(context.Background())
	require.ErrorAs(t, err, &accountError{})

	// An outage is not a verdict on the credentials.
	err = testSink(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) }).check(context.Background())
	require.Error(t, err)
	require.NotErrorAs(t, err, &accountError{})
}

// Reading lineage back needs a warehouse. A task that has published nothing
// yet has no node to read from, and Snowflake says so before it looks for a
// warehouse, so the check asks for the warehouse directly.
func TestSnowflakeCheckFindsAMissingWarehouse(t *testing.T) {
	account := newFakeAccount(t)
	account.warehouse = ""
	err := newTestSink(t, testTask).check(context.Background())
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "give the Snowflake user a default warehouse or set the destination's warehouse")

	// One that is configured is sent with every statement.
	cfg := snowflakeConfigForTest()
	cfg.Warehouse = "LINEAGE_WH"
	s, err := newSnowflakeSink(cfg, testTask)
	require.NoError(t, err)
	require.NoError(t, s.check(context.Background()))

	// One that does not exist, or that the role may not use, leaves the
	// session with none.
	cfg.Warehouse = "NO_SUCH_WH"
	s, err = newSnowflakeSink(cfg, testTask)
	require.NoError(t, err)
	err = s.check(context.Background())
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, `check that warehouse "NO_SUCH_WH" exists`)
	require.ErrorContains(t, err, "USAGE")
}

// A run ID says whose an edge is, and what its event asserted.
func TestSnowflakeRunIDsCarryTheTask(t *testing.T) {
	ours, theirs := newTestSink(t, testTask), newTestSink(t, "acmeCo/ops/other-lineage")
	ev := testEvent(t)

	id, err := uuid.Parse(ev.stamp)
	require.NoError(t, err)
	require.Equal(t, uuid.Version(8), id.Version(), "a version whose contents are the sender's to define")
	require.Equal(t, uuid.RFC4122, id.Variant())
	body, err := ev.body(time.Now())
	require.NoError(t, err)
	require.Contains(t, string(body), `"runId":"`+ev.stamp+`"`)

	// The trial run ID is the task's too, and is never an event's own.
	require.True(t, ours.owns(ev.trial))
	require.NotEqual(t, ev.stamp, ev.trial)
	body, err = ev.asTrial().body(time.Now())
	require.NoError(t, err)
	require.Contains(t, string(body), `"runId":"`+ev.trial+`"`)

	require.True(t, ours.owns(ev.stamp))
	require.True(t, ours.owns(strings.ToUpper(ev.stamp)))
	require.False(t, theirs.owns(ev.stamp), "another lineage task's edge")
	// What other producers send: random, time-ordered, and name-based IDs.
	for _, other := range []string{uuid.NewString(), uuid.Must(uuid.NewV7()).String(), uuid.NewSHA1(uuid.NameSpaceURL, []byte(testTask)).String(), "", "not-a-uuid"} {
		require.False(t, ours.owns(other), other)
	}

	// The same task and the same assertion give the same ID, from any process.
	again := testEvent(t)
	require.Equal(t, ev.stamp, again.stamp)
	// The task's node is the last input, and an edge like any other.
	last := ev.Inputs[len(ev.Inputs)-1]
	require.Equal(t, datasetID{Namespace: "estuary/published-by", Name: testTask}, last.id())
	require.Equal(t, last.id(), ev.edges[len(ev.edges)-1].Source)

	// A different assertion changes only the second half.
	specs := map[string]*catalogSpec{
		"acmeCo/prod/to-sf": specFrom(t, "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0))),
	}
	off := ours.render(graphOf(specs, false)).events
	require.NotEqual(t, ev.stamp, off[0].stamp)
	require.Equal(t, ev.stamp[:snowflakeOwnerRunLength], off[0].stamp[:snowflakeOwnerRunLength])
}

// What the SQL API returns for the two reads, as the sandbox account did.
func TestSnowflakeReadsBackWhatItHolds(t *testing.T) {
	account := newFakeAccount(t, "FLOW.PUBLIC.ORDERS", "FLOW.PUBLIC.my orders", "FLOW.RAW.EVENTS")
	s := newTestSink(t, testTask)
	ctx := context.Background()

	// Nothing published: Snowflake has no such node, which is not an error.
	have, err := s.published(ctx)
	require.NoError(t, err)
	require.Empty(t, have)

	ev := testEvent(t)
	require.NoError(t, s.send(ctx, ev, time.Now()))
	account.publish("11111111-2222-4333-8444-555555555555", "airflow dag.load_orders", "FLOW.PUBLIC.ORDERS")
	account.publish("11111111-2222-4333-8444-555555555555", "FLOW.RAW.EVENTS", "FLOW.PUBLIC.ORDERS")
	account.publish(ev.stamp, "estuary/published-by "+testTask, "FLOW.PUBLIC.my orders")

	have, err = s.published(ctx)
	require.NoError(t, err)
	orders := datasetID{Namespace: "snowflake://ab12345", Name: `FLOW.PUBLIC.ORDERS`}
	quoted := datasetID{Namespace: "snowflake://ab12345", Name: `FLOW.PUBLIC."my orders"`}
	require.Equal(t, map[string]publishedTarget{
		s.key(orders): {target: orders, stamp: ev.stamp},
		s.key(quoted): {target: quoted, stamp: ev.stamp},
	}, have)
	// However the catalog spells the table, it is the same one.
	require.Equal(t, s.key(orders), s.key(ev.target))
	require.Equal(t, s.key(quoted), s.key(datasetID{Namespace: "snowflake://ab12345", Name: `flow.public."my orders"`}))
	require.NotEqual(t, s.key(quoted), s.key(datasetID{Namespace: "snowflake://ab12345", Name: `flow.public.MY_ORDERS`}))
	// And it is spelled one way to whoever reads a status or a log line: the
	// way Snowflake lists it. A dataset that is not one of the account's
	// tables keeps its name.
	require.Equal(t, "FLOW.PUBLIC.ORDERS", s.show(ev.target))
	require.Equal(t, "FLOW.PUBLIC.ORDERS", s.show(orders))
	require.Equal(t, `FLOW.PUBLIC."my orders"`, s.show(quoted))
	require.Equal(t, "flow.public.orders", s.show(datasetID{Namespace: "postgres://db:5432", Name: "flow.public.orders"}))

	held, err := s.held(ctx, []datasetID{orders, quoted})
	require.NoError(t, err)
	var got []string
	for _, h := range held[s.key(orders)] {
		got = append(got, fmt.Sprintf("%s owned=%t anchor=%t", h.Source, h.owned, h.anchor))
		require.Equal(t, orders, h.Target)
	}
	sort.Strings(got)
	require.Equal(t, []string{
		"airflow dag.load_orders owned=false anchor=false",
		"estuary acmeCo/prod/orders owned=true anchor=false",
		"estuary/published-by acmeCo/ops/lineage owned=true anchor=true",
		"snowflake://ab12345 FLOW.RAW.EVENTS owned=false anchor=false",
	}, got)
	require.Len(t, held[s.key(quoted)], 1)
	require.Equal(t, []string{"READ published by " + testTask, "SEND FLOW.PUBLIC.ORDERS", "READ published by " + testTask,
		"READ held into FLOW.PUBLIC.ORDERS, FLOW.PUBLIC.my orders"}, account.take(true), "both tables were read in one statement")

	// A missing table rejects the batch. The engine retries each target alone.
	account.drop("FLOW.PUBLIC.my orders")
	_, err = s.held(ctx, []datasetID{orders, quoted})
	var rejected rejectedError
	require.ErrorAs(t, err, &rejected)
	require.True(t, rejected.unresolved)
	held, err = s.held(ctx, []datasetID{orders})
	require.NoError(t, err)
	require.Len(t, held[s.key(orders)], 4)
	held, err = s.held(ctx, []datasetID{quoted})
	require.NoError(t, err)
	require.NotContains(t, held, s.key(quoted))

	// A table with nothing into it is found, and empty.
	held, err = s.held(ctx, []datasetID{{Namespace: "snowflake://ab12345", Name: "flow.raw.events"}})
	require.NoError(t, err)
	require.Equal(t, map[string][]heldEdge{s.key(datasetID{Namespace: "snowflake://ab12345", Name: "FLOW.RAW.EVENTS"}): {}}, held)
}

func TestSnowflakeClassifiesStatements(t *testing.T) {
	ctx := context.Background()
	orders := []datasetID{{Namespace: "snowflake://ab12345", Name: "flow.public.orders"}}

	s := testSink(t, snowflakeError(422, "391920", "Unable to run the command. You must specify the warehouse to use by either setting the warehouse field in the body of the request or by setting the DEFAULT_NAMESPACE property for the current user."))
	_, err := s.published(ctx)
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "default warehouse")

	// Not seen from the sandbox, whose role can read lineage. Refused the read
	// of its own node, the role is refused. Refused the read of some tables,
	// it may only be those tables.
	s = testSink(t, snowflakeState(422, "003001", "42501", "SQL access control error: Insufficient privileges to operate on function 'GET_LINEAGE'"))
	_, err = s.published(ctx)
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "VIEW LINEAGE")
	_, err = s.held(ctx, orders)
	require.ErrorAs(t, err, &rejectedError{})
	require.NotErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "VIEW LINEAGE")

	s = testSink(t, snowflakeError(401, "390144", "JWT token is invalid."))
	_, err = s.published(ctx)
	require.ErrorAs(t, err, &accountError{})

	// A table that is not there is left out of what is held.
	s = testSink(t, snowflakeError(422, "002003", "SQL compilation error: Table 'FLOW.PUBLIC.ORDERS' does not exist or not authorized."))
	held, err := s.held(ctx, orders)
	require.NoError(t, err)
	require.Empty(t, held)
	// The read of the task's own node names no table, so the same answer
	// there is not a task with nothing published.
	_, err = s.published(ctx)
	var rejected rejectedError
	require.ErrorAs(t, err, &rejected)
	require.True(t, rejected.unresolved)

	// A node nothing has been published from does not exist. For the task's
	// own node, that is a task that has published nothing.
	s = testSink(t, snowflakeState(422, "000005", "XX000", "External node not found: name='acmeCo/ops/lineage', namespace='estuary/published-by'."))
	have, err := s.published(ctx)
	require.NoError(t, err)
	require.Empty(t, have)

	s = testSink(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	_, err = s.published(ctx)
	var throttled throttledError
	require.ErrorAs(t, err, &throttled)
	require.Equal(t, 7*time.Second, throttled.after)

	// Anything else is worth another try.
	s = testSink(t, snowflakeError(422, "000603", "SQL execution internal error"))
	_, err = s.published(ctx)
	require.Error(t, err)
	require.False(t, settled(err))
	require.NotErrorAs(t, err, &accountError{})
}

// A statement that outlasts the request is answered with its handle, and a
// result too large for one answer comes in parts.
func TestSnowflakeFollowsASlowOrLargeResult(t *testing.T) {
	var requests []string
	row := func(table string) string {
		return fmt.Sprintf(`[null,"FLOW","PUBLIC",%q,"5f0c9b1e-7a43-8d21-9e6b-0c1d2e3f4a5b"]`, table)
	}
	s := testSink(t, func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		w.Header().Set("Content-Type", "application/json")
		switch len(requests) {
		case 1, 2:
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"code":"333334","message":"Asynchronous execution in progress.","statementHandle":"handle-1"}`)
		case 3:
			fmt.Fprintf(w, `{"statementHandle":"handle-1","data":[%s],"resultSetMetaData":{"partitionInfo":[{},{},{}]}}`, row("A"))
		case 4:
			fmt.Fprintf(w, `{"data":[%s]}`, row("B"))
		default:
			fmt.Fprintf(w, `{"data":[%s]}`, row("C"))
		}
	})

	have, err := s.published(context.Background())
	require.NoError(t, err)
	require.Len(t, have, 3)
	require.Equal(t, []string{
		"POST /api/v2/statements",
		"GET /api/v2/statements/handle-1",
		"GET /api/v2/statements/handle-1",
		"GET /api/v2/statements/handle-1?partition=1",
		"GET /api/v2/statements/handle-1?partition=2",
	}, requests)
}

func TestSnowflakeDisplaysOnlyItsOwnAccount(t *testing.T) {
	cfg := snowflakeConfigForTest()
	cfg.Host, cfg.Account = "xy12345.us-east-2.aws.snowflakecomputing.com", "XY12345"
	s, err := newSnowflakeSink(cfg, testTask)
	require.NoError(t, err)

	event := func(in, out datasetID) lineageEvent {
		var ev lineageEvent
		ev.Inputs = []dataset{newDataset(in, nil)}
		ev.Outputs = []dataset{newDataset(out, nil)}
		return ev
	}
	collection := datasetID{Namespace: "estuary", Name: "acmeCo/prod/orders"}
	postgres := datasetID{Namespace: "postgres://db:5432", Name: "shop.public.orders"}
	table := func(account string) datasetID {
		return datasetID{Namespace: "snowflake://" + account, Name: "DB.S.T"}
	}

	require.True(t, s.displays(event(collection, table("xy12345.us-east-2.aws"))), "named by the configured host")
	require.True(t, s.displays(event(collection, table("xy12345"))), "named by the configured account")
	// A locator is unique only within its region.
	require.False(t, s.displays(event(collection, table("xy12345.eu-west-1.aws"))), "the same locator in another region is another account")
	require.False(t, s.displays(event(collection, table("other-account"))))
	// Stored against the edge cap, and never rendered.
	require.False(t, s.displays(event(collection, postgres)), "names no Snowflake object")
	// A table of this account as a source is rendered from that table.
	require.True(t, s.displays(event(table("xy12345"), postgres)))
	// Snowflake would attach another account's table to a same-named one here.
	require.False(t, s.displays(event(table("xy12345"), table("other-account"))))
}

// A materialize-snowflake spec carries a host and, by default, no account.
func TestSnowflakeRenderKeepsWhatItDisplays(t *testing.T) {
	s := newTestSink(t, testTask)

	elsewhere := snowflakeMaterialization(ordersBinding("orders", 0))
	elsewhere["config"].(map[string]any)["config"].(map[string]any)["host"] = "other-account.snowflakecomputing.com"

	rendered := s.render(graphOf(map[string]*catalogSpec{
		"acmeCo/prod/to-sf":    specFrom(t, "materialization", "b1", snowflakeMaterialization(ordersBinding("orders", 0))),
		"acmeCo/prod/to-other": specFrom(t, "materialization", "b1", elsewhere),
		"acmeCo/prod/to-pg": specFrom(t, "materialization", "b1", map[string]any{
			"config": map[string]any{
				"image":  "ghcr.io/estuary/materialize-postgres:v1",
				"config": map[string]any{"address": "db:5432", "database": "flow", "schema": "public"},
			},
			"bindings": []any{ordersBinding("orders", 0)},
		}),
	}, true))

	events := rendered.events
	require.Equal(t, 2, rendered.withheld)
	// One materialization does write to this account, so the one that writes
	// to another is taken at its word: nothing is kept on its behalf.
	require.Empty(t, rendered.keep)
	// The note is about the table someone may expect to see here, and names
	// both accounts. A table in Postgres is nobody's surprise.
	require.Equal(t, "1 table is materialized to Snowflake account `other-account`, and this task's destination is account `ab12345` (host `ab12345.snowflakecomputing.com`), so its lineage is not published. "+
		"If that is the same account under another name, set the destination's host to `other-account.snowflakecomputing.com`, the host those Snowflake materializations use.", rendered.note)
	require.Len(t, events, 1)
	require.Equal(t, "acmeCo/prod/to-sf:flow.public.orders", events[0].key)
	require.Equal(t, "COMPLETE", events[0].EventType)
	require.Equal(t, "snowflake://ab12345", events[0].Outputs[0].Namespace)
}

// A wrong host answers with a page of HTML. The error carries what it says,
// and none of its markup.
func TestSnowflakeErrorsAreShort(t *testing.T) {
	page := `<!DOCTYPE html><html><head><meta charset="utf-8"><title>404 Not Found</title><style>body{font:14px sans-serif}` +
		strings.Repeat(".x{margin:0}", 200) + `</style></head><body><h1>Not Found</h1><p>The requested URL was not found.</p></body></html>`
	s := testSink(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, page)
	})
	err := s.send(context.Background(), testEvent(t), time.Now())
	require.ErrorAs(t, err, &accountError{})
	require.ErrorContains(t, err, "HTTP 404: 404 Not Found")
	require.ErrorContains(t, err, "Snowflake host ab12345.snowflakecomputing.com does not serve the external lineage API: check the destination's host")
	require.NotContains(t, err.Error(), "<")
	require.Less(t, len(err.Error()), 400)

	// A request that could not be made names the host, and none of the URL.
	gone := httptest.NewServer(http.NotFoundHandler())
	useSnowflakeServer(t, gone)
	gone.Close()
	err = newTestSink(t, testTask).send(context.Background(), testEvent(t), time.Now())
	require.ErrorContains(t, err, "calling "+strings.TrimPrefix(gone.URL, "http://")+": ")
	require.NotContains(t, err.Error(), "external-lineage")
	require.NotContains(t, err.Error(), "http://")

	require.Equal(t, "404 Not Found", plainSnippet(page))
	// A page cut off before its title closes, and one with no title at all.
	require.Equal(t, "Bad Gateway upstream timed out &", plainSnippet("<html><body><h1>Bad Gateway</h1>upstream timed out &amp; <a hre"))
	require.Equal(t, "bad gateway", plainSnippet("bad gateway\n"))
	require.Len(t, []rune(plainSnippet(strings.Repeat("é", 500))), 201)
}
