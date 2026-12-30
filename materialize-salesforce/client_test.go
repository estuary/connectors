package connector

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func reply(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
}

func testClient(t *testing.T, transport roundTripFunc) *client {
	t.Helper()
	cfg, err := parseConfig([]byte(testConfig), nil)
	require.NoError(t, err)
	cfg.Advanced.RequestsPerSecond = 100000
	c := newClient(cfg, transport)
	c.running = true
	return c
}

const expired = `[{"errorCode":"INVALID_SESSION_ID","message":"sensitive data"}]`

func TestSessionRenewal(t *testing.T) {
	for _, override := range []bool{true, false} {
		t.Run(fmt.Sprintf("override=%t", override), func(t *testing.T) {
			var grants, gets int
			c := testClient(t, func(req *http.Request) (*http.Response, error) {
				if override {
					require.Equal(t, "http://factory-salesforce:8000", req.URL.Scheme+"://"+req.Host)
				} else {
					require.Equal(t, "https", req.URL.Scheme)
				}
				if req.URL.Path == tokenPath {
					grants++
					require.Equal(t, "POST", req.Method)
					require.Empty(t, req.Header.Get("Authorization"))
					if !override {
						require.Equal(t, "example--dev.sandbox.my.salesforce.com", req.Host)
					}
					require.Equal(t, "application/x-www-form-urlencoded", req.Header.Get("Content-Type"))
					require.NoError(t, req.ParseForm())
					require.Equal(t, url.Values{"grant_type": {"client_credentials"}, "client_id": {"example"}, "client_secret": {"made-up+value&only"}}, req.PostForm)
					return reply(200, fmt.Sprintf(`{"access_token":"token-%d","instance_url":"https://app%d.my.salesforce.com","token_type":"Bearer"}`, grants, grants))
				}
				gets++
				require.Equal(t, "GET", req.Method)
				require.Equal(t, "/services/data/", req.URL.Path)
				require.Equal(t, fmt.Sprintf("Bearer token-%d", grants), req.Header.Get("Authorization"))
				if !override {
					require.Equal(t, fmt.Sprintf("app%d.my.salesforce.com", grants), req.Host)
				}
				if gets == 1 {
					return reply(401, expired)
				}
				return reply(200, `[{"version":"62.0"}]`)
			})
			if !override {
				c.cfg.Advanced.Endpoint = ""
				c.cfg.MyDomain = "example--dev.sandbox.my.salesforce.com"
			}
			var versions []map[string]string
			require.NoError(t, c.api(t.Context(), "GET", "/services/data/", nil, &versions))
			require.Equal(t, 2, grants)
			require.Equal(t, 2, gets)
			require.Equal(t, "62.0", versions[0]["version"])
		})
	}
}

func TestConcurrentRenewal(t *testing.T) {
	var count atomic.Int32
	c := testClient(t, func(req *http.Request) (*http.Response, error) {
		return reply(200, fmt.Sprintf(`{"access_token":"token-%d"}`, count.Add(1)))
	})
	old, err := c.login(t.Context(), newRetryBudget(), nil)
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			s, err := c.login(t.Context(), newRetryBudget(), old)
			if err != nil || s.token != "token-2" {
				t.Error("renewal did not return the shared session")
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 2, count.Load())
}

func TestInvalidInstance(t *testing.T) {
	for _, origin := range []string{
		"http://example.my.salesforce.com", "https://example.my.salesforce.com:443",
		"https://example.my.salesforce.com/path", "https://example.my.salesforce.com?x",
		"https://someone@example.my.salesforce.com", "https://example.my.salesforce.com.invalid",
		"https://badmy.salesforce.com", "https://.my.salesforce.com", "",
	} {
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			require.Equal(t, tokenPath, req.URL.Path)
			return reply(200, fmt.Sprintf(`{"access_token":"private","instance_url":%q}`, origin))
		})
		c.cfg.Advanced.Endpoint = ""
		c.cfg.MyDomain = "example.my.salesforce.com"
		_, err := c.login(t.Context(), newRetryBudget(), nil)
		require.ErrorContains(t, err, "instance_url", origin)
		require.NotContains(t, err.Error(), "private")
	}
}

func TestRejectedRequests(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
		calls  int
	}{
		{"second 401", 401, expired, "401", 4},
		{"other 401", 401, `[{"errorCode":"OTHER"}]`, "401", 2},
		{"redirect", 307, "", "307", 2},
		{"permission", 403, `[{"errorCode":"API_DISABLED_FOR_ORG","message":"sensitive data"}]`, "permissions", 2},
		{"trailing JSON", 200, `[{"version":"62.0"}] {}`, "invalid JSON", 2},
		{"truncated", 200, `[{"version":`, "invalid JSON", 2},
		{"missing version", 200, `[{"version":"63.0"}]`, "62.0", 2},
		{"malformed version", 200, `[{"version":62}]`, "invalid JSON", 2},
		{"oversize", 400, strings.Repeat("x", maxResponseBytes+1), "exceeds", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, closed int
			c := testClient(t, func(req *http.Request) (*http.Response, error) {
				calls++
				require.LessOrEqual(t, calls, tc.calls)
				status, body := tc.status, tc.body
				if req.URL.Path == tokenPath {
					status, body = 200, `{"access_token":"private-token","instance_url":"https://unused.invalid"}`
				}
				resp, err := reply(status, body)
				resp.Body = &countClose{resp.Body, &closed}
				resp.Header.Set("Location", "https://elsewhere.invalid/")
				return resp, err
			})
			err := c.checkPrerequisites(t.Context())
			require.ErrorContains(t, err, tc.want)
			require.Equal(t, tc.calls, calls)
			require.Equal(t, tc.calls, closed)
			for _, s := range []string{"sensitive data", "private-token", "made-up", "unused.invalid"} {
				require.NotContains(t, err.Error(), s)
			}
		})
	}
}

func TestLoginAdvice(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   []string
	}{
		{404, "<html>private</html>", []string{"my_domain", "advanced.endpoint"}},
		{404, `[{"errorCode":"NOT_FOUND","message":"private"}]`, []string{"my_domain", "advanced.endpoint"}},
		{405, `[{"errorCode":"PRIVATE_CODE","message":"private"}]`, []string{"Check", "API access", "PRIVATE_CODE"}},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			var calls int
			d := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, tokenPath, req.URL.Path)
				return reply(tc.status, tc.body)
			})}
			_, err := d.Validate(t.Context(), validateRequest(testSpec()))
			require.Equal(t, 1, calls)
			require.ErrorContains(t, err, fmt.Sprintf("HTTP %d", tc.status))
			for _, want := range tc.want {
				require.ErrorContains(t, err, want)
			}
			for _, secret := range []string{"private", "made-up", "factory-salesforce"} {
				require.NotContains(t, err.Error(), secret)
			}
		})
	}
}

func TestUnusableGrant(t *testing.T) {
	for _, body := range []string{`{}`, `{"access_token":" "}`, `{"access_token":"private","token_type":"Basic"}`} {
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			require.Equal(t, tokenPath, req.URL.Path)
			return reply(200, body)
		})
		_, err := c.login(t.Context(), newRetryBudget(), nil)
		for _, want := range []string{"bearer token", "client credentials", "my_domain", "advanced.endpoint"} {
			require.ErrorContains(t, err, want)
		}
		require.NotContains(t, err.Error(), "private")
	}
}

func refuseHTTP2Stream(conn *tls.Conn) error {
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return err
	}
	if string(preface) != http2.ClientPreface {
		return fmt.Errorf("invalid HTTP/2 preface")
	}
	f := http2.NewFramer(conn, conn)
	if err := f.WriteSettings(); err != nil {
		return err
	}
	for {
		frame, err := f.ReadFrame()
		if err != nil {
			return err
		}
		if end, ok := frame.(interface{ StreamEnded() bool }); ok && end.StreamEnded() {
			if frame.Header().StreamID != 1 {
				return fmt.Errorf("transport retried a refused HTTP/2 stream")
			}
			if err := f.WriteRSTStream(1, http2.ErrCodeRefusedStream); err != nil {
				return err
			}
		}
	}
}

func TestWriteTransport(t *testing.T) {
	policy := requestRetry
	t.Cleanup(func() { requestRetry = policy })
	requestRetry.InitialBackoff, requestRetry.MaxBackoff = 25*time.Millisecond, 25*time.Millisecond
	cfg, err := parseConfig([]byte(testConfig), nil)
	require.NoError(t, err)
	cfg.Advanced.RequestsPerSecond = 100
	c := newClient(cfg, nil)
	defer c.http.CloseIdleConnections()

	var attempts []time.Time
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PATCH" || r.Proto != "HTTP/1.1" {
			t.Errorf("unexpected %s over %s", r.Method, r.Proto)
		}
		attempts = append(attempts, time.Now())
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	server.TLS = &tls.Config{NextProtos: []string{"h2", "http/1.1"}}
	server.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
		"h2": func(_ *http.Server, conn *tls.Conn, _ http.Handler) {
			defer conn.Close()
			if err := refuseHTTP2Stream(conn); err != nil {
				t.Error(err)
			}
		},
	}
	server.StartTLS()
	tr := c.http.Transport.(*http.Transport)
	if tr.TLSClientConfig == nil {
		tr.TLSClientConfig = new(tls.Config)
	}
	tr.TLSClientConfig.RootCAs = server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	c.current = &session{instance: server.URL, token: "mock"}
	c.running = true
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = c.api(ctx, "PATCH", collectionsPath, []byte(`{"records":[]}`), &[]result{})
	server.Close()
	require.ErrorContains(t, err, "503")
	require.Len(t, attempts, 5)
	for i := 1; i < len(attempts); i++ {
		require.GreaterOrEqual(t, attempts[i].Sub(attempts[i-1]), 10*time.Millisecond)
	}
}

func TestResponseReuse(t *testing.T) {
	var dials atomic.Int32
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		dials.Add(1)
		conn, server := net.Pipe()
		go func() {
			defer server.Close()
			reader := bufio.NewReader(server)
			for {
				req, err := http.ReadRequest(reader)
				if err != nil {
					return
				}
				if err := req.Body.Close(); err != nil {
					t.Error(err)
					return
				}
				status, body := 200, `{"access_token":"mock"}`
				switch req.URL.Path {
				case tokenPath:
				case apiPath + "/first":
					body = `{"Name":"first"}`
				case apiPath + "/second":
					body = `{"Phone":"second"}`
				default:
					status, body = 400, `[{"errorCode":"INVALID_FIELD"}]`
				}
				if _, err := fmt.Fprintf(server, "HTTP/1.1 %d %s\r\nContent-Length: %d\r\n\r\n%s", status, http.StatusText(status), len(body), body); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		return conn, nil
	}}
	defer transport.CloseIdleConnections()
	var closed int
	c := testClient(t, func(req *http.Request) (*http.Response, error) {
		res, err := transport.RoundTrip(req)
		if err == nil {
			res.Body = &countClose{res.Body, &closed}
		}
		return res, err
	})
	for range 2 {
		require.ErrorContains(t, c.checkPrerequisites(t.Context()), "HTTP 400")
	}
	require.Equal(t, 3, closed)
	require.EqualValues(t, 1, dials.Load())
	for _, tc := range []struct{ path, field string }{{"first", "Name"}, {"second", "Phone"}} {
		var got record
		require.NoError(t, c.api(t.Context(), "GET", apiPath+"/"+tc.path, nil, &got))
		require.Equal(t, record{tc.field: tc.path}, got)
	}
	require.Equal(t, 5, closed)
	require.EqualValues(t, 1, dials.Load())
}

func TestRegionalMyDomain(t *testing.T) {
	const domain = "example.eu.my.salesforce.com"
	c := testClient(t, func(req *http.Request) (*http.Response, error) {
		require.Equal(t, "https", req.URL.Scheme)
		if req.URL.Path == tokenPath {
			require.Equal(t, domain, req.Host)
			return reply(200, `{"access_token":"mock","instance_url":"https://instance.eu.my.salesforce.com"}`)
		}
		require.Equal(t, "instance.eu.my.salesforce.com", req.Host)
		return reply(200, "[]")
	})
	c.cfg.Advanced.Endpoint = ""
	c.cfg.MyDomain = domain
	require.NoError(t, c.cfg.Validate())
	require.NoError(t, c.api(t.Context(), "GET", "/services/data/", nil, &[]object{}))
}
