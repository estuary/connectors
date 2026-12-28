package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/estuary/connectors/go/retry"
	"github.com/stretchr/testify/require"
)

// withFastRetries shortens fetchPolicy's waits for the length of a test.
func withFastRetries(t *testing.T) {
	var policy, retryAfter = fetchPolicy, maxRetryAfter
	fetchPolicy.InitialBackoff = time.Millisecond
	fetchPolicy.MaxBackoff = 5 * time.Millisecond
	fetchPolicy.Jitter = 0
	maxRetryAfter = 5 * time.Millisecond
	t.Cleanup(func() { fetchPolicy, maxRetryAfter = policy, retryAfter })
}

// serveStatuses responds to each request with the next of codes, and with the
// last of them once they run out. It counts the requests it served.
func serveStatuses(t *testing.T, codes ...int) (*httptest.Server, *atomic.Int32) {
	var hits atomic.Int32
	var server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n = int(hits.Add(1)) - 1
		var code = codes[min(n, len(codes)-1)]
		if code == http.StatusOK {
			fmt.Fprint(w, "a,b\n1,2\n")
			return
		}
		w.Header().Set("Retry-After", "120")
		http.Error(w, "try again later", code)
	}))
	t.Cleanup(server.Close)
	return server, &hits
}

func TestFetchRetriesServerErrors(t *testing.T) {
	withFastRetries(t)
	fetchPolicy.MaxBackoff = time.Millisecond
	maxRetryAfter = 50 * time.Millisecond
	var server, hits = serveStatuses(t, http.StatusServiceUnavailable, http.StatusOK)

	var start = time.Now()
	var _, resp, err = doHttpRequest(context.Background(), &config{URL: server.URL})
	require.NoError(t, err)
	defer resp.Body.Close()
	// The 503's Retry-After of 120s is honoured, capped at maxRetryAfter.
	require.GreaterOrEqual(t, time.Since(start), maxRetryAfter)

	var body, readErr = io.ReadAll(resp.Body)
	require.NoError(t, readErr)
	require.Equal(t, "a,b\n1,2\n", string(body))
	require.Equal(t, int32(2), hits.Load())
}

func TestFetchRetriesTooManyRequests(t *testing.T) {
	withFastRetries(t)
	var server, hits = serveStatuses(t, http.StatusTooManyRequests, http.StatusOK)

	var _, resp, err = doHttpRequest(context.Background(), &config{URL: server.URL})
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, int32(2), hits.Load())
}

func TestFetchGivesUpWithTheLastError(t *testing.T) {
	withFastRetries(t)
	var server, hits = serveStatuses(t, http.StatusServiceUnavailable)

	var _, _, err = doHttpRequest(context.Background(), &config{URL: server.URL})
	require.EqualError(t, err, "HTTP request failed with status 503 Service Unavailable: try again later\n")
	require.Equal(t, int32(fetchPolicy.MaxAttempts), hits.Load())
}

func TestFetchDoesNotRetryClientErrors(t *testing.T) {
	withFastRetries(t)
	var server, hits = serveStatuses(t, http.StatusNotFound, http.StatusOK)

	var _, _, err = doHttpRequest(context.Background(), &config{URL: server.URL})
	require.EqualError(t, err, "HTTP request failed with status 404 Not Found: try again later\n")
	require.Equal(t, int32(1), hits.Load())
}

func TestFetchRetriesConnectionErrors(t *testing.T) {
	withFastRetries(t)
	var server = httptest.NewServer(http.NotFoundHandler())
	var url = server.URL
	server.Close()

	var _, _, err = doHttpRequest(context.Background(), &config{URL: url})
	require.ErrorContains(t, err, "could not GET "+url)
}

func TestFetchStopsWaitingWhenCancelled(t *testing.T) {
	withFastRetries(t)
	fetchPolicy.InitialBackoff = time.Hour
	fetchPolicy.MaxBackoff = time.Hour
	fetchPolicy.MaxElapsed = 2 * time.Hour
	var server, hits = serveStatuses(t, http.StatusBadGateway)

	var ctx, cancel = context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)

	var _, _, err = doHttpRequest(ctx, &config{URL: server.URL})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int32(1), hits.Load())
}

func TestFetchUntrustedCertificateFailsAtOnce(t *testing.T) {
	// Real waits: a retried certificate error would take seconds.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	var start = time.Now()
	_, _, err := doHttpRequest(context.Background(), &config{URL: srv.URL})
	require.Error(t, err)
	require.Equal(t, retry.Fatal, classifyFetchError(err), "error: %v", err)
	require.Less(t, time.Since(start), 2*time.Second)
}
