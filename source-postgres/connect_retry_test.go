package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/estuary/connectors/sqlcapture"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestIsTransientConnectError(t *testing.T) {
	var reset = &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"tls handshake reset", fmt.Errorf("tls error: %w", reset), true},
		{"connection reset", reset, true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, true},
		{"eof", fmt.Errorf("receive message failed: %w", io.EOF), true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"i/o timeout", &net.OpError{Op: "read", Net: "tcp", Err: timeoutErr{}}, true},
		{"dns timeout", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "timeout", Name: "db", IsTimeout: true}}, true},
		{"dns no such host", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "db", IsNotFound: true}}, false},
		{"canceled", fmt.Errorf("connect: %w", context.Canceled), false},
		{"bad password", &pgconn.PgError{Code: "28P01"}, false},
		{"invalid authorization", &pgconn.PgError{Code: "28000"}, false},
		{"missing database", &pgconn.PgError{Code: "3D000"}, false},
		{"insufficient privilege", &pgconn.PgError{Code: "42501"}, false},
		{"server starting up", &pgconn.PgError{Code: "57P03"}, true},
		{"too many connections", &pgconn.PgError{Code: "53300"}, true},
		{"connection exception", &pgconn.PgError{Code: "08006"}, true},
		{"server error alongside a reset", errors.Join(reset, &pgconn.PgError{Code: "28P01"}), false},
		{"unrelated error", errors.New("x509: certificate signed by unknown authority"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isTransientConnectError(tc.err))
		})
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

// fakeClock lets the retry loop run without real delays.
type fakeClock struct {
	now    time.Time
	sleeps []time.Duration
}

func (c *fakeClock) policy() connectRetryPolicy {
	var p = defaultConnectRetryPolicy
	p.now = func() time.Time { return c.now }
	p.sleep = func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.sleeps = append(c.sleeps, d)
		c.now = c.now.Add(d)
		return nil
	}
	return p
}

var errReset = fmt.Errorf("tls error: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})

func TestRetryConnectSucceedsAfterTransientFailures(t *testing.T) {
	var clock = &fakeClock{now: time.Unix(0, 0)}
	var attempts int
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errReset
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, attempts)
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second}, clock.sleeps)
}

func TestRetryConnectDoesNotRetryDefinitiveErrors(t *testing.T) {
	var clock = &fakeClock{now: time.Unix(0, 0)}
	var attempts int
	var badPassword = &pgconn.PgError{Code: "28P01"}
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		return badPassword
	})
	require.ErrorIs(t, err, badPassword)
	require.Equal(t, 1, attempts)
	require.Empty(t, clock.sleeps)
}

func TestRetryConnectGivesUpAfterBudget(t *testing.T) {
	var clock = &fakeClock{now: time.Unix(0, 0)}
	var attempts int
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		clock.now = clock.now.Add(time.Second) // Each attempt takes a little time too.
		return errReset
	})
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}, clock.sleeps)
	require.Equal(t, 7, attempts)
	require.LessOrEqual(t, clock.now.Sub(time.Unix(0, 0)), defaultConnectRetryPolicy.Budget)
}

func TestRetryConnectStopsWhenContextCanceled(t *testing.T) {
	var clock = &fakeClock{now: time.Unix(0, 0)}
	var ctx, cancel = context.WithCancel(context.Background())
	var attempts int
	var err = retryConnect(ctx, clock.policy(), func(context.Context) error {
		attempts++
		cancel()
		return errReset
	})
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Equal(t, 1, attempts)
	require.Empty(t, clock.sleeps)
}

func TestRetryConnectRealSleepHonorsCancellation(t *testing.T) {
	var ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var policy = connectRetryPolicy{Budget: time.Hour, InitialDelay: time.Hour, MaxDelay: time.Hour}
	var start = time.Now()
	var err = retryConnect(ctx, policy, func(context.Context) error { return errReset })
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Less(t, time.Since(start), 10*time.Second)
}

// resettingListener accepts TCP connections and immediately resets them, like a
// server or proxy which drops connections during the TLS handshake.
func resettingListener(t *testing.T) string {
	t.Helper()
	var ln, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			var conn, err = ln.Accept()
			if err != nil {
				return
			}
			if tcp, ok := conn.(*net.TCPConn); ok {
				tcp.SetLinger(0) // Send a RST rather than a FIN.
			}
			conn.Close()
		}
	}()
	return ln.Addr().String()
}

// testConnectDatabase returns a database pointed at address whose retry policy
// records its sleeps instead of waiting.
func testConnectDatabase(address string, clock *fakeClock) *postgresDatabase {
	var cfg = &Config{
		Address:  address,
		User:     "flow_capture",
		Password: "secret",
		Database: "postgres",
	}
	cfg.Advanced.SSLMode = "disable"
	var policy = clock.policy()
	return &postgresDatabase{config: cfg, connectRetryPolicy: &policy}
}

func TestConnectRetriesOnlyAtCaptureStartup(t *testing.T) {
	t.Run("validate and discover fail on the first attempt", func(t *testing.T) {
		var clock = &fakeClock{now: time.Unix(0, 0)}
		var err = testConnectDatabase(resettingListener(t), clock).connect(context.Background())
		require.Error(t, err)
		require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
		require.Empty(t, clock.sleeps)
	})
	t.Run("capture startup retries until the budget runs out", func(t *testing.T) {
		var clock = &fakeClock{now: time.Unix(0, 0)}
		var err = testConnectDatabase(resettingListener(t), clock).connect(sqlcapture.WithCaptureStartup(context.Background()))
		require.Error(t, err)
		// Depending on timing the reset surfaces as ECONNRESET or EPIPE.
		require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
		require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}, clock.sleeps)
	})
}
