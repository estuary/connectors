package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/estuary/connectors/sqlcapture"
	mssqldb "github.com/microsoft/go-mssqldb"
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
		{"connection reset", reset, true},
		{"wrapped connection reset", fmt.Errorf("unable to open tcp connection with host 'db:1433': %w", reset), true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, true},
		{"eof", fmt.Errorf("prelogin: %w", io.EOF), true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"bad conn", driver.ErrBadConn, true},
		{"i/o timeout", &net.OpError{Op: "read", Net: "tcp", Err: connectTimeoutErr{}}, true},
		{"dns timeout", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "timeout", Name: "db", IsTimeout: true}}, true},
		{"dns no such host", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "db", IsNotFound: true}}, false},
		{"tls handshake reset", errors.New("TLS Handshake failed: read tcp 10.0.0.1:5000->10.0.0.2:1433: read: connection reset by peer"), true},
		{"tls handshake eof", errors.New("TLS Handshake failed: EOF"), true},
		{"tls handshake bad certificate", errors.New("TLS Handshake failed: tls: failed to verify certificate: x509: certificate signed by unknown authority"), false},
		{"canceled", fmt.Errorf("connect: %w", context.Canceled), false},
		{"login failed", mssqldb.Error{Number: 18456, Message: "Login failed for user 'flow_capture'."}, false},
		{"cannot open database", mssqldb.Error{Number: 4060, Message: "Cannot open database \"x\" requested by the login."}, false},
		{"cannot open user default database", mssqldb.Error{Number: 4063}, false},
		{"permission denied", mssqldb.Error{Number: 229}, false},
		{"azure database unavailable", mssqldb.Error{Number: 40613}, true},
		{"azure service error", mssqldb.Error{Number: 40197}, true},
		{"azure service busy", mssqldb.Error{Number: 40501}, true},
		{"azure not enough resources", mssqldb.Error{Number: 49918}, true},
		{"wrapped azure error", fmt.Errorf("login error: %w", mssqldb.Error{Number: 40613}), true},
		{"server error alongside a reset", errors.Join(reset, mssqldb.Error{Number: 18456}), false},
		{"unrelated error", errors.New("unsupported 'auth_type' \"foo\""), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isTransientConnectError(tc.err))
		})
	}
}

type connectTimeoutErr struct{}

func (connectTimeoutErr) Error() string   { return "i/o timeout" }
func (connectTimeoutErr) Timeout() bool   { return true }
func (connectTimeoutErr) Temporary() bool { return true }

// fakeConnectClock lets the retry loop run without real delays.
type fakeConnectClock struct {
	now    time.Time
	sleeps []time.Duration
}

func (c *fakeConnectClock) policy() connectRetryPolicy {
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

var errConnectReset = fmt.Errorf("unable to open tcp connection: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})

func TestRetryConnectSucceedsAfterTransientFailures(t *testing.T) {
	var clock = &fakeConnectClock{now: time.Unix(0, 0)}
	var attempts int
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		if attempts < 3 {
			return errConnectReset
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 3, attempts)
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second}, clock.sleeps)
}

func TestRetryConnectDoesNotRetryDefinitiveErrors(t *testing.T) {
	var clock = &fakeConnectClock{now: time.Unix(0, 0)}
	var attempts int
	var loginFailed = mssqldb.Error{Number: 18456}
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		return loginFailed
	})
	require.Equal(t, loginFailed, err)
	require.Equal(t, 1, attempts)
	require.Empty(t, clock.sleeps)
}

func TestRetryConnectGivesUpAfterBudget(t *testing.T) {
	var clock = &fakeConnectClock{now: time.Unix(0, 0)}
	var attempts int
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		clock.now = clock.now.Add(time.Second) // Each attempt takes a little time too.
		return errConnectReset
	})
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}, clock.sleeps)
	require.Equal(t, 7, attempts)
	require.LessOrEqual(t, clock.now.Sub(time.Unix(0, 0)), defaultConnectRetryPolicy.Budget)
}

func TestRetryConnectStopsWhenContextCanceled(t *testing.T) {
	var clock = &fakeConnectClock{now: time.Unix(0, 0)}
	var ctx, cancel = context.WithCancel(context.Background())
	var attempts int
	var err = retryConnect(ctx, clock.policy(), func(context.Context) error {
		attempts++
		cancel()
		return errConnectReset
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
	var err = retryConnect(ctx, policy, func(context.Context) error { return errConnectReset })
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.Less(t, time.Since(start), 10*time.Second)
}

// resettingListener accepts TCP connections and immediately resets them, like a
// server or proxy which drops connections during the prelogin or TLS handshake.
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
func testConnectDatabase(address string, clock *fakeConnectClock) *sqlserverDatabase {
	var cfg = &Config{
		Address:  address,
		User:     "flow_capture",
		Database: "test",
		Credentials: &CredentialsConfig{
			AuthType:           UserPassword,
			UserPasswordConfig: UserPasswordConfig{Password: "secret"},
		},
	}
	cfg.SetDefaults()
	var policy = clock.policy()
	return &sqlserverDatabase{config: cfg, connectRetryPolicy: &policy}
}

func TestConnectRetriesOnlyAtCaptureStartup(t *testing.T) {
	t.Run("validate and discover fail on the first attempt", func(t *testing.T) {
		var clock = &fakeConnectClock{now: time.Unix(0, 0)}
		var err = testConnectDatabase(resettingListener(t), clock).connect(context.Background())
		require.Error(t, err)
		require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
		require.Empty(t, clock.sleeps)
	})
	t.Run("capture startup retries until the budget runs out", func(t *testing.T) {
		var clock = &fakeConnectClock{now: time.Unix(0, 0)}
		var err = testConnectDatabase(resettingListener(t), clock).connect(sqlcapture.WithCaptureStartup(context.Background()))
		require.Error(t, err)
		require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
		require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}, clock.sleeps)
	})
}
