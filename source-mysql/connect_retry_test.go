package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	"github.com/estuary/connectors/sqlcapture"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/require"
)

func TestIsTransientConnectError(t *testing.T) {
	var reset = &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
	var accessDenied = &mysql.MyError{Code: mysql.ER_ACCESS_DENIED_ERROR, Message: "Access denied for user 'flow_capture'"}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"connection reset", reset, true},
		{"connection refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, true},
		{"handshake bad conn", fmt.Errorf("readInitialHandshake: %w", mysql.ErrBadConn), true},
		{"eof", fmt.Errorf("handshake: %w", io.EOF), true},
		{"unexpected eof", io.ErrUnexpectedEOF, true},
		{"i/o timeout", &net.OpError{Op: "read", Net: "tcp", Err: connectTimeoutErr{}}, true},
		{"dns timeout", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "timeout", Name: "db", IsTimeout: true}}, true},
		{"dns no such host", &net.OpError{Op: "dial", Err: &net.DNSError{Err: "no such host", Name: "db", IsNotFound: true}}, false},
		{"canceled", fmt.Errorf("connect: %w", context.Canceled), false},
		{"access denied", accessDenied, false},
		{"access denied user error", cerrors.NewUserError(accessDenied, "incorrect username or password"), false},
		{"unknown database", &mysql.MyError{Code: mysql.ER_BAD_DB_ERROR}, false},
		{"database access denied", &mysql.MyError{Code: mysql.ER_DBACCESS_DENIED_ERROR}, false},
		{"host blocked", &mysql.MyError{Code: mysql.ER_HOST_IS_BLOCKED}, false},
		{"host not privileged", &mysql.MyError{Code: mysql.ER_HOST_NOT_PRIVILEGED}, false},
		{"secure transport required", &mysql.MyError{Code: mysqlErrorCodeSecureTransportRequired}, false},
		{"too many connections", &mysql.MyError{Code: mysql.ER_CON_COUNT_ERROR}, true},
		{"too many user connections", &mysql.MyError{Code: mysql.ER_TOO_MANY_USER_CONNECTIONS}, true},
		{"server shutting down", &mysql.MyError{Code: mysql.ER_SERVER_SHUTDOWN}, true},
		{"out of resources", &mysql.MyError{Code: mysql.ER_OUT_OF_RESOURCES}, true},
		{"can't create thread", &mysql.MyError{Code: mysql.ER_CANT_CREATE_THREAD}, true},
		{"failed with and without TLS, both resets", fmt.Errorf("failed both with TLS (%w) and without TLS (%w)", reset, reset), true},
		{"server error alongside a reset", fmt.Errorf("failed both with TLS (%w) and without TLS (%w)", reset, accessDenied), false},
		{"tls unsupported", errors.New("the server does not support TLS required by the client"), false},
		{"unrelated error", errors.New("x509: certificate signed by unknown authority"), false},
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

var errConnectReset = fmt.Errorf("unable to connect: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})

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
	var accessDenied = &mysql.MyError{Code: mysql.ER_ACCESS_DENIED_ERROR}
	var err = retryConnect(context.Background(), clock.policy(), func(context.Context) error {
		attempts++
		return accessDenied
	})
	require.ErrorIs(t, err, accessDenied)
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

// fakeListener accepts TCP connections and hands each to handle, then closes it.
func fakeListener(t *testing.T, handle func(net.Conn)) string {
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
			handle(conn)
			conn.Close()
		}
	}()
	return ln.Addr().String()
}

// resetConnection resets the connection as soon as it's accepted, like a server
// or proxy which drops connections during the handshake.
func resetConnection(conn net.Conn) {
	if tcp, ok := conn.(*net.TCPConn); ok {
		tcp.SetLinger(0) // Send a RST rather than a FIN.
	}
}

// sendErrorPacket answers the connection with a MySQL error packet in place of
// the initial handshake, as a server does when it refuses a connection with, for
// instance, "Too many connections".
func sendErrorPacket(code uint16, message string) func(net.Conn) {
	return func(conn net.Conn) {
		var payload = []byte{mysql.ERR_HEADER, 0, 0}
		binary.LittleEndian.PutUint16(payload[1:], code)
		payload = append(payload, message...)
		var header = []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), 0}
		conn.Write(append(header, payload...))
	}
}

// testConnectDatabase returns a database pointed at address whose retry policy
// records its sleeps instead of waiting.
func testConnectDatabase(address, sslMode string, clock *fakeConnectClock) *mysqlDatabase {
	var cfg = &Config{
		Address: address,
		User:    "flow_capture",
		Credentials: &CredentialsConfig{
			AuthType:           UserPassword,
			UserPasswordConfig: UserPasswordConfig{Password: "secret"},
		},
	}
	cfg.Advanced.SSLMode = sslMode
	var policy = clock.policy()
	return &mysqlDatabase{config: cfg, connectRetryPolicy: &policy}
}

var allRetrySleeps = []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}

func TestConnectRetriesOnlyAtCaptureStartup(t *testing.T) {
	for _, sslMode := range []string{"disabled", "preferred"} {
		t.Run("reset/"+sslMode, func(t *testing.T) {
			t.Run("validate and discover fail on the first attempt", func(t *testing.T) {
				var clock = &fakeConnectClock{now: time.Unix(0, 0)}
				var err = testConnectDatabase(fakeListener(t, resetConnection), sslMode, clock).connect(context.Background())
				require.Error(t, err)
				require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
				require.Empty(t, clock.sleeps)
			})
			t.Run("capture startup retries until the budget runs out", func(t *testing.T) {
				var clock = &fakeConnectClock{now: time.Unix(0, 0)}
				var err = testConnectDatabase(fakeListener(t, resetConnection), sslMode, clock).connect(sqlcapture.WithCaptureStartup(context.Background()))
				require.Error(t, err)
				require.True(t, isTransientConnectError(err), "a real reset should classify as transient: %v", err)
				require.Equal(t, allRetrySleeps, clock.sleeps)
			})
		})
	}

	t.Run("too many connections is retried at capture startup", func(t *testing.T) {
		var clock = &fakeConnectClock{now: time.Unix(0, 0)}
		var addr = fakeListener(t, sendErrorPacket(mysql.ER_CON_COUNT_ERROR, "Too many connections"))
		var err = testConnectDatabase(addr, "disabled", clock).connect(sqlcapture.WithCaptureStartup(context.Background()))
		var myErr, ok = errors.AsType[*mysql.MyError](err)
		require.True(t, ok, "expected a server error: %v", err)
		require.Equal(t, uint16(mysql.ER_CON_COUNT_ERROR), myErr.Code)
		require.Equal(t, allRetrySleeps, clock.sleeps)
	})

	t.Run("access denied fails on the first attempt at capture startup", func(t *testing.T) {
		var clock = &fakeConnectClock{now: time.Unix(0, 0)}
		var addr = fakeListener(t, sendErrorPacket(mysql.ER_ACCESS_DENIED_ERROR, "Access denied for user 'flow_capture'"))
		var err = testConnectDatabase(addr, "disabled", clock).connect(sqlcapture.WithCaptureStartup(context.Background()))
		var myErr, ok = errors.AsType[*mysql.MyError](err)
		require.True(t, ok, "expected a server error: %v", err)
		require.Equal(t, uint16(mysql.ER_ACCESS_DENIED_ERROR), myErr.Code)
		require.Empty(t, clock.sleeps)
	})
}
