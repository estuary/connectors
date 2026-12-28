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

	mssqldb "github.com/microsoft/go-mssqldb"
	"github.com/stretchr/testify/require"
)

func TestIsTransientError(t *testing.T) {
	var connReset = &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: &os.SyscallError{Syscall: "read", Err: syscall.ECONNRESET},
	}

	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"connection reset", fmt.Errorf("error querying database maximum LSN: %w", connReset), true},
		{"bare ECONNRESET", syscall.ECONNRESET, true},
		{"broken pipe", fmt.Errorf("write: %w", syscall.EPIPE), true},
		{"EOF", fmt.Errorf("error executing query: %w", io.EOF), true},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},
		{"bad conn", fmt.Errorf("wrapped: %w", driver.ErrBadConn), true},
		{"net timeout", &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}, true},
		{"azure database unavailable", mssqldb.Error{Number: 40613, Message: "Database is not currently available"}, true},
		{"azure service error", fmt.Errorf("error executing query: %w", mssqldb.Error{Number: 40197}), true},
		{"azure busy", mssqldb.Error{Number: 40501}, true},
		{"azure resources", mssqldb.Error{Number: 49918}, true},
		{"permission denied", mssqldb.Error{Number: 229, Message: "The SELECT permission was denied"}, false},
		{"syntax error", mssqldb.Error{Number: 102, Message: "Incorrect syntax"}, false},
		{"invalid object", mssqldb.Error{Number: 208, Message: "Invalid object name"}, false},
		{"login failed", mssqldb.Error{Number: 18456}, false},
		{"context canceled", fmt.Errorf("query: %w", context.Canceled), false},
		{"deadline exceeded", context.DeadlineExceeded, false},
		{"plain error", errors.New("no maximum CDC LSN, agent process may not be running"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, isTransientError(tc.err))
		})
	}
}

func withRetryDelays(t *testing.T, delays ...time.Duration) {
	t.Helper()
	var saved = transientRetryDelays
	transientRetryDelays = delays
	t.Cleanup(func() { transientRetryDelays = saved })
}

func TestRetryTransient(t *testing.T) {
	withRetryDelays(t, time.Millisecond, time.Millisecond, time.Millisecond)
	var ctx = context.Background()

	t.Run("succeeds after transient failures", func(t *testing.T) {
		var calls int
		got, err := retryTransient(ctx, "test", func() (int, error) {
			calls++
			if calls < 3 {
				return 0, fmt.Errorf("query: %w", syscall.ECONNRESET)
			}
			return 42, nil
		})
		require.NoError(t, err)
		require.Equal(t, 42, got)
		require.Equal(t, 3, calls)
	})

	t.Run("gives up after all attempts", func(t *testing.T) {
		var calls int
		_, err := retryTransient(ctx, "test", func() (int, error) {
			calls++
			return 0, io.EOF
		})
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 4, calls)
	})

	t.Run("does not retry permanent errors", func(t *testing.T) {
		var calls int
		_, err := retryTransient(ctx, "test", func() (int, error) {
			calls++
			return 0, mssqldb.Error{Number: 229, Message: "permission denied"}
		})
		require.Error(t, err)
		require.Equal(t, 1, calls)
	})

	t.Run("stops when the context is cancelled while waiting", func(t *testing.T) {
		withRetryDelays(t, time.Hour)
		var ctx, cancel = context.WithCancel(context.Background())
		var calls int
		var start = time.Now()
		_, err := retryTransient(ctx, "test", func() (int, error) {
			calls++
			time.AfterFunc(10*time.Millisecond, cancel)
			return 0, io.EOF
		})
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, 1, calls)
		require.Less(t, time.Since(start), time.Minute)
	})

	t.Run("retryIf stops once its predicate says so", func(t *testing.T) {
		// Models pollTable: a transient failure after a row has been emitted must not be retried.
		var emitted bool
		var calls int
		_, err := retryIf(ctx, "test", func(err error) bool { return !emitted && isTransientError(err) }, func() (struct{}, error) {
			calls++
			if calls == 2 {
				emitted = true
			}
			return struct{}{}, syscall.ECONNRESET
		})
		require.ErrorIs(t, err, syscall.ECONNRESET)
		require.Equal(t, 2, calls)
	})
}
