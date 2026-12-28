package main

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	log "github.com/sirupsen/logrus"
)

// connectRetryPolicy controls how a capture retries a failed connection when it
// starts. Network blips such as a reset TLS handshake are common enough that
// failing the task on the first one raises alerts for problems which go away on
// their own a few seconds later.
type connectRetryPolicy struct {
	Budget       time.Duration // No retry is started once it would begin more than this long after the first attempt.
	InitialDelay time.Duration
	MaxDelay     time.Duration

	// Overridable for tests.
	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error
}

var defaultConnectRetryPolicy = connectRetryPolicy{
	Budget:       2 * time.Minute,
	InitialDelay: 2 * time.Second,
	MaxDelay:     30 * time.Second,
}

func sleepContext(ctx context.Context, d time.Duration) error {
	var t = time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// retryConnect runs attempt until it succeeds, fails with an error which
// isTransientConnectError doesn't accept, or the policy's budget runs out. It
// returns the last attempt's error.
func retryConnect(ctx context.Context, policy connectRetryPolicy, attempt func(ctx context.Context) error) error {
	var now, sleep = policy.now, policy.sleep
	if now == nil {
		now = time.Now
	}
	if sleep == nil {
		sleep = sleepContext
	}

	var start = now()
	var delay = policy.InitialDelay
	for attemptNum := 1; ; attemptNum++ {
		var err = attempt(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || !isTransientConnectError(err) {
			return err
		}
		if now().Add(delay).Sub(start) > policy.Budget {
			log.WithFields(log.Fields{
				"attempt": attemptNum,
				"err":     err,
			}).Warn("database connection failed and retry budget is exhausted")
			return err
		}
		log.WithFields(log.Fields{
			"attempt": attemptNum,
			"delay":   delay.String(),
			"err":     err,
		}).Warn("database connection failed with a transient error, retrying")
		if sleepErr := sleep(ctx, delay); sleepErr != nil {
			return err
		}
		delay = min(delay*2, policy.MaxDelay)
	}
}

// transientConnectErrorCodes are the MySQL server error codes with which a
// connection attempt can fail while the server is temporarily unable to take it,
// so that connecting again shortly afterwards may succeed.
var transientConnectErrorCodes = map[uint16]bool{
	mysql.ER_CON_COUNT_ERROR:           true, // 1040: Too many connections
	mysql.ER_OUT_OF_RESOURCES:          true, // 1041: Out of memory
	mysql.ER_SERVER_SHUTDOWN:           true, // 1053: Server shutdown in progress
	mysql.ER_CANT_CREATE_THREAD:        true, // 1135: Can't create a new thread
	mysql.ER_TOO_MANY_USER_CONNECTIONS: true, // 1203: The user has exceeded max_user_connections, which can include connections of the task's previous run that haven't closed yet
}

// isTransientConnectError reports whether a failure to connect is likely to go
// away by itself, so that connecting again shortly afterwards may succeed. Any
// error reported by the server is definitive unless its code says the server is
// temporarily unable to take the connection, so access denied (1045), an unknown
// database (1049) or a missing privilege still fails on the first attempt.
func isTransientConnectError(err error) bool {
	if err == nil {
		return false
	}
	if myErr, ok := errors.AsType[*mysql.MyError](err); ok {
		return transientConnectErrorCodes[myErr.Code]
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	// go-mysql reports a failure to read or write a packet, such as during the
	// handshake, as ErrBadConn with the underlying error only in its message.
	if errors.Is(err, mysql.ErrBadConn) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	for _, errno := range []syscall.Errno{
		syscall.ECONNRESET,
		syscall.ECONNREFUSED,
		syscall.ECONNABORTED,
		syscall.ETIMEDOUT,
		syscall.EPIPE,
		syscall.EHOSTUNREACH,
		syscall.ENETUNREACH,
		syscall.ENETDOWN,
	} {
		if errors.Is(err, errno) {
			return true
		}
	}
	if dnsErr, ok := errors.AsType[*net.DNSError](err); ok {
		// A host which doesn't exist won't start existing a few seconds later.
		return dnsErr.IsTimeout || dnsErr.IsTemporary
	}
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return true
	}
	if _, ok := errors.AsType[*net.OpError](err); ok {
		// Any other failure to dial, read or write the socket, such as a TLS
		// handshake cut off by a reset connection.
		return true
	}
	return false
}
