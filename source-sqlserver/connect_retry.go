package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"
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

// azureTransientConnectErrorNumbers are the SQL Server error numbers which Azure
// SQL documents as transient, meaning connecting again shortly should succeed:
//
//   - 40613: Database is not currently available.
//   - 40197: The service encountered an error processing your request.
//   - 40501: The service is currently busy.
//   - 49918: Not enough resources to process the request.
var azureTransientConnectErrorNumbers = map[int32]bool{
	40613: true,
	40197: true,
	40501: true,
	49918: true,
}

// tlsHandshakeTransientMessages are the parts of a TLS handshake failure's message
// which show that the connection broke, rather than that the certificate or the
// TLS settings were rejected. go-mssqldb formats the handshake's error into its
// own with %v, so the underlying error can't be inspected with errors.Is.
var tlsHandshakeTransientMessages = []string{
	"connection reset by peer",
	"broken pipe",
	"i/o timeout",
	"EOF",
}

// isTransientConnectError reports whether a failure to connect is likely to go
// away by itself, so that connecting again shortly afterwards may succeed. Any
// error reported by the server is definitive unless it's one of Azure SQL's
// transient error numbers, so a failed login (18456), a database which can't be
// opened (4060, 4063) or a missing permission still fails on the first attempt.
func isTransientConnectError(err error) bool {
	if err == nil {
		return false
	}
	if sqlErr, ok := errors.AsType[mssqldb.Error](err); ok {
		return azureTransientConnectErrorNumbers[sqlErr.Number]
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) {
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
		// Any other failure to dial, read or write the socket.
		return true
	}
	if msg := err.Error(); strings.Contains(msg, "TLS Handshake failed") {
		for _, part := range tlsHandshakeTransientMessages {
			if strings.Contains(msg, part) {
				return true
			}
		}
	}
	return false
}
