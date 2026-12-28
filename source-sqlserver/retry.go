package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	mssqldb "github.com/microsoft/go-mssqldb"
	log "github.com/sirupsen/logrus"
)

// transientRetryDelays are the waits between attempts of a query that failed with a
// transient error. Its length plus one is the total number of attempts. It's a variable
// so that tests can shorten it.
var transientRetryDelays = []time.Duration{1 * time.Second, 3 * time.Second, 10 * time.Second}

// azureTransientErrorNumbers are the SQL Server error numbers which Azure SQL documents
// as transient, meaning the same request should succeed if it is tried again shortly:
//
//   - 40613: Database is not currently available.
//   - 40197: The service encountered an error processing your request.
//   - 40501: The service is currently busy.
//   - 49918: Not enough resources to process the request.
var azureTransientErrorNumbers = map[int32]bool{
	40613: true,
	40197: true,
	40501: true,
	49918: true,
}

// isTransientError reports whether an error looks like a dropped connection or a
// transient server-side condition, such that trying the same read-only query again
// on a fresh connection is expected to succeed.
//
// This is deliberately conservative: permission errors, syntax errors, missing objects
// and other SQL errors are not retried, and neither is context cancellation.
func isTransientError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, driver.ErrBadConn) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	if _, ok := errors.AsType[net.Error](err); ok {
		return true
	}
	if sqlErr, ok := errors.AsType[mssqldb.Error](err); ok && azureTransientErrorNumbers[sqlErr.Number] {
		return true
	}
	return false
}

// retryTransient runs fn, and runs it again if it fails with a transient error, waiting
// for each of `transientRetryDelays` in turn between attempts. It gives up and returns the
// latest error when fn fails with a non-transient error, when the attempts run out, or when
// the context is cancelled.
//
// Only use it for operations which are safe to repeat, such as read-only queries whose
// results haven't been emitted anywhere yet.
func retryTransient[T any](ctx context.Context, desc string, fn func() (T, error)) (T, error) {
	return retryIf(ctx, desc, isTransientError, fn)
}

// retryIf is like retryTransient, but it retries the errors for which shouldRetry returns true.
func retryIf[T any](ctx context.Context, desc string, shouldRetry func(error) bool, fn func() (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		var result, err = fn()
		if err == nil || !shouldRetry(err) || attempt >= len(transientRetryDelays) || ctx.Err() != nil {
			return result, err
		}

		var delay = transientRetryDelays[attempt]
		log.WithFields(log.Fields{
			"operation": desc,
			"attempt":   attempt + 1,
			"delay":     delay.String(),
			"err":       err,
		}).Warn("transient error, will retry")

		var timer = time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			var zero T
			return zero, fmt.Errorf("%w (retry interrupted: %w)", err, ctx.Err())
		case <-timer.C:
		}
	}
}
