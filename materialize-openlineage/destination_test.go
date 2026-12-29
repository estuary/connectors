package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fastLimits keeps the shape of the real schedule and none of its waiting.
func fastLimits() deliveryLimits {
	return deliveryLimits{
		concurrency: 4,
		attempts:    3,
		backoff:     func(int) time.Duration { return time.Millisecond },
		maxThrottle: 50 * time.Millisecond,
		outageAfter: 3,
		budget:      5 * time.Second,
	}
}

func TestDeliverRetriesTransientFailures(t *testing.T) {
	logged := captureWarnings(t)
	var tries atomic.Int32
	batch := deliver(context.Background(), fastLimits(), "the test destination", []func(context.Context) error{
		func(context.Context) error {
			if tries.Add(1) < 3 {
				return errors.New("HTTP 503")
			}
			return nil
		},
	})
	require.Equal(t, []callResult{{attempted: true}}, batch.results)
	require.EqualValues(t, 3, tries.Load())
	require.False(t, batch.outage)
	// Each retry is said, with what failed and when the next try is.
	require.Equal(t, []string{
		"A request to the test destination failed and is tried again in 1ms: HTTP 503.",
		"A request to the test destination failed and is tried again in 1ms: HTTP 503.",
	}, logged())
}

// A rejection is the destination's final word on one event, and says nothing
// about the next.
func TestDeliverDoesNotRetryARejection(t *testing.T) {
	var tries atomic.Int32
	rejected := rejectedError{err: errors.New("HTTP 400")}
	calls := make([]func(context.Context) error, 6)
	for i := range calls {
		calls[i] = func(context.Context) error {
			tries.Add(1)
			return rejected
		}
	}
	batch := deliver(context.Background(), fastLimits(), "the test destination", calls)
	require.EqualValues(t, 6, tries.Load(), "a rejection was retried")
	require.False(t, batch.outage, "rejections were read as an outage")
	for _, r := range batch.results {
		require.True(t, r.attempted)
		require.ErrorAs(t, r.err, &rejectedError{})
	}
}

// With the destination down, a batch of any size ends after a handful of calls.
func TestDeliverGivesUpWhenTheDestinationIsDown(t *testing.T) {
	var tries atomic.Int32
	calls := make([]func(context.Context) error, 500)
	for i := range calls {
		calls[i] = func(context.Context) error {
			tries.Add(1)
			return errors.New("connection refused")
		}
	}
	lim := fastLimits()
	batch := deliver(context.Background(), lim, "the test destination", calls)

	require.True(t, batch.outage)
	// The breaker trips on the third exhausted call. Calls already in flight on
	// the other workers finish their attempts.
	require.LessOrEqual(t, int(tries.Load()), (lim.outageAfter+lim.concurrency)*lim.attempts)

	var attempted int
	for _, r := range batch.results {
		if r.attempted {
			attempted++
			require.Error(t, r.err)
		}
	}
	require.Less(t, attempted, 10)
}

func TestDeliverStopsOnARefusedCredential(t *testing.T) {
	var tries atomic.Int32
	calls := make([]func(context.Context) error, 50)
	for i := range calls {
		calls[i] = func(context.Context) error {
			tries.Add(1)
			return accountError{errors.New("HTTP 401")}
		}
	}
	batch := deliver(context.Background(), fastLimits(), "the test destination", calls)
	require.ErrorAs(t, batch.account, &accountError{})
	require.LessOrEqual(t, int(tries.Load()), 4, "kept calling with credentials that were refused")
}

// A throttled call makes every worker wait, and is not a sign of an outage.
func TestDeliverHonoursRetryAfter(t *testing.T) {
	var mu sync.Mutex
	var throttledAt, nextCallAt time.Time

	calls := make([]func(context.Context) error, 8)
	for i := range calls {
		calls[i] = func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			if throttledAt.IsZero() {
				throttledAt = time.Now()
				return throttledError{err: errors.New("HTTP 429"), after: 40 * time.Millisecond}
			}
			if nextCallAt.IsZero() {
				nextCallAt = time.Now()
			}
			return nil
		}
	}
	lim := fastLimits()
	lim.concurrency = 1
	batch := deliver(context.Background(), lim, "the test destination", calls)

	require.False(t, batch.outage)
	for _, r := range batch.results {
		require.True(t, r.attempted)
		require.NoError(t, r.err)
	}
	require.GreaterOrEqual(t, nextCallAt.Sub(throttledAt), 40*time.Millisecond, "called again before Retry-After had passed")
}

func TestDeliverCapsRetryAfter(t *testing.T) {
	var tries atomic.Int32
	lim := fastLimits()
	started := time.Now()
	batch := deliver(context.Background(), lim, "the test destination", []func(context.Context) error{
		func(context.Context) error {
			tries.Add(1)
			return throttledError{err: errors.New("HTTP 429"), after: time.Hour}
		},
	})
	require.EqualValues(t, lim.attempts, tries.Load())
	require.Less(t, time.Since(started), time.Minute)
	require.False(t, batch.outage, "a destination shedding load was read as down")
	require.Error(t, batch.results[0].err)
}

// The budget bounds the batch. What it did not reach is left for next time,
// not failed.
func TestDeliverStopsAtItsBudget(t *testing.T) {
	calls := make([]func(context.Context) error, 100)
	for i := range calls {
		calls[i] = func(context.Context) error {
			time.Sleep(15 * time.Millisecond)
			return nil
		}
	}
	lim := fastLimits()
	lim.concurrency, lim.budget = 2, 60*time.Millisecond
	batch := deliver(context.Background(), lim, "the test destination", calls)

	require.True(t, batch.outOfBudget)
	require.False(t, batch.outage)
	var attempted int
	for _, r := range batch.results {
		if r.attempted {
			attempted++
			require.NoError(t, r.err)
		}
	}
	require.Greater(t, attempted, 0)
	require.Less(t, attempted, len(calls))
}

func TestDeliverBoundsConcurrency(t *testing.T) {
	var inFlight, peak atomic.Int32
	calls := make([]func(context.Context) error, 40)
	for i := range calls {
		calls[i] = func(context.Context) error {
			n := inFlight.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			inFlight.Add(-1)
			return nil
		}
	}
	lim := fastLimits()
	deliver(context.Background(), lim, "the test destination", calls)
	require.LessOrEqual(t, int(peak.Load()), lim.concurrency)
	require.Greater(t, int(peak.Load()), 1, "calls were made one at a time")
}
