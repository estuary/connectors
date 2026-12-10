package common

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMemoryBudgetBoundsHolders(t *testing.T) {
	b := NewMemoryBudget(100)

	var held, peak atomic.Int64
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			release, err := b.Acquire(context.Background(), 30)
			require.NoError(t, err)
			defer release()

			now := held.Add(30)
			for {
				p := peak.Load()
				if now <= p || peak.CompareAndSwap(p, now) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			held.Add(-30)
		})
	}
	wg.Wait()

	require.LessOrEqual(t, peak.Load(), int64(90))
}

func TestMemoryBudgetReleasedOnError(t *testing.T) {
	b := NewMemoryBudget(10)

	work := func() error {
		release, err := b.Acquire(context.Background(), 10)
		if err != nil {
			return err
		}
		defer release()
		return errors.New("upload failed")
	}
	require.Error(t, work())

	// Releasing twice must not free more than was taken.
	release, err := b.Acquire(context.Background(), 10)
	require.NoError(t, err)
	release()
	release()
	require.False(t, b.sem.TryAcquire(11))
	require.True(t, b.sem.TryAcquire(10))
}

func TestMemoryBudgetCancellation(t *testing.T) {
	b := NewMemoryBudget(10)

	release, err := b.Acquire(context.Background(), 10)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() {
		_, err := b.Acquire(ctx, 5)
		done <- err
	}()
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	// The cancelled waiter took nothing.
	release()
	require.True(t, b.sem.TryAcquire(10))
}

func TestMemoryBudgetOversizedRequestRunsAlone(t *testing.T) {
	b := NewMemoryBudget(10)

	small, err := b.Acquire(context.Background(), 4)
	require.NoError(t, err)

	got := make(chan func())
	go func() {
		release, err := b.Acquire(context.Background(), 1000)
		require.NoError(t, err)
		got <- release
	}()

	select {
	case <-got:
		t.Fatal("oversized request ran alongside another holder")
	case <-time.After(20 * time.Millisecond):
	}

	small()
	big := <-got
	require.False(t, b.sem.TryAcquire(1))
	big()
	require.True(t, b.sem.TryAcquire(10))
}
