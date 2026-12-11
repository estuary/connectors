package materialize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

// evaluationEvents returns activated BindingEvents, and a function counting
// the evaluations of loads they have logged as started and as finished.
func evaluationEvents(t *testing.T) (*BindingEvents, func() (started, finished int)) {
	var hook = new(logtest.Hook)
	var prev = log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	log.AddHook(hook)
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(prev) })

	var be = NewBindingEvents()
	be.activate(loggerAtLevel{lvl: log.InfoLevel})
	return be, func() (started, finished int) {
		for _, entry := range hook.AllEntries() {
			switch entry.Message {
			case "started evaluating loads":
				started++
			case "finished evaluating loads":
				finished++
			}
		}
		return started, finished
	}
}

func TestEvaluateLoadsConcurrently(t *testing.T) {
	var it = &LoadIterator{ctx: context.Background()}
	var doc = json.RawMessage(`{"a":1}`)
	var discard = func(int, json.RawMessage) error { return nil }

	var requireSignals = func(t *testing.T, signals func() (int, int), wantStarted, wantFinished int) {
		t.Helper()
		var started, finished = signals()
		require.Equal(t, wantStarted, started, "started evaluating loads")
		require.Equal(t, wantFinished, finished, "finished evaluating loads")
	}

	t.Run("documents of concurrent loads", func(t *testing.T) {
		const limit, docsPerLoad = 3, 100
		var be, signals = evaluationEvents(t)
		var loads = []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}

		var counts = make(map[int]int) // Written by loaded alone.
		var sending, running atomic.Int32
		var atLimit = make(chan struct{})
		var reachedLimit = sync.OnceFunc(func() { close(atLimit) })

		var err = EvaluateLoadsConcurrently(it, be, limit, loads, func(binding int, got json.RawMessage) error {
			defer sending.Add(-1)
			if sending.Add(1) != 1 {
				return errors.New("loaded was called concurrently")
			} else if string(got) != string(doc) {
				return fmt.Errorf("loaded got document %s", got)
			}
			counts[binding]++
			return nil
		}, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
			defer running.Add(-1)
			if n := running.Add(1); n > limit {
				return fmt.Errorf("%d loads ran at once", n)
			} else if n == limit {
				reachedLimit()
			}
			// No load proceeds until as many as the limit run at once.
			select {
			case <-atLimit:
			case <-time.After(10 * time.Second):
				return errors.New("loads did not run at once")
			}
			for range docsPerLoad {
				if err := loaded(binding, doc); err != nil {
					return err
				}
			}
			return nil
		})
		require.NoError(t, err)
		require.Len(t, counts, len(loads))
		for _, binding := range loads {
			require.Equal(t, docsPerLoad, counts[binding], "binding %d", binding)
		}
		requireSignals(t, signals, 1, 1)
	})

	t.Run("error of loaded is the one returned", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var errLoaded = errors.New("loaded failed")

		var err = EvaluateLoadsConcurrently(it, be, 2, []int{0, 1, 2}, func(int, json.RawMessage) error {
			return errLoaded
		}, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
			for {
				if err := loaded(binding, doc); err != nil {
					return fmt.Errorf("load %d: %w", binding, err)
				}
			}
		})
		require.Equal(t, errLoaded, err)
		requireSignals(t, signals, 1, 1)
	})

	t.Run("error of a load cancels the others", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var errLoad = errors.New("load failed")
		var ran atomic.Int32
		var otherRunning = make(chan struct{})

		// Loads 2 and 3 wait for one of the two slots when load 0 fails.
		var err = EvaluateLoadsConcurrently(it, be, 2, []int{0, 1, 2, 3}, discard, func(ctx context.Context, binding int, _ func(int, json.RawMessage) error) error {
			ran.Add(1)
			switch binding {
			case 0:
				<-otherRunning
				return errLoad
			case 1:
				close(otherRunning)
			}
			<-ctx.Done()
			return ctx.Err()
		})
		require.Equal(t, errLoad, err)
		require.EqualValues(t, 2, ran.Load())
		requireSignals(t, signals, 1, 1)
	})

	t.Run("finishes evaluating with the last load's first document", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var firstPassed = make(chan struct{})
		var requireFinished = func(want int) error {
			if started, finished := signals(); started != 1 || finished != want {
				return fmt.Errorf("started %d and finished %d evaluations, want 1 and %d", started, finished, want)
			}
			return nil
		}

		var err = EvaluateLoadsConcurrently(it, be, 2, []int{0, 1}, discard, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
			if binding == 0 {
				defer close(firstPassed)
				if err := loaded(binding, doc); err != nil {
					return err
				}
				return requireFinished(0)
			}
			<-firstPassed
			for range 2 {
				if err := loaded(binding, doc); err != nil {
					return err
				} else if err := requireFinished(1); err != nil {
					return err
				}
			}
			return nil
		})
		require.NoError(t, err)
		requireSignals(t, signals, 1, 1)
	})

	t.Run("load without documents", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var err = EvaluateLoadsConcurrently(it, be, 2, []int{0, 1}, discard, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
			if binding == 0 {
				return nil
			}
			return loaded(binding, doc)
		})
		require.NoError(t, err)
		requireSignals(t, signals, 1, 1)
	})

	t.Run("waits for the prior transaction to be acknowledged", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var be, signals = evaluationEvents(t)
			var acknowledged = make(chan struct{})
			var it = &LoadIterator{ctx: t.Context(), awaitDoneCh: acknowledged}
			var ran atomic.Int32
			var done = make(chan error, 1)
			go func() {
				done <- EvaluateLoadsConcurrently(it, be, 2, []int{0, 1}, discard, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
					ran.Add(1)
					return loaded(binding, doc)
				})
			}()

			synctest.Wait()
			require.EqualValues(t, 0, ran.Load())
			requireSignals(t, signals, 0, 0)

			close(acknowledged)
			require.NoError(t, <-done)
			require.EqualValues(t, 2, ran.Load())
			requireSignals(t, signals, 1, 1)
		})
	})

	t.Run("limit of zero runs one load at a time", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var running, ran atomic.Int32
		var done = make(chan error, 1)
		go func() {
			done <- EvaluateLoadsConcurrently(it, be, 0, []int{0, 1, 2}, discard, func(ctx context.Context, binding int, loaded func(int, json.RawMessage) error) error {
				defer running.Add(-1)
				if n := running.Add(1); n > 1 {
					return fmt.Errorf("%d loads ran at once", n)
				}
				ran.Add(1)
				return loaded(binding, doc)
			})
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "the loads did not run")
		}
		require.EqualValues(t, 3, ran.Load())
		requireSignals(t, signals, 1, 1)
	})

	t.Run("no loads", func(t *testing.T) {
		var be, signals = evaluationEvents(t)
		var err = EvaluateLoadsConcurrently(it, be, 2, nil, discard, func(context.Context, int, func(int, json.RawMessage) error) error {
			return errors.New("ran a load")
		})
		require.NoError(t, err)
		requireSignals(t, signals, 0, 0)
	})
}
