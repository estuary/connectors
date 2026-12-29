package materialize

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// EvaluateLoadsConcurrently waits for the prior transaction to be
// acknowledged, so that loads read what it committed, and then runs load for
// each of loads, at most limit at a time and at least one. The first error
// cancels the rest.
//
// The loaded it hands to load is safe for concurrent use: one goroutine passes
// the documents on to the transactor's loaded, and a call returns once that
// goroutine has taken its document. An error of the transactor's loaded is
// returned ahead of those it causes in the loads. load must not modify
// a document's bytes after passing it, because the transactor's loaded
// may not have consumed them yet.
//
// It reports the evaluation of loads as started, and as finished once every
// load has passed its first document or has returned.
func EvaluateLoadsConcurrently[T any](
	it *LoadIterator,
	be *BindingEvents,
	limit int,
	loads []T,
	loaded func(binding int, doc json.RawMessage) error,
	load func(ctx context.Context, load T, loaded func(binding int, doc json.RawMessage) error) error,
) error {
	it.WaitForAcknowledged()
	if len(loads) == 0 {
		return nil
	}

	type loadedDoc struct {
		binding int
		doc     json.RawMessage
	}
	var sendCtx, cancel = context.WithCancel(it.Context())
	defer cancel()
	var docs = make(chan loadedDoc)
	var sendErr = make(chan error, 1)
	go func() {
		var err error
		for doc := range docs {
			if err = loaded(doc.binding, doc.doc); err != nil {
				cancel()
				break
			}
		}
		sendErr <- err
	}()

	be.StartedEvaluatingLoads()
	var evaluating atomic.Int32
	evaluating.Store(int32(len(loads)))

	var group, groupCtx = errgroup.WithContext(sendCtx)
	group.SetLimit(max(limit, 1))
	for _, l := range loads {
		group.Go(func() error {
			var evaluated = sync.OnceFunc(func() {
				if evaluating.Add(-1) == 0 {
					be.FinishedEvaluatingLoads()
				}
			})
			defer evaluated()

			// A load that didn't start before a failure doesn't run.
			if err := groupCtx.Err(); err != nil {
				return err
			}
			return load(groupCtx, l, func(binding int, doc json.RawMessage) error {
				evaluated()
				select {
				case docs <- loadedDoc{binding: binding, doc: doc}:
					return nil
				case <-groupCtx.Done():
					return groupCtx.Err()
				}
			})
		})
	}

	var loadErr = group.Wait()
	close(docs)
	// A failure of loaded cancels the loads, so it's the cause of their error.
	if err := <-sendErr; err != nil {
		return err
	}
	return loadErr
}
