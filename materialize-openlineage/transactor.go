package main

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
)

// transactor connects the engine to the materialization protocol.
//
// The task has no bindings, so the runtime never sends it a document, and no
// transaction ever runs. After the Acknowledge that follows Open, the protocol
// waits in Load for a document that will not come. The engine does all of its
// work on its own timer, and keeps no connector state.
type transactor struct {
	engine *engine

	start sync.Once
	stop  context.CancelFunc
	done  chan struct{}
}

func newTransactor(e *engine) *transactor {
	return &transactor{engine: e, done: make(chan struct{})}
}

// failTask ends the process with the error the engine stopped for, which is
// how a task with no transactions fails. A connector can otherwise only return
// an error from a call the runtime's loop is making, and while the task is
// idle that loop is blocked reading a message that will not come. It is the
// handler the shared main function ends with. A variable so that tests can see
// the error instead.
var failTask = cerrors.HandleFinalError

// UnmarshalState ignores whatever the runtime has stored. The connector reads
// what it has published from the destination.
func (t *transactor) UnmarshalState(json.RawMessage) error { return nil }

func (t *transactor) RecoverCheckpoint(ctx context.Context, spec pf.MaterializationSpec, rangeSpec pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}

// Load waits for the runtime's next transaction. There are no bindings to
// load for.
func (t *transactor) Load(it *m.LoadIterator, _ func(int, json.RawMessage) error) error {
	for it.Next() {
	}
	return it.Err()
}

func (t *transactor) Flush(context.Context, map[int]time.Time) error { return nil }

// Store drains the iterator. With no bindings it holds nothing, and there is
// nothing to commit.
func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	for it.Next(false) {
	}
	return nil, nil
}

// Acknowledge sets the engine going, on the first call. It returns no state.
func (t *transactor) Acknowledge(ctx context.Context, _ []json.RawMessage, _ []string) (*pf.ConnectorState, error) {
	t.start.Do(func() {
		ctx, t.stop = context.WithCancel(ctx)
		go func() {
			defer close(t.done)
			if err := t.engine.run(ctx); err != nil {
				failTask(err)
			}
		}()
	})
	return nil, nil
}

// Destroy stops the engine and waits for it. It can run before the first
// Acknowledge, in which case the engine never started.
func (t *transactor) Destroy() {
	t.start.Do(func() { close(t.done) })
	if t.stop != nil {
		t.stop()
	}
	<-t.done
}
