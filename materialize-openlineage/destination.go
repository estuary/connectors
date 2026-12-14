package main

import (
	"context"
	"errors"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

// destination is a lineage catalog that events are published to.
//
// The connector keeps no record of what it has published. Each destination is
// its own record: it is asked what this task has published into it, and the
// engine publishes and deletes until that matches the catalog. Polling,
// reconciling, retries and failure handling are shared. Everything about how a
// catalog wants lineage expressed, how it marks lineage as one task's, and how
// it answers, belongs to its destination.
type destination interface {
	// describe names the destination in statuses, log lines and errors, the
	// way whoever configured it would know it: "Snowflake (host)".
	describe() string
	// show spells a dataset's name for a status or a log line the way the
	// destination itself shows it, whichever way the catalog spells it.
	show(d datasetID) string
	// check verifies, with calls that change nothing, that the configuration
	// can publish lineage and read it back. It returns an accountError only for
	// a definite refusal; anything else is inconclusive.
	check(ctx context.Context) error
	// render expresses a catalog's lineage as the events this destination
	// should hold. It keeps nothing: the same graph renders the same way.
	render(g *catalogGraph) rendering
	// key identifies a dataset the way the destination stores it, so that two
	// spellings of one object compare equal.
	key(d datasetID) string
	// published lists every target this task has published lineage into and
	// not since removed, by key, with the stamp of the event the destination
	// last accepted for it. It comes from the destination's own records, and
	// never includes a target only another task or tool has published into.
	published(ctx context.Context) (map[string]publishedTarget, error)
	// held lists every edge the destination holds into each target, by the
	// target's key, saying which this task published. A target it cannot find
	// is left out of the result. If one target fails the whole batch, return
	// a rejectedError so the engine can read each target separately.
	held(ctx context.Context, targets []datasetID) (map[string][]heldEdge, error)
	// send publishes one event.
	send(ctx context.Context, ev *lineageEvent, now time.Time) error
	// remove deletes one edge, and no other. It returns errNothingToRemove when
	// the destination holds no such edge.
	remove(ctx context.Context, e edge) error
}

// publishedTarget is one target the destination says this task has published
// lineage into.
type publishedTarget struct {
	// target names the dataset the way held and remove take it.
	target datasetID
	stamp  string
}

// rendering is a catalog's lineage as one destination wants it.
type rendering struct {
	// events are the events the destination should hold, one per target, each
	// with its stamp and its trial stamp.
	events []lineageEvent
	// withheld counts the events left out because the destination would not
	// show them to anyone.
	withheld int
	// note is for whoever runs the task: full sentences saying which lineage
	// they may be expecting was left out, why, and what to change. It is empty
	// when there is nothing of the kind to say.
	note string
	// keep lists targets whose lineage is to be left in place if this task
	// has published into them, though no event is rendered for them: the
	// destination suspects the catalog still means them. It maps a target's
	// key to why, in words that finish a sentence naming the tables and say
	// what to change.
	keep map[string]string
}

// heldEdge is one edge the destination holds into a target.
type heldEdge struct {
	// edge names both ends the way remove takes them.
	edge
	// owned is set when this task published the edge. Only an owned edge is
	// ever removed.
	owned bool
	// anchor is set on the edge that makes published list the target. It is
	// removed last, so that a target whose cleanup is cut short is found again.
	anchor bool
}

// Every call classifies what the destination answered:
//
//   - accountError: the credentials or their account-level grants are refused,
//     so nothing can be published until the configuration is fixed.
//   - rejectedError: this one event or edge is refused, and the rest of the
//     catalog is unaffected.
//   - throttledError: the destination asked to be called again later.
//   - anything else is transient and is retried.

// accountError fails the task until the configuration is fixed.
type accountError struct{ err error }

func (e accountError) Error() string { return e.err.Error() }
func (e accountError) Unwrap() error { return e.err }

// rejectedError marks one event the destination will not take as it stands.
type rejectedError struct {
	err error
	// unresolved is set when the event names an object the destination cannot
	// find or the credentials cannot see. That is expected for a table that has
	// not been created yet or has been dropped, and otherwise means a missing
	// grant.
	unresolved bool
}

func (e rejectedError) Error() string { return e.err.Error() }
func (e rejectedError) Unwrap() error { return e.err }

// throttledError carries how long the destination asked the caller to wait.
type throttledError struct {
	err   error
	after time.Duration
}

func (e throttledError) Error() string { return e.err.Error() }
func (e throttledError) Unwrap() error { return e.err }

// errNothingToRemove is returned by remove for an edge the destination does
// not hold, or whose target it can no longer resolve.
var errNothingToRemove = errors.New("there is no such lineage edge, or its table cannot be found")

// destinationSpec is one destination's endpoint configuration.
type destinationSpec interface {
	Validate() error
	// open returns the destination as one task sees it. owner is the task's
	// catalog name, which is what marks the lineage it publishes as its own.
	open(owner string) (destination, error)
}

type destinationKind struct {
	// name is the value of the config's `type` discriminator.
	name  string
	title string
	// description is shown beside the option in the config form.
	description string
	// spec returns an empty config to decode into and generate a schema from.
	spec func() destinationSpec
}

// destinationKinds lists every supported destination, in the order they are
// offered. The first is the default.
var destinationKinds = []destinationKind{
	{
		name:        "snowflake",
		title:       "Snowflake External Lineage",
		description: "Publish to a Snowflake account, so that each table Estuary materializes there shows its upstream collection and sources in Snowsight.",
		spec:        func() destinationSpec { return &snowflakeConfig{} },
	},
}

func lookupDestinationKind(name string) (destinationKind, bool) {
	for _, k := range destinationKinds {
		if k.name == name {
			return k, true
		}
	}
	return destinationKind{}, false
}

// deliveryLimits bound how long a batch of calls to a destination can take.
type deliveryLimits struct {
	// concurrency is the number of calls in flight at once.
	concurrency int
	// attempts is the number of tries each call gets.
	attempts int
	// backoff is the wait before a retry.
	backoff func(attempt int) time.Duration
	// maxThrottle caps how long a single Retry-After is honoured.
	maxThrottle time.Duration
	// outageAfter is the number of calls in a row that must exhaust their
	// attempts, with none succeeding in between, before the destination is
	// taken to be down and the rest of the batch is abandoned.
	outageAfter int
	// budget bounds the whole batch. Calls not started by then are left for the
	// next cycle.
	budget time.Duration
	// until, if set, is when the batch ends, in place of budget from now. A
	// caller that also cuts its calls off at that moment sets it, so that a
	// call cut off there is seen as out of time and not as having failed.
	until time.Time
}

// Variables so tests can shorten the schedule.
var defaultLimits = deliveryLimits{
	concurrency: 4,
	attempts:    3,
	backoff:     backoff,
	maxThrottle: time.Minute,
	outageAfter: 3,
	budget:      4 * time.Minute,
}

func backoff(attempt int) time.Duration {
	return min(time.Duration(1<<uint(attempt-1))*time.Second, 30*time.Second)
}

// callResult is what became of one call in a batch.
type callResult struct {
	// attempted is false for a call that was never started, because the
	// destination was down or the budget ran out.
	attempted bool
	err       error
}

// batchResult is what became of a batch.
type batchResult struct {
	results []callResult
	// account is set when the destination refused the credentials. The batch
	// stops at once, since no call can succeed.
	account error
	// outage is set when the destination looked down and the batch was
	// abandoned.
	outage bool
	// outOfBudget is set when the batch ran out of time.
	outOfBudget bool
}

// settled reports whether the destination gave a final answer for a call, so
// that trying again cannot change it.
func settled(err error) bool {
	var rejected rejectedError
	return err == nil || errors.As(err, &rejected) || errors.Is(err, errNothingToRemove)
}

// deliver runs calls against the destination named dest with bounded
// concurrency, retrying transient failures and saying so each time. It never takes longer than the budget plus one call, and
// gives up early when the destination is refusing the credentials or is down.
func deliver(ctx context.Context, lim deliveryLimits, dest string, calls []func(context.Context) error) batchResult {
	out := batchResult{results: make([]callResult, len(calls))}
	if len(calls) == 0 {
		return out
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	deadline := lim.until
	if deadline.IsZero() {
		deadline = time.Now().Add(lim.budget)
	}

	var (
		mu          sync.Mutex
		next        int
		exhausted   int       // calls in a row that ran out of attempts
		pausedUntil time.Time // set by a throttled call, honoured by all
	)

	// claim hands a worker its next call, or false when the batch is over.
	claim := func() (int, bool) {
		mu.Lock()
		defer mu.Unlock()
		if ctx.Err() != nil || out.account != nil || out.outage || next >= len(calls) {
			return 0, false
		}
		if time.Now().After(deadline) {
			out.outOfBudget = true
			return 0, false
		}
		i := next
		next++
		return i, true
	}

	// wait sleeps for d, or until every worker's shared pause has passed if that
	// is later. It reports false when the batch was cancelled or timed out.
	wait := func(d time.Duration) bool {
		mu.Lock()
		if until := time.Until(pausedUntil); until > d {
			d = until
		}
		mu.Unlock()
		if d <= 0 {
			return ctx.Err() == nil
		}
		if time.Now().Add(d).After(deadline) {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(d):
			return true
		}
	}

	worker := func() {
		for {
			i, ok := claim()
			if !ok {
				return
			}

			var err error
			var timedOut bool
			for attempt := 1; ; attempt++ {
				// Honour a pause another call was asked to make.
				if !wait(0) {
					timedOut = true
					break
				}
				err = calls[i](ctx)

				var account accountError
				if settled(err) {
					break
				} else if !time.Now().Before(deadline) && !errors.As(err, &account) {
					// Cut off by the end of the batch, which says nothing about
					// the call. It is left for the next one.
					timedOut = true
					break
				} else if errors.As(err, &account) {
					mu.Lock()
					if out.account == nil {
						out.account = err
					}
					mu.Unlock()
					cancel()
					break
				} else if attempt >= lim.attempts {
					break
				}

				delay := lim.backoff(attempt)
				var throttled throttledError
				if errors.As(err, &throttled) {
					delay = min(max(throttled.after, delay), lim.maxThrottle)
					mu.Lock()
					if until := time.Now().Add(delay); until.After(pausedUntil) {
						pausedUntil = until
					}
					mu.Unlock()
				}
				log.WithField("attempt", attempt).
					Warnf("A request to %s failed and is tried again in %s: %s.", dest, delay.Round(time.Millisecond), inline(err))
				if !wait(delay) {
					timedOut = true
					break
				}
			}

			mu.Lock()
			var throttled throttledError
			switch {
			case timedOut:
				// Out of time part-way through its attempts, which is not this
				// call's failure. It is left for the next batch.
				out.outOfBudget = out.outOfBudget || ctx.Err() == nil
				mu.Unlock()
				continue
			case settled(err):
				// The destination answered, so it is up.
				exhausted = 0
			case errors.As(err, &throttled):
				// A destination that is shedding load is not down.
			default:
				if exhausted++; exhausted >= lim.outageAfter && out.account == nil {
					out.outage = true
				}
			}
			out.results[i] = callResult{attempted: true, err: err}
			mu.Unlock()
		}
	}

	var wg sync.WaitGroup
	for w := 0; w < min(lim.concurrency, len(calls)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker()
		}()
	}
	wg.Wait()
	return out
}
