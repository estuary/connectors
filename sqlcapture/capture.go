package sqlcapture

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/segmentio/encoding/json"

	boilerplate "github.com/estuary/connectors/source-boilerplate"
	pc "github.com/estuary/flow/go/protocols/capture"
	log "github.com/sirupsen/logrus"
)

var (
	// TestShutdownAfterBackfill is a test behavior flag which causes the capture
	// to shut down after backfilling one chunk from one table. It is always false
	// in normal operation.
	TestShutdownAfterBackfill = false

	// TestShutdownAfterCaughtUp is a test behavior flag which causes the capture
	// to shut down after replication is all caught up and all tables are fully
	// backfilled. It is always false in normal operation.
	TestShutdownAfterCaughtUp = false

	// When the TestShutdownAfterCaughtUp test behavior flag is hit, this variable
	// will be set to the final state checkpoint. It does nothing in real-world
	// operation. The purpose of this variable is solely so benchmarks can update
	// the final capture state checkpoint without having to process every message
	// the connector outputs, identify the checkpoints, and merge them together.
	FinalStateCheckpoint json.RawMessage

	// StreamingFenceInterval is a constant controlling how frequently the capture
	// will establish a new fence during indefinite streaming. It's declared as a
	// variable so that it can be overridden during tests.
	StreamingFenceInterval = 60 * time.Second
)

// PersistentState represents the part of a connector's state which can be serialized
// and emitted in a state checkpoint, and resumed from after a restart.
type PersistentState struct {
	Cursor  json.RawMessage                      `json:"cursor"`                   // The replication cursor of the most recent 'Commit' event
	Streams map[boilerplate.StateKey]*TableState `json:"bindingStateV1,omitempty"` // A mapping from runtime-provided state keys to table-specific state.
}

// Validate performs basic sanity-checking after a state has been parsed from JSON. More
// detailed checks are performed later on.
func (ps *PersistentState) Validate() error {
	return nil
}

// BindingsInState returns all the bindings having a particular persisted state in sorted order for
// reproducibility.
func (c *Capture) BindingsInState(modes ...BackfillMode) []*Binding {
	var bindings []*Binding
	for _, binding := range c.Bindings {
		if slices.Contains(modes, BackfillMode(c.State.Streams[binding.StateKey].Mode)) {
			bindings = append(bindings, binding)
		}
	}
	slices.SortFunc(bindings, func(a, b *Binding) int {
		return a.StreamID.Compare(b.StreamID)
	})
	return bindings
}

// BindingsCurrentlyActive returns all the bindings currently being captured.
func (c *Capture) BindingsCurrentlyActive() []*Binding {
	return c.BindingsInState(TableStatePreciseBackfill, TableStateUnfilteredBackfill, TableStateKeylessBackfill, TableStateActive)
}

// bindingTableIDs returns a TableID for every binding configured on this capture,
// suitable for passing to Database.DiscoverTableDetails.
func (c *Capture) bindingTableIDs() []TableID {
	var ids = make([]TableID, 0, len(c.Bindings))
	for _, binding := range c.Bindings {
		ids = append(ids, TableID{Schema: binding.Resource.Namespace, Table: binding.Resource.Stream})
	}
	// Sort so the returned results are in a stable order. Most notably, this
	// helps increase query plan cache hit rates for discovery implementations
	// that chunk the list into multiple discovery queries.
	slices.SortFunc(ids, func(a, b TableID) int {
		if n := strings.Compare(a.Schema, b.Schema); n != 0 {
			return n
		}
		return strings.Compare(a.Table, b.Table)
	})
	return ids
}

// bindingsCurrentlyBackfilling returns all the bindings undergoing some sort
// of backfill, in no particular order.
func (c *Capture) bindingsCurrentlyBackfilling() []*Binding {
	var bindings = make([]*Binding, 0, len(c.backfillingStreams))
	for stateKey := range c.backfillingStreams {
		bindings = append(bindings, c.bindingForStateKey(stateKey))
	}
	return bindings
}

// AnyBindingsCurrentlyBackfilling reports whether any binding is undergoing
// some sort of backfill.
func (c *Capture) AnyBindingsCurrentlyBackfilling() bool {
	return len(c.backfillingStreams) > 0
}

// bindingForStateKey returns the binding with the given state key, building the
// state key index on first use.
func (c *Capture) bindingForStateKey(stateKey boilerplate.StateKey) *Binding {
	if c.bindingsByStateKey == nil {
		c.bindingsByStateKey = make(map[boilerplate.StateKey]*Binding, len(c.Bindings))
		for _, binding := range c.Bindings {
			c.bindingsByStateKey[binding.StateKey] = binding
		}
	}
	return c.bindingsByStateKey[stateKey]
}

// TableState represents the serializable/resumable state of a particular table's capture.
// It is mostly concerned with the "backfill" scanning process and the transition from that
// to logical replication.
type TableState struct {
	// Mode is either "Backfill" during the backfill scanning process
	// or "Active" once the backfill is complete.
	Mode string `json:"mode"`
	// KeyColumns is the "primary key" used for ordering/chunking the backfill scan.
	KeyColumns []string `json:"key_columns"`
	// Scanned represents the current position of the backfill. For precise backfills the
	// byte serialization ordering must strictly match the database backfill ordering,
	// because we will only emit replication events for rows <= this value.
	Scanned []byte `json:"scanned"`
	// Metadata is some arbitrary amount of database-specific metadata
	// which needs to be tracked persistently on a per-table basis. The
	// original purpose is/was for tracking table schema information.
	Metadata json.RawMessage `json:"metadata,omitempty"`
	// BackfilledCount is a counter of the number of rows backfilled.
	BackfilledCount int `json:"backfilled"`
	// AwaitingBackfillComplete is true from a backfill's BackfillBegin until its
	// BackfillComplete. It's nil, and left out of checkpoints, for streams which have
	// never sent backfill signals.
	AwaitingBackfillComplete *bool `json:"awaiting_backfill_complete,omitempty"`
}

// awaitingBackfillComplete reports whether the stream's latest backfill sent a
// BackfillBegin and is yet to send its BackfillComplete.
func (s *TableState) awaitingBackfillComplete() bool {
	return s.AwaitingBackfillComplete != nil && *s.AwaitingBackfillComplete
}

const (
	// The table is not being captured, but it used to be. Since JSON-patch
	// deletion is tricky we represent this explicitly.
	TableStateIgnore = "Ignore"

	// The table is going to be backfilled and/or activated in the near future
	// when we reach a suitable point.
	TableStatePending = "Pending"

	// A backfill is currently ongoing with the keyed backfill strategy and a
	// replication event filter so that only rows in the backfilled region of
	// the table will be emitted. Uses a short name for historical reasons,
	// this used to be the only backfill mode.
	TableStatePreciseBackfill = "Backfill"

	// A backfill is currently ongoing with the keyed backfill strategy and no
	// replication event filter.
	TableStateUnfilteredBackfill = "UnfilteredBackfill"

	// A backfill is currently ongoing with the keyless backfill strategy and
	// no replication event filter.
	TableStateKeylessBackfill = "KeylessBackfill"

	// The table is fully backfilled and we're just streaming replication events.
	TableStateActive = "Active"

	// The table is supposed to be captured, but went missing. We're waiting for
	// it to come back at some point in order to mark it as pending again.
	TableStateMissing = "Missing"
)

// Capture encapsulates the generic process of capturing data from a SQL database
// via replication, backfilling preexisting table contents, and emitting records/state
// updates. It uses the `Database` interface to interact with a specific database.
type Capture struct {
	Name     string                  // The catalog task name of this capture, used for observability logging
	Bindings map[StreamID]*Binding   // Map from fully-qualified stream IDs to the corresponding binding information
	State    *PersistentState        // State read from `state.json` and emitted as updates
	Output   *boilerplate.PullOutput // The encoder to which records and state updates are written
	Database Database                // The database-specific interface which is operated by the generic Capture logic

	replStream          ReplicationStream           // The replication stream from which the main capture loop reads change events
	lastDiscovery       map[StreamID]*DiscoveryInfo // The most recent table discovery results, refreshed on every rediscovery
	rediscoverAfter     time.Time                   // When the next table rediscovery should occur
	periodicChecksAfter time.Time                   // When the next periodic database checks should occur
	statusUpdateAfter   time.Time                   // When the next backfilling status update should occur

	lastStatus string // Last connectorStatus update. Used to suppress exact duplicates to reduce log noise.

	// dirtyStreams is the set of stream state keys changed since the last checkpoint.
	dirtyStreams map[boilerplate.StateKey]struct{}

	// backfillingStreams is the set of stream state keys currently in one of the backfill
	// modes. It is seeded from the persisted state during startup and maintained by
	// setStreamState after that, so per-chunk logic can avoid scanning every binding.
	backfillingStreams map[boilerplate.StateKey]struct{}

	backfillRun backfillRun // Progress of the current backfill run, for status updates.

	// uncheckpointedOutput is true when documents have been emitted since the last checkpoint.
	uncheckpointedOutput bool

	// bindingsByStateKey indexes the capture's bindings by state key. It is built on
	// first use, which is safe because bindings never change during a capture run.
	bindingsByStateKey map[boilerplate.StateKey]*Binding

	reused struct {
		emitChangeBuf []byte               // A reusable buffer used for serialized JSON documents in emitChange(). Note that this is not thread-safe, but since the capture is single-threaded we're okay for now.
		emitChangeMsg pc.Response          // A reusable object for emitting change events. This is not thread-safe, but since it's single-threaded we're okay for now.
		emitChangeDoc pc.Response_Captured // A reusable object for emitting change events. This is not thread-safe, but since it's single-threaded we're okay for now.
	}

	// A mutex-guarded list of checkpoint cursor values. Values are appended by
	// emitState() whenever it outputs a checkpoint and removed whenever the
	// acknowledgement-relaying goroutine receives an Acknowledge message.
	pending struct {
		sync.Mutex
		cursors []json.RawMessage
	}
}

const (
	rediscoverInterval        = 15 * time.Minute // The capture will re-run discovery and reinitialize missing/pending tables this frequently.
	periodicChecksInterval    = 10 * time.Minute // The capture may run some database-specific sanity checks periodically at this interval.
	streamingProgressInterval = 5 * time.Minute  // How often to log progress and diagnostics during a long-running streaming cycle.
	statusUpdateInterval      = 10 * time.Second // How often the backfilling status update may be recomputed, since it can be expensive on large captures.
)

var (
	ErrFenceNotReached = fmt.Errorf("replication stream closed before reaching fence")

	// ErrReplicationConnectionLost is returned by a replication stream whose connection
	// was closed by the server or a proxy at a point where restarting is safe: after at
	// least one fence was reached and between source transactions. It wraps
	// ErrFenceNotReached, so the capture exits cleanly and the runtime restarts it from
	// the last checkpoint without counting a failure. The capture still fails if any
	// documents were emitted since its last checkpoint.
	ErrReplicationConnectionLost = fmt.Errorf("replication connection lost between transactions: %w", ErrFenceNotReached)
)

// nextRediscovery returns the time at which a capture should next re-run discovery.
//
// The delay is jittered across an interval-wide window rather than being exactly
// rediscoverInterval.
func (c *Capture) nextRediscovery() time.Time {
	var interval = c.rediscoveryInterval()
	return time.Now().Add(interval/2 + time.Duration(rand.Int63n(int64(interval))))
}

// rediscoveryInterval returns how long this capture waits between rediscoveries.
func (c *Capture) rediscoveryInterval() time.Duration {
	if interval := c.Database.RediscoveryInterval(); interval > 0 {
		return interval
	}
	return rediscoverInterval
}

const (
	// minRediscoveryInterval and maxRediscoveryInterval bound a user-configured rediscovery
	// interval. A year already means "effectively never rediscover", and staying far below the
	// point where the jittered delay (which reaches 1.5x the interval) would overflow an int64
	// duration keeps an absurdly large value from wrapping negative and thereby inverting into
	// rediscovery on every pass of the capture loop.
	minRediscoveryInterval = 1 * time.Minute
	maxRediscoveryInterval = 365 * 24 * time.Hour
)

// ValidateRediscoveryInterval checks a connector's 'rediscovery_interval' config setting.
// An empty value means "use the default interval" and is always valid.
func ValidateRediscoveryInterval(interval string) error {
	if interval == "" {
		return nil
	}
	var parsed, err = time.ParseDuration(interval)
	if err != nil {
		return fmt.Errorf("invalid 'rediscovery_interval' configuration %q: %w", interval, err)
	} else if parsed < minRediscoveryInterval {
		return fmt.Errorf("invalid 'rediscovery_interval' configuration %q: must be at least %s", interval, minRediscoveryInterval)
	} else if parsed > maxRediscoveryInterval {
		return fmt.Errorf("invalid 'rediscovery_interval' configuration %q: must not exceed %s", interval, maxRediscoveryInterval)
	}
	return nil
}

// ParseRediscoveryInterval converts a 'rediscovery_interval' config setting into a duration
// for connectors to implement Database.RediscoveryInterval with. Empty values yield zero,
// meaning the default interval applies, and so do unparseable ones since a config which got
// this far has already been accepted by ValidateRediscoveryInterval.
func ParseRediscoveryInterval(interval string) time.Duration {
	var parsed, err = time.ParseDuration(interval)
	if err != nil {
		return 0
	}
	return parsed
}

// ParseMaxStartupDelay parses a connector's 'max_startup_delay' config setting.
// An empty value means "no delay".
func ParseMaxStartupDelay(delay string) (time.Duration, error) {
	if delay == "" {
		return 0, nil
	}
	var parsed, err = time.ParseDuration(delay)
	if err != nil {
		return 0, fmt.Errorf("invalid 'max_startup_delay' configuration %q: %w", delay, err)
	} else if parsed < 0 {
		return 0, fmt.Errorf("invalid 'max_startup_delay' configuration %q: must not be negative", delay)
	}
	return parsed, nil
}

// streamingDiagnosticsThreshold returns how long a single streaming cycle must run before it's
// considered to have gone on for an unexpectedly long time and replication diagnostics are
// collected.
//
// Diagnostics are more expensive than the progress logging they're interleaved with, since
// for some connectors they query server-wide metadata, so they mustn't fire on cycles which are
// slow due to their configuration. A polling connector can't complete a cycle any faster than one
// polling period, so the threshold is that period plus a fixed grace interval rather than a
// fixed duration on its own.
func (c *Capture) streamingDiagnosticsThreshold() time.Duration {
	if interval := c.Database.ReplicationPollingInterval(); interval > 0 {
		return streamingProgressInterval + interval
	}
	return streamingProgressInterval
}

// Run is the top level entry point of the capture process.
func (c *Capture) Run(ctx context.Context) (err error) {
	// Fetch detailed schema info for the tables that this capture's bindings
	// reference. We don't need details for every table in the database here.
	c.lastDiscovery, err = c.Database.DiscoverTableDetails(ctx, c.bindingTableIDs())
	if err != nil {
		return fmt.Errorf("error discovering database tables: %w", err)
	} else if err := c.emitSourcedSchemas(); err != nil {
		return err
	} else if err := c.emitState(); err != nil { // Emit state so any SourcedSchema changes commit immediately.
		return err
	}
	for streamID, discoveryInfo := range c.lastDiscovery {
		log.WithFields(log.Fields{
			"table":     streamID,
			"discovery": discoveryInfo,
		}).Debug("discovered table")
	}

	if err := c.reconcileStateWithBindings(ctx); err != nil {
		return fmt.Errorf("error reconciling capture state with bindings: %w", err)
	}

	c.replStream, err = c.Database.ReplicationStream(ctx, c.State.Cursor)
	if err != nil {
		return fmt.Errorf("error creating replication stream: %w", err)
	}
	for _, binding := range c.BindingsCurrentlyActive() {
		var state = c.State.Streams[binding.StateKey]
		var streamID = binding.StreamID
		if err := c.replStream.ActivateTable(ctx, streamID, state.KeyColumns, c.lastDiscovery[streamID], state.Metadata); err != nil {
			return fmt.Errorf("error activating table %q: %w", streamID, err)
		}
	}
	if c.Database.ActivateStreamsBeforeCatchup() {
		if err := c.activatePendingStreams(ctx); err != nil {
			return fmt.Errorf("error activating pending streams before catch-up: %w", err)
		}
	}
	if err := c.replStream.StartReplication(ctx, c.lastDiscovery); err != nil {
		return fmt.Errorf("error starting replication: %w", err)
	}
	defer func() {
		var streamErr = c.replStream.Close(ctx)
		if errors.Is(err, ErrReplicationConnectionLost) {
			// The connection is already gone, so failing to close it cleanly is expected
			// and must not turn a clean restart back into a failure. But if documents were
			// emitted since the last checkpoint then exiting cleanly isn't safe, so fail.
			if streamErr != nil {
				log.WithField("err", streamErr).Debug("error closing lost replication connection")
			}
			if c.uncheckpointedOutput {
				err = fmt.Errorf("replication connection lost before pending documents were checkpointed: %s", err)
			}
		} else if streamErr != nil && errors.Is(err, ErrFenceNotReached) {
			err = streamErr
		}
	}()

	// Start a goroutine which will read acknowledgement messages from stdin
	// and relay them to the replication stream acknowledgement.
	var acknowledgeWorkerCtx, cancelAcknowledgeWorkerCtx = context.WithCancel(ctx)
	go func() {
		if err := c.acknowledgeWorker(acknowledgeWorkerCtx, c.Output, c.replStream); err != nil {
			log.WithField("err", err).Fatal("error relaying acknowledgements from stdin")
		}
	}()
	defer cancelAcknowledgeWorkerCtx()

	// Perform an initial "catch-up" stream-to-fence before entering the main capture loop.
	//
	// In test mode we suppress intermediate checkpoints so that all catch-up events land
	// in a single Flow transaction, preventing nondeterministic document ordering and also
	// making it easier to know exactly how many transactions are expected from a capture.
	c.statusUpdate("Catching up on CDC history")
	if TestShutdownAfterCaughtUp || os.Getenv("SHUTDOWN_AFTER_POLLING") == "yes" {
		if err := c.streamToFence(ctx, 0, false); err != nil {
			return fmt.Errorf("error streaming until fence: %w", err)
		} else if err := c.emitState(); err != nil {
			return fmt.Errorf("error emitting state after catch-up: %w", err)
		}
	} else if err := c.streamToFence(ctx, 0, true); err != nil {
		return fmt.Errorf("error streaming until fence: %w", err)
	}

	// Activate any pending streams using the schema information already fetched during
	// startup, then schedule the first rediscovery a full interval out.
	if err := c.activatePendingStreams(ctx); err != nil {
		return fmt.Errorf("error initializing pending streams: %w", err)
	}
	c.rediscoverAfter = c.nextRediscovery()
	for ctx.Err() == nil {
		if done, err := c.mainLoopIteration(ctx); err != nil {
			return err
		} else if done {
			return nil
		}
	}
	return ctx.Err()
}

// mainLoopIteration executes a single iteration of the capture's main loop:
// rediscovery and periodic checks when their next scheduled time has arrived,
// then either one backfill iteration or one streaming cycle. It returns done
// as true when the capture should shut down cleanly, which currently happens
// only via the test/polling shutdown behavior flags.
func (c *Capture) mainLoopIteration(ctx context.Context) (done bool, err error) {
	if time.Now().After(c.rediscoverAfter) {
		log.Debug("rediscovering database tables")
		c.lastDiscovery, err = c.Database.DiscoverTableDetails(ctx, c.bindingTableIDs())
		if err != nil {
			return false, fmt.Errorf("error discovering database tables: %w", err)
		}
		if err := c.emitSourcedSchemas(); err != nil {
			return false, err
		} else if err := c.emitState(); err != nil { // Emit state so any SourcedSchema changes commit immediately.
			return false, err
		}
		// If any streams are currently pending, initialize them so they can start backfilling.
		if err := c.activatePendingStreams(ctx); err != nil {
			return false, fmt.Errorf("error initializing pending streams: %w", err)
		}
		c.rediscoverAfter = c.nextRediscovery()
	}

	if time.Now().After(c.periodicChecksAfter) {
		if err := c.Database.PeriodicChecks(ctx); err != nil {
			log.WithError(err).Warn("error running periodic checks")
		}
		c.periodicChecksAfter = time.Now().Add(periodicChecksInterval)
	}

	// If any tables are currently backfilling, go perform another backfill iteration.
	if c.AnyBindingsCurrentlyBackfilling() {
		// Computing backfill progress is expensive on captures with many bindings
		// and this runs once per backfill chunk, so it's throttled to at most once
		// per interval. The other status updates are already amortized over whole
		// streaming cycles and don't need this.
		if time.Now().After(c.statusUpdateAfter) {
			c.statusUpdate("Backfilling Tables")
			c.statusUpdateAfter = time.Now().Add(statusUpdateInterval)
		}
		c.backfillRun.rate.update(time.Now())
		if err := c.backfillStreams(ctx); err != nil {
			return false, fmt.Errorf("error performing backfill: %w", err)
		} else if err := c.streamToFence(ctx, 0, false); err != nil {
			return false, fmt.Errorf("error streaming until fence: %w", err)
		} else if err := c.emitState(); err != nil {
			return false, err
		}

		if TestShutdownAfterBackfill {
			log.Info("Shutting down after backfill due to TestShutdownAfterBackfill")
			return true, nil // In tests we sometimes want to shut down here
		}
		return false, nil // Repeat the main loop from the top
	}

	// We often want to shut down at this point in tests. Before doing so, we emit
	// a state checkpoint to ensure that streams reliably transition into the Active
	// state during tests even if there is no backfill work to do.
	if TestShutdownAfterCaughtUp || os.Getenv("SHUTDOWN_AFTER_POLLING") == "yes" {
		log.Info("Shutting down due to SHUTDOWN_AFTER_POLLING=yes")
		if bs, err := json.Marshal(c.State); err == nil {
			FinalStateCheckpoint = bs // Set final state checkpoint
		}
		return true, c.emitState()
	}

	// Finally, since there's no other work to do right now, we just stream changes for a period of time.
	c.statusUpdate("Streaming CDC Events")
	if err := c.streamToFence(ctx, StreamingFenceInterval, true); err != nil {
		return false, err
	}
	return false, nil
}

// reconcileStateWithBindings updates the capture's state to reflect any added or removed bindings.
func (c *Capture) reconcileStateWithBindings(_ context.Context) error {
	// Create the Streams map if nil
	if c.State.Streams == nil {
		c.State.Streams = make(map[boilerplate.StateKey]*TableState)
	}

	// Add a state entry for any new bindings, initially "Pending"
	allStreamsAreNew := true
	for _, binding := range c.Bindings {
		var stateKey = binding.StateKey

		// See if the stream is already initialized. If it's not, then create it.
		var streamState, ok = c.State.Streams[stateKey]
		if ok && streamState.Mode != TableStateIgnore {
			allStreamsAreNew = false
			continue
		}

		log.WithField("stateKey", stateKey).Info("binding added to capture")
		c.setStreamState(stateKey, &TableState{Mode: TableStatePending})
	}

	// When a binding is removed we change the table state to "Ignore". The way our dirty-
	// flag update logic works makes a JSON-patch deletion of the whole thing tricky, but
	// we could theoretically change this someday if "excessive size of state checkpoints
	// due to deleted bindings" ever becomes an actual issue in practice.
	var stateKeysInCatalog = make(map[boilerplate.StateKey]bool, len(c.Bindings))
	for _, b := range c.Bindings {
		stateKeysInCatalog[b.StateKey] = true
	}
	for stateKey, state := range c.State.Streams {
		if state.Mode != TableStateIgnore && !stateKeysInCatalog[stateKey] {
			log.WithField("stateKey", stateKey).Info("binding removed from capture")
			c.setStreamState(stateKey, &TableState{
				Mode:     TableStateIgnore,
				Metadata: json.RawMessage("null"), // Explicit null to clear out old metadata
			})
		}
	}

	// This is part of a migration dated 2024-12-12 and can be removed within a few days. The
	// only purpose here is to make sure that preexisting only-changes bindings have an
	// initialized StateKey value, the same as activatePendingStreams has been modified to
	// produce going forward.
	for _, binding := range c.Bindings {
		if state, ok := c.State.Streams[binding.StateKey]; ok && binding.Resource.Mode == BackfillModeOnlyChanges && state.Mode == TableStateActive && state.KeyColumns == nil {
			state.KeyColumns = binding.keyColumns(c.Database.FallbackCollectionKey())
			log.WithField("stateKey", binding.StateKey).WithField("key", state.KeyColumns).Info("initialized missing KeyColumns state for only-changes binding")
			c.setStreamState(binding.StateKey, state)
		}
	}

	// If all bindings are new (or there are no bindings), reset the replication cursor. This is
	// safe because logically if no streams are currently active then we can't miss any events of
	// interest when the replication stream jumps ahead, and doing this allows the user an easy
	// recovery path after WAL deletion, just hit the "Backfill Everything" button in the UI.
	if allStreamsAreNew {
		if len(c.Bindings) == 0 {
			log.Info("capture has no bindings, resetting replication cursor")
			c.State.Cursor = nil
		} else if c.Database.ActivateStreamsBeforeCatchup() && len(c.State.Cursor) > 0 {
			log.Info("all bindings are new, preserving replication cursor for early activation")
		} else {
			log.Info("all bindings are new, resetting replication cursor")
			c.State.Cursor = nil
		}
	}

	// Seed the backfilling-streams set from the reconciled state. Stream states
	// loaded from a persisted checkpoint don't pass through setStreamState, which
	// maintains the set for all changes after this point.
	for stateKey, state := range c.State.Streams {
		c.updateBackfillSet(stateKey, state.Mode)
	}

	// Emit the new state to stdout. This isn't strictly necessary but it helps to make
	// the emitted sequence of state updates a lot more readable.
	return c.emitState()
}

// activatePendingStreams transitions streams from a "Pending" state to being captured once they're eligible.
func (c *Capture) activatePendingStreams(ctx context.Context) error {
	// See if any missing tables have since reappeared, and if so mark them as pending again.
	for _, binding := range c.BindingsInState(TableStateMissing) {
		if _, ok := c.lastDiscovery[binding.StreamID]; ok {
			c.setStreamState(binding.StateKey, &TableState{Mode: TableStatePending})
		}
	}

	// Initialize all pending streams to an appropriate backfill or active state.
	for _, binding := range c.BindingsInState(TableStatePending) {
		var streamID = binding.StreamID
		var stateKey = binding.StateKey

		// Copy the stream state. The rest of this loop body updates the copy and
		// writes it back via setStreamState once its final mode is decided, so the
		// stored state never holds an intermediate value.
		var state = *c.State.Streams[stateKey]

		var discoveryInfo = c.lastDiscovery[streamID]
		if discoveryInfo == nil {
			return fmt.Errorf("stream %q is a configured binding of this capture, but doesn't exist or isn't visible with current permissions", streamID)
		}

		// Only real tables with table_type = 'BASE TABLE' can be captured via replication.
		// Discovery should not suggest capturing from views, but there are an unknown
		// number of preexisting captures which may have views in their bindings, and we
		// would rather silently start ignoring these rather than making them immediately
		// be errors.
		//
		// This bit of logic is part of a bugfix in August 2023 and we would like to
		// remove it in the future once it will not break any otherwise-successful
		// captures.
		if !discoveryInfo.BaseTable {
			log.WithField("stream", streamID).Warn("automatically ignoring a binding whose type is not `BASE TABLE`")
			state.Mode = TableStateIgnore
			c.setStreamState(stateKey, &state)
			continue
		}

		state.KeyColumns = binding.keyColumns(c.Database.FallbackCollectionKey())

		// Log when a user-provided backfill filter is set, since it's an expert
		// feature whose presence is important context when anything goes wrong.
		if filter := binding.Resource.BackfillFilter(); filter != "" {
			log.WithFields(log.Fields{"stream": streamID, "filter": filter}).Info("user-provided backfill filter is set")
		}

		// Select the appropriate state transition depending on the backfill mode in the resource config.
		log.WithFields(log.Fields{
			"stream":   streamID,
			"mode":     binding.Resource.Mode,
			"priority": binding.Resource.Priority,
		}).Info("activating replication for stream")
		switch binding.Resource.Mode {
		case BackfillModeAutomatic:
			if discoveryInfo.UnpredictableKeyOrdering {
				log.WithField("stream", streamID).Info("autoselected unfiltered (normal) backfill mode (database key ordering is unpredictable)")
				state.Mode = TableStateUnfilteredBackfill
			} else if binding.Resource.BackfillFilter() != "" {
				// Precise backfills could lose changes to filter-excluded rows beyond the
				// backfill cursor, since those replication events are dropped on the
				// assumption that the backfill will observe the row later.
				log.WithField("stream", streamID).Info("autoselected unfiltered (normal) backfill mode (backfill filter is set)")
				state.Mode = TableStateUnfilteredBackfill
			} else {
				log.WithField("stream", streamID).Info("autoselected precise backfill mode")
				state.Mode = TableStatePreciseBackfill
			}
		case BackfillModePrecise:
			log.WithField("stream", streamID).Info("user selected precise backfill mode")
			state.Mode = TableStatePreciseBackfill
		case BackfillModeNormal:
			log.WithField("stream", streamID).Info("user selected unfiltered (normal) backfill mode")
			state.Mode = TableStateUnfilteredBackfill
		case BackfillModeWithoutKey:
			log.WithField("stream", streamID).Info("user selected keyless backfill mode")
			state.Mode = TableStateKeylessBackfill
			state.KeyColumns = nil
		case BackfillModeOnlyChanges:
			log.WithField("stream", streamID).Info("user selected only changes, skipping backfill")
			state.Mode = TableStateActive
		default:
			return fmt.Errorf("invalid backfill mode %q for stream %q", binding.Resource.Mode, streamID)
		}

		// Emit an observable log whenever a stream enters a backfilling state.
		// This only runs for streams currently in the Pending state, so it fires
		// once when a backfill begins — both for newly-added streams and for
		// streams whose state was reset to re-trigger a backfill. Observable logs
		// are otherwise-normal log lines carrying "observable": true, used for
		// fleet-wide aggregation of backfill activity.
		switch state.Mode {
		case TableStatePreciseBackfill, TableStateUnfilteredBackfill, TableStateKeylessBackfill:
			log.WithFields(log.Fields{
				"observable":        true,
				"catalog_task_name": c.Name,
				"stream":            streamID.String(),
				"mode":              string(binding.Resource.Mode),
			}).Info("backfill triggered")
		}

		// Log an informational notice if the key we'll be using for a backfill differs from
		// the discovered primary key of a table.
		if state.Mode == TableStatePreciseBackfill || state.Mode == TableStateUnfilteredBackfill {
			log.WithFields(log.Fields{"stream": streamID, "key": state.KeyColumns}).Debug("using backfill key")
			if !slices.Equal(state.KeyColumns, discoveryInfo.PrimaryKey) {
				log.WithFields(log.Fields{
					"stream":      streamID,
					"backfillKey": state.KeyColumns,
					"databaseKey": discoveryInfo.PrimaryKey,
				}).Info("backfill key differs from database table primary key")
			}
		}

		if err := c.replStream.ActivateTable(ctx, streamID, state.KeyColumns, discoveryInfo, state.Metadata); err != nil {
			return fmt.Errorf("error activating replication for table %q: %w", streamID, err)
		}
		if signal, err := c.qualifiesForBackfillSignals(binding, state.Mode); err != nil {
			return err
		} else if signal {
			log.WithField("stream", streamID).Info("sending BackfillBegin")
			state.AwaitingBackfillComplete = new(true)
			if err := c.emitBackfillSignal(binding, &state, c.Output.BackfillBegin); err != nil {
				return err
			}
		} else {
			c.setStreamState(stateKey, &state)
		}
	}

	// A backfill resumed with a changed configuration may not reread the rest of its table,
	// or may no longer be meant to send signals. A BackfillComplete would delete the documents
	// of any rows it doesn't reread, so none is sent, even if the configuration changes back.
	// A backfill which finished just before a restart may still have one to send.
	for _, binding := range c.BindingsCurrentlyActive() {
		var state = *c.State.Streams[binding.StateKey]
		if !state.awaitingBackfillComplete() {
			continue
		}
		if signal, err := c.qualifiesForBackfillSignals(binding, state.Mode); err != nil {
			return err
		} else if !signal {
			log.WithField("stream", binding.StreamID).Warn("backfill no longer qualifies for backfill signals, it will not send a BackfillComplete")
			state.AwaitingBackfillComplete = new(false)
			c.setStreamState(binding.StateKey, &state)
		} else if state.Mode == TableStateActive {
			if err := c.emitBackfillComplete(binding); err != nil {
				return err
			}
		}
	}

	// Transition streams from "Backfill" to "Active" if we're supposed to skip
	// backfilling that one. Combined with the previous Pending->Backfill logic
	// this may cause a newly-added stream to go Pending->Backfill->Active, but
	// it can also terminate a partially-completed backfill if the connector was
	// restarted with a changed configuration after the backfill began.
	//
	// This means that a backfill can still be terminated/skipped, even after the
	// user starts their capture and only then realizes that it's going to take days
	// to backfill their multiple-terabyte table.
	//
	// TODO(wgd): In theory this logic could have been merged with the new 'Backfill Mode'
	// configuration logic, but that would make that logic more complex and I would like
	// to deprecate the whole 'SkipBackfills' configuration property in the near future
	// so I have left this little blob of logic nicely self-contained here.
	// This iterates a materialized list rather than the backfilling-streams set
	// itself, because setStreamState removes entries from the set mid-loop.
	for _, binding := range c.bindingsCurrentlyBackfilling() {
		if !c.Database.ShouldBackfill(binding.StreamID) {
			var state = *c.State.Streams[binding.StateKey]
			log.WithFields(log.Fields{
				"stream":  binding.StreamID,
				"scanned": state.Scanned,
			}).Info("skipping backfill for stream")
			state.Mode = TableStateActive
			state.Scanned = nil
			c.setStreamState(binding.StateKey, &state)
		}
	}
	return nil
}

// qualifiesForBackfillSignals reports whether the backfill of a stream in the given mode is
// bracketed by BackfillBegin and BackfillComplete. A BackfillComplete deletes every
// document the backfill didn't restate, so by default only backfills which reread every
// row of the table qualify.
func (c *Capture) qualifiesForBackfillSignals(binding *Binding, mode string) (bool, error) {
	var signals, err = c.Database.BackfillSignals()
	if errors.Is(err, ErrBackfillSignalsNotImplemented) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("error deciding whether to signal the backfill of %q: %w", binding.StreamID, err)
	}
	switch {
	case !signals.Enabled:
		return false, nil
	case mode == TableStateKeylessBackfill:
		return false, nil // Keyless backfills can skip rows.
	case binding.Resource.Mode == BackfillModeOnlyChanges:
		return false, nil // Only Changes doesn't backfill.
	case !c.Database.ShouldBackfill(binding.StreamID):
		return false, nil // The table is in skip_backfills, so the backfill is skipped or cut off.
	case binding.Resource.BackfillFilter() != "" && !signals.IgnoreBackfillFilter:
		return false, nil // The backfill only rereads the rows matching the filter.
	}
	return true, nil
}

// streamToFence processes replication events until after a new fence is reached.
//
// If reportFlush is true then all database transaction commits will be reported as
// Flow transaction commits, and if it's false then they will not (this is used in
// backfills to ensure that a backfill chunk and all concurrent changes commit as
// a single Flow transaction).
//
// The fenceAfter argument is passed to the underlying replication stream, so that
// it can make sure to stream changes for at least that length of time.
func (c *Capture) streamToFence(ctx context.Context, fenceAfter time.Duration, reportFlush bool) error {
	log.WithField("fenceAfter", fenceAfter.String()).Debug("streaming to fence")

	// Counters and an interval-start timestamp shared between the deferred final
	// log and the periodic ticker. Each log call swaps the counters back to zero
	// and resets the interval timer, so reported counts and rates always reflect
	// the slice of time since the previous log. This keeps long-running cycles
	// observable without inviting double-counting when reading consecutive lines.
	var intervalStarted = time.Now()
	var flushCount atomic.Int64
	var changeCount atomic.Int64
	var otherCount atomic.Int64
	var changeBytes atomic.Int64
	var logProgress = func(msg string) {
		var intervalTime = time.Since(intervalStarted)
		intervalStarted = time.Now()
		var bytes = changeBytes.Swap(0)
		var throughputMBps = float64(bytes) / (1000000 * intervalTime.Seconds())
		log.WithFields(log.Fields{
			"change":   changeCount.Swap(0),
			"flush":    flushCount.Swap(0),
			"other":    otherCount.Swap(0),
			"duration": intervalTime.String(),
			"rate":     fmt.Sprintf("%.02f MBps", throughputMBps),
		}).Info(msg)
	}

	// Periodically log progress so that we retain some observability even when a
	// streaming cycle takes much longer than expected. The WaitGroup ensures the
	// ticker goroutine is no longer running before the deferred final log fires,
	// so the two callers of logProgress never overlap on the shared interval state.
	var progressDone = make(chan struct{})
	var progressWG sync.WaitGroup
	var cycleStarted = time.Now()
	var diagnosticTicks int
	progressWG.Go(func() {
		var ticker = time.NewTicker(streamingProgressInterval)
		defer ticker.Stop()
		// Diagnostics are gated on a separate, generally longer threshold than progress
		// logging, and repeat less often than it once a cycle exceeds that threshold.
		var diagnosticsAfter = c.streamingDiagnosticsThreshold()
		for {
			select {
			case <-progressDone:
				return
			case <-ticker.C:
				logProgress("processing replication events")
				if time.Since(cycleStarted) < diagnosticsAfter {
					continue
				}
				// Collect diagnostics and dump goroutine stacks on the first tick past the
				// threshold and every fifth tick thereafter, to help with investigations
				// into potentially stalled captures. The first report is the informative
				// one and later ones mostly serve to show that a stalled capture is still
				// stalled, so they don't need to be as frequent as progress logging.
				var shouldRunDiagnostics = diagnosticTicks%5 == 0
				diagnosticTicks++
				if !shouldRunDiagnostics {
					continue
				}
				log.Warn("replication streaming has been ongoing for an unexpectedly long amount of time, running replication diagnostics")
				DumpGoroutineStacks("goroutine stack dump for long-running replication streaming")
				if err := c.Database.ReplicationDiagnostics(ctx); err != nil {
					log.WithField("err", err).Error("replication diagnostics error")
				}
			}
		}
	})
	defer func() {
		close(progressDone)
		progressWG.Wait()
		logProgress("processed replication events")
	}()

	if err := c.replStream.StreamToFence(ctx, fenceAfter, func(event DatabaseEvent) error {
		// Commit events update the checkpoint cursor and may trigger a state update.
		if event, ok := event.(CommitEvent); ok {
			flushCount.Add(1)
			var cursorJSON, err = event.AppendJSON(nil)
			if err != nil {
				return fmt.Errorf("error serializing commit cursor: %w", err)
			}
			c.State.Cursor = cursorJSON
			if reportFlush {
				if err := c.emitState(); err != nil {
					return fmt.Errorf("error emitting state update: %w", err)
				}
			}
			return nil
		}

		// The core event dispatch happens in handleReplicationEvent but it's useful to
		// count changes separately from other stuff here.
		if _, ok := event.(ChangeEvent); ok {
			changeCount.Add(1)
		} else {
			otherCount.Add(1)
		}

		if size, err := c.handleReplicationEvent(event); err != nil {
			return err
		} else {
			changeBytes.Add(int64(size))
		}
		return nil
	}); err != nil {
		return err
	}

	return nil
}

// DumpGoroutineStacks logs the stack of every goroutine as a single warning with
// the given message, to help investigate a capture which appears to be stalled.
func DumpGoroutineStacks(msg string) {
	var buf bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&buf, 2); err != nil {
		log.WithField("err", err).Warn("failed to capture goroutine stack dump")
		return
	}
	log.WithFields(log.Fields{
		"goroutines": runtime.NumGoroutine(),
		"stacks":     buf.String(),
	}).Warn(msg)
}

func (c *Capture) handleReplicationEvent(event DatabaseEvent) (int, error) {
	// Keepalive events do nothing.
	if _, ok := event.(*KeepaliveEvent); ok {
		return 0, nil
	}

	// Table drop events indicate that the table has disappeared during replication.
	if event, ok := event.(*TableDropEvent); ok {
		var binding = c.Bindings[event.StreamID]
		if binding == nil {
			return 0, nil // Should be impossible, but safe to ignore
		}
		log.WithFields(log.Fields{"stream": event.StreamID, "cause": event.Cause}).Info("marking table as missing")
		c.setStreamState(binding.StateKey, &TableState{
			Mode:     TableStateMissing,
			Metadata: json.RawMessage("null"), // Explicit null to clear out old metadata
		})
		return 0, nil
	}

	// Metadata events update the per-table metadata and add the table to the
	// dirty set. They have no other effect, the new metadata will only be
	// written as part of a subsequent state checkpoint.
	if event, ok := event.(*MetadataEvent); ok {
		var binding = c.Bindings[event.StreamID]
		if binding == nil {
			// Metadata event for a table that we don't have a binding for, which can be ignored.
			return 0, nil
		}

		var stateKey = binding.StateKey
		if state, ok := c.State.Streams[stateKey]; ok {
			log.WithField("stateKey", stateKey).Trace("stream metadata updated")
			state.Metadata = event.Metadata
			c.setStreamState(stateKey, state)
		}
		return 0, nil
	}

	// Any other events processed here must be ChangeEvents.
	if _, ok := event.(ChangeEvent); !ok {
		return 0, fmt.Errorf("unhandled replication event %q", event.String())
	}
	var change = event.(ChangeEvent)
	var streamID = change.StreamID()
	var binding = c.Bindings[streamID]
	if binding == nil {
		log.WithField("event", event).Debug("no binding for stream, ignoring")
		return 0, nil
	}
	var tableState = c.State.Streams[binding.StateKey]

	// Decide what to do with the change event based on the state of the table.
	if tableState == nil || tableState.Mode == "" || tableState.Mode == TableStateIgnore {
		log.WithField("event", event).Debug("inactive table, ignoring")
		return 0, nil
	}
	if tableState.Mode == TableStateActive || tableState.Mode == TableStateKeylessBackfill || tableState.Mode == TableStateUnfilteredBackfill {
		if size, err := c.emitChange(binding, change); err != nil {
			return 0, fmt.Errorf("error handling replication event for %q: %w", streamID, err)
		} else {
			return size, nil
		}
	}
	if tableState.Mode == TableStatePreciseBackfill {
		// When a table is being backfilled precisely, replication events lying within the
		// already-backfilled portion of the table should be emitted, while replication events
		// beyond that point should be ignored (since we'll reach that row later in the backfill).
		if compareTuples(change.GetRowKey(), tableState.Scanned) > 0 {
			return 0, nil
		} else if size, err := c.emitChange(binding, change); err != nil {
			return 0, fmt.Errorf("error handling replication event for %q: %w", streamID, err)
		} else {
			return size, nil
		}
	}

	return 0, fmt.Errorf("table %q in invalid mode %q", streamID, tableState.Mode)
}

func (c *Capture) backfillStreams(ctx context.Context) error {
	if !c.AnyBindingsCurrentlyBackfilling() {
		return nil
	}

	// Make a list of stream IDs for the highest-priority backfilling bindings.
	var bindings = c.bindingsCurrentlyBackfilling()
	var streams = make([]StreamID, 0, len(bindings))
	var priority = math.MinInt
	for _, b := range bindings {
		if b.Resource.Priority > priority {
			priority = b.Resource.Priority
			streams = streams[:0]
		}
		if b.Resource.Priority == priority {
			streams = append(streams, b.StreamID)
		}
	}

	// Within the highest active priority level, select one binding at random to
	// backfill at a time.
	var streamID = streams[rand.Intn(len(streams))]

	log.WithFields(log.Fields{
		"total":      len(c.backfillingStreams), // Total number of backfilling bindings
		"atPriority": len(streams),              // Number of backfilling bindings in the current priority band
		"priority":   priority,                  // Current priority band
		"selected":   streamID,
	}).Debug("backfilling streams")

	var discoveryInfo, ok = c.lastDiscovery[streamID]
	if !ok {
		return fmt.Errorf("table %q missing from latest autodiscovery", streamID)
	}
	return c.backfillStream(ctx, streamID, discoveryInfo)
}

func (c *Capture) backfillStream(ctx context.Context, streamID StreamID, discoveryInfo *DiscoveryInfo) error {
	var binding = c.Bindings[streamID]
	var stateKey = binding.StateKey
	var state = *c.State.Streams[stateKey] // A copy, so nothing is recorded until the chunk is done.

	// Process backfill query results as a callback-driven stream.
	var prevRowKey = make([]byte, 0, 64)                  // Only used for ordering sanity check in precise backfills.
	prevRowKey = append(prevRowKey[:0], state.Scanned...) // Start with the resume key.
	var eventCount int
	var backfillDocumentBytes = 0
	var backfillChunkStarted = time.Now()
	backfillComplete, resumeCursor, err := c.Database.ScanTableChunk(ctx, discoveryInfo, &state, binding.Resource.BackfillFilter(), func(event ChangeEvent) error {
		if state.Mode == TableStatePreciseBackfill {
			// Sanity check that when performing a "precise" backfill the DB's ordering of
			// result rows must match our own bytewise lexicographic ordering of serialized
			// row keys.
			//
			// This ordering property must always be true for every possible key, because if it's
			// violated the filtering logic (applied based on row keys in handleReplicationEvent)
			// could miscategorize a replication event, which could result in incorrect data. But
			// we can't verify that for _every_ possible key, so instead we opportunistically check
			// ourselves here.
			//
			// If this property cannot be guaranteed for a particular table then the discovery logic
			// should have set `UnpredictableKeyOrdering` to true, which should have resulted in a
			// backfill using the "UnfilteredBackfill" mode instead, which would not perform that
			// filtering or this sanity check.
			var rowKey = event.GetRowKey()
			if compareTuples(prevRowKey, rowKey) > 0 {
				return fmt.Errorf("scan key ordering failure: last=%q, next=%q", prevRowKey, rowKey)
			}
			prevRowKey = append(prevRowKey[:0], rowKey...) // Update the previous row key for the next iteration.
		}

		if size, err := c.emitChange(binding, event); err != nil {
			return fmt.Errorf("error emitting %q backfill row: %w", streamID, err)
		} else {
			backfillDocumentBytes += size
			eventCount++
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("error scanning table %q: %w", streamID, err)
	}

	// Calculate overall throughput for the current backfill chunk
	var backfillChunkTime = time.Since(backfillChunkStarted)
	var throughputMBps = float64(backfillDocumentBytes) / (1000000 * backfillChunkTime.Seconds())

	// Update stream state to reflect backfill results
	log.WithFields(log.Fields{
		"stream":   streamID,
		"rows":     eventCount,
		"duration": backfillChunkTime.String(),
		"rate":     fmt.Sprintf("%.02f MBps", throughputMBps),
	}).Info("processed backfill rows")
	state.BackfilledCount += eventCount
	c.backfillRun.rate.rows += eventCount
	if backfillComplete {
		log.WithField("stream", streamID).Info("backfill completed")
		state.Mode = TableStateActive
		state.Scanned = nil
		c.backfillRun.tablesFinished++
		c.backfillRun.rowsFinished += state.BackfilledCount
		if state.awaitingBackfillComplete() {
			// The stream's new state commits with the last chunk's rows, so a restart before
			// the BackfillComplete doesn't capture them again.
			c.setStreamState(stateKey, &state)
			return c.emitBackfillComplete(binding)
		}
	} else {
		state.Scanned = resumeCursor
		if resumeCursor == nil && state.awaitingBackfillComplete() {
			// The backfill restarts from the first row of the table, as source-sqlserver
			// does when a partition-ordered backfill can't continue from its resume key.
			// Rows the abandoned scan emitted may since have been deleted, and a new
			// BackfillBegin lets the BackfillComplete delete them too.
			log.WithField("stream", streamID).Info("backfill restarted from the first row, sending another BackfillBegin")
			return c.emitBackfillSignal(binding, &state, c.Output.BackfillBegin)
		}
	}
	c.setStreamState(stateKey, &state)
	return nil
}

func (c *Capture) emitChange(binding *Binding, event ChangeEvent) (int, error) {
	var err error
	var buf = c.reused.emitChangeBuf[:0]
	buf, err = event.AppendJSON(buf)
	if err != nil {
		log.WithField("event", event).WithField("err", err).Error("error serializing change event")
		return 0, fmt.Errorf("error serializing change event %q: %w", event.String(), err)
	}
	c.reused.emitChangeBuf = buf

	c.reused.emitChangeDoc.Binding = binding.Index
	c.reused.emitChangeDoc.DocJson = buf
	c.reused.emitChangeMsg.Captured = &c.reused.emitChangeDoc
	c.uncheckpointedOutput = true
	return len(buf), c.Output.Send(&c.reused.emitChangeMsg)
}

// setStreamState records a stream's capture state and marks it for the next checkpoint.
// Every change to a TableState must be followed by a call to this.
func (c *Capture) setStreamState(stateKey boilerplate.StateKey, state *TableState) {
	// Checkpoints are merge patches. Once a stream's state has a backfill signal property
	// it is never omitted, so that a new state can't inherit an old backfill's. Callers
	// which continue a backfill pass its current state, so this never clears a live one.
	if prev, ok := c.State.Streams[stateKey]; ok && prev.AwaitingBackfillComplete != nil && state.AwaitingBackfillComplete == nil {
		state.AwaitingBackfillComplete = new(false)
	}

	c.State.Streams[stateKey] = state
	if c.dirtyStreams == nil {
		c.dirtyStreams = make(map[boilerplate.StateKey]struct{})
	}
	c.dirtyStreams[stateKey] = struct{}{}
	c.updateBackfillSet(stateKey, state.Mode)
}

// updateBackfillSet updates the backfilling-streams set to match a stream's current mode,
// and ends the backfill run once no streams remain backfilling.
func (c *Capture) updateBackfillSet(stateKey boilerplate.StateKey, mode string) {
	switch mode {
	case TableStatePreciseBackfill, TableStateUnfilteredBackfill, TableStateKeylessBackfill:
		if c.backfillingStreams == nil {
			c.backfillingStreams = make(map[boilerplate.StateKey]struct{})
		}
		c.backfillingStreams[stateKey] = struct{}{}
	default:
		if _, ok := c.backfillingStreams[stateKey]; ok {
			delete(c.backfillingStreams, stateKey)
			if len(c.backfillingStreams) == 0 {
				c.backfillRun = backfillRun{} // The backfill run is over.
			}
		}
	}
}

func (c *Capture) emitState() error {
	return c.emitStateWith(c.Output.Checkpoint)
}

// emitBackfillSignal records a stream's new state and commits it atomically with a
// BackfillBegin or BackfillComplete, which the send function outputs. A signal must be
// alone in its checkpoint, so anything sent before it is checkpointed first.
func (c *Capture) emitBackfillSignal(binding *Binding, state *TableState, send func(binding int, checkpoint json.RawMessage, merge bool) error) error {
	if err := c.emitState(); err != nil {
		return err
	}
	c.setStreamState(binding.StateKey, state)
	return c.emitStateWith(func(checkpoint json.RawMessage, merge bool) error {
		return send(int(binding.Index), checkpoint, merge)
	})
}

// emitBackfillComplete sends the BackfillComplete of a stream whose backfill has finished.
func (c *Capture) emitBackfillComplete(binding *Binding) error {
	log.WithField("stream", binding.StreamID).Info("sending BackfillComplete")
	var state = *c.State.Streams[binding.StateKey]
	state.AwaitingBackfillComplete = new(false)
	return c.emitBackfillSignal(binding, &state, c.Output.BackfillComplete)
}

// emitStateWith outputs a checkpoint using the provided send function.
func (c *Capture) emitStateWith(send func(checkpoint json.RawMessage, merge bool) error) error {
	// Put together an update which includes only those streams which have changed
	// since the last state output. At the same time, empty out the dirty set.
	var streams map[boilerplate.StateKey]*TableState
	if len(c.dirtyStreams) > 0 {
		streams = make(map[boilerplate.StateKey]*TableState, len(c.dirtyStreams))
		for stateKey := range c.dirtyStreams {
			// A dirty stream must always have state, since setStreamState is the only
			// thing which marks one and it writes both maps.
			var state, ok = c.State.Streams[stateKey]
			if !ok {
				return fmt.Errorf("error emitting state: stream %q is dirty but has no capture state", stateKey)
			}
			streams[stateKey] = state
		}
		clear(c.dirtyStreams)
	}
	var msg = &PersistentState{
		Cursor:  c.State.Cursor,
		Streams: streams,
	}

	c.pending.Lock()
	defer c.pending.Unlock()
	c.pending.cursors = append(c.pending.cursors, msg.Cursor)

	var bs, err = json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("error serializing state checkpoint: %w", err)
	}
	if err := send(bs, true); err != nil {
		return err
	}
	c.uncheckpointedOutput = false
	return nil
}

// emitSourcedSchemas outputs a SourcedSchema update for every capture binding
// with corresponding discovery info in the latest discovery results.
func (c *Capture) emitSourcedSchemas() error {
	for _, binding := range c.Bindings {
		var info, ok = c.lastDiscovery[binding.StreamID]
		if !ok {
			continue // Only emit SourcedSchema updates for bindings present in discovery results
		}
		if !info.EmitSourcedSchemas {
			continue // Only emit SourcedSchema updates for tables with the feature enabled
		}
		var collectionSchema, _, _, err = generateCollectionSchema(c.Database, info, false)
		if err != nil {
			log.WithError(err).WithField("stream", binding.StreamID).Error("error generating schema")
			continue
		}
		if err := c.Output.SourcedSchema(int(binding.Index), collectionSchema); err != nil {
			return err
		}
	}
	return nil
}

func (c *Capture) acknowledgeWorker(ctx context.Context, stream *boilerplate.PullOutput, replStream ReplicationStream) error {
	for ctx.Err() == nil {
		var request, err = stream.Recv()
		if err == io.EOF {
			return nil
		} else if err != nil {
			return err
		} else if err = request.Validate_(); err != nil {
			return fmt.Errorf("validating request: %w", err)
		}

		switch {
		case request.Acknowledge != nil:
			if err := c.handleAcknowledgement(ctx, int(request.Acknowledge.Checkpoints), replStream); err != nil {
				return fmt.Errorf("error handling acknowledgement: %w", err)
			}
		default:
			return fmt.Errorf("unexpected message %#v", request)
		}
	}
	return nil // Context cancellation is not an error for us
}

func (c *Capture) handleAcknowledgement(ctx context.Context, count int, replStream ReplicationStream) error {
	c.pending.Lock()
	defer c.pending.Unlock()

	if count <= 0 || count > len(c.pending.cursors) {
		return fmt.Errorf("invalid acknowledgement count %d, only %d pending checkpoints", count, len(c.pending.cursors))
	}

	var cursor = c.pending.cursors[count-1]
	c.pending.cursors = c.pending.cursors[count:]
	log.WithFields(log.Fields{
		"count":  count,
		"cursor": string(cursor),
	}).Debug("acknowledged up to cursor")
	return replStream.Acknowledge(ctx, cursor)
}

func (c *Capture) statusUpdate(status string) {
	if c.AnyBindingsCurrentlyBackfilling() {
		status += " (" + c.backfillProgress() + ")"
	}

	// TODO(wgd): Add replication backlog metrics if available

	// Output new status text if different from prior status
	if status != c.lastStatus {
		log.WithField("eventType", "connectorStatus").Info(status)
		c.lastStatus = status
	}
}
