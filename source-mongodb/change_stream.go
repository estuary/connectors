package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	"github.com/segmentio/encoding/json"
	log "github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"golang.org/x/sync/errgroup"
)

var (
	// changeStream associates a *mongo.ChangeStream with which database it is for.
	// Change stream checkpoints that are a post-batch-resume-token only with no
	// documents are throttled slightly, to minimize spamming checkpoints constantly
	// even for change streams with no new data.
	pbrtCheckpointInterval = 1 * time.Minute
)

type changeStream struct {
	// mu guards ms, which the producer goroutine replaces when it repositions
	// the stream, while the consumer goroutine may be closing it. Every other
	// access to ms is from the producer alone and needs no lock.
	mu                 sync.Mutex
	ms                 *mongo.ChangeStream
	db                 string
	lastPbrtCheckpoint time.Time
	// midSplit is true when the last event consumed from this stream was a
	// non-final fragment of a split event, meaning the stream's current
	// position is not a safe place to checkpoint. Checkpoints are suppressed
	// for as long as it is set. The fragments of one event are delivered back
	// to back, so that is only ever briefly.
	midSplit bool
	// reopenAt reopens this stream at a cluster time, used to reposition a
	// stream which resumed partway through a split event.
	reopenAt func(ctx context.Context, at primitive.Timestamp) (*mongo.ChangeStream, error)
	// savesOrdinal is whether a captured collection of this database uses cluster
	// times, and checkpoints need the ordinal of the resume token.
	savesOrdinal bool
	// position of the last event consumed from this stream.
	position eventPosition
	// binding of the event being read, or its zero value if it isn't captured. Only
	// one fragment of a split event has the namespace, and the transcoder uses the
	// options sent with the last fragment.
	binding bindingInfo
}

// eventPosition orders the events of a change stream. A cluster time alone does
// not: every write of a transaction has the same one, as do the inserts of a
// batch as of MongoDB 8.0.
type eventPosition struct {
	at primitive.Timestamp
	// ordinal counts the prior events of the stream having this cluster time.
	ordinal int64
}

// next returns the position of an event with cluster time `at` that follows p.
func (p eventPosition) next(at primitive.Timestamp) eventPosition {
	if at.Equal(p.at) {
		return eventPosition{at: at, ordinal: p.ordinal + 1}
	}
	return eventPosition{at: at}
}

// ordinalAt returns the ordinal to checkpoint with a resume token, given that p
// is the position of the last event at or before it. A post-batch resume token
// may be past the cluster time of that event, in which case no event of its own
// cluster time has been read and the next one is counted from zero.
func (p eventPosition) ordinalAt(token bson.Raw) (int64, error) {
	at, err := extractTimestamp(token)
	if err != nil {
		return 0, err
	} else if !at.Equal(p.at) {
		return -1, nil
	}
	return p.ordinal, nil
}

type streamEvent struct {
	raw         bson.Raw // Copied raw BSON from cursor
	resumeToken bson.Raw // Resume token after this event
}

// streamBatch represents a batch of events from a single MongoDB cursor batch.
type streamBatch struct {
	events      []streamEvent // Events in this batch (may be empty for idle signals)
	resumeToken bson.Raw      // Resume token at end of batch (for idle signals or PBRT checkpoints)
	err         error         // Non-nil if producer encountered an error
}

// initializeStreams starts change streams for the capture. Streams are started from any prior
// resume tokens stored in the capture's state.
func (c *capture) initializeStreams(
	ctx context.Context,
	changeStreamBindings []bindingInfo,
	maxAwaitTime *time.Duration,
	requestPreImages bool,
	useStartAfter bool,
	exclusiveCollectionFilter bool,
	excludeCollections map[string][]string,
	fullDocRequired map[string]bool,
) ([]*changeStream, error) {
	var out []*changeStream

	// Used if exclusiveCollectionFilter is enabled.
	var collsPerDb = make(map[string][]string)
	for _, b := range changeStreamBindings {
		collsPerDb[b.resource.Database] = append(collsPerDb[b.resource.Database], b.resource.Collection)
	}

	for _, db := range databasesForBindings(changeStreamBindings) {
		logEntry := log.WithField("db", db)

		var patched, whole = patchedCollections(changeStreamBindings, db)
		pl := mongo.Pipeline{{{Key: "$project", Value: changeEventProjection(patched)}}}

		if exclusiveCollectionFilter {
			// Build a filter that only matches documents in MongoDB collections for the enabled
			// bindings of this database.
			var collectionFilters bson.A

			for _, coll := range collsPerDb[db] {
				collectionFilters = append(collectionFilters, bson.D{{
					Key: "ns", Value: bson.D{
						{Key: "$eq", Value: bson.D{
							{Key: "db", Value: db},
							{Key: "coll", Value: coll},
						}},
					}}})
			}

			pl = append(pl, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: collectionFilters}}}})
		} else if exclude := excludeCollections[db]; len(exclude) > 0 {
			// Specifically exclude listed collections for this database.
			pl = append(pl, bson.D{{Key: "$match", Value: bson.D{{
				Key:   "ns.coll",
				Value: bson.D{{Key: "$nin", Value: exclude}},
			}}}})
		}

		fullDocOpt := options.UpdateLookup
		if fullDocRequired[db] {
			logEntry.Info("using fullDocument 'whenAvailable' mode (changeStreamPreAndPostImages enabled on all collections)")
			fullDocOpt = options.WhenAvailable
		}
		baseOpts := func() *options.ChangeStreamOptions {
			opts := options.ChangeStream()
			if len(patched) > 0 {
				opts = opts.SetShowExpandedEvents(true)
			}
			// MongoDB looks up the document of every update in the database, or of none.
			if len(whole) > 0 {
				opts = opts.SetFullDocument(fullDocOpt)
			}
			if maxAwaitTime != nil {
				opts = opts.SetMaxAwaitTime(*maxAwaitTime)
			}
			if requestPreImages {
				opts = opts.SetFullDocumentBeforeChange(options.WhenAvailable)
			}
			return opts
		}

		if requestPreImages {
			pl = append(pl, bson.D{{Key: "$changeStreamSplitLargeEvent", Value: bson.D{}}}) // must be the last stage in the pipeline
		}
		opts := baseOpts()

		var position eventPosition
		if t, ok := c.state.DatabaseResumeTokens[db]; ok {
			at, err := extractTimestamp(t)
			if err != nil {
				return nil, fmt.Errorf("reading the cluster time of the resume token for database %q: %w", db, err)
			}
			position = eventPosition{at: at, ordinal: c.state.DatabaseEventOrdinals[db]}

			logEntry = logEntry.WithField("resumeToken", t)
			if useStartAfter {
				opts = opts.SetStartAfter(t)
			} else {
				opts = opts.SetResumeAfter(t)
			}
		}

		// Reopening uses the same pipeline and options, so a repositioned
		// stream delivers events exactly as the original would have,
		// pre-images included.
		reopenAt := func(ctx context.Context, at primitive.Timestamp) (*mongo.ChangeStream, error) {
			return c.client.Database(db).Watch(ctx, pl, baseOpts().SetStartAtOperationTime(&at))
		}

		ms, err := c.client.Database(db).Watch(ctx, pl, opts)
		if c.splitsDifferently(ctx, db, c.state.DatabaseResumeTokens[db], err) {
			// Capture the events of its cluster time again, instead of failing forever.
			logEntry.WithField("clusterTime", position.at).WithError(err).Info("event to resume after is now split differently, so resuming at its cluster time")
			ms, err = reopenAt(ctx, position.at)
			position.ordinal = -1
		}
		if err != nil {
			return nil, fmt.Errorf("initializing change stream on database %q: %w", db, err)
		}

		logEntry.Debug("intialized change stream")

		out = append(out, &changeStream{
			ms:       ms,
			db:       db,
			position: position,
			savesOrdinal: slices.ContainsFunc(changeStreamBindings, func(b bindingInfo) bool {
				return b.resource.Database == db && b.emitClusterTime
			}),
			reopenAt: reopenAt,
		})
	}

	return out, nil
}

// splitsDifferently returns whether a stream that failed to resume did so only because
// the event of its resume token is now split because of its size and wasn't before, or
// the other way around. MongoDB rejects those tokens. Events change size if pre-images
// or patches are turned on or off, or if their full document is looked up and has since
// changed.
//
// The event was fully consumed: the token is of its last fragment, which MongoDB must
// find again. For checkpoints from partway through an event, see rewindToSplitEvent.
//
// It is also true for an event of a type that only patches request, such as the creation
// of an index, if patches were turned off after it.
//
// It resumes a stream of tiny events, which are never split. So MongoDB accepts the
// token of a whole event, or says that it's of a fragment. For an event that doesn't
// exist it says neither, and the capture must fail instead of skipping events.
func (c *capture) splitsDifferently(ctx context.Context, db string, token bson.Raw, resumeErr error) bool {
	const changeStreamFatalError = 280
	cmdErr, ok := errors.AsType[mongo.CommandError](resumeErr)
	if token == nil || !ok || cmdErr.Code != changeStreamFatalError {
		return false
	}
	ms, err := c.client.Database(db).Watch(ctx, mongo.Pipeline{
		{{Key: "$project", Value: bson.M{"_id": 1}}},
		{{Key: "$changeStreamSplitLargeEvent", Value: bson.D{}}},
	}, options.ChangeStream().SetResumeAfter(token).SetShowExpandedEvents(true))
	if err == nil {
		_ = ms.Close(ctx)
		return true
	}
	cmdErr, ok = errors.AsType[mongo.CommandError](err)
	return ok && strings.Contains(cmdErr.Message, "Attempted to resume from a split event fragment")
}

// streamChanges processes change stream events using a producer-consumer pattern:
//
// Producer (produceStreamBatches):
//   - Reads events from MongoDB cursor using TryNext
//   - Groups events into batches (one per MongoDB cursor batch)
//   - Sends batches through a buffered channel (size 4) for prefetching
//
// Consumer (this function):
//   - Receives batches from channel
//   - Transcodes BSON to JSON via Rust subprocess
//   - Emits documents and checkpoints
//
// The buffered channel provides natural backpressure: when full, the producer
// blocks on send, throttling MongoDB reads.
//
// TryNext is used instead of the blocking Next to allow checkpointing "post-batch
// resume tokens" (PBRT) even when no events arrive. See:
// https://github.com/mongodb/specifications/blob/master/source/change-streams/change-streams.md#why-do-we-need-to-expose-the-postbatchresumetoken
func (c *capture) streamChanges(
	ctx context.Context,
	coordinator *streamBackfillCoordinator,
	streams []*changeStream,
	catchup bool,
) error {
	group, groupCtx := errgroup.WithContext(ctx)

	for _, s := range streams {
		group.Go(func() error {
			defer s.closeStream(groupCtx)

			// Channel for batches with buffer size 4. This allows prefetching up to 4
			// MongoDB batches while the consumer processes.
			batches := make(chan streamBatch, 4)

			producerCtx, cancelProducer := context.WithCancel(groupCtx)
			defer cancelProducer()

			producerDone := make(chan struct{})
			go func() {
				defer close(producerDone)
				c.produceStreamBatches(producerCtx, s, batches)
			}()

			for batch := range batches {
				if batch.err != nil {
					return fmt.Errorf("change stream for %q: %w", s.db, batch.err)
				}

				opTime, err := c.processBatch(groupCtx, s, batch)
				if err != nil {
					return fmt.Errorf("processing batch for %q: %w", s.db, err)
				}

				if !s.midSplit && coordinator.gotCaughtUp(s.db, opTime) && catchup {
					cancelProducer()
					<-producerDone
					return nil
				}
			}

			<-producerDone
			return nil
		})
	}

	streamsDone := m.RunAsyncOperation(func() error { return group.Wait() })

	// Log progress while the change streams are running.
	initialProcessed, initialEmitted, _ := c.changeStreamProgress()
	logProgress := func() error {
		nextProcessed, nextEmitted, clusterTimes := c.changeStreamProgress()
		currentOpTime, err := getClusterOpTime(ctx, c.client)
		if err != nil {
			return fmt.Errorf("getting cluster op time: %w", err)
		}

		// Get and reset throughput metrics
		c.mu.Lock()
		mongoReadTime := c.totalMongoReadTime
		transcodeTime := c.totalTranscodeTime
		bytesRead := c.totalBytesRead
		c.totalMongoReadTime = 0
		c.totalTranscodeTime = 0
		c.totalBytesRead = 0
		lookedUpDocs := c.lookedUpDocs
		c.lookedUpDocs = make(map[string]int)
		c.mu.Unlock()

		// "lag" is an estimate of how far behind we are on reading change
		// streams event for each database change stream.
		lag := make(map[string]string)
		for db, latestEventTs := range clusterTimes {
			lag[db] = (time.Duration(currentOpTime.T-latestEventTs.T) * time.Second).String()
		}

		if nextProcessed != initialProcessed {
			mbRead := float64(bytesRead) / (1024 * 1024)
			throughputMBps := mbRead / streamLoggerInterval.Seconds()

			log.WithFields(log.Fields{
				"events":                nextProcessed - initialProcessed,
				"docs":                  nextEmitted - initialEmitted,
				"lookedUpDocs":          lookedUpDocs,
				"latestClusterOpTime":   currentOpTime,
				"lastEventClusterTimes": clusterTimes,
				"lag":                   lag,
				"mongoReadTime":         mongoReadTime.String(),
				"transcodeTime":         transcodeTime.String(),
				"bytesReadMB":           fmt.Sprintf("%.2f", mbRead),
				"throughputMBps":        fmt.Sprintf("%.2f", throughputMBps),
			}).Info("processed change stream events")
		} else {
			log.Info("change stream idle")
		}

		initialProcessed = nextProcessed
		initialEmitted = nextEmitted
		return nil
	}

	for {
		select {
		case <-time.After(streamLoggerInterval):
			if err := logProgress(); err != nil {
				return err
			}
		case <-streamsDone.Done():
			if err := logProgress(); err != nil {
				// Avoid clobbering an error which is likely more causal if the
				// change streams completed prematurely with an error.
				log.WithError(err).Warn("error logging change stream progress")
			}
			return streamsDone.Err()
		}
	}
}

// rewindToSplitEvent repositions a stream which resumed partway through a split
// event back to the event itself, so that MongoDB delivers it whole. It reports
// whether the stream was repositioned, and errors if it should not continue.
//
// Every fragment carries the cluster time of the event it belongs to, so a
// fragment which arrives without the ones before it names the position to
// return to. The event itself is never captured twice: fragments emit no
// document until the last one arrives, so an event interrupted partway was
// never emitted, and neither was anything after it.
//
// Events sharing that cluster time are re-delivered, since a position is only
// precise to a timestamp and its increment: the other writes of a transaction
// or of a batched insert are captured again. Documents reduce last-write-wins,
// so re-capturing one already captured is absorbed.
//
// A reopen which fails, for any reason, fails the capture. Fragments are only
// ever delivered from an oplog entry which still exists, so if the oplog has
// moved past the event the capture fails on resume before a fragment arrives,
// as it does for any other position the oplog no longer reaches. A failure here
// is therefore transient, and a restart re-runs this recovery from the same
// checkpoint. Skipping the event instead would be silent data loss.
//
// This rewindToSplitEvent functionality should only be needed for recovery of
// a capture that checkpointed a mid-split resume token prior to that being
// prevented. Once that recovery is completed, we could remove all this handling
// since the situation it addresses will no longer be possible.
func (c *capture) rewindToSplitEvent(ctx context.Context, s *changeStream) (bool, error) {
	if s.reopenAt == nil {
		return false, nil
	}

	at, err := extractTimestamp(getToken(s))
	if err != nil {
		return false, fmt.Errorf("reading the cluster time of a split event which resumed partway through, for %q: %w", s.db, err)
	}

	ms, err := s.reopenAt(ctx, at)
	if err != nil {
		return false, fmt.Errorf("repositioning change stream for %q to recover a split event: %w", s.db, err)
	}

	if previous := s.replaceStream(ms); previous != nil {
		if err := previous.Close(ctx); err != nil {
			log.WithField("db", s.db).WithError(err).Debug("error closing change stream which was repositioned")
		}
	}

	log.WithFields(log.Fields{
		"db":          s.db,
		"clusterTime": at,
	}).Info("repositioned change stream to recover a split event it had resumed partway through")

	return true, nil
}

// closeStream closes the stream's current cursor. This is the only access to ms
// from outside the producer goroutine.
func (s *changeStream) closeStream(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ms.Close(ctx)
}

// replaceStream swaps in a repositioned cursor, returning the one it replaced
// so the caller can close it.
func (s *changeStream) replaceStream(ms *mongo.ChangeStream) *mongo.ChangeStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	previous := s.ms
	s.ms = ms
	return previous
}

func getToken(s *changeStream) bson.Raw {
	tok := s.ms.ResumeToken()
	if tok == nil {
		// This should never happen. But if it did it would be very
		// difficult to debug.
		panic("change stream resume token is nil")
	}
	return tok
}

// produceStreamBatches fetches batches of events from the change stream cursor and sends
// them through the channel to be processed by a consumer.
//
// Backpressure is provided by the channel buffer (size 4). When the buffer is full,
// the producer blocks on channel send, throttling reads from MongoDB.
func (c *capture) produceStreamBatches(
	ctx context.Context,
	s *changeStream,
	batches chan<- streamBatch,
) {
	defer close(batches)

	// A stream which resumed from a position partway through a split event
	// delivers that event's remaining fragments first, and they cannot be
	// reassembled without the fragments which preceded them. Only the first
	// event read after opening can be affected.
	var checkedResumePosition bool

outer:
	for {
		var events []streamEvent
		var batchBytes int64

		// Collect all events from the current MongoDB batch. We break when
		// RemainingBatchLength() == 0 to ensure each streamBatch corresponds
		// to exactly one MongoDB cursor batch.
		readStart := time.Now()
		for s.ms.TryNext(ctx) {
			if !checkedResumePosition {
				checkedResumePosition = true
				if fragment, _, ok := splitEventFragment(s.ms.Current); ok && fragment > 1 {
					rewound, err := c.rewindToSplitEvent(ctx, s)
					if err != nil {
						select {
						case batches <- streamBatch{err: err}:
						case <-ctx.Done():
						}
						return
					} else if rewound {
						continue outer
					}
				}
			}

			rawCopy := make(bson.Raw, len(s.ms.Current))
			copy(rawCopy, s.ms.Current)
			batchBytes += int64(len(rawCopy))

			tokenCopy := make(bson.Raw, len(getToken(s)))
			copy(tokenCopy, getToken(s))

			events = append(events, streamEvent{
				raw:         rawCopy,
				resumeToken: tokenCopy,
			})

			if s.ms.RemainingBatchLength() == 0 {
				break
			}
		}
		readDuration := time.Since(readStart)

		c.mu.Lock()
		c.totalMongoReadTime += readDuration
		c.totalBytesRead += batchBytes
		c.mu.Unlock()

		// Check for cursor errors
		if err := s.ms.Err(); err != nil {
			select {
			case batches <- streamBatch{err: fmt.Errorf("change stream error: %w", err)}:
			case <-ctx.Done():
			}
			return
		}

		// Get the current resume token for the batch
		tokenCopy := make(bson.Raw, len(getToken(s)))
		copy(tokenCopy, getToken(s))

		select {
		case batches <- streamBatch{events: events, resumeToken: tokenCopy}:
		case <-ctx.Done():
			return
		}

		// When idle (no events in this batch), add a small sleep to avoid busy-waiting
		if len(events) == 0 {
			select {
			case <-time.After(10 * time.Millisecond):
			case <-ctx.Done():
				return
			}
		}
	}
}

type processedEvent struct {
	bindingIndex int
	document     json.RawMessage
	opTime       primitive.Timestamp
}

// handleIdleBatch processes an empty batch (idle signal), emitting a PBRT checkpoint
// if enough time has passed and the stream is not parked mid-split. Returns the
// opTime extracted from the resume token.
func (c *capture) handleIdleBatch(s *changeStream, token bson.Raw) (primitive.Timestamp, error) {
	if !s.midSplit && time.Since(s.lastPbrtCheckpoint) > pbrtCheckpointInterval {
		if err := c.emitPbrtCheckpoint(s, token); err != nil {
			return primitive.Timestamp{}, err
		}
	}
	opTime, err := extractTimestamp(token)
	if err != nil {
		log.WithError(err).Debug("failed to extract timestamp from idle signal resume token")
		return primitive.Timestamp{}, nil
	}
	return opTime, nil
}

// processBatch processes all events in a batch, returning the latest opTime from the batch.
// Documents are accumulated by binding and emitted in bulk using Documents(), with a single
// Checkpoint() at the end of the batch to minimize overhead.
func (c *capture) processBatch(
	ctx context.Context,
	s *changeStream,
	batch streamBatch,
) (primitive.Timestamp, error) {
	if len(batch.events) == 0 {
		return c.handleIdleBatch(s, batch.resumeToken)
	}

	var lastOpTime primitive.Timestamp

	docsByBinding := make(map[int][]json.RawMessage)
	var lastResumeToken bson.Raw
	var lastPosition eventPosition
	var emittedCount int

	rawDocs := make([]bson.Raw, len(batch.events))
	positions := make([]eventPosition, len(batch.events))
	opts := make([]transcodeOptions, len(batch.events))
	for i, ev := range batch.events {
		rawDocs[i] = ev.raw

		// Use the event's own token, because the resume token of the last event
		// in a batch may be a later post-batch token.
		if fragment, _, ok := splitEventFragment(ev.raw); !ok || fragment == 1 {
			id, _ := ev.raw.Lookup("_id").DocumentOK()
			at, err := extractTimestamp(id)
			if err != nil {
				return primitive.Timestamp{}, fmt.Errorf("extracting cluster time from event: %w", err)
			}
			s.position = s.position.next(at)
			s.binding = bindingInfo{}
		} // Later fragments are part of the same event.
		positions[i] = s.position

		if ns, ok := ev.raw.Lookup("ns").DocumentOK(); ok {
			db, _ := ns.Lookup("db").StringValueOK()
			coll, _ := ns.Lookup("coll").StringValueOK()
			s.binding = c.trackedChangeStreamBindings[resourceId(db, coll)]
		}
		opts[i].patches = s.binding.resource.PatchUpdates
		if s.binding.emitClusterTime {
			opts[i].clusterTime = &clusterTime{int64(s.position.at.T), int64(s.position.at.I), s.position.ordinal}
		}
	}

	transcodeStart := time.Now()
	responses, err := c.transcoder.TranscodeBatch(rawDocs, opts)
	transcodeDuration := time.Since(transcodeStart)
	if err != nil {
		return primitive.Timestamp{}, fmt.Errorf("transcoding batch: %w", err)
	}

	c.mu.Lock()
	c.totalTranscodeTime += transcodeDuration
	c.mu.Unlock()

	emitDocs := func() error {
		for bindingIndex, docs := range docsByBinding {
			if err := c.output.Documents(bindingIndex, docs...); err != nil {
				return fmt.Errorf("outputting documents for binding %d: %w", bindingIndex, err)
			}
		}
		clear(docsByBinding)
		return nil
	}

	c.mergeLookups(responses)
	lookupLimit := 1 // Until we know how large the documents are.
	for i, resp := range responses {
		ev := batch.events[i]

		if resp.LookupEvent != nil {
			// Emit as we go, because a batch of small events can look up many large documents.
			if err := emitDocs(); err != nil {
				return primitive.Timestamp{}, err
			}
			if lookupLimit, err = c.lookupDocuments(ctx, responses[i:], opts[i:], lookupLimit); err != nil {
				return primitive.Timestamp{}, err
			}
			resp = responses[i]
		}
		responses[i] = nil

		s.midSplit = isMidSplitEvent(ev.raw)

		c.mu.Lock()
		c.processedStreamEvents++
		c.mu.Unlock()

		if opTime, err := extractTimestamp(ev.resumeToken); err != nil {
			return primitive.Timestamp{}, fmt.Errorf("extracting timestamp from resume token: %w", err)
		} else {
			lastOpTime = opTime
		}

		if resp.IsSkip && resp.FullDocumentMissing {
			rid := resourceId(resp.Database, resp.Collection)
			_, tracked := c.trackedChangeStreamBindings[rid]
			if tracked && c.fullDocRequired[resp.Database] {
				return primitive.Timestamp{}, fmt.Errorf(
					"fullDocument was missing for a change event on %s.%s: the collection must have changeStreamPreAndPostImages enabled",
					resp.Database, resp.Collection,
				)
			}
			// UpdateLookup database: a null fullDocument means the document was not
			// in the majority-committed snapshot at lookup time, so this non-delete
			// event is dropped and the cursor advances past it. This is normally a
			// delete/lookup race, but we have not confirmed whether these
			// nulls are always real deletes or whether some other condition
			// causes a null fullDocument. Log identifying details so a skipped
			// event can be correlated against a reported missing document. Limited
			// to tracked bindings to avoid noise from collections that are not being captured.
			if tracked {
				opType, _ := ev.raw.Lookup("operationType").StringValueOK()
				log.WithFields(log.Fields{
					"database":      resp.Database,
					"collection":    resp.Collection,
					"operationType": opType,
					"documentID":    ev.raw.Lookup("documentKey", "_id").String(),
					"clusterTime":   ev.raw.Lookup("clusterTime").String(),
				}).Debug("skipping change event with null fullDocument (document absent at lookup time)")
			}
			continue
		}

		if resp.IsSkip {
			continue
		}

		binding, tracked := c.trackedChangeStreamBindings[resourceId(resp.Database, resp.Collection)]
		if !tracked {
			continue
		}

		docsByBinding[binding.index] = append(docsByBinding[binding.index], resp.Document)
		if resp.SecondDocument != nil {
			docsByBinding[binding.index] = append(docsByBinding[binding.index], resp.SecondDocument)
		}
		lastResumeToken = ev.resumeToken
		lastPosition = positions[i]
		emittedCount++
	}

	// Emit all documents for each binding, then a single checkpoint
	if emittedCount > 0 {
		if err := emitDocs(); err != nil {
			return primitive.Timestamp{}, err
		}

		if err := c.checkpointResumeToken(s, lastResumeToken, lastPosition); err != nil {
			return primitive.Timestamp{}, fmt.Errorf("batch checkpoint: %w", err)
		}

		c.mu.Lock()
		c.emittedStreamDocs += emittedCount
		if !lastOpTime.IsZero() {
			c.lastEventClusterTime[s.db] = lastOpTime
		}
		c.mu.Unlock()
	} else if !s.midSplit && time.Since(s.lastPbrtCheckpoint) > pbrtCheckpointInterval {
		// No documents emitted, but we can still emit a PBRT checkpoint
		lastEvent := batch.events[len(batch.events)-1]
		if err := c.emitPbrtCheckpoint(s, lastEvent.resumeToken); err != nil {
			return primitive.Timestamp{}, err
		}
	}

	return lastOpTime, nil
}

// emitPbrtCheckpoint emits a post-batch resume token checkpoint.
func (c *capture) emitPbrtCheckpoint(s *changeStream, token bson.Raw) error {
	if err := c.checkpointResumeToken(s, token, s.position); err != nil {
		return fmt.Errorf("pbrt stream checkpoint: %w", err)
	}
	s.lastPbrtCheckpoint = time.Now()

	return nil
}

// checkpointResumeToken emits a checkpoint of a stream's resume token, given the
// position of the last event at or before it. The position's ordinal is included
// only if it's used, because older connector versions can't read a state having it.
func (c *capture) checkpointResumeToken(s *changeStream, token bson.Raw, position eventPosition) error {
	stateUpdate := captureState{DatabaseResumeTokens: map[string]bson.Raw{s.db: token}}
	if s.savesOrdinal {
		ordinal, err := position.ordinalAt(token)
		if err != nil {
			return fmt.Errorf("extracting timestamp from resume token: %w", err)
		}
		stateUpdate.DatabaseEventOrdinals = map[string]int64{s.db: ordinal}
	}
	cpJson, err := json.Marshal(stateUpdate)
	if err != nil {
		return fmt.Errorf("serializing: %w", err)
	}
	if err := c.output.Checkpoint(cpJson, true); err != nil {
		return fmt.Errorf("outputting: %w", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.state.DatabaseResumeTokens[s.db] = token
	maps.Copy(c.state.DatabaseEventOrdinals, stateUpdate.DatabaseEventOrdinals)

	return nil
}

func (c *capture) changeStreamProgress() (int, int, map[string]primitive.Timestamp) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.processedStreamEvents, c.emittedStreamDocs, c.lastEventClusterTime
}

func resourceId(database string, collection string) string {
	return fmt.Sprintf("%s.%s", database, collection)
}

// extractTimestamp extracts the timestamp from a resume token. The hex-encoded
// bytes of the resume take contain a 4-byte timestamp and a 4-byte increment,
// which are used to create a primitive.Timestamp.
//
// When sorted, MongoDB resume tokens are in timestamp order, so this structure
// is expected to stay stable.
func extractTimestamp(token bson.Raw) (primitive.Timestamp, error) {
	dataValue, err := token.LookupErr("_data")
	if err != nil {
		return primitive.Timestamp{}, fmt.Errorf("_data field not found in resume token")
	}

	dataString, ok := dataValue.StringValueOK()
	if !ok {
		return primitive.Timestamp{}, fmt.Errorf("_data field of type %q was not a string", dataValue.Type.String())
	}

	payloadBytes, err := hex.DecodeString(dataString)
	if err != nil {
		return primitive.Timestamp{}, fmt.Errorf("failed to hex-decode token payload: %w", err)
	}

	if l := len(payloadBytes); l < 9 {
		return primitive.Timestamp{}, fmt.Errorf("token payload %d too short for timestamp extraction", l)
	}

	// Extract timestamp (bytes 1-4) and increment (bytes 5-8).
	timestampSeconds := binary.BigEndian.Uint32(payloadBytes[1:5])
	increment := binary.BigEndian.Uint32(payloadBytes[5:9])

	return primitive.Timestamp{T: timestampSeconds, I: increment}, nil
}

// isMidSplitEvent reports whether a change event is a non-final fragment of an
// event split by $changeStreamSplitLargeEvent. A resume token for such an event
// must never be checkpointed: resuming from a fragment's token delivers the
// *next* fragment, and the fragments already consumed live only in the
// transcoder's memory, which does not survive a restart.
//
// An event carrying a splitEvent which cannot be read is reported as mid-split.
// The two outcomes are not symmetric: suppressing a checkpoint costs nothing
// more than a delayed resume token, while checkpointing a fragment position
// wedges the capture in a way it cannot recover from on its own.
func isMidSplitEvent(raw bson.Raw) bool {
	if _, err := raw.LookupErr("splitEvent"); err != nil {
		return false
	}

	fragment, of, ok := splitEventFragment(raw)
	if !ok {
		return true
	}
	return fragment < of
}

// splitEventFragment reports an event's position within an event split by
// $changeStreamSplitLargeEvent. ok is false when the event is not a fragment,
// and also when it carries a splitEvent which cannot be read.
func splitEventFragment(raw bson.Raw) (fragment int32, of int32, ok bool) {
	fragment, fragmentOk := raw.Lookup("splitEvent", "fragment").Int32OK()
	of, ofOk := raw.Lookup("splitEvent", "of").Int32OK()
	if !fragmentOk || !ofOk {
		return 0, 0, false
	}
	return fragment, of, true
}
