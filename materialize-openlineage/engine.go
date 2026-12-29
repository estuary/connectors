package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

// timings are the engine's waits.
type timings struct {
	// verifyInterval is how often the destination is read when the catalog has
	// not changed, to catch what changed there without the catalog saying so:
	// a table re-created by hand, or cleared of all its lineage by someone
	// else.
	verifyInterval time.Duration
	// recheckDelay is how long after a catalog change the destination is read
	// once more. A materialization re-creates a table some time after the
	// build that asks for it goes live, and lineage published before then
	// went with the table that was dropped.
	recheckDelay time.Duration
	// failureGrace is the least time a failure has to last before the task
	// fails for it, however short the poll interval.
	failureGrace time.Duration
	// statusRepeat is how long after the task starts its status is reported a
	// second time. The control plane shows a status only if it is newer than
	// the task's activation, which it stamps some seconds after the task has
	// started and reported for the first time.
	statusRepeat time.Duration
	// statusHold is how long after something else in the process has reported
	// a status the task reports its own again. It is long enough for the two
	// log lines to carry different timestamps, in that order.
	statusHold time.Duration
}

var defaultTimings = timings{
	verifyInterval: 6 * time.Hour,
	recheckDelay:   15 * time.Minute,
	failureGrace:   10 * time.Minute,
	statusRepeat:   time.Minute,
	statusHold:     2 * time.Second,
}

const (
	// A failure that may pass on its own fails the task once it has lasted
	// this many polls in a row, and for failureGrace: the control plane or the
	// destination not answering, or one table's lineage not going through. A
	// table is created a little after the build that adds it, and either
	// service has the odd bad minute.
	failureTolerance = 3
	// readBatch is how many targets the destination is asked about at a time.
	readBatch = 10
)

// streak is a run of polls on which something failed.
type streak struct {
	polls int
	since time.Time
}

// extend counts one more failed poll.
func (s streak) extend(now time.Time) streak {
	if s.polls == 0 {
		s.since = now
	}
	s.polls++
	return s
}

// lasted reports whether a streak is long enough to fail the task for.
func (e *engine) lasted(s streak, now time.Time) bool {
	return s.polls >= failureTolerance && now.Sub(s.since) >= e.timing.failureGrace
}

type scope struct {
	prefix      string
	columnLevel bool
}

// assertion is what the catalog says of one target at one poll, as far as the
// destination is concerned: the stamp of its event, and its backfill counter,
// which moves when the table may have been re-created.
type assertion struct {
	stamp    string
	backfill uint32
}

// engine keeps a destination in step with the catalog. Each cycle reads the
// catalog and works out the events the destination should hold, asks the
// destination what this task has published, and publishes and deletes until
// the two agree.
//
// It keeps no record of what it has published. What it remembers between
// cycles lasts only as long as the process, and decides two things: when the
// destination is worth reading again, and when a failure has lasted long
// enough to fail the task. What is published and what is deleted is always
// worked out from what the destination returns.
type engine struct {
	cp           *controlPlane
	dest         destination
	scopes       []scope
	pollInterval time.Duration
	limits       deliveryLimits
	timing       timings
	now          func() time.Time

	// specs caches each prefix's parsed specs by catalog name, so that a poll
	// fetches only the specs rebuilt since the last one.
	specs map[string]map[string]*catalogSpec
	// advisory is why each prefix publishes nothing, if it does, and note is
	// why the destination is sent less than the catalog holds. Each is logged
	// when it changes, and is part of the status.
	advisory map[string]string
	note     string

	// reconciled is what the catalog asserted the last time the destination
	// was brought in line with it. While the catalog still asserts exactly
	// that, the destination is left alone until the next verification.
	reconciled map[string]assertion
	// started is set once the destination has been read.
	started bool
	// retry is set when the last reconcile left something to try again on the
	// next poll.
	retry bool
	// nextVerify and recheckAt are when the destination is next due a read
	// without the catalog having changed.
	nextVerify, recheckAt time.Time
	// controlPlaneFailures and destinationFailures are the polls in a row on
	// which the service could not be used.
	controlPlaneFailures, destinationFailures streak
	// failing is, per target, the reconciles in a row that could not bring it
	// in line.
	failing map[string]streak
	// status is what the task last had to say for itself, set with say. It is
	// reported after every poll, whether or not it has changed, and again
	// after anything else in the process reports one. See status.go. settled
	// and settledWork are the reconcile it was last worked out from.
	statusMu    sync.Mutex
	status      string
	settled     *pass
	settledWork []*target
}

func newEngine(cp *controlPlane, dest destination, scopes []scope, pollInterval time.Duration) *engine {
	return &engine{
		cp: cp, dest: dest, scopes: scopes, pollInterval: pollInterval,
		limits:   defaultLimits,
		timing:   defaultTimings,
		now:      time.Now,
		specs:    map[string]map[string]*catalogSpec{},
		advisory: map[string]string{},
		failing:  map[string]streak{},
	}
}

// run cycles until the context ends, which returns nil, or until the task
// should fail, which returns why.
func (e *engine) run(ctx context.Context) error {
	if len(e.scopes) == 0 {
		log.Warnf("No catalog prefixes are configured. Lineage this task published earlier is being removed from %s, and nothing new is published.", e.dest.describe())
	}
	e.say(e.starting())
	e.report()
	defer e.holdStatus()()

	tick := time.NewTicker(e.pollInterval)
	defer tick.Stop()
	repeat := time.After(e.timing.statusRepeat)
	for {
		if err := e.cycle(ctx); ctx.Err() != nil {
			return nil
		} else if err != nil {
			e.say("Not publishing lineage, and the task is failing: " + short(err))
			e.report()
			return err
		}
		e.report()

		for polled := false; !polled; {
			select {
			case <-ctx.Done():
				return nil
			case <-repeat:
				e.report()
			case <-tick.C:
				polled = true
			}
		}
	}
}

// say sets the task's status.
func (e *engine) say(status string) {
	e.statusMu.Lock()
	e.status = status
	e.statusMu.Unlock()
}

// report gives the control plane the task's status, as a log line it reads as
// one. The control plane shows the newest status it has, and only one newer
// than the task's activation, so the task reports after every poll.
func (e *engine) report() {
	e.statusMu.Lock()
	defer e.statusMu.Unlock()
	if e.status != "" {
		log.WithContext(ownStatus).WithField("eventType", "connectorStatus").Info(e.status)
	}
}

// ownStatus marks a status log line as this package's.
var ownStatus = context.WithValue(context.Background(), ownStatusKey{}, true)

type ownStatusKey struct{}

// statusWatch is a log hook that notices a connector status reported by
// anything other than the engine.
type statusWatch struct {
	seen chan struct{}
	off  atomic.Bool
}

func (w *statusWatch) Levels() []log.Level { return log.AllLevels }

func (w *statusWatch) Fire(entry *log.Entry) error {
	if w.off.Load() || entry.Data["eventType"] != "connectorStatus" {
		return nil
	}
	if entry.Context != nil && entry.Context.Value(ownStatusKey{}) != nil {
		return nil
	}
	select {
	case w.seen <- struct{}{}:
	default:
	}
	return nil
}

// holdStatus keeps the task's status the newest one the control plane has,
// until the returned function is called.
//
// The shared transaction loop reports statuses of its own, for the progress of
// transactions. A task with no bindings has no transactions, so a minute after
// its first Acknowledge the loop reports "Waiting, no new collection data",
// and that would replace the task's status until the next poll. Both are log lines
// of the same event type, so a hook on the logger sees the loop's, and the
// task's is reported again a moment later. That runs apart from the polling,
// so that a long poll does not delay it.
//
// A hook cannot be taken off the logger. It is switched off instead, and one
// is added per process: the engine runs once, for as long as the process does.
func (e *engine) holdStatus() (release func()) {
	watch := &statusWatch{seen: make(chan struct{}, 1)}
	log.AddHook(watch)
	stop, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			case <-watch.seen:
			}
			select {
			case <-stop:
				return
			case <-time.After(e.timing.statusHold):
			}
			e.report()
		}
	}()
	return func() {
		watch.off.Store(true)
		close(stop)
		<-stopped
	}
}

// cycle polls the catalog once and, if there may be something to do, brings
// the destination in line with it. It returns an error only when the task
// should fail.
func (e *engine) cycle(ctx context.Context) error {
	now := e.now()
	want, err := e.plan(ctx)
	var denied deniedError
	if errors.As(err, &denied) {
		return err
	} else if err != nil {
		// Without the whole catalog, an edge that is merely unread would look
		// like one the catalog had dropped. Nothing is reconciled.
		e.controlPlaneFailures = e.controlPlaneFailures.extend(now)
		if e.lasted(e.controlPlaneFailures, now) {
			return fmt.Errorf("the Estuary control plane could not be read on %d polls in a row, so lineage is not being kept up to date: %w", e.controlPlaneFailures.polls, err)
		}
		log.WithField("consecutive", e.controlPlaneFailures.polls).
			Warnf("Could not read the catalog from the Estuary control plane: %s. Lineage in %s is left as it is, and the next poll tries again.%s",
				inline(err), e.dest.describe(), again(e.controlPlaneFailures.polls))
		e.say(fmt.Sprintf("Waiting on the Estuary control plane: the catalog could not be read on the last %s (%s). Lineage in %s is unchanged until it can be.",
			polls(e.controlPlaneFailures.polls), short(err), e.dest.describe()))
		return nil
	}
	e.controlPlaneFailures = streak{}

	asserted := make(map[string]assertion, len(want.events))
	for key, ev := range want.events {
		asserted[key] = assertion{stamp: ev.stamp, backfill: ev.backfill}
	}
	changed := !e.started || !maps.Equal(asserted, e.reconciled)
	recheck := !e.recheckAt.IsZero() && !now.Before(e.recheckAt)
	if !changed && !e.retry && !recheck && now.Before(e.nextVerify) {
		// Nothing to do, but the status may have something new to say: the
		// control plane is answering again, or a prefix has gained its first
		// materialization of some other store.
		if e.settled != nil {
			e.say(e.summarize(e.settled, e.settledWork))
		}
		return nil
	}

	err = e.reconcile(ctx, want, now)
	if ctx.Err() != nil {
		return nil
	}
	e.started, e.reconciled = true, asserted
	e.nextVerify = now.Add(e.timing.verifyInterval)
	if changed {
		e.recheckAt = now.Add(e.timing.recheckDelay)
	} else if recheck {
		e.recheckAt = time.Time{}
	}
	return err
}

// wanted is what one poll of the catalog asks of the destination.
type wanted struct {
	// events are the events the destination should hold, by the key of their
	// target.
	events map[string]*lineageEvent
	// keep is the rendering's: targets to leave alone if the task has
	// published into them, by key, each with why.
	keep map[string]string
}

// plan reads the catalog under every prefix and renders the events the
// destination should hold. It fails if any prefix could not be read.
func (e *engine) plan(ctx context.Context) (wanted, error) {
	prefixes := make([]prefixSpecs, 0, len(e.scopes))
	for _, sc := range e.scopes {
		specs, err := e.poll(ctx, sc)
		if err != nil {
			return wanted{}, fmt.Errorf("reading the catalog under %q: %w", sc.prefix, err)
		}
		prefixes = append(prefixes, prefixSpecs{specs: specs, columnLevel: sc.columnLevel})
	}

	graph := buildGraph(prefixes...)
	r := e.dest.render(graph)
	for _, n := range graph.notes {
		log.Debug(n)
	}

	// Say why less is published than the catalog holds, once per change of
	// reason. The destination knows why it left a table out. If it has nothing
	// to say and there is still nothing to publish, no materialization writes
	// to it at all.
	note := r.note
	if note == "" && len(r.events) == 0 && len(graph.materialized) > 0 {
		note = fmt.Sprintf("None of the materializations %s write to %s, so there is no lineage to publish.", e.under(), e.dest.describe())
	}
	if note != e.note {
		if e.note = note; note != "" {
			log.Warn(note)
		}
	}
	log.WithFields(log.Fields{"tables": len(r.events), "left_out": r.withheld}).Debug("read the catalog")

	want := wanted{events: make(map[string]*lineageEvent, len(r.events)), keep: r.keep}
	for i := range r.events {
		want.events[e.dest.key(r.events[i].target)] = &r.events[i]
	}
	return want, nil
}

// poll brings one prefix's cached specs up to date.
func (e *engine) poll(ctx context.Context, sc scope) (map[string]*catalogSpec, error) {
	discovered, err := e.cp.discover(ctx, sc.prefix)
	if err != nil {
		return nil, err
	}

	cache := e.specs[sc.prefix]
	if cache == nil {
		cache = map[string]*catalogSpec{}
		e.specs[sc.prefix] = cache
	}

	var rebuilt []string
	for name, ls := range discovered {
		if cached := cache[name]; cached == nil || cached.buildID != ls.LastBuildID {
			rebuilt = append(rebuilt, name)
		}
	}
	sort.Strings(rebuilt)

	detail, err := e.cp.detail(ctx, rebuilt)
	if err != nil {
		return nil, err
	}
	for _, name := range rebuilt {
		ls := detail[name]
		if ls == nil {
			// Building events without it would read as lineage having been removed.
			return nil, fmt.Errorf("the control plane listed %s but returned no spec for it", name)
		}
		parsed, err := parseCatalogSpec(name, ls)
		if err != nil {
			return nil, err
		}
		cache[name] = parsed
	}
	for name := range cache {
		if _, ok := discovered[name]; !ok {
			delete(cache, name)
		}
	}

	advisory := prefixAdvisory(sc.prefix, discovered)
	if advisory != e.advisory[sc.prefix] {
		e.advisory[sc.prefix] = advisory
		if advisory != "" {
			log.WithField("prefix", sc.prefix).Warn(advisory)
		}
	}
	log.WithFields(log.Fields{"prefix": sc.prefix, "specs": len(discovered), "rebuilt": len(rebuilt)}).
		Debug("read the prefix")
	return cache, nil
}

// prefixAdvisory says why a prefix holding these specs publishes no lineage,
// or nothing if it may.
func prefixAdvisory(prefix string, specs map[string]*liveSpec) string {
	var materializations int
	for _, ls := range specs {
		if strings.EqualFold(ls.CatalogType, "materialization") {
			materializations++
		}
	}
	switch {
	case len(specs) == 0:
		return fmt.Sprintf("There are no captures, collections or materializations under prefix `%s`, so nothing is published for it. Check the prefix for a typo.", prefix)
	case materializations == 0:
		return fmt.Sprintf("Prefix `%s` has no materializations, so nothing is published for it. Lineage is published for the tables that materializations write.", prefix)
	}
	return ""
}

// target is the work one reconcile has to do for one target.
type target struct {
	key string
	// id names the target the way the destination's held and remove take it,
	// and shown the way it is spelled to whoever reads a status or a log line.
	id    datasetID
	shown string
	// ev is the event the catalog asserts for it, or nil when the catalog no
	// longer asserts anything and what this task published is to be removed.
	ev *lineageEvent
	// read is set when the destination has to be asked what it holds into the
	// target before anything is done.
	read bool
	// removals are deleted first, and anchors once every removal has gone
	// through.
	removals, anchors []edge
	// cause is why the target could not be brought in line, if it could not.
	// parked says it is not worth trying again until the destination is next
	// due a read. fail sets both.
	cause  error
	parked bool
	// skipped is set when a call the target needed was never made, because time
	// ran out or the destination stopped answering.
	skipped bool
}

// blocked reports whether the target's remaining steps should be left alone.
func (t *target) blocked() bool { return t.cause != nil || t.skipped }

// fail records why the target could not be brought in line. A table has
// several edges, and the first failure says enough about it.
func (t *target) fail(cause error, parked bool) {
	if t.cause == nil {
		t.cause, t.parked = cause, parked
	}
}

// subject names the target for a message that has not yet said what it is
// about.
func (t *target) subject() string {
	if t.ev != nil {
		return fmt.Sprintf("table %s, written by %s", t.name(), t.ev.writer())
	}
	return "table " + t.name()
}

// problem is the target's failure with its subject in front, for a message
// about more than one target.
func (t *target) problem() error {
	return fmt.Errorf("%s: %w", t.subject(), t.cause)
}

// reconcile asks the destination what this task has published, and publishes
// and deletes until that is what the catalog asserts. It returns an error only
// when the task should fail.
func (e *engine) reconcile(ctx context.Context, want wanted, now time.Time) error {
	p := &pass{e: e, ctx: ctx, now: now, deadline: time.Now().Add(e.limits.budget), asserted: len(want.events)}
	e.retry = true

	var have map[string]publishedTarget
	errs := p.run(1, func(int) func(context.Context) error {
		return func(ctx context.Context) (err error) {
			have, err = e.dest.published(ctx)
			return err
		}
	})
	if p.fatal != nil || ctx.Err() != nil {
		return p.fatal
	} else if errors.Is(errs[0], errSkipped) {
		return e.unavailable(now, fmt.Sprintf("%s did not say which tables this task has published lineage for in the time a poll is given", e.dest.describe()))
	} else if errs[0] != nil {
		return e.unavailable(now, fmt.Sprintf("Could not read from %s which tables this task has published lineage for: %s", e.dest.describe(), inline(errs[0])))
	}

	// A target the destination holds a different stamp for has changed, and
	// one the catalog no longer asserts is stale. Both are read before
	// anything is deleted. One the destination does not list has nothing of
	// this task's in it.
	var work []*target
	for key, ev := range want.events {
		switch held, ok := have[key]; {
		case !ok:
			work = append(work, &target{key: key, id: ev.target, shown: e.dest.show(ev.target), ev: ev})
		case held.stamp != ev.stamp:
			work = append(work, &target{key: key, id: held.target, shown: e.dest.show(held.target), ev: ev, read: true})
		}
	}
	kept := map[string][]string{}
	for key, held := range have {
		switch reason, keep := want.keep[key]; {
		case want.events[key] != nil:
		case keep:
			// The destination has a reason to think the catalog still means this
			// target, and deleting on a misreading is worse than leaving it.
			kept[reason] = append(kept[reason], e.dest.show(held.target))
		default:
			work = append(work, &target{key: key, id: held.target, shown: e.dest.show(held.target), read: true})
		}
	}
	// Said once for each reason, however many tables it covers.
	for _, reason := range slices.Sorted(maps.Keys(kept)) {
		names := kept[reason]
		sort.Strings(names)
		p.kept += len(names)
		log.WithField("tables", len(names)).Warnf("Left the lineage already published for %s untouched (%s): %s", tables(len(names)), listed(names), reason)
	}
	sort.Slice(work, func(i, j int) bool { return work[i].key < work[j].key })
	if len(work) == 0 {
		log.WithField("tables", len(want.events)).Debug("lineage is already up to date")
		return e.settle(p, nil)
	}

	e.read(p, work)
	// A changed target has lineage to take apart before its event is sent. Its
	// event goes out under its trial stamp first, so that nothing is deleted
	// for an event the destination would turn down. Then the deletes, then the
	// event under its own stamp. A target left with a delete outstanding is
	// not sent, so that it still reads as changed on the next poll. Stale
	// targets are cleared last, and lose the edge they are listed by after
	// every other.
	replaced := func(t *target) bool { return t.ev != nil && len(t.removals) > 0 }
	p.send(work, replaced, true)
	p.remove(work, false, func(t *target) []edge {
		if t.ev == nil {
			return nil
		}
		return t.removals
	})
	p.send(work, func(t *target) bool { return t.ev != nil }, false)
	p.remove(work, false, func(t *target) []edge {
		if t.ev != nil {
			return nil
		}
		return t.removals
	})
	p.remove(work, true, func(t *target) []edge { return t.anchors })
	if p.fatal != nil || ctx.Err() != nil {
		return p.fatal
	}
	return e.settle(p, work)
}

// read asks the destination what it holds into every target that has to be
// read, and works out what to delete from each.
func (e *engine) read(p *pass, work []*target) {
	var reads []*target
	for _, t := range work {
		if t.read {
			reads = append(reads, t)
		}
	}
	var mu sync.Mutex
	held := map[string][]heldEdge{}
	// fetch reads each group in one call, and returns each group's error.
	fetch := func(groups [][]*target) []error {
		return p.run(len(groups), func(i int) func(context.Context) error {
			ids := make([]datasetID, len(groups[i]))
			for j, t := range groups[i] {
				ids[j] = t.id
			}
			return func(ctx context.Context) error {
				got, err := e.dest.held(ctx, ids)
				mu.Lock()
				defer mu.Unlock()
				maps.Copy(held, got)
				return err
			}
		})
	}

	failed := map[*target]error{}
	var alone [][]*target
	groups := slices.Collect(slices.Chunk(reads, readBatch))
	for i, err := range fetch(groups) {
		var rejected rejectedError
		for _, t := range groups[i] {
			if errors.As(err, &rejected) && len(groups[i]) > 1 {
				// The destination turned the group down, which may be about one
				// target in it. Each is read again by itself, so that one
				// target's problem is its own.
				alone = append(alone, []*target{t})
			} else {
				failed[t] = err
			}
		}
	}
	for i, err := range fetch(alone) {
		failed[alone[i][0]] = err
	}

	for _, t := range reads {
		edges, ok := held[t.key]
		switch err := failed[t]; {
		case errors.Is(err, errSkipped):
			t.skipped = true
			continue
		case err != nil:
			t.fail(fmt.Errorf("reading the lineage %s has for it: %w", e.dest.describe(), err), false)
			continue
		case !ok && t.ev == nil:
			// Listed a moment ago and not found now: dropped in between, or out
			// of the credentials' sight. Either way there is nothing to delete
			// from it until it is listed and found.
			t.fail(fmt.Errorf("%s lists lineage this task published for it, but can no longer find the table, or its role can no longer see it", e.dest.describe()), true)
			continue
		}

		wanted := map[string]*edge{}
		if t.ev != nil {
			for i := range t.ev.edges {
				wanted[e.dest.key(t.ev.edges[i].Source)] = &t.ev.edges[i]
			}
		}
		for _, h := range edges {
			switch want := wanted[e.dest.key(h.Source)]; {
			case !h.owned:
				// Another task's or another tool's, whatever the catalog says.
			case h.anchor && t.ev == nil:
				t.anchors = append(t.anchors, h.edge)
			case want == nil:
				t.removals = append(t.removals, h.edge)
			case want.direct:
				// The edge is still wanted, but the columns it carried under the
				// stamp being replaced are not known, and a destination that
				// keeps edges keeps the ones a later event leaves out. Deleting
				// it takes its columns with it, and the event puts it back.
				t.removals = append(t.removals, h.edge)
			}
		}
	}
}

// settle records what a reconcile came to, and fails the task for anything
// that has lasted too long.
func (e *engine) settle(p *pass, work []*target) error {
	if p.halted {
		return e.unavailable(p.now, e.dest.describe()+" stopped answering part-way through a poll")
	}
	e.destinationFailures = streak{}
	e.retry = p.deferred > 0
	e.settled, e.settledWork = p, work
	e.say(e.summarize(p, work))

	failing := map[string]streak{}
	var broken []string
	var failed, lasting int
	for _, t := range work {
		fields := log.WithField("table", t.name())
		// The start of every message about lineage that could not be removed.
		stale := fmt.Sprintf("Could not remove lineage for table %s, which no materialization %s writes any more", t.name(), e.under())
		switch {
		case t.cause == nil:
			e.retry = e.retry || t.skipped
			continue
		case t.parked && t.ev != nil:
			// A disabled binding's table may well be gone.
			fields.WithError(t.cause).Debug("skipped a disabled binding whose table the destination cannot find")
			continue
		case t.parked:
			fields.Warnf("%s: %s. It stays in %s for now, and removing it is tried again within %s.",
				stale, inline(t.cause), e.dest.describe(), span(e.timing.verifyInterval))
			continue
		}
		failed++
		e.retry = true
		failing[t.key] = e.failing[t.key].extend(p.now)
		fields = fields.WithField("attempts", failing[t.key].polls)
		if t.ev != nil {
			fields.Warnf("Could not publish lineage for %s. Other tables are unaffected, and the next poll tries again.%s", inline(t.problem()), again(failing[t.key].polls))
		} else {
			fields.Warnf("%s: %s. The next poll tries again.%s", stale, inline(t.cause), again(failing[t.key].polls))
		}
		if e.lasted(failing[t.key], p.now) {
			broken = append(broken, t.problem().Error())
			lasting = max(lasting, failing[t.key].polls)
		}
	}
	e.failing = failing

	if len(work) > 0 {
		var did []string
		if p.published > 0 {
			did = append(did, "published lineage for "+tables(p.published))
		}
		if p.updated > 0 {
			did = append(did, "updated lineage for "+tables(p.updated))
		}
		if p.deleted == 1 {
			did = append(did, "removed 1 lineage edge")
		} else if p.deleted > 1 {
			did = append(did, fmt.Sprintf("removed %d lineage edges", p.deleted))
		}
		if failed > 0 {
			did = append(did, tables(failed)+" failed and will be retried")
		}
		if p.deferred > 0 {
			did = append(did, "ran out of this poll's time with more to do, which the next poll picks up")
		}
		if len(did) == 0 {
			did = append(did, "nothing needed changing")
		}
		done := fmt.Sprintf("Updated lineage in %s: %s", e.dest.describe(), strings.Join(did, "; "))
		log.WithFields(log.Fields{
			"published": p.published, "updated": p.updated, "deleted": p.deleted, "replaced": p.replaced, "failed": failed, "deferred": p.deferred,
		}).Info(done + ".")
	}
	if len(broken) > 0 {
		sort.Strings(broken)
		return fmt.Errorf("lineage for %s could not be published or removed on %d polls in a row. No other table is held up by it. The first: %s",
			tables(len(broken)), lasting, broken[0])
	}
	return nil
}

// unavailable counts a reconcile the destination did not answer, and fails
// the task once that has lasted. problem is a sentence, without its full stop,
// that names the destination and says what it did not do.
func (e *engine) unavailable(now time.Time, problem string) error {
	e.destinationFailures = e.destinationFailures.extend(now)
	if e.lasted(e.destinationFailures, now) {
		return fmt.Errorf("%s, on %d polls in a row, so lineage is not being kept up to date", problem, e.destinationFailures.polls)
	}
	next := ". The lineage there is left as it is, and the next poll tries again." + again(e.destinationFailures.polls)
	log.WithField("consecutive", e.destinationFailures.polls).Warn(problem + next)
	e.say("Waiting on " + e.dest.describe() + ". " + problem + next)
	return nil
}

// pass is one reconcile's calls to the destination, and what came of them.
type pass struct {
	e        *engine
	ctx      context.Context
	now      time.Time
	deadline time.Time

	// asserted is the number of targets the catalog asserts lineage for, and
	// kept the number left in place though it asserts none.
	asserted, kept int
	// published counts the tables whose lineage was sent for the first time,
	// and updated those whose lineage was sent in place of an earlier event.
	// deleted counts the edges removed for good, and replaced those removed
	// for the table's event to send again.
	published, updated int
	deleted, replaced  int
	// deferred counts calls left for the next poll because time ran out.
	deferred int
	// fatal is set when the destination refused the credentials. Nothing more
	// is called, and the task fails.
	fatal error
	// halted is set when the destination stopped answering. Nothing more is
	// called.
	halted bool
}

// run makes n calls to the destination, bounded and retried as deliver does,
// and returns each one's error. A call that was not made, because time ran
// out or the destination gave up on the whole batch, reports errSkipped.
func (p *pass) run(n int, call func(i int) func(context.Context) error) []error {
	errs := make([]error, n)
	if n == 0 {
		return errs
	}
	skip := func() []error {
		for i := range errs {
			errs[i] = errSkipped
		}
		return errs
	}
	lim := p.e.limits
	if lim.until = p.deadline; p.fatal != nil || p.halted || p.ctx.Err() != nil {
		return skip()
	} else if !time.Now().Before(p.deadline) {
		p.deferred += n
		return skip()
	}

	calls := make([]func(context.Context) error, n)
	for i := range calls {
		// No call outlasts the reconcile, however long the destination takes
		// to answer it.
		inner := call(i)
		calls[i] = func(ctx context.Context) error {
			ctx, cancel := context.WithDeadline(ctx, p.deadline)
			defer cancel()
			return inner(ctx)
		}
	}
	batch := deliver(p.ctx, lim, p.e.dest.describe(), calls)
	if batch.account != nil {
		p.fatal = batch.account
		log.Errorf("Stopping: %s cannot be used the way this task is configured: %s.", p.e.dest.describe(), inline(batch.account))
		return skip()
	}
	p.halted = batch.outage
	for i, r := range batch.results {
		if errs[i] = r.err; !r.attempted {
			errs[i] = errSkipped
			if !batch.outage && p.ctx.Err() == nil {
				p.deferred++
			}
		}
	}
	return errs
}

// errSkipped marks a call that was never made.
var errSkipped = errors.New("not attempted")

// remove deletes the edges pick returns for each target that is not blocked.
// anchors says they are the edges the task's tables are listed by, which are
// nobody's upstream source: removing one is reported as the end of clearing a
// table, and is not counted as a lineage edge. Nor is an edge the table's
// event sends again, which is deleted only to take its old columns with it.
func (p *pass) remove(work []*target, anchors bool, pick func(*target) []edge) {
	type removal struct {
		t    *target
		edge edge
	}
	var removals []removal
	for _, t := range work {
		if t.blocked() {
			continue
		}
		for _, picked := range pick(t) {
			removals = append(removals, removal{t, picked})
		}
	}
	errs := p.run(len(removals), func(i int) func(context.Context) error {
		return func(ctx context.Context) error { return p.e.dest.remove(ctx, removals[i].edge) }
	})
	for i, r := range removals {
		source := label(r.edge.Source)
		fields := log.Fields{"source": r.edge.Source.String(), "table": r.t.name()}
		switch err := errs[i]; {
		case err == nil && anchors:
			log.WithFields(fields).Infof("Finished removing what this task published into table %s. Anything another tool or task published into that table is left as it is.", r.t.name())
		case err == nil && r.t.ev == nil:
			p.deleted++
			log.WithFields(fields).Infof("Removed the lineage edge from %s to table %s: no materialization %s writes that table any more.",
				source, r.t.name(), p.e.under())
		case err == nil && r.t.ev.asserts(r.edge.Source, p.e.dest.key):
			p.replaced++
			log.WithFields(fields).Debug("removed a lineage edge that the table's updated lineage sends again")
		case err == nil:
			p.deleted++
			log.WithFields(fields).Debug("removed a lineage edge that the table's updated lineage leaves out")
		case errors.Is(err, errSkipped):
			r.t.skipped = true
		case errors.Is(err, errNothingToRemove) && r.t.ev != nil:
			// Gone already, or its target cannot be resolved, in which case the
			// event will be turned down for the same reason.
		case errors.Is(err, errNothingToRemove):
			// Read a moment ago, so the target has gone out of the credentials'
			// sight and the edge is still there.
			r.t.fail(fmt.Errorf("%s can no longer find the table, or its role can no longer see it (removing the lineage edge from %s: %w)",
				p.e.dest.describe(), source, err), true)
		case r.t.ev != nil:
			r.t.fail(fmt.Errorf("removing the lineage edge from %s, which its updated lineage replaces: %w", source, err), false)
		default:
			r.t.fail(fmt.Errorf("removing the lineage edge from %s: %w", source, err), false)
		}
	}
}

// send publishes the event of every target that matches and is not blocked,
// under its trial stamp or its own.
func (p *pass) send(work []*target, match func(*target) bool, trial bool) {
	var sends []*target
	for _, t := range work {
		if match(t) && !t.blocked() {
			sends = append(sends, t)
		}
	}
	errs := p.run(len(sends), func(i int) func(context.Context) error {
		ev := sends[i].ev
		if trial {
			ev = ev.asTrial()
		}
		return func(ctx context.Context) error { return p.e.dest.send(ctx, ev, p.now) }
	})
	for i, t := range sends {
		var rejected rejectedError
		switch err := errs[i]; {
		case err == nil && trial:
			log.WithField("table", t.name()).Debug("the destination accepted the table's updated lineage on a trial send")
		case err == nil && t.read:
			// The destination held an earlier event of this task's for it.
			p.updated++
			log.WithField("table", t.name()).Infof("Updated lineage for %s, to match your catalog.", t.subject())
		case err == nil:
			p.published++
			log.WithField("table", t.name()).Infof("Published lineage for %s.", t.subject())
		case errors.Is(err, errSkipped):
			t.skipped = true
		default:
			// A disabled binding's table may well be gone.
			t.fail(err, errors.As(err, &rejected) && rejected.unresolved && !t.ev.active)
		}
	}
}
