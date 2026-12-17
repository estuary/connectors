package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/estuary/connectors/go/common"
	"github.com/estuary/connectors/go/encrow"
	"github.com/estuary/connectors/go/schedule"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/source-boilerplate"
	pc "github.com/estuary/flow/go/protocols/capture"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/sirupsen/logrus"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

const (
	// When processing large tables we like to emit checkpoints every so often. But
	// emitting a checkpoint after every row could be a significant drag on overall
	// throughput, and isn't really needed anyway. So instead we emit one for every
	// N rows, plus another when the query results are fully processed.
	documentsPerCheckpoint = 1000

	// We have a watchdog timeout which fires if we're sitting there waiting for query
	// results but haven't received anything for a while. This constant specifies the
	// duration of that timeout while waiting for for the first result row.
	//
	// It is useful to have two different timeouts for the first result row versus any
	// subsequent rows, because sometimes when using a cursor the queries can have some
	// nontrivial startup cost and we don't want to make things any more failure-prone
	// than we have to.
	pollingWatchdogFirstRowTimeout = 6 * time.Hour

	// The duration of the no-data watchdog for subsequent rows after the first one.
	// This timeout can be less generous, because after the first row is received we
	// ought to be getting a consistent stream of results until the query completes.
	pollingWatchdogTimeout = 15 * time.Minute

	// Maximum number of concurrent polling operations to run at once. Might be
	// worth making this configurable in the advanced endpoint settings.
	maxConcurrentQueries = 5

	// The minimum time between schema discovery operations. This avoids situations
	// where we have a ton of bindings all coming due for polling around the same
	// time and just keep running discovery over and over.
	minDiscoveryInterval = 5 * time.Minute
)

var (
	// TestShutdownAfterQuery is a test behavior flag which causes the capture to
	// shut down after issuing one query to each binding. It is always false in
	// normal operation.
	TestShutdownAfterQuery = false
)

// BatchSQLDriver represents a generic "batch SQL" capture behavior, parameterized
// by a config schema, connect function, and value translation logic.
type BatchSQLDriver struct {
	DocumentationURL string
	ConfigSchema     json.RawMessage

	Connect             func(ctx context.Context, cfg *Config) (*sql.DB, error)
	TranslateValue      func(val any, databaseTypeName string) (any, error)
	GenerateResource    func(cfg *Config, resourceName, schemaName, tableName, tableType string) (*Resource, error)
	SelectQueryTemplate func(res *Resource) (string, error)
}

// Resource represents the capture configuration of a single resource binding.
type Resource struct {
	Name string `json:"name" jsonschema:"title=Resource Name,description=The unique name of this resource." jsonschema_extras:"order=0"`

	SchemaName string   `json:"schema,omitempty" jsonschema:"title=Schema Name,description=The name of the schema in which the captured table lives. The query template must be overridden if this is unset."  jsonschema_extras:"order=1"`
	TableName  string   `json:"table,omitempty" jsonschema:"title=Table Name,description=The name of the table to be captured. The query template must be overridden if this is unset."  jsonschema_extras:"order=2"`
	Cursor     []string `json:"cursor,omitempty" jsonschema:"title=Cursor Columns,description=The names of columns which should be persisted between query executions as a cursor." jsonschema_extras:"order=3"`

	PollSchedule string `json:"poll,omitempty" jsonschema:"title=Polling Schedule,description=When and how often to execute the fetch query (overrides the connector default setting). Accepts a Go duration string like '5m' or '6h' for frequency-based polling or a string like 'daily at 12:34Z' to poll at a specific time (specified in UTC) every day." jsonschema_extras:"order=4,pattern=^([+]?([0-9]+([.][0-9]+)?(h|m|s|ms))+|daily at [0-9][0-9]?:[0-9]{2}Z)$,nonsensitive=true"`
	Template     string `json:"template,omitempty" jsonschema:"title=Query Template Override,description=Optionally overrides the query template which will be rendered and then executed. Consult documentation for examples." jsonschema_extras:"multiline=true,order=5"`
}

// CaptureMode represents the different ways we might want to capture a table.
type CaptureMode string

const (
	// CaptureModeIncremental means the connector will capture new/updated rows of the
	// table according to their `xmin` system column value. The first polling cycle of
	// the capture will effectively be a full refresh.
	CaptureModeIncremental = CaptureMode("Incremental (XMIN)")

	// CaptureModeCustom means the user has specified a custom query to be run
	// at each polling interval, along with an optional cursor to preserve some
	// column's value as the cursor for subsequent polling. This is the legacy
	// capture behavior which used to be applied all the time.
	CaptureModeCustom = CaptureMode("Custom Query")
)

// Validate checks that the resource spec possesses all required properties.
func (r Resource) Validate() error {
	var requiredProperties = [][]string{
		{"name", r.Name},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}
	if r.Template == "" && (r.SchemaName == "" || r.TableName == "") {
		return fmt.Errorf("must specify schema+table name or else a template override")
	}
	if r.Template != "" {
		if _, err := template.New("query").Funcs(templateFuncs).Parse(r.Template); err != nil {
			return fmt.Errorf("error parsing template: %w", err)
		}
	}
	if slices.Contains(r.Cursor, "") {
		return fmt.Errorf("cursor column names can't be empty (got %q)", r.Cursor)
	}
	if r.PollSchedule != "" {
		if err := schedule.Validate(r.PollSchedule); err != nil {
			return fmt.Errorf("invalid polling schedule %q: %w", r.PollSchedule, err)
		}
	}
	return nil
}

var cursorPlaceholderRegexp = regexp.MustCompile(`\$[0-9]+`)

// validateTemplateCursorUse rejects a template that uses cursor values when the
// binding has no cursor columns. Without cursor columns `.IsFirstQuery` is always
// true, so the branch with cursor values never runs and every poll reads the
// whole table.
//
// It is not in Resource.Validate because Pull also calls that, and a running
// task should not start to fail when it restarts.
func validateTemplateCursorUse(res Resource) error {
	if res.Template == "" || len(res.Cursor) > 0 {
		return nil
	}
	queryTemplate, err := template.New("query").Funcs(templateFuncs).Parse(res.Template)
	if err != nil {
		return fmt.Errorf("binding %q: error parsing template: %w", res.Name, err)
	}
	var placeholders = func(isFirstQuery bool) ([]string, error) {
		var queryBuf = new(strings.Builder)
		if err := queryTemplate.Execute(queryBuf, map[string]any{
			"IsFirstQuery": isFirstQuery,
			"CursorFields": []string(nil),
			"SchemaName":   res.SchemaName,
			"TableName":    res.TableName,
		}); err != nil {
			return nil, fmt.Errorf("binding %q: error generating query: %w", res.Name, err)
		}
		return cursorPlaceholderRegexp.FindAllString(queryBuf.String(), -1), nil
	}
	firstPlaceholders, err := placeholders(true)
	if err != nil {
		return err
	}
	laterPlaceholders, err := placeholders(false)
	if err != nil {
		return err
	}
	// The first query already runs with no cursor values, so placeholder text in
	// it, such as in a string literal, is not a real placeholder. Counting that
	// text would reject templates that work.
	var firstCounts = make(map[string]int)
	for _, p := range firstPlaceholders {
		firstCounts[p]++
	}
	for _, p := range laterPlaceholders {
		if firstCounts[p] == 0 {
			return fmt.Errorf("binding %q: the query template uses cursor values, but no cursor columns are set; set cursor columns, or remove the cursor values from the template", res.Name)
		}
		firstCounts[p]--
	}
	return nil
}

// documentMetadata contains the metadata located at /_meta
type documentMetadata struct {
	Polled time.Time `json:"polled" jsonschema:"title=Polled Timestamp,description=The time at which the update query which produced this document as executed."`
	Index  int       `json:"index" jsonschema:"title=Result Index,description=The index of this document within the query execution which produced it."`
	RowID  int64     `json:"row_id" jsonschema:"title=Row ID,description=Row ID of the Document, counting up from zero."`
	Op     string    `json:"op,omitempty" jsonschema:"title=Change Operation,description=Operation type (c: Create / u: Update / d: Delete),enum=c,enum=u,enum=d,default=u"`

	Source documentSourceMetadata `json:"source"`
}

// documentSourceMetadata contains the source metadata located at /_meta/source
type documentSourceMetadata struct {
	Resource string `json:"resource" jsonschema:"description=Resource name of the binding from which this document was captured."`
	Schema   string `json:"schema,omitempty" jsonschema:"description=Database schema from which the document was read."`
	Table    string `json:"table,omitempty" jsonschema:"description=Database table from which the document was read."`
	Tag      string `json:"tag,omitempty" jsonschema:"description=Optional 'Source Tag' property as defined in the endpoint configuration."`
}

// Spec returns metadata about the capture connector.
func (drv *BatchSQLDriver) Spec(ctx context.Context, req *pc.Request_Spec) (*pc.Response_Spec, error) {
	resourceSchema, err := schemagen.GenerateSchema("Batch SQL Resource Spec", &Resource{}).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return &pc.Response_Spec{
		ConfigSchemaJson:         drv.ConfigSchema,
		ResourceConfigSchemaJson: resourceSchema,
		DocumentationUrl:         drv.DocumentationURL,
		ResourcePathPointers:     []string{"/name"},
	}, nil
}

// Apply does nothing for batch SQL captures.
func (BatchSQLDriver) Apply(ctx context.Context, req *pc.Request_Apply) (*pc.Response_Applied, error) {
	return &pc.Response_Applied{ActionDescription: ""}, nil
}

// Validate checks that the configuration appears correct and that we can connect
// to the database and execute queries.
func (drv *BatchSQLDriver) Validate(ctx context.Context, req *pc.Request_Validate) (*pc.Response_Validated, error) {
	// Unmarshal the configuration and verify that we can connect to the database
	var cfg Config
	if err := pf.UnmarshalStrict(req.ConfigJson, &cfg); err != nil {
		return nil, fmt.Errorf("parsing endpoint config: %w", err)
	}
	cfg.SetDefaults()
	var lastCreatedAt string // A task which hasn't been published yet has no creation date
	if req.LastCapture != nil {
		lastCreatedAt = req.LastCapture.CreatedAt
	}
	if createdAt, err := common.ParseCreatedAt(lastCreatedAt); err != nil {
		return nil, fmt.Errorf("resolving feature flags: %w", err)
	} else {
		cfg.resolveFeatureFlags(createdAt)
	}

	var db, err = drv.Connect(ctx, &cfg)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	// Unmarshal and validate resource bindings to make sure they're well-formed too.
	var out []*pc.Response_Validated_Binding
	for _, binding := range req.Bindings {
		var res Resource
		if err := pf.UnmarshalStrict(binding.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}
		if err := validateTemplateCursorUse(res); err != nil {
			return nil, err
		}

		out = append(out, &pc.Response_Validated_Binding{
			ResourcePath: []string{res.Name},
		})
	}
	return &pc.Response_Validated{Bindings: out}, nil
}

// Pull is the heart of a capture connector and outputs a neverending stream of documents.
func (drv *BatchSQLDriver) Pull(open *pc.Request_Open, stream *boilerplate.PullOutput) error {
	var cfg Config
	if err := pf.UnmarshalStrict(open.Capture.ConfigJson, &cfg); err != nil {
		return fmt.Errorf("parsing endpoint config: %w", err)
	}
	cfg.SetDefaults()
	if createdAt, err := common.ParseCreatedAt(open.Capture.CreatedAt); err != nil {
		return fmt.Errorf("resolving feature flags: %w", err)
	} else {
		cfg.resolveFeatureFlags(createdAt)
	}

	var db, err = drv.Connect(stream.Context(), &cfg)
	if err != nil {
		return err
	}
	defer db.Close()

	var bindings []bindingInfo
	for idx, binding := range open.Capture.Bindings {
		var res Resource
		if err := pf.UnmarshalStrict(binding.ResourceConfigJson, &res); err != nil {
			return fmt.Errorf("parsing resource config: %w", err)
		}
		bindings = append(bindings, bindingInfo{
			resource:      &res,
			index:         idx,
			stateKey:      boilerplate.StateKey(binding.StateKey),
			collectionKey: open.Capture.BindingCollection(binding).Key,

			shouldEmitBackfillSignals: shouldEmitBackfillSignals(&cfg, &res),
		})
	}

	var state captureState
	if open.StateJson != nil {
		if err := pf.UnmarshalStrict(open.StateJson, &state); err != nil {
			return fmt.Errorf("parsing state checkpoint: %w", err)
		}
	}

	state, err = updateResourceStates(state, bindings)
	if err != nil {
		return fmt.Errorf("error initializing resource states: %w", err)
	}

	if err := stream.Ready(false); err != nil {
		return err
	}

	var capture = &capture{
		Driver:         drv,
		Config:         &cfg,
		State:          &state,
		DB:             db,
		Bindings:       bindings,
		Output:         stream,
		TranslateValue: drv.TranslateValue,
		Sempahore:      semaphore.NewWeighted(maxConcurrentQueries),
	}
	return capture.Run(stream.Context())
}

func (drv *BatchSQLDriver) buildQuery(res *Resource, state *streamState, cursorNullsFirst []bool) (string, error) {
	templateString, err := drv.SelectQueryTemplate(res)
	if err != nil {
		return "", fmt.Errorf("error selecting query template: %w", err)
	}
	queryTemplate, err := template.New("query").Funcs(templateFuncs).Parse(templateString)
	if err != nil {
		return "", fmt.Errorf("error parsing template: %w", err)
	}

	var cursorNames = state.CursorNames
	var cursorValues = state.CursorValues

	var quotedCursorNames []string
	for _, cursorName := range cursorNames {
		quotedCursorNames = append(quotedCursorNames, quoteIdentifier(cursorName))
	}

	var templateArg = map[string]any{
		"IsFirstQuery":     len(cursorValues) == 0,
		"CursorFields":     quotedCursorNames,
		"CursorNullsFirst": cursorNullsFirst,
		"SchemaName":       res.SchemaName,
		"TableName":        res.TableName,
	}

	var queryBuf = new(strings.Builder)
	if err := queryTemplate.Execute(queryBuf, templateArg); err != nil {
		return "", fmt.Errorf("error generating query: %w", err)
	}
	return queryBuf.String(), nil
}

func updateResourceStates(prevState captureState, bindings []bindingInfo) (captureState, error) {
	var newState = captureState{
		Streams: make(map[boilerplate.StateKey]*streamState),
	}
	for _, binding := range bindings {
		var sk = binding.stateKey
		var res = binding.resource
		var state = prevState.Streams[sk]

		// Determine the appropriate capture mode, either the new CTID+XMIN incremental sync logic
		// when appropriate, or the custom/legacy query execution otherwise.
		var mode = CaptureModeCustom
		if res.Template == "" && len(res.Cursor) == 1 && res.Cursor[0] == "txid" && (state == nil || len(state.CursorValues) == 0) {
			mode = CaptureModeIncremental
		}

		// Migration logic: Ensure that the mode is set on pre-existing streams. Since we always set
		// the mode to a non-empty value on new streams, this should only ever happen once.
		if state != nil && state.Mode == "" {
			state.Mode = mode
		}

		// Reset stream state if the capture mode or cursor selection changes.
		if state != nil && mode != state.Mode {
			log.WithFields(log.Fields{
				"name": res.Name,
				"prev": state.Mode,
				"next": mode,
			}).Warn("capture mode changed, resetting stream state")
			state = nil
		}
		if state != nil && !slices.Equal(state.CursorNames, res.Cursor) {
			log.WithFields(log.Fields{
				"name": res.Name,
				"prev": state.CursorNames,
				"next": res.Cursor,
			}).Warn("cursor columns changed, resetting stream state")
			state = nil
		}

		if state == nil {
			state = &streamState{
				Mode:        mode,
				CursorNames: res.Cursor,
			}
		}
		if state.IsAwaitingBackfillComplete != nil && !binding.shouldEmitBackfillSignals {
			// This binding no longer sends backfill signals, so the BackfillComplete
			// it's awaiting must never be sent. The binding's next checkpoint saves
			// the cleared field.
			log.WithField("name", res.Name).Warn("binding no longer sends backfill signals, its backfill will not send a BackfillComplete")
			state.IsAwaitingBackfillComplete = nil
			state.BackfillFilenodes = nil
		}
		newState.Streams[sk] = state
	}
	return newState, nil
}

type capture struct {
	Driver         *BatchSQLDriver
	Config         *Config
	State          *captureState
	DB             *sql.DB
	Bindings       []bindingInfo
	Output         *boilerplate.PullOutput
	TranslateValue func(val any, databaseTypeName string) (any, error)
	Sempahore      *semaphore.Weighted

	shared struct {
		sync.RWMutex
		lastDiscoveryTime time.Time // The last time we ran schema discovery.
	}
}

type bindingInfo struct {
	resource      *Resource
	index         int
	stateKey      boilerplate.StateKey
	collectionKey []string // The key of the output collection, as an array of JSON pointers.

	// Whether this binding's backfills are bracketed by BackfillBegin and
	// BackfillComplete. Decided once at startup by shouldEmitBackfillSignals.
	shouldEmitBackfillSignals bool
}

// shouldEmitBackfillSignals reports whether backfills of the resource should be
// bracketed by BackfillBegin and BackfillComplete. That requires emit_backfill_signals.
// It also requires a backfill that's certain to capture every row of the source,
// unless ignore_config_for_backfill_signals is set.
func shouldEmitBackfillSignals(cfg *Config, res *Resource) bool {
	if !cfg.Advanced.parsedFeatureFlags["emit_backfill_signals"] {
		return false
	}
	if cfg.Advanced.parsedFeatureFlags["ignore_config_for_backfill_signals"] {
		return true
	}
	// The default templates' first query reads the whole table without a filter.
	// A template override might not.
	return res.Template == ""
}

type captureState struct {
	Streams map[boilerplate.StateKey]*streamState `json:"bindingStateV1,omitempty"`
}

type streamState struct {
	Mode          CaptureMode // Current mode of the stream (after autoselection). Changes will always reset the state.
	LastPolled    time.Time   // The time at which the last successful polling iteration started.
	DocumentCount int64       // A count of the number of documents emitted since the last full refresh started.

	CursorNames  []string `json:"CursorNames,omitempty"`  // The names of cursor columns which will be persisted in CaptureModeCustom.
	CursorValues []any    `json:"CursorValues,omitempty"` // The values of persisted cursor columns in CaptureModeCustom.

	BaseXID uint64 // The base XID used in CaptureModeIncremental. This is the value we filter on currently. Zero means no filtering.
	NextXID uint64 // The next XID to be used in CaptureModeIncremental. After the current scan finishes this will become BaseXID.
	ScanTID string // The CTID of the last row scanned in CaptureModeIncremental, used to resume after interruption.

	// True from when BackfillBegin is sent until BackfillComplete is sent. A
	// cursor-incremental binding resuming its first query sends BackfillComplete
	// when the query finishes. An XMIN binding resuming its sweep doesn't send
	// BackfillBegin again, and once the sweep has finished, its next poll runs
	// finishIncrementalBackfill. The field is cleared without sending
	// BackfillComplete when the configuration says backfill signals should no
	// longer be sent, or when an XMIN backfill can't be finished because the table
	// was rewritten or its partitions changed during the sweep, or because the
	// poll which finishes it failed.
	IsAwaitingBackfillComplete *bool

	// The filenodes of the table when its XMIN backfill began, as listed by
	// queryTableFilenodes. Set and cleared along with IsAwaitingBackfillComplete.
	BackfillFilenodes *string
}

func (s *captureState) Validate() error {
	return nil
}

func (c *capture) Run(ctx context.Context) error {
	// With no enabled bindings there are no polling workers, so we'd fall through the
	// empty worker group and exit silently. This connector normally runs forever, so
	// report the reason.
	if len(c.Bindings) == 0 {
		log.Info("capture has no enabled bindings, shutting down")
		return nil
	}

	// Always discover and output SourcedSchemas once at startup.
	if err := c.emitSourcedSchemas(ctx); err != nil {
		return err
	}

	var eg, workerCtx = errgroup.WithContext(ctx)
	for _, binding := range c.Bindings {
		var binding = binding // Copy for goroutine closure
		eg.Go(func() error { return c.worker(workerCtx, &binding) })
	}
	if err := eg.Wait(); err != nil {
		return fmt.Errorf("capture terminated with error: %w", err)
	}
	return nil
}

func (c *capture) emitSourcedSchemas(ctx context.Context) error {
	if !c.Config.Advanced.parsedFeatureFlags["emit_sourced_schemas"] {
		return nil
	}

	c.shared.Lock()
	defer c.shared.Unlock()

	// Skip re-running discovery and emitting schemas if we just did it.
	if time.Since(c.shared.lastDiscoveryTime) < minDiscoveryInterval {
		return nil
	}
	c.shared.lastDiscoveryTime = time.Now()

	// Discover tables and emit SourcedSchema updates
	var tableInfo, err = c.Driver.discoverTables(ctx, c.DB, c.Config)
	if err != nil {
		return fmt.Errorf("error discovering tables: %w", err)
	}
	for _, binding := range c.Bindings {
		if binding.resource.SchemaName == "" || binding.resource.TableName == "" || binding.resource.Template != "" {
			continue // Skip bindings with no schema/table or a custom query because we can't know what their schema will look like just from discovery info
		}
		var tableID = binding.resource.SchemaName + "." + binding.resource.TableName
		var table, ok = tableInfo[tableID]
		if !ok {
			continue // Skip bindings for which we don't have any corresponding discovery information
		}
		if schema, _, err := generateCollectionSchema(c.Config, table, false); err != nil {
			return fmt.Errorf("error generating schema for table %q: %w", tableID, err)
		} else if err := c.Output.SourcedSchema(binding.index, schema); err != nil {
			return fmt.Errorf("error emitting schema for table %q: %w", tableID, err)
		}
	}

	// Checkpoint the sourced schemas now rather than leaving them for the next
	// checkpoint, which might not come until the next poll. An empty merge patch
	// commits them without changing any binding's state.
	if err := c.Output.Checkpoint(json.RawMessage("{}"), true); err != nil {
		return fmt.Errorf("error checkpointing sourced schemas: %w", err)
	}
	return nil
}

var (
	statementTimeoutRegexp = regexp.MustCompile(`canceling statement due to statement timeout`)
	recoveryConflictRegexp = regexp.MustCompile(`canceling statement due to conflict with recovery`)
)

func (c *capture) worker(ctx context.Context, binding *bindingInfo) error {
	var res = binding.resource
	var stateKey = binding.stateKey
	var state, ok = c.State.Streams[stateKey]
	if !ok {
		return fmt.Errorf("internal error: no state for stream %q", res.Name)
	}

	// Polling schedule can be configured per binding. If unset, falls back to the connector default.
	var pollScheduleStr = c.Config.Advanced.PollSchedule
	if res.PollSchedule != "" {
		pollScheduleStr = res.PollSchedule
	}
	var pollSchedule, err = schedule.Parse(pollScheduleStr)
	if err != nil {
		return fmt.Errorf("failed to parse polling schedule %q: %w", pollScheduleStr, err)
	}

	log.WithFields(log.Fields{
		"name":   res.Name,
		"schema": res.SchemaName,
		"table":  res.TableName,
		"poll":   pollScheduleStr,
		"last":   state.LastPolled.Format(time.RFC3339Nano),
	}).Info("starting worker")

	for ctx.Err() == nil {
		// This short delay serves a couple of purposes. Partly it just makes task startup
		// logs a bit cleaner, but it also spaces out retries after statement cancellations.
		time.Sleep(100 * time.Millisecond)

		// Wait for next scheduled polling cycle.
		if err := schedule.WaitForNext(ctx, pollSchedule, state.LastPolled); err != nil {
			return err
		}
		var pollTime = time.Now().UTC()
		log.WithFields(log.Fields{
			"name": res.Name,
			"poll": pollScheduleStr,
			"prev": state.LastPolled.Format(time.RFC3339Nano),
		}).Info("ready to poll")

		// This delay has no purpose other than to make startup logs a bit easier to read
		// by letting the initial burst of "ready to poll" messages finish before we start
		// actually executing any queries.
		time.Sleep(100 * time.Millisecond)

		// Acquire semaphore and execute polling operation.
		if err := c.Sempahore.Acquire(ctx, 1); err != nil {
			return fmt.Errorf("error acquiring semaphore: %w", err)
		}
		if err := func() error {
			// Ensure that the semaphore is released when we finish polling.
			defer c.Sempahore.Release(1)
			log.WithFields(log.Fields{"name": res.Name}).Info("polling binding")
			if err := c.poll(ctx, binding); err != nil {
				return fmt.Errorf("error polling binding %q: %w", res.Name, err)
			}
			return nil
		}(); err != nil {
			// As a special case, we consider statement cancellation from timeouts or recovery conflicts
			// to be not an error. This avoids an unnecessary failure of the entire capture task, since
			// the next poll() cycle will just pick up where we left off anyway.
			if statementTimeoutRegexp.MatchString(err.Error()) || recoveryConflictRegexp.MatchString(err.Error()) {
				log.WithField("name", res.Name).WithError(err).Warn("polling query interrupted by statement cancellation, will continue")
				continue
			}
			return err
		}

		state.LastPolled = pollTime
		if err := c.streamStateCheckpoint(stateKey, state); err != nil {
			return err
		}

		if TestShutdownAfterQuery {
			return nil // In tests, we want each worker to shut down after one poll
		}
	}
	return ctx.Err()
}

func (c *capture) streamStateCheckpoint(sk boilerplate.StateKey, state *streamState) error {
	if checkpointJSON, err := marshalStreamState(sk, state); err != nil {
		return err
	} else if err := c.Output.Checkpoint(checkpointJSON, true); err != nil {
		return fmt.Errorf("error emitting checkpoint: %w", err)
	}
	return nil
}

// marshalStreamState serializes a merge-patch checkpoint updating one stream's state.
func marshalStreamState(sk boilerplate.StateKey, state *streamState) (json.RawMessage, error) {
	var checkpointPatch = captureState{Streams: make(map[boilerplate.StateKey]*streamState)}
	checkpointPatch.Streams[sk] = state

	var checkpointJSON, err = json.Marshal(checkpointPatch)
	if err != nil {
		return nil, fmt.Errorf("error serializing state checkpoint: %w", err)
	}
	return checkpointJSON, nil
}

func (c *capture) poll(ctx context.Context, binding *bindingInfo) error {
	// Trigger rediscovery and output new SourcedSchemas before each polling operation.
	if err := c.emitSourcedSchemas(ctx); err != nil {
		return err
	}

	var stateKey = binding.stateKey
	var state, ok = c.State.Streams[stateKey]
	if !ok {
		return fmt.Errorf("internal error: no state for stream %q", binding.resource.Name)
	}

	switch state.Mode {
	case CaptureModeCustom:
		return c.pollCustomQuery(ctx, binding)
	case CaptureModeIncremental:
		return c.pollIncremental(ctx, binding)
	}
	return fmt.Errorf("internal error: unhandled capture mode %q", state.Mode)
}

func (c *capture) pollCustomQuery(ctx context.Context, binding *bindingInfo) error {
	var res = binding.resource
	var stateKey = binding.stateKey
	var state, ok = c.State.Streams[stateKey]
	if !ok {
		return fmt.Errorf("internal error: no state for stream %q", res.Name)
	}
	var cursorNames = state.CursorNames
	var cursorValues = state.CursorValues

	// If the key of the output collection for this binding is the Row ID then we
	// can automatically provide useful `/_meta/op` values and inferred deletions.
	var isRowIDKey = len(binding.collectionKey) == 1 && binding.collectionKey[0] == "/_meta/row_id"

	// Two distinct concepts:
	// - If we have no resume cursor _columns_ then every query is a full refresh.
	// - If we have no resume cursor _values_ then this is a backfill query, which
	//   could either be a full refresh or the initial query of an incremental binding.
	var isFullRefresh = len(cursorNames) == 0
	var isInitialBackfill = len(cursorValues) == 0

	nullsFirst, err := cursorNullsFirst(ctx, c.DB, res, state)
	if err != nil {
		return fmt.Errorf("error checking which cursor columns can be NULL: %w", err)
	}
	query, err := c.Driver.buildQuery(res, state, nullsFirst)
	if err != nil {
		return fmt.Errorf("error building query: %w", err)
	}

	// For incremental updates of a binding with a cursor, continue counting from where
	// we left off. For initial backfills (which includes the first query of an incremental
	// binding as well as every query of a full-refresh binding) restart from zero.
	var nextRowID = state.DocumentCount
	if isInitialBackfill {
		nextRowID = 0
	}

	log.WithFields(log.Fields{
		"name":  res.Name,
		"query": query,
		"args":  cursorValues,
		"rowID": nextRowID,
	}).Info("executing query")
	var pollTime = time.Now().UTC()

	// Set up a watchdog timeout which will terminate the capture task if no data is
	// received after a long period of time. The deferred stop ensures that the timeout
	// will always be cancelled for good when the polling operation finishes.
	var watchdog = time.AfterFunc(pollingWatchdogFirstRowTimeout, func() {
		log.WithField("name", res.Name).Fatal("polling timed out")
	})
	defer watchdog.Stop()

	rows, err := c.DB.QueryContext(ctx, query, cursorValues...)
	if err != nil {
		return fmt.Errorf("error executing query: %w", err)
	}
	defer rows.Close()

	columnNames, err := rows.Columns()
	if err != nil {
		return fmt.Errorf("error processing query result: %w", err)
	}
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("error processing query result: %w", err)
	}
	for i, columnType := range columnTypes {
		// ScanType() returns a nil reflect.Type for column types the driver has
		// no Go mapping for, so guard against it to avoid a nil dereference.
		var scanTypeName string
		if scanType := columnType.ScanType(); scanType != nil {
			scanTypeName = scanType.Name()
		}
		log.WithFields(log.Fields{
			"idx":          i,
			"name":         columnType.DatabaseTypeName(),
			"scanTypeName": scanTypeName,
		}).Debug("column type")
	}

	var columnIndices = make(map[string]int)
	for idx, name := range columnNames {
		columnIndices[name] = idx
	}
	var cursorIndices []int
	for _, cursorName := range cursorNames {
		if columnIndex, ok := columnIndices[cursorName]; ok {
			cursorIndices = append(cursorIndices, columnIndex)
		} else {
			return fmt.Errorf("cursor column %q not found in query result", cursorName)
		}
	}

	// Begin only when the query starts from the first row. A second BackfillBegin
	// while resuming a cursor-incremental binding's first query would move the
	// inferred deletes boundary past the rows already captured, and materializations
	// would delete them at BackfillComplete.
	//
	// Begin is also sent only now that the query is running, so a query which
	// can't start doesn't mark the collection's documents as stale.
	//
	// Other bindings' polls run at the same time as this one, so the signals use
	// the Flush variants, which checkpoint those polls' documents first.
	if binding.shouldEmitBackfillSignals && isInitialBackfill {
		var isAwaiting = true
		state.IsAwaitingBackfillComplete = &isAwaiting
		if checkpointJSON, err := marshalStreamState(stateKey, state); err != nil {
			return err
		} else if err := c.Output.FlushAndBackfillBegin(binding.index, checkpointJSON, true); err != nil {
			return fmt.Errorf("error emitting backfill begin: %w", err)
		}
	}

	var columnValues = make([]any, len(columnNames))
	var columnPointers = make([]any, len(columnValues))
	for i := range columnPointers {
		columnPointers[i] = &columnValues[i]
	}

	var shape = encrow.NewShape(append(columnNames, "_meta"))
	var rowValues = make([]any, len(columnNames)+1)
	var serializedDocument []byte

	// Partial-progress checkpoint state. For incremental bindings we only checkpoint
	// at boundaries between distinct cursor values, persisting the previous row's
	// cursor: that guarantees every row sharing the persisted cursor has been emitted,
	// so the next poll's `WHERE cursor > @persisted` resume query won't skip rows
	// which happen to share a cursor value with the checkpoint. Full-refresh bindings
	// don't have this constraint and just checkpoint every K rows.
	var documentsSinceLastCheckpoint int
	var prevCursorValues []any

	var queryResultsCount int
	for rows.Next() {
		if err := rows.Scan(columnPointers...); err != nil {
			return fmt.Errorf("error scanning result row: %w", err)
		}
		watchdog.Reset(pollingWatchdogTimeout) // Reset the no-data watchdog timeout after each row received

		for idx, val := range columnValues {
			var translatedVal, err = c.TranslateValue(val, columnTypes[idx].DatabaseTypeName())
			if err != nil {
				return fmt.Errorf("error translating column %q value: %w", columnNames[idx], err)
			}
			rowValues[idx] = translatedVal
		}

		// Extract this row's cursor values into a fresh slice. Done before document
		// emission so we can use the values for the partial-progress decision below.
		var currentCursorValues []any
		if !isFullRefresh {
			currentCursorValues = make([]any, len(cursorIndices))
			for i, j := range cursorIndices {
				currentCursorValues[i] = rowValues[j]
			}
		}

		// Emit a partial-progress checkpoint *before* this row when enough rows have
		// accumulated since the last checkpoint, and (for incremental bindings) the
		// cursor value is about to change. For full-refresh bindings the persisted
		// cursor is empty and resume semantics don't apply, so the boundary check
		// reduces to "every K rows".
		if documentsSinceLastCheckpoint >= documentsPerCheckpoint {
			var shouldEmit = false
			if isFullRefresh {
				shouldEmit = true
			} else if prevCursorValues != nil && !cursorValuesEqual(prevCursorValues, currentCursorValues) && !slices.Contains(prevCursorValues, nil) {
				// The checkpointed cursor must not contain NULL. The resume query compares
				// with `>` and `=` and neither is ever true for NULL, so it would skip rows
				// this pass hasn't reached yet. A later boundary without NULLs is
				// checkpointed instead.
				//
				// Update CursorValues and DocumentCount in lockstep
				state.CursorValues = prevCursorValues
				state.DocumentCount = nextRowID
				shouldEmit = true
			}

			if shouldEmit {
				if err := c.streamStateCheckpoint(stateKey, state); err != nil {
					return err
				}
				documentsSinceLastCheckpoint = 0
			}
		}

		var metadata = &documentMetadata{
			RowID:  nextRowID,
			Polled: pollTime,
			Index:  queryResultsCount,
			Source: documentSourceMetadata{
				Resource: res.Name,
				Schema:   res.SchemaName,
				Table:    res.TableName,
				Tag:      c.Config.Advanced.SourceTag,
			},
		}
		if isRowIDKey {
			// When the output key of a binding is the row ID, we can provide useful
			// create/update change operation values based on that row ID. This logic
			// will always set the operation to "c" for a cursor-incremental binding
			// with row ID key since the row ID is always increasing.
			if nextRowID < state.DocumentCount {
				metadata.Op = "u"
			} else {
				metadata.Op = "c"
			}
		}
		rowValues[len(rowValues)-1] = metadata

		serializedDocument, err = shape.Encode(serializedDocument[:0], rowValues)
		if err != nil {
			return fmt.Errorf("error serializing document: %w", err)
		} else if err := c.Output.Documents(binding.index, serializedDocument); err != nil {
			return fmt.Errorf("error emitting document: %w", err)
		}

		prevCursorValues = currentCursorValues
		queryResultsCount++
		nextRowID++
		documentsSinceLastCheckpoint++

		if queryResultsCount%100000 == 1 {
			log.WithFields(log.Fields{
				"name":  res.Name,
				"count": queryResultsCount,
				"rowID": nextRowID,
			}).Info("processing query results")
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("error processing results iterator: %w", err)
	}
	log.WithFields(log.Fields{
		"name":  res.Name,
		"query": query,
		"count": queryResultsCount,
		"rowID": nextRowID,
		"docs":  state.DocumentCount,
	}).Info("polling complete")

	// A full-refresh binding whose output collection uses the key /_meta/row_id can
	// infer deletions whenever a refresh yields fewer rows than last time.
	if isRowIDKey && isFullRefresh {
		for i := int64(0); i < state.DocumentCount-nextRowID; i++ {
			var doc = map[string]any{
				"_meta": &documentMetadata{
					Op:     "d",
					Polled: pollTime,
					RowID:  nextRowID + i,
					Index:  queryResultsCount + int(i),
					Source: documentSourceMetadata{
						Resource: res.Name,
						Schema:   res.SchemaName,
						Table:    res.TableName,
						Tag:      c.Config.Advanced.SourceTag,
					},
				},
			}
			if bs, err := json.Marshal(doc); err != nil {
				return fmt.Errorf("error serializing document: %w", err)
			} else if err := c.Output.Documents(binding.index, json.RawMessage(bs)); err != nil {
				return fmt.Errorf("error emitting document: %w", err)
			}
		}
	}

	state.DocumentCount = nextRowID // Always update persisted count on successful completion
	if prevCursorValues != nil {
		// Advance the persisted cursor to the final emitted row. Within the loop
		// CursorValues is only updated at distinct-value boundaries to avoid losing
		// rows on a mid-query restart, so the end-of-poll checkpoint is the one
		// place where we accept the rest-of-batch-redo cost in exchange for the
		// cursor advancing past the most recent row.
		state.CursorValues = prevCursorValues
	}
	if err := c.streamStateCheckpoint(stateKey, state); err != nil {
		return err
	}

	// No need to check shouldEmitBackfillSignals here. updateResourceStates clears
	// IsAwaitingBackfillComplete at startup when shouldEmitBackfillSignals is false.
	if state.IsAwaitingBackfillComplete != nil {
		state.IsAwaitingBackfillComplete = nil
		if checkpointJSON, err := marshalStreamState(stateKey, state); err != nil {
			return err
		} else if err := c.Output.FlushAndBackfillComplete(binding.index, checkpointJSON, true); err != nil {
			return fmt.Errorf("error emitting backfill complete: %w", err)
		}
	}
	return nil
}

// cursorValuesEqual reports whether two cursor tuples are element-wise equal.
// Uses reflect.DeepEqual so it handles whatever scan types the driver returns,
// including []byte and time.Time.
func cursorValuesEqual(a, b []any) bool {
	return slices.EqualFunc(a, b, func(x, y any) bool {
		return reflect.DeepEqual(x, y)
	})
}

func (c *capture) pollIncremental(ctx context.Context, binding *bindingInfo) error {
	var res = binding.resource
	var stateKey = binding.stateKey
	var state, ok = c.State.Streams[stateKey]
	if !ok {
		return fmt.Errorf("internal error: no state for stream %q", res.Name)
	}
	var isRowIDKey = len(binding.collectionKey) == 1 && binding.collectionKey[0] == "/_meta/row_id"

	// The backfill's sweep of the table has finished, and this poll takes the place
	// of the next sweep. A failure gives up on BackfillComplete, because a later
	// attempt could keep failing in the same way where ordinary sweeps wouldn't.
	if state.IsAwaitingBackfillComplete != nil && state.BaseXID != 0 {
		var filenodes, err = queryTableFilenodes(ctx, c.DB, res.SchemaName, res.TableName)
		if err != nil {
			return err
		}
		if state.BackfillFilenodes != nil && filenodes == *state.BackfillFilenodes {
			err = c.finishIncrementalBackfill(ctx, binding, state)
			if err != nil && ctx.Err() == nil {
				log.WithField("name", res.Name).WithError(err).Warn("unable to finish the backfill in one transaction, it will not send a BackfillComplete")
				state.IsAwaitingBackfillComplete = nil
				state.BackfillFilenodes = nil
				if err := c.streamStateCheckpoint(stateKey, state); err != nil {
					return err
				}
			}
			return err
		}

		// VACUUM FULL, CLUSTER and other commands which rewrite the table move its rows
		// to other pages, and the rows keep their XIDs. A rewrite during the sweep can
		// move rows it hasn't read yet to pages it has, and finishIncrementalBackfill
		// doesn't read rows that old. A partition attached during the sweep can add
		// such rows on pages it has read too. Both change the filenodes, and so does
		// detaching a partition, so this poll is an ordinary sweep instead.
		log.WithField("name", res.Name).Warn("table was rewritten or its partitions changed during the backfill, it will not send a BackfillComplete")
		state.IsAwaitingBackfillComplete = nil
		state.BackfillFilenodes = nil
	}

	// A sweep with no base XID reads every row of the table, so it's a backfill.
	// Begin only when it starts from the first row. A second BackfillBegin while
	// resuming it would move the inferred deletes boundary past the rows already
	// captured, and materializations would delete them at BackfillComplete.
	//
	// Begin is also sent only once the sweep's first query is running, so a query
	// which can't start doesn't mark the collection's documents as stale. A poll
	// which fails before then has set ScanTID to the first row already, and the
	// retry starts from the first row too. So does a poll which sent BackfillBegin
	// and then failed partway through its first chunk, but that one must not send
	// it again. IsAwaitingBackfillComplete tells the two apart, since it's set
	// when BackfillBegin is sent.
	var beginBackfill func() error
	var isSweepStart = state.ScanTID == "" || (state.ScanTID == sweepStartTID && state.IsAwaitingBackfillComplete == nil)
	if binding.shouldEmitBackfillSignals && state.BaseXID == 0 && isSweepStart {
		// The filenodes are listed before the first chunk query runs, so that a rewrite
		// at any time after the sweep starts changes them.
		var filenodes, err = queryTableFilenodes(ctx, c.DB, res.SchemaName, res.TableName)
		if err != nil {
			return err
		}
		beginBackfill = func() error {
			var isAwaiting = true
			state.IsAwaitingBackfillComplete = &isAwaiting
			state.BackfillFilenodes = &filenodes
			if checkpointJSON, err := marshalStreamState(stateKey, state); err != nil {
				return err
			} else if err := c.Output.FlushAndBackfillBegin(binding.index, checkpointJSON, true); err != nil {
				return fmt.Errorf("error emitting backfill begin: %w", err)
			}
			return nil
		}
	}

	// If we're at the start of an incremental table update, set up new ScanTID/NextXID
	// values. If we're resuming an interrupted scan operation this does nothing.
	if state.ScanTID == "" {
		state.ScanTID = sweepStartTID
	}
	if state.NextXID == 0 {
		var xid, err = queryCurrentXID(ctx, c.DB)
		if err != nil {
			return err
		}
		state.NextXID = xid
	}

	// Figure out a maximum page ID and pages-per-chunk for the chunk-by-chunk polling
	var stats, err = queryTableStatistics(ctx, c.DB, res.SchemaName, res.TableName)
	if err != nil {
		return err
	}
	var maximumPageID = stats.MaxPageID
	var pagesPerChunk = stats.PagesPerChunk()

	// Parse the ScanTID string into a struct we can use
	var afterCTID pgtype.TID
	if err := afterCTID.Scan(string(state.ScanTID)); err != nil {
		return fmt.Errorf("error parsing resume CTID %q: %w", state.ScanTID, err)
	} else if !afterCTID.Valid {
		return fmt.Errorf("internal error: invalid resume CTID value %q", state.ScanTID)
	}

	// Iterate over CTID range chunks until we reach the maximum possible CTID page for this table
	var chunkCount int
	var sweepResultCount int64
	for int64(afterCTID.BlockNumber) < maximumPageID {
		var untilCTID = pgtype.TID{BlockNumber: afterCTID.BlockNumber + pagesPerChunk, Valid: true}
		var resultCount, err = c.pollIncrementalChunk(ctx, c.DB, &incrementalChunkDescription{
			ResourceName:  res.Name,
			SchemaName:    res.SchemaName,
			TableName:     res.TableName,
			AfterCTID:     fmt.Sprintf("(%d,%d)", afterCTID.BlockNumber, afterCTID.OffsetNumber),
			UntilCTID:     fmt.Sprintf("(%d,%d)", untilCTID.BlockNumber, untilCTID.OffsetNumber),
			BaseXID:       state.BaseXID,
			NextXID:       state.NextXID,
			DocumentCount: state.DocumentCount,
			IsRowIDKey:    isRowIDKey,
			BindingIndex:  binding.index,
			OnQueryStart:  beginBackfill,
		})
		if err != nil {
			return err
		}
		beginBackfill = nil

		// Advance chunk CTID and emit a checkpoint
		afterCTID = untilCTID
		state.ScanTID = fmt.Sprintf("(%d,%d)", afterCTID.BlockNumber, afterCTID.OffsetNumber)
		state.DocumentCount += resultCount
		chunkCount++
		sweepResultCount += resultCount
		if err := c.streamStateCheckpoint(stateKey, state); err != nil {
			return err
		}
	}

	// Summarize the polling operation.
	var summaryEntry = log.WithFields(log.Fields{
		"name":   res.Name,
		"chunks": chunkCount,
		"count":  sweepResultCount,
		"total":  state.DocumentCount,
	})
	if state.BaseXID != 0 {
		summaryEntry = summaryEntry.WithField("txids", fmt.Sprintf("%d to %d", state.BaseXID, state.NextXID))
	}
	summaryEntry.Info("incremental polling complete")

	// A table with no pages has no chunks to query, so nothing has begun its backfill.
	if beginBackfill != nil {
		if err := beginBackfill(); err != nil {
			return err
		}
	}

	// Reset scanning state for the next incremental table update
	state.ScanTID = ""
	state.BaseXID = state.NextXID
	state.NextXID = 0
	return c.streamStateCheckpoint(stateKey, state)
}

// finishIncrementalBackfill captures the rows which the sweep of a backfill
// couldn't, and then sends BackfillComplete.
//
// Each chunk of a sweep is a query of its own, which sees the table as of a later
// moment than the chunk before. A row updated while the sweep runs gets a new row
// version, somewhere else in the table and with an XID the sweep leaves for later.
// So the sweep captures neither version when the update lands before it reads the
// old one, and an ordinary sweep after it can miss the row in the same way.
//
// The queries here share one snapshot instead, and return every row version in it
// with an XID at or after the sweep's bound. Every row in the snapshot has then
// been captured since BackfillBegin: a version older than the bound was in place
// throughout the sweep, which read it, and every other version is read here.
func (c *capture) finishIncrementalBackfill(ctx context.Context, binding *bindingInfo, state *streamState) error {
	var res = binding.resource
	var stateKey = binding.stateKey
	var isRowIDKey = len(binding.collectionKey) == 1 && binding.collectionKey[0] == "/_meta/row_id"

	var tx, err = c.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("error beginning transaction: %w", err)
	}
	defer tx.Rollback()

	// This is the transaction's first query, so it takes the snapshot. No row version
	// in the snapshot has an XID at or after its xmax. The next sweep starts from its
	// xmin, and captures the changes which the snapshot is too old for.
	var snapshotXMIN, snapshotXMAX uint64
	const querySnapshot = "SELECT txid_snapshot_xmin(s), txid_snapshot_xmax(s) FROM txid_current_snapshot() s"
	if err := tx.QueryRowContext(ctx, querySnapshot).Scan(&snapshotXMIN, &snapshotXMAX); err != nil {
		return fmt.Errorf("error querying snapshot XIDs: %w", err)
	}
	// The table can't have rows in the snapshot beyond the size it has now.
	stats, err := queryTableStatistics(ctx, tx, res.SchemaName, res.TableName)
	if err != nil {
		return err
	}
	var pagesPerChunk = stats.PagesPerChunk()

	var chunkCount int
	var sweepResultCount int64
	for afterPage := uint32(0); int64(afterPage) < stats.MaxPageID; afterPage += pagesPerChunk {
		var resultCount, err = c.pollIncrementalChunk(ctx, tx, &incrementalChunkDescription{
			ResourceName:  res.Name,
			SchemaName:    res.SchemaName,
			TableName:     res.TableName,
			AfterCTID:     fmt.Sprintf("(%d,0)", afterPage),
			UntilCTID:     fmt.Sprintf("(%d,0)", afterPage+pagesPerChunk),
			BaseXID:       state.BaseXID,
			NextXID:       snapshotXMAX,
			DocumentCount: state.DocumentCount + sweepResultCount,
			IsRowIDKey:    isRowIDKey,
			BindingIndex:  binding.index,
		})
		if err != nil {
			return err
		}
		chunkCount++
		sweepResultCount += resultCount
	}
	if err := tx.Rollback(); err != nil {
		return fmt.Errorf("error ending transaction: %w", err)
	}
	log.WithFields(log.Fields{
		"name":   res.Name,
		"chunks": chunkCount,
		"count":  sweepResultCount,
		"total":  state.DocumentCount + sweepResultCount,
		"txids":  fmt.Sprintf("%d to %d", state.BaseXID, snapshotXMAX),
	}).Info("incremental backfill complete")

	state.BaseXID = snapshotXMIN
	state.DocumentCount += sweepResultCount
	if err := c.streamStateCheckpoint(stateKey, state); err != nil {
		return err
	}

	state.IsAwaitingBackfillComplete = nil
	state.BackfillFilenodes = nil
	if checkpointJSON, err := marshalStreamState(stateKey, state); err != nil {
		return err
	} else if err := c.Output.FlushAndBackfillComplete(binding.index, checkpointJSON, true); err != nil {
		return fmt.Errorf("error emitting backfill complete: %w", err)
	}
	return nil
}

// tableFilenodesQuery lists the filenode of the table and of each table which
// inherits from it, partitions included. A command which rewrites a table gives it
// a new filenode, and attaching or detaching a partition changes the list.
const tableFilenodesQuery = `
WITH RECURSIVE tables(oid) AS (
  SELECT c.oid FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND c.relname = $2
  UNION
  SELECT i.inhrelid FROM pg_inherits i JOIN tables t ON i.inhparent = t.oid
)
SELECT COALESCE(string_agg(c.oid::text || ':' || c.relfilenode::text, ',' ORDER BY c.oid), '')
FROM tables t JOIN pg_class c ON c.oid = t.oid;`

func queryTableFilenodes(ctx context.Context, conn queryer, schema, table string) (string, error) {
	var filenodes string
	if err := conn.QueryRowContext(ctx, tableFilenodesQuery, schema, table).Scan(&filenodes); err != nil {
		return "", fmt.Errorf("error querying filenodes of %s.%s: %w", schema, table, err)
	}
	return filenodes, nil
}

// sweepStartTID is the ScanTID of a sweep which hasn't read any chunk yet.
const sweepStartTID = "(0,0)"

// queryer is the part of *sql.DB and *sql.Tx which runs queries.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// incrementalChunkDescription contains all the information required to issue and
// process a single incremental chunk polling query.
type incrementalChunkDescription struct {
	ResourceName string
	SchemaName   string
	TableName    string

	AfterCTID string // Lower bound of the CTID range
	UntilCTID string // Upper bound of the CTID range

	BaseXID uint64 // Lower bound of the XID range, or zero if no XID filtering
	NextXID uint64 // Upper bound of the XID range, or zero if no XID filtering

	DocumentCount int64 // Base document count for result row metadata
	IsRowIDKey    bool  // True when the output collection us keyed on /_meta/row_id
	BindingIndex  int   // Output binding index

	OnQueryStart func() error // Called once the query is running and before its rows are read, if set
}

func (c *capture) pollIncrementalChunk(ctx context.Context, conn queryer, chunk *incrementalChunkDescription) (int64, error) {
	// Build the query. The base CTID for scanning is $1 and the minimum/maximum XIDs for filtering are $2 and $3.
	// The XID filtering clauses here include both the upper/lower bound XIDs on the assumption that we can apply
	// more precise filtering when processing query results if desired.
	var queryBuf = new(strings.Builder)
	var args []any
	fmt.Fprintf(queryBuf, `SELECT ctid, xmin AS txid, * FROM %s WHERE ctid > $1 AND ctid <= $2`, quoteTableName(chunk.SchemaName, chunk.TableName))
	args = append(args, chunk.AfterCTID, chunk.UntilCTID)
	if chunk.BaseXID != 0 {
		const filterValidXID = "(xmin::text::bigint >= 3)"
		const filterMinimumXID = "((((xmin::text::bigint - $3::bigint)<<32)>>32) >= 0)"
		const filterMaximumXID = "(((($4::bigint - xmin::text::bigint)<<32)>>32) >= 0)"
		fmt.Fprintf(queryBuf, ` AND (%s AND %s AND %s)`, filterValidXID, filterMinimumXID, filterMaximumXID)
		args = append(args, chunk.BaseXID, chunk.NextXID)
	}
	var query = queryBuf.String()

	// Log chunk query information
	var logEntry = log.WithFields(log.Fields{
		"name":  chunk.ResourceName,
		"query": query,
		"ctids": fmt.Sprintf("%s to %s", chunk.AfterCTID, chunk.UntilCTID),
	})
	if chunk.BaseXID != 0 {
		logEntry = logEntry.WithField("txids", fmt.Sprintf("%d to %d", chunk.BaseXID, chunk.NextXID))
	}
	logEntry.Debug("polling incremental chunk")

	// Set up a watchdog timeout which will terminate the capture task if no data is
	// received after a long period of time. The deferred stop ensures that the timeout
	// will always be cancelled for good when the polling operation finishes.
	var watchdog = time.AfterFunc(pollingWatchdogFirstRowTimeout, func() {
		log.WithField("name", chunk.ResourceName).Fatal("polling query timed out")
	})
	defer watchdog.Stop()

	// Issue the query
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("error executing query: %w", err)
	}
	defer rows.Close()

	if chunk.OnQueryStart != nil {
		if err := chunk.OnQueryStart(); err != nil {
			return 0, err
		}
	}

	// Set up for result value processing
	var pollTime = time.Now().UTC()
	columnNames, err := rows.Columns()
	if err != nil {
		return 0, fmt.Errorf("error processing query result: %w", err)
	}
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return 0, fmt.Errorf("error processing query result: %w", err)
	}
	for i, columnType := range columnTypes {
		// ScanType() returns a nil reflect.Type for column types the driver has
		// no Go mapping for, so guard against it to avoid a nil dereference.
		var scanTypeName string
		if scanType := columnType.ScanType(); scanType != nil {
			scanTypeName = scanType.Name()
		}
		log.WithFields(log.Fields{
			"idx":          i,
			"name":         columnType.DatabaseTypeName(),
			"scanTypeName": scanTypeName,
		}).Debug("column type")
	}
	var columnIndices = make(map[string]int)
	for idx, name := range columnNames {
		columnIndices[name] = idx
	}
	var columnValues = make([]any, len(columnNames))
	var columnPointers = make([]any, len(columnValues))
	for i := range columnPointers {
		columnPointers[i] = &columnValues[i]
	}

	// Ensure that the CTID and XMIN columns come first so we can handle them specially if needed.
	var ctidIndex, txidIndex = 0, 1
	if columnNames[ctidIndex] != "ctid" || columnNames[txidIndex] != "txid" {
		return 0, fmt.Errorf("unexpected column names: %q", columnNames[0:1])
	}

	var outputNames = append(append([]string(nil), columnNames[1:]...), "_meta")
	var outputValues = make([]any, len(columnNames)) // Minus ctid and plus _meta
	var shape = encrow.NewShape(outputNames)

	var serializedDocument []byte
	var queryResultsCount int64

	// Process result rows
	for rows.Next() {
		if err := rows.Scan(columnPointers...); err != nil {
			return 0, fmt.Errorf("error scanning result row: %w", err)
		}
		watchdog.Reset(pollingWatchdogTimeout) // Reset the no-data watchdog timeout after each row received

		var resultCTID = columnValues[ctidIndex].(string)
		var resultXMIN = uint32(columnValues[txidIndex].(int64))
		_ = resultCTID

		// In the common case, our XID filtering logic is just applying a circular comparison
		// to ensure that we output rows whose XMIN lies between the lower and upper values.
		//
		// But on an initial backfill query it's not appropriate to apply a lower bound, and
		// we can only apply an upper bound when the server XID has never wrapped around. In
		// that case it's appropriate to compare XID values directly and not circularly.
		var filterBaseXID = compareXID32(resultXMIN, uint32(chunk.BaseXID)) < 0
		var filterNextXID = compareXID32(uint32(chunk.NextXID), resultXMIN) <= 0
		var filterXID = filterBaseXID || filterNextXID
		if chunk.BaseXID == 0 {
			filterXID = chunk.NextXID <= uint64(resultXMIN)
		}
		if filterXID {
			continue
		}

		// Iterate over all values except the CTID, which will not be output
		for idx := 1; idx < len(columnValues); idx++ {
			var translatedVal, err = c.TranslateValue(columnValues[idx], columnTypes[idx].DatabaseTypeName())
			if err != nil {
				return 0, fmt.Errorf("error translating column %q value: %w", columnNames[idx], err)
			}
			outputValues[idx-1] = translatedVal
		}
		var metadata = &documentMetadata{
			RowID:  chunk.DocumentCount + queryResultsCount,
			Polled: pollTime,
			Index:  int(queryResultsCount),
			Source: documentSourceMetadata{
				Resource: chunk.ResourceName,
				Schema:   chunk.SchemaName,
				Table:    chunk.TableName,
				Tag:      c.Config.Advanced.SourceTag,
			},
		}
		if chunk.IsRowIDKey {
			// Incremental bindings have a strictly increasing row ID for each output document,
			// so if the collection key is /_meta/row_id we can always set operation to create.
			metadata.Op = "c"
		}
		outputValues[len(outputValues)-1] = metadata

		serializedDocument, err = shape.Encode(serializedDocument[:0], outputValues)
		if err != nil {
			return 0, fmt.Errorf("error serializing document: %w", err)
		} else if err := c.Output.Documents(chunk.BindingIndex, serializedDocument); err != nil {
			return 0, fmt.Errorf("error emitting document: %w", err)
		}

		queryResultsCount++
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("error processing results iterator: %w", err)
	}

	log.WithFields(log.Fields{
		"name":  chunk.ResourceName,
		"query": query,
		"count": queryResultsCount,
		"total": chunk.DocumentCount + queryResultsCount,
	}).Debug("chunk query complete")

	return queryResultsCount, nil
}

func queryCurrentXID(ctx context.Context, db *sql.DB) (uint64, error) {
	var xid uint64
	// The expression `txid_snapshot_xmin(txid_current_snapshot())` returns an XID
	// such that all transactions with earlier XIDs must now be committed and visible
	// (or rolled-back and dead). This is subtly different from `txid_current()` and
	// we actually need that bit of nuance to make our XMIN filtering bulletproof.
	const queryXID = "SELECT txid_snapshot_xmin(txid_current_snapshot())"
	if err := db.QueryRowContext(ctx, queryXID).Scan(&xid); err != nil {
		return 0, fmt.Errorf("error querying current XID: %w", err)
	}
	return xid, nil
}

func compareXID32(a, b uint32) int {
	// Compare two XIDs according to circular comparison logic such that
	// a < b if B lies in the range [a, a+2^31).
	if a == b {
		return 0 // a == b
	} else if ((b - a) & 0x80000000) == 0 {
		return -1 // a < b
	}
	return 1 // a > b
}

type postgresTableStatistics struct {
	RelPages       int64   // Approximate number of pages in the table
	RelTuples      float64 // Approximate number of live tuples in the table
	MaxPageID      int64   // Conservative upper bound for the maximum page ID
	PartitionCount int     // Number of partitions for the table, including the parent table itself
}

// PagesPerChunk is how many pages of each partition one chunk query reads. It's
// just a heuristic, aiming for ~20k-200k rows on typical data.
func (s *postgresTableStatistics) PagesPerChunk() uint32 {
	return uint32(200000/(100*s.PartitionCount)) + 1
}

const tableStatisticsQuery = `
WITH RECURSIVE partitions(oid) AS (
  -- Every table which inherits from the table, including the partitions of its
  -- partitions, since a query of the table reads all of them.
  SELECT i.inhrelid FROM pg_inherits i
  JOIN pg_class c ON c.oid = i.inhparent
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND c.relname = $2
  UNION
  SELECT i.inhrelid FROM pg_inherits i JOIN partitions p ON i.inhparent = p.oid
)
SELECT c.relpages, c.reltuples,
  -- Maximum page ID across all partitions and the parent table. Each partition is a
  -- separate table with its own page numbering. We multiply by a 1.05 fudge factor just
  -- to make extra sure the result will be greater than any possible live row's page ID.
  CEIL(1.05*GREATEST(
    (pg_relation_size(c.oid) / current_setting('block_size')::int),
    COALESCE((
      SELECT MAX(pg_relation_size(oid) / current_setting('block_size')::int)
      FROM partitions
    ), 0)
  )) AS max_page_id,
  -- Partition count, plus one for the parent table itself
  (SELECT COUNT(oid)::int + 1 FROM partitions) AS partition_count
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2;`

func queryTableStatistics(ctx context.Context, conn queryer, schema, table string) (*postgresTableStatistics, error) {
	var tableID = schema + "." + table
	var stats = &postgresTableStatistics{}
	if err := conn.QueryRowContext(ctx, tableStatisticsQuery, schema, table).Scan(&stats.RelPages, &stats.RelTuples, &stats.MaxPageID, &stats.PartitionCount); err != nil {
		return nil, fmt.Errorf("error querying table statistics for %s: %w", tableID, err)
	}
	logrus.WithFields(logrus.Fields{
		"table":      tableID,
		"relPages":   stats.RelPages,
		"relTuples":  stats.RelTuples,
		"maxPageID":  stats.MaxPageID,
		"partitions": stats.PartitionCount,
	}).Debug("queried table statistics")
	return stats, nil
}
