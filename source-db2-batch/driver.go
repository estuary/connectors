package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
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
	pollingWatchdogFirstRowTimeout = 30 * time.Minute

	// The duration of the no-data watchdog for subsequent rows after the first one.
	// This timeout can be less generous, because after the first row is received we
	// ought to be getting a consistent stream of results until the query completes.
	pollingWatchdogTimeout = 5 * time.Minute

	// Polls must run one at a time so a checkpoint only commits its own poll's
	// documents, and backfill signals stay alone in their checkpoints.
	maxConcurrentQueries = 1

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
	TranslateValue      func(cfg *Config, val any, databaseTypeName string) (any, error)
	TranslateCursor     func(cfg *Config, val any, databaseTypeName string) (any, error)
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
		return queryPlaceholderRegexp.FindAllString(queryBuf.String(), -1), nil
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
	Polled time.Time `json:"polled" jsonschema:"title=Polled Timestamp,description=The time at which the update query which produced this document was executed."`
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
		Driver:          drv,
		Config:          &cfg,
		State:           &state,
		DB:              db,
		Bindings:        bindings,
		Output:          stream,
		TranslateValue:  drv.TranslateValue,
		TranslateCursor: drv.TranslateCursor,
		Semaphore:       semaphore.NewWeighted(maxConcurrentQueries),
	}
	return capture.Run(stream.Context())
}

func (drv *BatchSQLDriver) buildQuery(res *Resource, state *streamState) (string, error) {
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

	var templateArg = map[string]any{
		"IsFirstQuery": len(cursorValues) == 0,
		"CursorFields": cursorNames, // Pass unquoted names; template will quote them
		"SchemaName":   res.SchemaName,
		"TableName":    res.TableName,
	}

	var queryBuf = new(strings.Builder)
	if err := queryTemplate.Execute(queryBuf, templateArg); err != nil {
		return "", fmt.Errorf("error generating query: %w", err)
	}
	return queryBuf.String(), nil
}

var queryPlaceholderRegexp = regexp.MustCompile(`([?]|@flow_cursor_value\[[0-9]+\])`)

// expandQueryPlaceholders simulates numbered query placeholders by replacing
// each numbered placeholder `@flow_cursor_value[N]` with a question mark while
// building an output argument list corresponding to the usage sequence. This is
// necessary because DB2 uses positional `?` placeholders and doesn't support
// numbered placeholders natively, but multi-column cursors require the same
// value to appear multiple times in the WHERE clause.
func expandQueryPlaceholders(query string, argvals []any) (string, []any, error) {
	var errReturn error
	var argseq []any
	var prevIndex int64
	query = queryPlaceholderRegexp.ReplaceAllStringFunc(query, func(param string) string {
		if param == "?" {
			prevIndex++
			if prevIndex < int64(len(argvals)) {
				argseq = append(argseq, argvals[prevIndex])
			}
			return "?"
		}

		if strings.HasPrefix(param, "@flow_cursor_value[") {
			param = strings.TrimPrefix(param, "@flow_cursor_value[")
			param = strings.TrimSuffix(param, "]")
			var paramIndex, err = strconv.ParseInt(param, 10, 64)
			if err != nil {
				errReturn = fmt.Errorf("internal error: failed to parse parameter name %q", param)
			} else if paramIndex < 0 || paramIndex >= int64(len(argvals)) {
				errReturn = fmt.Errorf("parameter index %d outside of valid range [0,%d)", paramIndex, len(argvals))
			} else {
				argseq = append(argseq, argvals[paramIndex])
				prevIndex = paramIndex
			}
			return "?"
		}

		return param
	})
	return query, argseq, errReturn
}

func updateResourceStates(prevState captureState, bindings []bindingInfo) (captureState, error) {
	var newState = captureState{
		Streams: make(map[boilerplate.StateKey]*streamState),
	}
	for _, binding := range bindings {
		var sk = binding.stateKey
		var res = binding.resource
		var stream = prevState.Streams[sk]
		if stream != nil && !slices.Equal(stream.CursorNames, res.Cursor) {
			log.WithFields(log.Fields{
				"name": res.Name,
				"prev": stream.CursorNames,
				"next": res.Cursor,
			}).Warn("cursor columns changed, resetting stream state")
			stream = nil
		}
		if stream == nil {
			stream = &streamState{CursorNames: res.Cursor}
		}
		if stream.IsAwaitingBackfillComplete != nil && !binding.shouldEmitBackfillSignals {
			// This binding no longer sends backfill signals, so the BackfillComplete
			// it's awaiting must never be sent. The binding's next checkpoint saves
			// the cleared field.
			log.WithField("name", res.Name).Warn("binding no longer sends backfill signals, its backfill will not send a BackfillComplete")
			stream.IsAwaitingBackfillComplete = nil
		}
		newState.Streams[sk] = stream
	}
	return newState, nil
}

type capture struct {
	Driver    *BatchSQLDriver
	Config    *Config
	State     *captureState
	DB        *sql.DB
	Bindings  []bindingInfo
	Output    *boilerplate.PullOutput
	Semaphore *semaphore.Weighted

	shared struct {
		sync.RWMutex
		lastDiscoveryTime time.Time // The last time we ran schema discovery.
	}

	TranslateValue  func(cfg *Config, val any, databaseTypeName string) (any, error)
	TranslateCursor func(cfg *Config, val any, databaseTypeName string) (any, error)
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
	// The default template's first query reads the whole table or view without a
	// filter. A template override might not.
	return res.Template == ""
}

type captureState struct {
	Streams map[boilerplate.StateKey]*streamState `json:"bindingStateV1,omitempty"`
}

type streamState struct {
	CursorNames   []string
	CursorValues  []any
	LastPolled    time.Time
	DocumentCount int64 // A count of the number of documents emitted since the last full refresh started.

	// True from when BackfillBegin is sent until BackfillComplete is sent, or until
	// the configuration says backfill signals should no longer be sent. It's what
	// tells a poll resuming an incremental backfill to send BackfillComplete.
	IsAwaitingBackfillComplete *bool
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
		"tmpl":   res.Template,
		"cursor": res.Cursor,
		"poll":   pollSchedule,
		"last":   state.LastPolled.Format(time.RFC3339Nano),
	}).Info("starting worker")

	for ctx.Err() == nil {
		time.Sleep(100 * time.Millisecond) // Short delay to make startup logs tidier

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

		time.Sleep(100 * time.Millisecond) // Short delay to make startup logs tidier

		// Acquire semaphore and execute polling operation.
		if err := c.Semaphore.Acquire(ctx, 1); err != nil {
			return fmt.Errorf("error acquiring semaphore: %w", err)
		}
		if err := func() error {
			// Ensure that the semaphore is released when we finish polling.
			defer c.Semaphore.Release(1)
			log.WithFields(log.Fields{"name": res.Name}).Info("polling binding")
			if err := c.poll(ctx, binding); err != nil {
				return fmt.Errorf("error polling binding %q: %w", res.Name, err)
			}
			return nil
		}(); err != nil {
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

func (c *capture) poll(ctx context.Context, binding *bindingInfo) error {
	// Trigger rediscovery and output new SourcedSchemas before each polling operation.
	if err := c.emitSourcedSchemas(ctx); err != nil {
		return err
	}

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

	queryTemplate, err := c.Driver.buildQuery(res, state)
	if err != nil {
		return fmt.Errorf("error building query: %w", err)
	}

	// Expand @flow_cursor_value[N] placeholders to positional ? placeholders,
	// duplicating argument values as needed for multi-column cursors.
	query, args, err := expandQueryPlaceholders(queryTemplate, cursorValues)
	if err != nil {
		return fmt.Errorf("error expanding query placeholders: %w", err)
	}

	// For incremental updates of a binding with a cursor, continue counting from where
	// we left off. For initial backfills (which includes the first query of an incremental
	// binding as well as every query of a full-refresh binding) restart from zero.
	var nextRowID = state.DocumentCount
	if isInitialBackfill {
		nextRowID = 0
	}

	log.WithFields(log.Fields{
		"query": query,
		"args":  args,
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

	rows, err := c.DB.QueryContext(ctx, query, args...)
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
	// while resuming an incremental backfill would move the inferred deletes
	// boundary past the rows already captured, and materializations would delete
	// them at BackfillComplete.
	//
	// Begin is also sent only now that the query is running, so a query which
	// can't start doesn't mark the collection's documents as stale.
	if binding.shouldEmitBackfillSignals && isInitialBackfill {
		var isAwaiting = true
		state.IsAwaitingBackfillComplete = &isAwaiting
		if checkpointJSON, err := marshalStreamState(stateKey, state); err != nil {
			return err
		} else if err := c.Output.BackfillBegin(binding.index, checkpointJSON, true); err != nil {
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

		// Translate this row's cursor values into a fresh slice. Done before document
		// emission so we can use the values for the partial-progress decision below.
		var currentCursorValues []any
		if !isFullRefresh {
			currentCursorValues = make([]any, len(cursorIndices))
			for i, j := range cursorIndices {
				var translatedCursor, err = c.TranslateCursor(c.Config, columnValues[j], columnTypes[j].DatabaseTypeName())
				if err != nil {
					return fmt.Errorf("error translating cursor column %q value: %w", columnNames[j], err)
				}
				currentCursorValues[i] = translatedCursor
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

		for idx, val := range columnValues {
			var translatedVal, err = c.TranslateValue(c.Config, val, columnTypes[idx].DatabaseTypeName())
			if err != nil {
				return fmt.Errorf("error translating column %q value: %w", columnNames[idx], err)
			}
			rowValues[idx] = translatedVal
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

	state.LastPolled = pollTime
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
		} else if err := c.Output.BackfillComplete(binding.index, checkpointJSON, true); err != nil {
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

func quoteIdentifier(name string) string {
	// DB2 uses double quotes to delimit identifiers that contain special characters
	// or are reserved keywords. To include a double quote in an identifier, write "".
	return "\"" + strings.ReplaceAll(name, "\"", "\"\"") + "\""
}
