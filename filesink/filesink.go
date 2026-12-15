package filesink

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/estuary/connectors/go/common"
	m "github.com/estuary/connectors/go/materialize"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

type Config interface {
	CommonConfig() CommonConfig

	// FeatureFlags returns the raw string of comma-separated feature flags, and
	// the default feature flag values that should be applied.
	FeatureFlags() (raw string, defaults map[string]bool)
}

type CommonConfig struct {
	Prefix                string
	Extension             string
	UploadInterval        string
	FileSizeLimit         int
	CaseInsensitiveFields bool
}

type Store[T any] interface {
	// SupportsPathPatternExpansion returns true if the Store supports
	// expanding patterns in the path or prefix.
	//
	// For this to be safe it must be possible for a transaction to be retried
	// with objects being written to different keys than the first attempt, and
	// without orphaning files from the previous attempt in a way that they
	// appear to be part of the set of successfully written files.
	SupportsPathPatternExpansion() bool

	// StageObject adds files to the object store as the first step of a
	// 2-phase commit.
	StageObject(ctx context.Context, r io.Reader, key string) (T, error)

	// CompleteObject moves the file into its final position as the second step
	// of a 2-phase commit.  This step must be idempotent in case the recovery
	// is retried.
	CompleteObject(ctx context.Context, info T) error
}

// StreamWriter serializes rows of data to a particular format, potentially
// compressing and writing the result to a stream.
type StreamWriter interface {
	Write(row []any) error
	Written() int
	Close() error
}

type Resource struct {
	Path string `json:"path" jsonschema:"title=Path,description=The path that objects will be materialized to." jsonschema_extras:"x-collection-name=true"`
}

func (r Resource) Validate() error {
	if r.Path == "" {
		return fmt.Errorf("missing 'path'")
	}

	return nil
}

type fieldConfig struct {
	CastToString bool `json:"castToString"`
}

func (fc fieldConfig) Validate() error {
	return nil
}

var _ boilerplate.Connector = &FileDriver[*SinglePhase, Resource]{}

type Upload interface {
	FileKey() string
}

// FileDriver contains the behaviors particular to a destination system and file format.
type FileDriver[T Upload, R any] struct {
	NewConfig        func(raw json.RawMessage) (Config, error)
	NewStore         func(ctx context.Context, config Config, featureFlags map[string]bool) (Store[T], error)
	NewWriter        func(config Config, featureFlags map[string]bool, b *pf.MaterializationSpec_Binding, w io.WriteCloser) (StreamWriter, error)
	NewConstraints   func(p *pf.Projection) *pm.Response_Validated_Constraint
	DocumentationURL func() string
	ConfigSchema     func() ([]byte, error)
}

func (d FileDriver[T, R]) Apply(context.Context, *pm.Request_Apply) (*pm.Response_Applied, error) {
	return &pm.Response_Applied{}, nil
}

func (d FileDriver[T, R]) Spec(ctx context.Context, req *pm.Request_Spec) (*pm.Response_Spec, error) {
	if err := req.Validate(); err != nil {
		return nil, fmt.Errorf("validating request: %w", err)
	}

	endpointSchema, err := d.ConfigSchema()
	if err != nil {
		return nil, fmt.Errorf("generating endpoint schema: %w", err)
	}

	resourceSchema, err := schemagen.GenerateSchema("ResourceConfig", new(R)).MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("generating resource schema: %w", err)
	}

	return &pm.Response_Spec{
		ConfigSchemaJson:         json.RawMessage(endpointSchema),
		ResourceConfigSchemaJson: json.RawMessage(resourceSchema),
		DocumentationUrl:         d.DocumentationURL(),
	}, nil
}

func (d FileDriver[T, R]) Validate(ctx context.Context, req *pm.Request_Validate) (*pm.Response_Validated, error) {
	var out []*pm.Response_Validated_Binding

	var config, err = d.NewConfig(req.ConfigJson)
	if err != nil {
		return nil, fmt.Errorf("parsing endpoint config: %w", err)
	}

	for _, b := range req.Bindings {
		var res Resource
		if err := pf.UnmarshalStrict(b.ResourceConfigJson, &res); err != nil {
			return nil, fmt.Errorf("parsing resource config: %w", err)
		}

		collection := req.BindingCollection(b)
		if collection == nil {
			return nil, fmt.Errorf("binding %q: cannot resolve collection", res.Path)
		}

		var constraints []*pm.Response_Validated_ProjectionConstraint
		for _, p := range collection.Projections {
			constraints = append(constraints, &pm.Response_Validated_ProjectionConstraint{
				Field:      p.Field,
				Constraint: d.NewConstraints(&p),
			})
		}

		out = append(out, &pm.Response_Validated_Binding{
			CaseInsensitiveFields: config.CommonConfig().CaseInsensitiveFields,
			ProjectionConstraints: constraints,
			DeltaUpdates:          true,
			ResourcePath:          []string{res.Path},
		})
	}

	return &pm.Response_Validated{Bindings: out}, nil
}

func (d FileDriver[T, R]) NewTransactor(ctx context.Context, open pm.Request_Open, be *m.BindingEvents) (m.Transactor, *pm.Response_Opened, *m.MaterializeOptions, error) {
	if err := boilerplate.RequireSingleShard(open); err != nil {
		return nil, nil, nil, err
	}

	driverCfg, err := d.NewConfig(open.Materialization.ConfigJson)
	if err != nil {
		return nil, nil, nil, err
	}

	rawFlags, defaultFlags := driverCfg.FeatureFlags()
	parsedFlags := common.ParseFeatureFlags(rawFlags, defaultFlags)
	if rawFlags != "" {
		log.WithField("flags", parsedFlags).Info("parsed feature flags")
	}

	store, err := d.NewStore(ctx, driverCfg, parsedFlags)
	if err != nil {
		return nil, nil, nil, err
	}

	bindings := make([]binding, 0, len(open.Materialization.Bindings))

	for _, spec := range open.Materialization.Bindings {
		var res Resource
		if err := pf.UnmarshalStrict(spec.ResourceConfigJson, &res); err != nil {
			return nil, nil, nil, err
		}

		resolved := open.Materialization.BindingCollection(spec)
		if resolved == nil {
			return nil, nil, nil, fmt.Errorf("binding %q: cannot resolve collection", res.Path)
		}
		b := *spec
		b.Collection = *resolved
		b.CollectionIndex = 0

		bindings = append(bindings, binding{
			stateKey:   b.StateKey,
			backfill:   b.Backfill,
			path:       res.Path,
			includeDoc: b.FieldSelection.Document != "",
			newWriter: func(w io.WriteCloser) (StreamWriter, error) {
				// Partial application of the driver's arguments to the FileDriver's NewWriter
				// function, for convenience.
				return d.NewWriter(driverCfg, parsedFlags, &b, w)
			},
		})
	}

	opts := &m.MaterializeOptions{
		AckSchedule: &m.AckScheduleOption{
			Config: m.ScheduleConfig{
				SyncFrequency: driverCfg.CommonConfig().UploadInterval,
			},
		},
	}

	return &transactor[T]{
		bindings: bindings,
		store:    store,
		common:   driverCfg.CommonConfig(),
		be:       be,
	}, &pm.Response_Opened{}, opts, nil
}

type connectorState[T Upload] struct {
	FileCounts map[string]uint64 `json:"fileCounts"`
	Uploads    map[string][]T    `json:"uploads"`
}

func (cs connectorState[T]) Validate() error { return nil }

type transactor[T Upload] struct {
	bindings []binding
	store    Store[T]
	common   CommonConfig
	be       *m.BindingEvents

	stateLock sync.Mutex
	state     connectorState[T]
}

type binding struct {
	stateKey   string
	backfill   uint32
	path       string
	includeDoc bool
	newWriter  func(w io.WriteCloser) (StreamWriter, error)
}

func (t *transactor[T]) keyReplacer(tm time.Time) *strings.Replacer {
	zoneName, zoneOffset := tm.Zone()
	zoneHour := zoneOffset / 3600
	zoneMin := int(math.Abs(float64(zoneOffset % 3600 / 60)))

	replacer := strings.NewReplacer(
		"%Y", fmt.Sprintf("%04d", tm.Year()),
		"%m", fmt.Sprintf("%02d", tm.Month()),
		"%d", fmt.Sprintf("%02d", tm.Day()),
		"%H", fmt.Sprintf("%02d", tm.Hour()),
		"%M", fmt.Sprintf("%02d", tm.Minute()),
		"%S", fmt.Sprintf("%02d", tm.Second()),
		"%Z", fmt.Sprintf("%s", zoneName),
		"%z", fmt.Sprintf("%+03d%02d", zoneHour, zoneMin),
	)
	return replacer
}

// File keys are the full "path" to a file, usually applied as a key for an object in an object
// store. They consist of:
// 1) The optional prefix supplied from the connector config.
// 2) The resource path.
// 3) The backfill version: Incrementing the backfill counter will not delete any files, but it will
// start to materialize them using a different backfill version part of their keys.
// 4) A monotonic counter for the files. Each file gets the next highest counter value. There may be
// multiple files created within the same transaction. If the connector fails part-way through a
// transaction, some files may have been written without committing that transaction to the recovery
// log. In that case, when the connector restarts files with the same names will be uploaded to
// overwrite the previous files. In this way the connector is effectively-once, although the most
// recent files may have some churn. This will become less of a concern when/if Flow transactions
// are idempotent, since the re-uploaded files will at least have the same data.
// 5) The file extension from the specific driver implementation.
func (t *transactor[T]) nextFileKey(b binding, tm time.Time) string {
	sk := b.stateKey

	// If we haven't generated any file keys yet for this state key, start at 0. Otherwise use one
	// greater than the prior key.
	next := uint64(0)
	if _, ok := t.state.FileCounts[sk]; ok {
		next = t.state.FileCounts[sk] + 1
	}
	t.state.FileCounts[sk] = next

	prefix := t.common.Prefix
	path := b.path

	if t.store.SupportsPathPatternExpansion() {
		replacer := t.keyReplacer(tm)
		if strings.ContainsAny(prefix, "%") {
			prefix = replacer.Replace(prefix)
		}
		if strings.ContainsAny(path, "%") {
			path = replacer.Replace(path)
		}
	}

	return filepath.Join(
		prefix,
		path,
		fmt.Sprintf("v%010d", b.backfill), // 10 digits to hold the largest possible uint32
		fmt.Sprintf("%020d%s", next, t.common.Extension), // 20 digits to hold the largest possible uint64
	)
}

func (t *transactor[T]) UnmarshalState(state json.RawMessage) error {
	if err := pf.UnmarshalStrict(state, &t.state); err != nil {
		return err
	}

	if t.state.FileCounts == nil {
		t.state.FileCounts = make(map[string]uint64)
	}

	if t.state.Uploads == nil {
		t.state.Uploads = make(map[string][]T)
	}

	return nil
}

func (t *transactor[T]) Load(it *m.LoadIterator, _ func(int, json.RawMessage) error) error {
	for it.Next() {
		panic("driver only supports delta updates")
	}
	return nil
}

func (t *transactor[T]) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	var ctx = it.Context()
	var writer StreamWriter
	var group errgroup.Group

	txnTime := time.Now().UTC()

	startFile := func(b binding) error {
		// Start a new file upload. This may be called multiple times in a single transaction if
		// there is more data than can fit in a single file.
		r, w := io.Pipe()

		group.Go(func() error {
			t.stateLock.Lock()
			k := t.nextFileKey(b, txnTime)
			t.stateLock.Unlock()

			log.WithField("key", k).Info("started uploading file")
			info, err := t.store.StageObject(ctx, r, k)
			if err != nil {
				r.CloseWithError(err)
				return fmt.Errorf("uploading file: %w", err)
			}

			t.stateLock.Lock()
			t.state.Uploads[b.stateKey] = append(t.state.Uploads[b.stateKey], info)
			t.stateLock.Unlock()

			log.WithField("key", k).Info("finished uploading file")
			return nil
		})

		var err error
		writer, err = b.newWriter(w)
		return err
	}

	finishFile := func() error {
		// Close out the current file and wait for its upload to complete.
		if writer == nil {
			return nil
		} else if err := writer.Close(); err != nil {
			return fmt.Errorf("closing writer: %w", err)
		} else if err := group.Wait(); err != nil {
			return fmt.Errorf("group.Wait(): %w", err)
		}

		writer = nil
		return nil
	}

	rows := make(map[int]int64)
	lastBinding := -1
	for it.Next(false) {
		b := t.bindings[it.Binding]
		rows[it.Binding]++

		if lastBinding != -1 && lastBinding != it.Binding {
			if err := finishFile(); err != nil {
				return nil, fmt.Errorf("finishFile after binding change: %w", err)
			}
		}
		lastBinding = it.Binding

		if writer == nil {
			if err := startFile(b); err != nil {
				return nil, fmt.Errorf("startFile for binding %d: %w", it.Binding, err)
			}
		}

		row := make([]any, 0, len(it.Key)+len(it.Values)+1)
		row = append(row, it.Key.ToInterface()...)
		row = append(row, it.Values.ToInterface()...)
		if b.includeDoc {
			row = append(row, it.RawJSON)
		}

		if err := writer.Write(row); err != nil {
			return nil, fmt.Errorf("writing row for resource %q: %w", b.path, err)
		}

		if t.common.FileSizeLimit != 0 && writer.Written() >= t.common.FileSizeLimit {
			if err := finishFile(); err != nil {
				return nil, fmt.Errorf("finishFile on file size limit: %w", err)
			}
		}

	}
	if err := it.Err(); err != nil {
		return nil, fmt.Errorf("store iterator error: %w", err)
	}

	if err := finishFile(); err != nil {
		return nil, fmt.Errorf("final finishFile: %w", err)
	}
	round := it.Round

	return func(ctx context.Context, _ *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		checkpointJSON, err := json.Marshal(t.state)
		if err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("creating checkpoint json: %w", err))
		}

		// Every file of the round has finished uploading by now.
		for idx, n := range rows {
			t.be.ReportRowStats(round, []string{t.bindings[idx].path}, m.TotalRowStats(n).WithStaged(n))
		}

		return &pf.ConnectorState{UpdatedJson: checkpointJSON}, nil
	}, nil
}

func (t *transactor[T]) Flush(context.Context, map[int]time.Time) error {
	return nil
}

// Acknowledge completes all staged uploads and removes them from the
// checkpoint, so that the checkpoint contains only the list of file counts.
func (t *transactor[T]) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	shouldProcess := m.StateKeyFilter(stateKeys)

	var processed bool
	for _, b := range t.bindings {
		if !shouldProcess(b.stateKey) {
			// This state key's pending work was not requested to be processed,
			// so it remains staged in the persisted state.
			continue
		}

		uploads, ok := t.state.Uploads[b.stateKey]
		if !ok {
			continue
		}

		for _, upload := range uploads {
			if err := t.store.CompleteObject(ctx, upload); err != nil {
				return nil, err
			}
			log.WithField("key", upload.FileKey()).Info("completed file upload")
		}

		delete(t.state.Uploads, b.stateKey)
		processed = true
	}

	if !processed {
		return nil, nil
	}

	checkpointJSON, err := json.Marshal(t.state)
	if err != nil {
		return nil, fmt.Errorf("creating checkpoint clearing json: %w", err)
	}
	return &pf.ConnectorState{UpdatedJson: json.RawMessage(checkpointJSON)}, nil
}

func (t *transactor[T]) Destroy() {}

func (t *transactor[T]) RecoverCheckpoint(ctx context.Context, spec pf.MaterializationSpec, rangeSpec pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}

// StdConstraints represents standard constraints for a projection when materializing columns of
// data to files.
func StdConstraints(p *pf.Projection) *pm.Response_Validated_Constraint {
	_, isNumeric := m.AsFormattedNumeric(p)

	var constraint = new(pm.Response_Validated_Constraint)
	switch {
	case p.IsPrimaryKey:
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_REQUIRED
		constraint.Reason = "All Locations that are part of the collections key are required"
	case p.IsRootDocumentProjection():
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "The root document should usually be materialized"
	case len(p.Inference.Types) == 0 || slices.Equal(p.Inference.Types, []string{"null"}):
		constraint.Type = pm.Response_Validated_Constraint_FIELD_FORBIDDEN
		constraint.Reason = "Cannot materialize a field with no types"
	case p.Field == "_meta/op":
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "The operation type should usually be materialized"
	case strings.HasPrefix(p.Field, "_meta/"):
		constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
		constraint.Reason = "Metadata fields are able to be materialized"
	case p.Inference.IsSingleType() && slices.Contains(p.Inference.Types, "array") ||
		isNumeric ||
		p.Inference.IsSingleScalarType():
		constraint.Type = pm.Response_Validated_Constraint_LOCATION_RECOMMENDED
		constraint.Reason = "This field should usually be materialized"
	default:
		constraint.Type = pm.Response_Validated_Constraint_FIELD_OPTIONAL
		constraint.Reason = "This field is able to be materialized"
	}

	return constraint
}
