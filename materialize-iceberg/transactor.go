package connector

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"math"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/estuary/connectors/go/blob"
	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	"github.com/estuary/connectors/materialize-iceberg/python"
	"github.com/estuary/flow/go/gazette/consumer/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/google/uuid"
	"github.com/klauspost/compress/gzip"
	"github.com/segmentio/encoding/json"
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"
)

var _ m.Transactor = (*transactor)(nil)

var IdempotencyTokenNamespace = uuid.MustParse("6f6e5e0a-6bfa-4f47-9d16-3a475cc6a204")

// mergeIdempotencyTokens combines the binding's idempotency tokens so that the
// set of bindings will produce a unique value.  If the bindings are changed,
// perhaps a partial Acknowledge, the token will change.
func mergeIdempotencyTokens(bindings []python.MergeBinding) string {
	var buf bytes.Buffer
	for _, b := range bindings {
		buf.WriteString(b.IdempotencyToken)
		buf.WriteByte(0)
	}
	return uuid.NewSHA1(IdempotencyTokenNamespace, buf.Bytes()).String()
}

type binding struct {
	Idx    int
	Mapped *boilerplate.MappedBinding[config, resource, mapped]
	// publishedAtColumn is the column that holds each document's publication
	// time, used by inferred deletes.
	publishedAtColumn *boilerplate.MappedProjection[mapped]
	// metaOpColumn is the column that holds each document's /_meta/op, which
	// soft inferred deletes set to 'd'. Nil with hard deletes.
	metaOpColumn *boilerplate.MappedProjection[mapped]
	// inferredDeletesReason explains why the binding can't apply inferred
	// deletes, when a column they need is nil.
	inferredDeletesReason error
	load                  struct {
		keys        []python.NestedField
		mergeBounds *mergeBoundsBuilder
	}
	store struct {
		columns     []python.NestedField
		mergeBounds *mergeBoundsBuilder
	}
}

// pendingMerge is a checkpointed merge together with what Acknowledge reports
// for it once the job has run.
type pendingMerge struct {
	python.MergeBinding
	Round int   `json:"round"`
	Rows  int64 `json:"rows"`
	// bounds are the key bounds of the merge, for its profile. A recovered
	// merge has none.
	bounds mergeBounds
}

type transactor struct {
	cp                  map[string]*pendingMerge
	recovery            bool
	materializationName string

	be       *m.BindingEvents
	cfg      config
	bucket   blob.Bucket
	compute  computeRunner
	catalog  *catalog.Catalog
	profiler *boilerplate.QueryProfiler

	templates  templates
	bindings   []binding
	loadFiles  *boilerplate.StagedFiles
	storeFiles *boilerplate.StagedFiles

	pyFiles pyFileURIs

	// inferredDeletesEnabled permits inferred deletes.
	inferredDeletesEnabled bool
	// inferredDeletes maps a binding index to the boundary of a completed
	// backfill, for staging into this transaction's pendingMerge.
	inferredDeletes map[int]time.Time
}

func (t *transactor) RecoverCheckpoint(ctx context.Context, spec pf.MaterializationSpec, rangeSpec pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}

func (t *transactor) UnmarshalState(raw json.RawMessage) error {
	t.cp = make(map[string]*pendingMerge)
	if err := json.Unmarshal(raw, &t.cp); err != nil {
		return err
	}
	t.recovery = true

	return nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(binding int, doc json.RawMessage) error) (returnErr error) {
	ctx := it.Context()

	hadLoads := false
	profile := t.profiler.NewProfile()
	for it.Next() {
		hadLoads = true
		profile.AddKeys(it.Binding, 1)
		b := t.bindings[it.Binding]

		if converted, err := b.Mapped.ConvertKey(it.Key); err != nil {
			return fmt.Errorf("converting Load key: %w", err)
		} else if err = t.loadFiles.WriteRow(ctx, it.Binding, converted); err != nil {
			return fmt.Errorf("writing Load key: %w", err)
		} else if err := b.load.mergeBounds.nextKey(converted); err != nil {
			return fmt.Errorf("tracking Load key bounds for resource %s: %w", b.Mapped.ResourcePath, err)
		}
	}
	if it.Err() != nil {
		return it.Err()
	}

	if !hadLoads {
		return nil
	}

	defer t.loadFiles.CleanupCurrentTransaction(ctx)

	var pyBindings []python.LoadBinding
	var unionQueries []string
	for _, b := range t.bindings {
		if !t.loadFiles.Started(b.Idx) {
			continue
		}

		files, err := t.loadFiles.Flush(b.Idx)
		if err != nil {
			return fmt.Errorf("flushing load files: %w", err)
		}

		pyBindings = append(pyBindings, python.LoadBinding{
			Binding: b.Idx,
			Keys:    b.load.keys,
			Files:   files,
		})

		bounds := b.load.mergeBounds.build()
		profile.SetBounds(b.Idx, mergeBounds(bounds))

		var subQuery strings.Builder
		if err := t.templates.loadQuery.Execute(&subQuery, templateInput{
			binding: b,
			Bounds:  bounds,
		}); err != nil {
			return fmt.Errorf("loadQuery template: %w", err)
		}
		unionQueries = append(unionQueries, subQuery.String())
	}

	outputPrefix := path.Join(t.cfg.Compute.BucketPath, uuid.NewString())
	loadInput := python.LoadInput{
		Query:          strings.Join(unionQueries, "\nUNION ALL\n"),
		Bindings:       pyBindings,
		OutputLocation: "s3://" + path.Join(t.cfg.Compute.Bucket, outputPrefix),
	}

	// In addition to removing the staged load keys, the loaded document result
	// files that are written to the staging location must also be removed.
	cleanupResults := cleanPrefixOnceFn(ctx, t.bucket, outputPrefix)
	defer cleanupResults()

	t.be.StartedEvaluatingLoads()
	_, trace := profile.TraceAll(ctx, "load")
	defer func() { trace.Finish(returnErr) }()
	res, err := t.compute.runJob(ctx, computeJob{
		Input:              loadInput,
		EntryPointURI:      t.pyFiles.load,
		PyFilesCommonURI:   t.pyFiles.common,
		Name:               fmt.Sprintf("load for: %s", t.materializationName),
		WorkingPrefix:      outputPrefix,
		SparkJobProperties: t.cfg.Compute.SparkJobProperties,
	})
	traceJob(trace, res)
	if err != nil {
		return fmt.Errorf("load job failed: %w", err)
	} else if err := t.loadFiles.CleanupCurrentTransaction(ctx); err != nil {
		return fmt.Errorf("cleaning up load files: %w", err)
	}
	trace.Executed()
	t.be.FinishedEvaluatingLoads()

	// readLoadResults serializes its calls of loaded.
	if err := t.readLoadResults(ctx, outputPrefix, func(binding int, doc json.RawMessage) error {
		trace.AddDocument(len(doc))
		return loaded(binding, doc)
	}); err != nil {
		return fmt.Errorf("reading load results: %w", err)
	} else if err := cleanupResults(); err != nil {
		return fmt.Errorf("cleaning up generated load result files: %w", err)
	}

	return nil
}

func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()

	rows := make(map[int]int64)

	// Skip deleted, non-existent documents iff HardDelete is enabled.
	for it.Next(t.cfg.HardDelete) {

		b := t.bindings[it.Binding]
		rows[it.Binding]++

		flowDocument := it.RawJSON
		if t.cfg.HardDelete && it.Delete {
			flowDocument = json.RawMessage(`"delete"`)
		}

		if converted, err := b.Mapped.ConvertAll(it.Key, it.Values, flowDocument); err != nil {
			return nil, fmt.Errorf("converting store parameters: %w", err)
		} else if err := t.storeFiles.WriteRow(ctx, it.Binding, converted); err != nil {
			return nil, fmt.Errorf("writing row for store: %w", err)
		} else if err := b.store.mergeBounds.nextKey(converted[:len(b.Mapped.Keys)]); err != nil {
			return nil, fmt.Errorf("tracking Store key bounds for resource %s: %w", b.Mapped.ResourcePath, err)
		}
	}
	if it.Err() != nil {
		return nil, it.Err()
	}
	round := it.Round

	return func(ctx context.Context, runtimeCheckpoint *protocol.Checkpoint) (*pf.ConnectorState, m.OpFuture) {
		pyBindings := make(map[string]*pendingMerge)
		for idx, b := range t.bindings {
			boundary, hasInferredDeletes := t.inferredDeletes[idx]
			if !t.storeFiles.Started(idx) && !hasInferredDeletes {
				continue
			}

			mb := python.MergeBinding{
				Binding:          idx,
				IdempotencyToken: uuid.NewString(),
			}

			var bounds mergeBounds
			if t.storeFiles.Started(idx) {
				files, err := t.storeFiles.Flush(idx)
				if err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("flushing store files: %w", err))
				}

				bounds = b.store.mergeBounds.build()
				var mergeQuery strings.Builder
				if err := t.templates.mergeQuery.Execute(&mergeQuery, templateInput{
					binding: b,
					Bounds:  bounds,
				}); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("rendering mergeQuery template: %w", err))
				}

				mb.Query = mergeQuery.String()
				mb.Columns = b.store.columns
				mb.Files = files
			}

			if hasInferredDeletes {
				var input = inferredDeletesInput{
					binding:           b,
					PublishedAtColumn: b.publishedAtColumn.Mapped.Name,
					Boundary:          quoteLiteral(timestamptzLiteral(boundary)),
				}
				if b.metaOpColumn != nil {
					input.MetaOpColumn = b.metaOpColumn.Mapped.Name
				}
				var inferredDeletesQuery strings.Builder
				if err := t.templates.inferredDeletesQuery.Execute(&inferredDeletesQuery, input); err != nil {
					return nil, m.FinishedOperation(fmt.Errorf("rendering inferredDeletesQuery template: %w", err))
				}
				mb.InferredDeletesQuery = inferredDeletesQuery.String()
			}

			pyBindings[b.Mapped.StateKey] = &pendingMerge{
				MergeBinding: mb,
				Round:        round,
				Rows:         rows[idx],
				bounds:       bounds,
			}
		}

		cpUpdate, err := json.Marshal(pyBindings)
		if err != nil {
			return nil, m.FinishedOperation(fmt.Errorf("encoding checkpoint update: %w", err))
		}

		for sk, binding := range pyBindings {
			t.cp[sk] = binding
		}

		return &pf.ConnectorState{UpdatedJson: cpUpdate, MergePatch: true}, nil
	}, nil
}

func (t *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	t.inferredDeletes = make(map[int]time.Time, len(completes))
	for idx, boundary := range completes {
		var b = t.bindings[idx]
		if !t.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"table":    b.Mapped.ResourcePath,
				"boundary": boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		}
		if b.inferredDeletesReason != nil {
			var table = strings.Join(b.Mapped.ResourcePath, ".")
			t.be.Warn(table, fmt.Sprintf("Inferred deletes were not applied to table %s because %s.", table, b.inferredDeletesReason))
			continue
		}
		t.inferredDeletes[idx] = boundary
	}
	return nil
}

func (t *transactor) Acknowledge(ctx context.Context, statePatches []json.RawMessage, stateKeys []string) (*pf.ConnectorState, error) {
	checkpointClear := make(map[string]*pendingMerge)
	var mergeInput python.MergeInput
	var allFileUris []string
	var merged []mergedBinding

	shouldProcess := m.StateKeyFilter(stateKeys)

	for _, b := range t.bindings {
		sk := b.Mapped.StateKey
		if !shouldProcess(sk) {
			// This state key's pending work was not requested to be processed,
			// so it remains staged in the persisted state.
			continue
		}
		if pyMergeBinding, ok := t.cp[sk]; ok {
			delete(t.cp, sk)
			checkpointClear[sk] = nil

			if t.recovery && len(pyMergeBinding.Files) > 0 {
				extantFiles, err := t.extantFiles(ctx, pyMergeBinding.Files)
				if err != nil {
					return nil, fmt.Errorf("listing previously staged files for recovery transaction: %w", err)
				}

				var files []string
				for _, checkpointUri := range pyMergeBinding.Files {
					if _, ok := extantFiles[checkpointUri]; !ok {
						log.WithFields(log.Fields{
							"file":    checkpointUri,
							"binding": b.Mapped.StateKey,
						}).Info("previously checkpointed file no longer exists")
						continue
					}
					files = append(files, checkpointUri)
				}
				pyMergeBinding.Files = files

				if len(pyMergeBinding.Files) == 0 {
					log.WithFields(log.Fields{
						"binding": b.Mapped.StateKey,
					}).Info("no checkpointed files remain, skipping recovery merge")
					continue
				}
			}

			mergeBinding := pyMergeBinding.MergeBinding
			mergeInput.Bindings = append(mergeInput.Bindings, mergeBinding)
			allFileUris = append(allFileUris, pyMergeBinding.Files...)
			merged = append(merged, mergedBinding{b.Idx, b.Mapped.ResourcePath, pyMergeBinding})
		}
	}

	var stateUpdate *pf.ConnectorState
	if len(mergeInput.Bindings) > 0 {
		token := mergeIdempotencyTokens(mergeInput.Bindings)

		// Make sure the job status output file gets cleaned up.
		outputPrefix := path.Join(t.cfg.Compute.BucketPath, token)
		cleanupStatus := cleanPrefixOnceFn(ctx, t.bucket, outputPrefix)
		defer cleanupStatus()

		profile := t.profiler.NewProfile()
		_, trace := profile.TraceAll(ctx, "merge")
		res, err := t.compute.runJob(ctx, computeJob{
			Input:              mergeInput,
			EntryPointURI:      t.pyFiles.merge,
			PyFilesCommonURI:   t.pyFiles.common,
			Name:               fmt.Sprintf("store for: %s", t.materializationName),
			WorkingPrefix:      outputPrefix,
			IdempotencyToken:   token,
			SparkJobProperties: t.cfg.Compute.SparkJobProperties,
		})
		traceJob(trace, res)
		var commits commitReader
		var commitsCtx, cancelCommits = context.WithTimeout(ctx, profileCommitsTimeout)
		if trace.Slow() && res.stats.AppID != "" {
			commits = t.readCommits(commitsCtx, res.stats.AppID)
		}
		profileMerges(profile, trace, merged, res.stats.Bindings, commits)
		cancelCommits()
		trace.Finish(err)
		if err != nil {
			return nil, fmt.Errorf("store merge job failed: %w", err)
		}

		// The job reports only success or failure, so the staged row counts
		// stand in for what it merged. Checkpoints from before Rows was
		// recorded have nothing to report.
		for _, p := range merged {
			if p.Rows > 0 {
				t.be.ReportRowStats(p.Round, p.path, m.TotalRowStats(p.Rows).WithStaged(p.Rows))
			}
		}

		if err := cleanupStatus(); err != nil {
			return nil, fmt.Errorf("cleaning up generated job status file: %w", err)
		} else if err := t.storeFiles.CleanupCheckpoint(ctx, allFileUris); err != nil {
			return nil, fmt.Errorf("cleaning up store files: %w", err)
		}
	}

	if len(checkpointClear) > 0 {
		cpUpdate, err := json.Marshal(checkpointClear)
		if err != nil {
			return nil, fmt.Errorf("encoding checkpoint update: %w", err)
		}
		stateUpdate = &pf.ConnectorState{
			UpdatedJson: cpUpdate,
			MergePatch:  true,
		}
	}

	t.recovery = false
	return stateUpdate, nil
}

func (t *transactor) Destroy() {
	t.profiler.Stop()
}

func (t *transactor) readLoadResults(ctx context.Context, prefix string, loaded func(binding int, doc json.RawMessage) error) error {
	var mu sync.Mutex
	lockedAndLoaded := func(binding int, doc json.RawMessage) error {
		mu.Lock()
		defer mu.Unlock()

		return loaded(binding, doc)
	}

	group, groupCtx := errgroup.WithContext(ctx)
	readFileKeys := make(chan string)

	for idx := 0; idx < loadFileWorkers; idx++ {
		group.Go(func() error { return t.loadWorker(groupCtx, lockedAndLoaded, readFileKeys) })
	}

	var sawSuccess bool
	for obj := range t.bucket.List(groupCtx, blob.Query{Prefix: prefix}) {
		base := path.Base(obj.Key)

		// Sanity checks for the general layout of files we expect. This
		// shouldn't strictly be necessary, although we do need to not try
		// to parse loaded documents from the Spark _SUCCESS file or our own
		// status file.
		if base == "_SUCCESS" && !sawSuccess {
			sawSuccess = true
			continue
		} else if base == "_SUCCESS" {
			return fmt.Errorf("application error: multiple _SUCCESS files")
		} else if !sawSuccess {
			return fmt.Errorf("application error: missing _SUCCESS file, got key %q", obj.Key)
		} else if base == statusFile {
			continue
		} else if !strings.HasPrefix(base, "part-") {
			return fmt.Errorf("application error: unexpected key %q", obj.Key)
		}

		select {
		case <-groupCtx.Done():
			return group.Wait()
		case readFileKeys <- obj.Key:
			continue
		}
	}

	close(readFileKeys)
	return group.Wait()
}

func (t *transactor) loadWorker(ctx context.Context, loaded func(binding int, doc json.RawMessage) error, fileKeys <-chan string) error {
	for fileKey := range fileKeys {
		r, err := t.bucket.NewReader(ctx, fileKey)
		if err != nil {
			return err
		}

		// Process the raw bytes of the object, which represent loaded
		// documents. This relies on the generated files to be in a particular
		// format, which isn't quite CSV where each line has the binding index
		// as an integer, follow by a single-byte separate character, follow by
		// the JSON document.
		//
		// This relies on CSV files that are written without quoting or escaping
		// of any kind. Spark is finicky about this, but can be coerced into
		// doing it by setting a control character as the quote & separator
		// which we know cannot occur in valid JSON. This way no values are
		// quoted since the separate does not appear in them, and nothing is
		// escaped since nothing is quoted.
		gzr, err := gzip.NewReader(r)
		if err != nil {
			return fmt.Errorf("get gzip reader for load results: %w", err)
		}

		scanner := bufio.NewScanner(gzr)
		scanner.Buffer(make([]byte, 0, 64*1024), math.MaxInt64)
		for scanner.Scan() {
			line := scanner.Bytes()
			if commaIdx := bytes.IndexByte(line, '\u0000'); commaIdx == -1 {
				return fmt.Errorf("could not find comma in load binding line: %s", line)
			} else if binding, err := strconv.Atoi(string(line[:commaIdx])); err != nil {
				return fmt.Errorf("parsing binding index number: %w", err)
			} else if err := loaded(binding, line[commaIdx+1:]); err != nil {
				return err
			}
		}

		if err := scanner.Err(); err != nil {
			return err
		} else if err := gzr.Close(); err != nil {
			return fmt.Errorf("closing gzip reader: %w", err)
		} else if err := r.Close(); err != nil {
			return fmt.Errorf("closing r: %w", err)
		}
	}

	return nil
}

func (t *transactor) extantFiles(ctx context.Context, originalFileUris []string) (map[string]struct{}, error) {
	var prefix string
	for _, uri := range originalFileUris {
		_, key := s3UriToParts(uri)
		this := path.Dir(key)
		if prefix == "" {
			prefix = this
		} else if prefix != this {
			return nil, fmt.Errorf("files have different prefixes: %q and %q", prefix, this)
		}
	}

	out := make(map[string]struct{})
	for obj := range t.bucket.List(ctx, blob.Query{Prefix: prefix}) {
		out[t.bucket.URI(obj.Key)] = struct{}{}
	}

	return out, nil
}

func cleanPrefixOnceFn(ctx context.Context, bucket blob.Bucket, prefix string) func() error {
	didClean := false
	return func() error {
		if didClean {
			return nil
		}

		var batch []string
		for obj := range bucket.List(ctx, blob.Query{Prefix: prefix}) {
			batch = append(batch, bucket.URI(obj.Key))
		}

		if len(batch) == 0 {
			log.WithFields(log.Fields{
				"prefix": prefix,
			}).Warn("called cleanPrefixOnceFn on an empty prefix")
			return nil
		}

		if err := bucket.Delete(ctx, batch); err != nil {
			return err
		}

		didClean = true
		return nil
	}
}
