package connector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	emr "github.com/aws/aws-sdk-go-v2/service/emrserverless"
	emrTypes "github.com/aws/aws-sdk-go-v2/service/emrserverless/types"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/connectors/materialize-iceberg/catalog"
	"github.com/estuary/connectors/materialize-iceberg/python"
	log "github.com/sirupsen/logrus"
)

const (
	// profileInterval is how often the profiles of finished jobs are logged,
	// once the compute backend has reported what it does of a job after it
	// ends.
	profileInterval = 15 * time.Second
	// profileMaxBindings is the most bindings logged of a merge job: those
	// the job took the longest to merge.
	profileMaxBindings = 10
	// emrProfileMinDuration is how long a job must run on EMR Serverless to be
	// profiled. Every EMR Serverless job runs longer than the default
	// threshold, so a higher one keeps only the slow tail.
	emrProfileMinDuration = 2 * time.Minute
	// profileCommitsTimeout bounds reading the snapshots a slow merge job
	// committed from the catalog.
	profileCommitsTimeout = 30 * time.Second
)

// computeDescriber is implemented by compute backends that can describe what
// runs their jobs.
type computeDescriber interface {
	describe(ctx context.Context) (log.Fields, error)
}

// newQueryProfiler profiles the load and merge jobs of the bindings. A
// table's first profile also logs the table's metadata from the catalog, and
// the compute application that ran the job as its warehouse.
func newQueryProfiler(cat *catalog.Catalog, compute computeRunner, bindings []boilerplate.MappedBinding[config, resource, mapped]) *boilerplate.QueryProfiler {
	var paths = make([][]string, len(bindings))
	for i, b := range bindings {
		paths[i] = b.ResourcePath
	}
	history, _ := compute.(boilerplate.QueryHistory)
	var p = boilerplate.NewQueryProfiler(history, profileInterval, nil, paths, func(ctx context.Context, binding int) (log.Fields, error) {
		var table, application log.Fields
		var errs []error

		if tbl, err := cat.GetTable(ctx, paths[binding][0], paths[binding][1]); err != nil {
			errs = append(errs, fmt.Errorf("getting table: %w", err))
		} else {
			table = tableFields(tbl.Metadata)
		}

		if describer, ok := compute.(computeDescriber); ok {
			var err error
			if application, err = describer.describe(ctx); err != nil {
				errs = append(errs, err)
			}
		}

		return boilerplate.TableContextFields(table, application), errors.Join(errs...)
	})
	if _, ok := compute.(*emrClient); ok {
		p.SetMinDuration(emrProfileMinDuration)
	}
	return p
}

func traceJob(trace *boilerplate.QueryTrace, res jobResult) {
	if res.id != "" {
		trace.SetID(res.id)
	}
	for k, v := range res.fields {
		trace.Set(k, v)
	}
	if res.stats.QueryMs > 0 {
		trace.Set("queryMs", res.stats.QueryMs)
	}
}

// mergedBinding is a binding whose pending merge a job ran. The job reports
// its stats under Binding, the binding's index when the merge was staged.
type mergedBinding struct {
	idx  int
	path []string
	*pendingMerge
}

// commitReader reads the snapshots that a merge job committed to the table at
// path at or after sinceMs. It returns nil if they can't be read.
type commitReader func(path []string, sinceMs int64) []log.Fields

// readCommits reads the snapshots that the Spark application appID committed,
// from the catalog.
func (t *transactor) readCommits(ctx context.Context, appID string) commitReader {
	return func(path []string, sinceMs int64) []log.Fields {
		tbl, err := t.catalog.GetTable(ctx, path[0], path[1])
		if err != nil {
			log.WithError(err).WithField("table", path).Debug("reading committed snapshots for a query profile failed")
			return nil
		}
		return committedSnapshots(tbl.Metadata, appID, sinceMs)
	}
}

// committedSnapshots are the operation and summary of each snapshot the Spark
// application committed to the table at or after sinceMs, oldest first.
func committedSnapshots(md table.Metadata, appID string, sinceMs int64) []log.Fields {
	var out []log.Fields
	for _, s := range md.Snapshots() {
		if s.Summary == nil || s.TimestampMs < sinceMs || s.Summary.Properties["spark.app.id"] != appID {
			continue
		}
		var fields = summaryFields(s.Summary.Properties)
		fields["operation"] = string(s.Summary.Operation)
		out = append(out, fields)
	}
	return out
}

// profileMerges adds the bindings a merge job ran to its profile, with what
// the job measured of each and, if commits is not nil, the snapshots it
// committed.
func profileMerges(profile *boilerplate.QueryProfile, trace *boilerplate.QueryTrace, merged []mergedBinding, stats []python.BindingStats, commits commitReader) {
	var byBinding = make(map[int]python.BindingStats, len(stats))
	for _, s := range stats {
		byBinding[s.Binding] = s
	}

	merged, omitted := slowestMerges(merged, byBinding)
	if omitted > 0 {
		trace.Set("bindingsOmitted", omitted)
	}
	for _, m := range merged {
		// Lists the binding even if nothing more is known of it.
		profile.AddKeys(m.idx, 0)
		if m.bounds != nil {
			profile.SetBounds(m.idx, m.bounds)
		}
		for k, v := range mergeFields(m, byBinding) {
			profile.Set(m.idx, k, v)
		}
		if s, ok := byBinding[m.Binding]; ok && commits != nil && s.StartedMs > 0 {
			if c := commits(m.path, s.StartedMs); len(c) > 0 {
				profile.Set(m.idx, "commits", c)
			}
		}
	}
}

// slowestMerges are the bindings that the job took longest processing,
// along with the count of the bindings which are not included as slowest.
func slowestMerges(merged []mergedBinding, stats map[int]python.BindingStats) ([]mergedBinding, int) {
	if len(stats) == 0 || len(merged) <= profileMaxBindings {
		return merged, 0
	}
	var took = func(m mergedBinding) int64 {
		return stats[m.Binding].MergeMs + stats[m.Binding].InferredDeletesMs
	}
	merged = slices.SortedStableFunc(slices.Values(merged), func(a, b mergedBinding) int {
		return cmp.Compare(took(b), took(a))
	})
	return merged[:profileMaxBindings], len(merged) - profileMaxBindings
}

// mergeFields are the rows staged for a binding's merge and their statistics.
func mergeFields(m mergedBinding, stats map[int]python.BindingStats) log.Fields {
	var out = make(log.Fields)
	if m.Rows > 0 {
		out["rows"] = m.Rows
	}
	s, ok := stats[m.Binding]
	if !ok {
		return out
	}
	if m.Query != "" {
		out["mergeMs"] = s.MergeMs
	}
	if m.InferredDeletesQuery != "" {
		out["inferredDeletesMs"] = s.InferredDeletesMs
	}
	if s.Retries > 0 {
		out["retries"] = s.Retries
	}
	return out
}

// summaryFields picks the operation and counts of a snapshot summary: the
// files, records and deletes its commit added and removed, and the table's
// totals after it.
func summaryFields(summary map[string]string) log.Fields {
	var out = make(log.Fields)
	for k, v := range summary {
		if k == "operation" {
			out[k] = v
		} else if !hasAnyPrefix(k, "added-", "deleted-", "removed-", "total-", "changed-partition-count") {
			continue
		} else if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			out[camelCase(k)] = n
		}
	}
	return out
}

// camelCase converts a kebab-case snapshot summary key, such as
// "added-data-files", to the camelCase of other profile fields.
func camelCase(key string) string {
	var parts = strings.Split(key, "-")
	for i := 1; i < len(parts); i++ {
		if parts[i] != "" {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

func hasAnyPrefix(s string, prefixes ...string) bool {
	return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(s, p) })
}

// loggedPropertyPrefixes are the namespaces of Iceberg's own table
// properties. Other properties are the user's, and may include
// sensitive data so we only log iceberg properties.
var loggedPropertyPrefixes = []string{"write.", "read.", "commit.", "history."}

// tableFields include
// its format version, partitioning and sort order, how rows are deleted and
// updated, and the files, deletes and records of its current snapshot.
func tableFields(md table.Metadata) log.Fields {
	var out = log.Fields{
		"formatVersion": md.Version(),
		"snapshots":     len(md.Snapshots()),
	}

	var schema = md.CurrentSchema()
	var column = func(sourceIDs []int) string {
		var names = make([]string, len(sourceIDs))
		for i, id := range sourceIDs {
			names[i], _ = schema.FindColumnName(id)
		}
		return strings.Join(names, ", ")
	}
	var spec = md.PartitionSpec()
	var partitions []string
	for _, f := range spec.Fields() {
		partitions = append(partitions, fmt.Sprintf("%s(%s)", f.Transform, column(f.SourceIDs)))
	}
	if len(partitions) > 0 {
		out["partitionSpec"] = partitions
	}
	var sortOrder []string
	for _, f := range md.SortOrder().Fields() {
		var field = column(f.SourceIDs)
		if _, identity := f.Transform.(iceberg.IdentityTransform); !identity {
			field = fmt.Sprintf("%s(%s)", f.Transform, field)
		}
		sortOrder = append(sortOrder, fmt.Sprintf("%s %s", field, f.Direction))
	}
	if len(sortOrder) > 0 {
		out["sortOrder"] = sortOrder
	}

	var properties = make(map[string]string)
	for k, v := range md.Properties() {
		if hasAnyPrefix(k, loggedPropertyPrefixes...) {
			properties[k] = v
		}
	}
	if len(properties) > 0 {
		out["properties"] = properties
	}

	if snapshot := md.CurrentSnapshot(); snapshot != nil {
		out["snapshotAt"] = time.UnixMilli(snapshot.TimestampMs).UTC().Format(time.RFC3339)
		if s := snapshot.Summary; s != nil {
			var summary = summaryFields(s.Properties)
			summary["operation"] = string(s.Operation)
			out["snapshot"] = summary
		}
	}
	return out
}

// describe reads the application's release, capacity limits, and workers
// kept initialized.
func (e *emrClient) describe(ctx context.Context) (log.Fields, error) {
	out, err := e.c.GetApplication(ctx, &emr.GetApplicationInput{ApplicationId: aws.String(e.cfg.ApplicationId)})
	if err != nil {
		return nil, fmt.Errorf("getting EMR application: %w", err)
	}
	return applicationFields(out.Application), nil
}

func applicationFields(app *emrTypes.Application) log.Fields {
	var out = log.Fields{
		"releaseLabel": aws.ToString(app.ReleaseLabel),
		"architecture": app.Architecture,
	}
	if m := app.MaximumCapacity; m != nil {
		out["maximumCapacity"] = resourceFields(m.Cpu, m.Memory, m.Disk)
	}
	var initial = make(log.Fields)
	for worker, capacity := range app.InitialCapacity {
		var fields = log.Fields{"workers": aws.ToInt64(capacity.WorkerCount)}
		if w := capacity.WorkerConfiguration; w != nil {
			maps.Copy(fields, resourceFields(w.Cpu, w.Memory, w.Disk))
		}
		initial[strings.ToLower(worker)] = fields
	}
	if len(initial) > 0 {
		out["initialCapacity"] = initial
	}
	if s := app.AutoStopConfiguration; s != nil && aws.ToBool(s.Enabled) {
		out["autoStopIdleMinutes"] = aws.ToInt32(s.IdleTimeoutMinutes)
	}
	if s := app.SchedulerConfiguration; s != nil && s.MaxConcurrentRuns != nil {
		out["maxConcurrentRuns"] = *s.MaxConcurrentRuns
	}
	return out
}

func resourceFields(cpu, memory, disk *string) log.Fields {
	var out = make(log.Fields)
	for name, v := range map[string]*string{"cpu": cpu, "memory": memory, "disk": disk} {
		if v != nil {
			out[name] = *v
		}
	}
	return out
}

// Fetch reads the resources used and billed for a job.
func (e *emrClient) Fetch(ctx context.Context, ids []string) (map[string]log.Fields, error) {
	var out = make(map[string]log.Fields)
	for _, id := range ids {
		got, err := e.c.GetJobRun(ctx, &emr.GetJobRunInput{
			ApplicationId: aws.String(e.cfg.ApplicationId),
			JobRunId:      aws.String(id),
		})
		if err != nil {
			return nil, fmt.Errorf("getting job run %s: %w", id, err)
		}
		if fields := utilizationFields(got.JobRun); fields != nil {
			out[id] = fields
		}
	}
	return out, nil
}

// utilizationFields are the resources used and billed for a job.
func utilizationFields(run *emrTypes.JobRun) log.Fields {
	var total, billed = run.TotalResourceUtilization, run.BilledResourceUtilization
	if total == nil || billed == nil {
		return nil
	}
	return log.Fields{
		"vCPUHours":            aws.ToFloat64(total.VCPUHour),
		"memoryGBHours":        aws.ToFloat64(total.MemoryGBHour),
		"storageGBHours":       aws.ToFloat64(total.StorageGBHour),
		"billedVCPUHours":      aws.ToFloat64(billed.VCPUHour),
		"billedMemoryGBHours":  aws.ToFloat64(billed.MemoryGBHour),
		"billedStorageGBHours": aws.ToFloat64(billed.StorageGBHour),
	}
}

// jobRunFields are what a job run reports of itself as it ends: its state,
// and how long it waited to start and ran.
func jobRunFields(run *emrTypes.JobRun) log.Fields {
	var out = log.Fields{"status": run.State}
	if run.ReleaseLabel != nil {
		out["releaseLabel"] = *run.ReleaseLabel
	}
	if run.CreatedAt != nil && run.StartedAt != nil {
		out["queuedMs"] = run.StartedAt.Sub(*run.CreatedAt).Milliseconds()
	}
	if run.StartedAt != nil && run.EndedAt != nil {
		out["executionMs"] = run.EndedAt.Sub(*run.StartedAt).Milliseconds()
	}
	if queued := aws.ToInt64(run.QueuedDurationMilliseconds); queued > 0 {
		out["concurrencyQueuedMs"] = queued
	}
	if attempt := aws.ToInt32(run.Attempt); attempt > 1 {
		out["attempt"] = attempt
	}
	return out
}
