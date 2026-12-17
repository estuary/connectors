package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	elasticsearch "github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/elastic/go-elasticsearch/v8/esutil"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

const (
	// deleteByQueryAction is the task action of a delete by query.
	deleteByQueryAction = "indices:data/write/delete/byquery"
	// updateByQueryAction is the task action of an update by query.
	updateByQueryAction = "indices:data/write/update/byquery"

	// inferredDeletesLogInterval is how often the progress of running
	// inferred deletes is logged.
	inferredDeletesLogInterval = 5 * time.Minute
)

type client struct {
	es *elasticsearch.Client
}

type createIndexParams struct {
	Settings indexSettings `json:"settings,omitempty"`
	Mappings indexMappings `json:"mappings"`
}

type indexSettings struct {
	Shards   *int `json:"number_of_shards,omitempty" jsonschema_extras:"nonsensitive=true"`
	Replicas *int `json:"number_of_replicas,omitempty" jsonschema_extras:"nonsensitive=true"`
}

type indexMappings struct {
	Properties map[string]property `json:"properties"`
}

// createIndex creates a new index and sets its mappings per indexProps if it doesn't already exist.
func (c *client) createIndex(ctx context.Context, index string, shards *int, replicas *int, indexProps map[string]property) error {
	existResp, err := c.es.Indices.Exists(
		[]string{index},
		c.es.Indices.Exists.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("checking if index exists: %w", err)
	}
	defer existResp.Body.Close()

	if existResp.StatusCode == http.StatusOK {
		return nil
	} else if existResp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("index exists unexpected status code: %d", existResp.StatusCode)
	}

	// Index does not exist, create a new one.
	params := createIndexParams{
		Settings: indexSettings{
			Shards:   shards,
			Replicas: replicas,
		},
		Mappings: indexMappings{
			Properties: indexProps,
		},
	}

	createResp, err := c.es.Indices.Create(
		index,
		c.es.Indices.Create.WithContext(ctx),
		c.es.Indices.Create.WithBody(esutil.NewJSONReader(params)),
	)
	if err != nil {
		return fmt.Errorf("createIndex: %w", err)
	}
	defer createResp.Body.Close()
	if createResp.IsError() {
		return fmt.Errorf("createIndex error response [%s] %s", createResp.Status(), createResp.String())
	}

	return nil
}

// deleteIndex deletes an index with the provided name.
func (c *client) deleteIndex(ctx context.Context, index string) error {
	res, err := c.es.Indices.Delete(
		[]string{index},
		c.es.Indices.Delete.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("deleting existing index: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("delete index error response [%s] %s", res.Status(), res.String())
	}

	return nil
}

// applyInferredDeletes applies inferred deletes to the documents of index
// whose publishedAtField value is earlier than before, and returns how many
// documents it applied them to. With an empty opField it deletes those
// documents, and otherwise it soft deletes them by setting their opField to
// 'd'. A document with no value for publishedAtField is left alone, since
// there's no publication time to compare, as is a document whose opField is
// already 'd', so later backfills don't rewrite or count it again.
//
// The inferred deletes are tagged with an opaque ID that starts with
// tagPrefix, which identifies them as this materialization's inferred deletes
// of index. isServerless is true for a serverless cluster, which doesn't
// support listing tasks.
func (c *client) applyInferredDeletes(ctx context.Context, index, publishedAtField, opField string, before time.Time, tagPrefix string, isServerless bool) (int64, error) {
	// A delete or update by query finds its documents with a search, and a
	// search only sees the documents as of the index's last refresh. A bulk
	// store is durable once it's acknowledged, but its documents don't become
	// visible to searches until the next refresh.
	//
	// Refreshes happen periodically, on the index's refresh interval, which
	// can be lengthened or disabled. So without an explicit refresh, the
	// search could miss documents from the stores just completed, and could
	// match stale versions of documents they rewrote, which would fail the
	// inferred deletes with version conflicts.
	err := c.refreshIndex(ctx, index)
	if err != nil {
		return 0, fmt.Errorf("refreshing index %q before inferred deletes: %w", index, err)
	}

	// The inferred deletes run as a background task that is polled until it
	// completes. Applying them to a large index can take longer than proxies
	// in front of the cluster allow a single request to take.
	//
	// To avoid starting multiple tasks, before a retried start sends another
	// request, it looks for a task with the query's opaque ID. If an earlier
	// attempt started that task and it's still running, the retry waits on it
	// instead. The opaque ID ends with a random suffix, so a retry never
	// mistakes inferred deletes from an earlier run for its own.
	//
	// A serverless cluster can't list tasks, so there a retried start always
	// sends another request. If that starts a second task, the two overlap
	// and the later one fails with a version conflict.
	var opaqueID = tagPrefix + uuid.NewString()
	req, err := newInferredDeletesRequest(index, publishedAtField, opField, before, opaqueID)
	if err != nil {
		return 0, fmt.Errorf("building inferred deletes request for index %q: %w", index, err)
	}

	var taskID string
	var attempted bool
	err = requestRetry.Do(ctx, "starting inferred deletes", func(ctx context.Context) error {
		if attempted && !isServerless {
			running, err := c.listInferredDeletesTasks(ctx, []string{tagPrefix})
			if err != nil {
				return err
			}
			for id, tag := range running {
				if tag == opaqueID {
					taskID = id
					return nil
				}
			}
		}
		attempted = true

		var err error
		taskID, err = c.startByQueryTask(ctx, req.Request())
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("starting inferred deletes of index %q: %w", index, err)
	}

	var res *byQueryResult
	var started = time.Now()
	var lastLogged = started
	err = taskPollRetry.Do(ctx, "waiting for inferred deletes", func(ctx context.Context) error {
		var err error
		res, err = c.checkByQueryTask(ctx, taskID)
		if running, ok := errors.AsType[*taskRunningError](err); ok && time.Since(lastLogged) >= inferredDeletesLogInterval {
			lastLogged = time.Now()
			log.WithFields(log.Fields{
				"index":   index,
				"task":    taskID,
				"total":   running.total,
				"applied": running.applied,
				"elapsed": time.Since(started).Truncate(time.Second).String(),
			}).Info("inferred deletes in progress")
		}
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("applying inferred deletes to index %q: %w", index, err)
	}

	err = res.err()
	if err != nil {
		return 0, fmt.Errorf("inferred deletes of index %q %w", index, err)
	}

	return res.applied(), nil
}

// inferredDeletesRequest is a request that starts inferred deletes of an index
// as a background task: a delete by query, or with soft deletes, an update by
// query.
type inferredDeletesRequest struct {
	index    string
	opaqueID string
	// update is true for an update by query that soft deletes documents.
	update bool
	// body is the encoded query.
	body []byte
}

// newInferredDeletesRequest returns a request for a delete by query of index
// that deletes the documents whose publishedAtField value is earlier than
// before, or with a non-empty opField, an update by query that sets the
// opField of those documents to 'd', skipping the documents where it's already
// 'd'. Either starts a background task tagged with opaqueID, and refreshes the
// index once it completes.
func newInferredDeletesRequest(index, publishedAtField, opField string, before time.Time, opaqueID string) (*inferredDeletesRequest, error) {
	published := map[string]any{
		"range": map[string]any{publishedAtField: map[string]any{
			"lt":     before.UTC().Format(time.RFC3339Nano),
			"format": "strict_date_optional_time_nanos",
		}},
	}
	query := map[string]any{"query": published}
	if opField != "" {
		// A match query analyzes "d" the way opField's mapping does, so it
		// matches the stored value whether opField is mapped as text or
		// keyword. The script's source is the same for every field, so the
		// cluster compiles it once.
		query = map[string]any{
			"query": map[string]any{
				"bool": map[string]any{
					"filter":   []any{published},
					"must_not": []any{map[string]any{"match": map[string]any{opField: "d"}}},
				},
			},
			"script": map[string]any{
				"lang":   "painless",
				"source": "ctx._source[params.field] = params.op",
				"params": map[string]any{"field": opField, "op": "d"},
			},
		}
	}
	body, err := json.Marshal(query)
	if err != nil {
		return nil, err
	}

	return &inferredDeletesRequest{
		index:    index,
		opaqueID: opaqueID,
		update:   opField != "",
		body:     body,
	}, nil
}

// Request returns the request as an esapi.Request to send. Each has a body of
// its own, since sending one reads its body to the end, and sending it again
// would send an empty query, which matches every document.
func (r *inferredDeletesRequest) Request() esapi.Request {
	var body = bytes.NewReader(r.body)
	var refresh, waitForCompletion = true, false
	var header = http.Header{"X-Opaque-Id": {r.opaqueID}}
	if r.update {
		return esapi.UpdateByQueryRequest{
			Index:             []string{r.index},
			Body:              body,
			Refresh:           &refresh,
			WaitForCompletion: &waitForCompletion,
			Header:            header,
		}
	}
	return esapi.DeleteByQueryRequest{
		Index:             []string{r.index},
		Body:              body,
		Refresh:           &refresh,
		WaitForCompletion: &waitForCompletion,
		Header:            header,
	}
}

// refreshIndex refreshes index, making its recent writes visible to searches.
func (c *client) refreshIndex(ctx context.Context, index string) error {
	return requestRetry.Do(ctx, "refreshing index", func(ctx context.Context) error {
		r, err := c.es.Indices.Refresh(
			c.es.Indices.Refresh.WithContext(ctx),
			c.es.Indices.Refresh.WithIndex(index),
		)
		if err != nil {
			return &transportError{err}
		}
		defer r.Body.Close()
		if r.IsError() {
			return newResponseError(r)
		}
		return nil
	})
}

// listInferredDeletesTasks returns the running delete and update by query
// tasks with an opaque ID starting with one of prefixes, as a map of task ID
// to opaque ID.
func (c *client) listInferredDeletesTasks(ctx context.Context, prefixes []string) (map[string]string, error) {
	r, err := c.es.Tasks.List(
		c.es.Tasks.List.WithContext(ctx),
		c.es.Tasks.List.WithActions(deleteByQueryAction, updateByQueryAction),
		c.es.Tasks.List.WithDetailed(true),
	)
	if err != nil {
		return nil, &transportError{err}
	}
	defer r.Body.Close()
	if r.IsError() {
		return nil, newResponseError(r)
	}

	var parsed tasksListResponse
	err = json.NewDecoder(r.Body).Decode(&parsed)
	if err != nil {
		return nil, fmt.Errorf("decoding task list response: %w", err)
	}
	return parsed.matching(prefixes), nil
}

// tasksListResponse is a response listing tasks grouped by node, keyed by
// task ID.
type tasksListResponse struct {
	Nodes map[string]struct {
		Tasks map[string]struct {
			Action  string            `json:"action"`
			Headers map[string]string `json:"headers"`
		} `json:"tasks"`
	} `json:"nodes"`
}

// matching returns the delete and update by query tasks with an opaque ID
// starting with one of prefixes, as a map of task ID to opaque ID.
func (r tasksListResponse) matching(prefixes []string) map[string]string {
	out := make(map[string]string)
	for _, node := range r.Nodes {
		for id, task := range node.Tasks {
			tag, ok := task.Headers["X-Opaque-Id"]
			if !ok || (task.Action != deleteByQueryAction && task.Action != updateByQueryAction) {
				continue
			}
			for _, prefix := range prefixes {
				if strings.HasPrefix(tag, prefix) {
					out[id] = tag
					break
				}
			}
		}
	}
	return out
}

// cancelTask cancels the task taskID and waits for it to stop. A task that
// already stopped is left alone.
func (c *client) cancelTask(ctx context.Context, taskID string) error {
	return requestRetry.Do(ctx, "cancelling task", func(ctx context.Context) error {
		r, err := c.es.Tasks.Cancel(
			c.es.Tasks.Cancel.WithContext(ctx),
			c.es.Tasks.Cancel.WithTaskID(taskID),
			c.es.Tasks.Cancel.WithWaitForCompletion(true),
		)
		if err != nil {
			return &transportError{err}
		}
		defer r.Body.Close()
		if r.IsError() {
			return newResponseError(r)
		}

		var parsed cancelTaskResponse
		err = json.NewDecoder(r.Body).Decode(&parsed)
		if err != nil {
			return fmt.Errorf("decoding cancel task response: %w", err)
		}
		return parsed.err(taskID)
	})
}

// esError is an error reported within an Elasticsearch response.
type esError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

// byQueryTaskError is the error a delete or update by query task completed
// with, which stopped it before it applied to any documents.
type byQueryTaskError struct {
	taskID string
	err    esError
}

func (e *byQueryTaskError) Error() string {
	return fmt.Sprintf("inferred deletes task %s failed: %s: %s", e.taskID, e.err.Type, e.err.Reason)
}

// scriptsDisallowed reports whether err is an update by query task failing
// because the cluster doesn't allow its inline script. The script.allowed_types
// setting can disallow inline scripts, and script.allowed_contexts can
// disallow scripts in the update context, which Elasticsearch names
// update_by_query and OpenSearch names update. The script compiles once the
// task reaches the first document it matches, so the task fails then rather
// than when it starts.
func scriptsDisallowed(err error) bool {
	e, ok := errors.AsType[*byQueryTaskError](err)
	if !ok || e.err.Type != "illegal_argument_exception" {
		return false
	}
	if e.err.Reason == "cannot execute [inline] scripts" {
		return true
	}
	return strings.HasPrefix(e.err.Reason, "cannot execute scripts using [") &&
		strings.HasSuffix(e.err.Reason, "] context")
}

// cancelTaskResponse is a response to cancelling a task.
type cancelTaskResponse struct {
	NodeFailures []struct {
		esError
		// A node failure's own reason only names the node, so its cause
		// says what went wrong.
		CausedBy *esError `json:"caused_by"`
	} `json:"node_failures"`
	TaskFailures []struct {
		Reason esError `json:"reason"`
	} `json:"task_failures"`
}

// err returns why cancelling taskID failed, or nil if it succeeded. A task
// that already stopped is reported as a node failure caused by the task not
// being found, which is not an error.
func (r cancelTaskResponse) err(taskID string) error {
	if len(r.TaskFailures) > 0 {
		reason := r.TaskFailures[0].Reason
		return fmt.Errorf("cancelling task %s failed: %s: %s", taskID, reason.Type, reason.Reason)
	}
	for _, f := range r.NodeFailures {
		cause := f.esError
		if f.CausedBy != nil {
			cause = *f.CausedBy
		}
		if cause.Type == "resource_not_found_exception" {
			continue
		}
		return fmt.Errorf("cancelling task %s failed: %s: %s", taskID, cause.Type, cause.Reason)
	}
	return nil
}

// byQueryResult is the outcome of a completed delete or update by query.
type byQueryResult struct {
	// Deleted counts the documents a delete by query deleted.
	Deleted int64 `json:"deleted"`
	// Updated counts the documents an update by query updated.
	Updated  int64 `json:"updated"`
	TimedOut bool  `json:"timed_out"`
	// Failures includes a version conflict, which stops the task.
	Failures []byQueryFailure `json:"failures"`
	// Canceled is the reason the task was cancelled, if it was. A cancelled
	// task stops partway through without reporting a failure.
	Canceled string `json:"canceled"`
}

// byQueryFailure is a failure of a delete or update by query: either a
// document that failed to be deleted or updated, whose error is its cause, or
// a search that failed, whose error is its reason.
type byQueryFailure struct {
	Cause  *esError `json:"cause"`
	Reason *esError `json:"reason"`
}

// applied returns the number of documents the task deleted or updated.
func (r *byQueryResult) applied() int64 {
	return r.Deleted + r.Updated
}

// err returns why the task stopped before applying to every matched document,
// or nil if it didn't.
func (r *byQueryResult) err() error {
	if len(r.Failures) > 0 {
		cause := r.Failures[0].Cause
		if cause == nil {
			cause = r.Failures[0].Reason
		}
		if cause == nil {
			return fmt.Errorf("failed after applying to %d documents", r.applied())
		}
		return fmt.Errorf("failed after applying to %d documents: %s: %s", r.applied(), cause.Type, cause.Reason)
	} else if r.TimedOut {
		return fmt.Errorf("timed out after applying to %d documents", r.applied())
	} else if r.Canceled != "" {
		return fmt.Errorf("was cancelled (%s) after applying to %d documents", r.Canceled, r.applied())
	}
	return nil
}

// startByQueryTask sends req, a delete or update by query that doesn't wait for
// completion, and returns the ID of the background task it starts.
//
// A background task stores its result as a document in the .tasks system
// index when it completes, and nothing ever removes it. The document is left
// in place: deleting it requires the delete privilege on .tasks with
// allow_restricted_indices, which even the superuser role lacks, and direct
// access to system indices is deprecated.
func (c *client) startByQueryTask(ctx context.Context, req esapi.Request) (string, error) {
	r, err := req.Do(ctx, c.es)
	if err != nil {
		return "", &transportError{err}
	}
	defer r.Body.Close()
	if r.IsError() {
		return "", newResponseError(r)
	}

	var parsed struct {
		Task string `json:"task"`
	}
	err = json.NewDecoder(r.Body).Decode(&parsed)
	if err != nil {
		return "", fmt.Errorf("decoding the response to starting inferred deletes: %w", err)
	} else if parsed.Task == "" {
		return "", fmt.Errorf("the response to starting inferred deletes has no task ID")
	}
	return parsed.Task, nil
}

// checkByQueryTask checks the delete or update by query task taskID once, and
// returns its result if it has completed, or a taskRunningError with its
// progress if it hasn't.
func (c *client) checkByQueryTask(ctx context.Context, taskID string) (*byQueryResult, error) {
	r, err := c.es.Tasks.Get(taskID, c.es.Tasks.Get.WithContext(ctx))
	if err != nil {
		return nil, &transportError{err}
	}
	defer r.Body.Close()
	if r.IsError() {
		return nil, newResponseError(r)
	}

	var task struct {
		Completed bool `json:"completed"`
		Task      struct {
			Status struct {
				Total   int64 `json:"total"`
				Deleted int64 `json:"deleted"`
				Updated int64 `json:"updated"`
			} `json:"status"`
		} `json:"task"`
		Response *byQueryResult `json:"response"`
		Error    *esError       `json:"error"`
	}
	err = json.NewDecoder(r.Body).Decode(&task)
	if err != nil {
		return nil, fmt.Errorf("decoding task response: %w", err)
	}

	if !task.Completed {
		return nil, &taskRunningError{
			taskID:  taskID,
			total:   task.Task.Status.Total,
			applied: task.Task.Status.Deleted + task.Task.Status.Updated,
		}
	} else if task.Error != nil {
		return nil, &byQueryTaskError{taskID: taskID, err: *task.Error}
	} else if task.Response == nil {
		return nil, fmt.Errorf("inferred deletes task %s completed without a response", taskID)
	}
	return task.Response, nil
}

func (c *client) addMappingToIndex(ctx context.Context, index string, field string, prop property) error {
	res, err := c.es.Indices.PutMapping(
		[]string{index},
		esutil.NewJSONReader(map[string]map[string]property{"properties": {field: prop}}),
		c.es.Indices.PutMapping.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("addMappingToIndex: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("addMappingToIndex error response [%s] %s", res.Status(), res.String())
	}

	return nil
}

type indexMetaResponse struct {
	Mappings struct {
		Properties map[string]property `json:"properties"`
	} `json:"mappings"`
}

func (c *client) populateInfoSchema(ctx context.Context, is *boilerplate.InfoSchema) error {
	res, err := c.es.Indices.Get(
		[]string{"*"}, // Get info for all indices the connector has access to.
		c.es.Indices.Get.WithContext(ctx),
	)
	if err != nil {
		return fmt.Errorf("getting index metadata: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return fmt.Errorf("getting index metadata error response [%s] %s", res.Status(), res.String())
	}

	var indexMeta map[string]indexMetaResponse
	if err := json.NewDecoder(res.Body).Decode(&indexMeta); err != nil {
		return fmt.Errorf("decoding index metadata response: %w", err)
	}

	for index, meta := range indexMeta {
		res := is.PushResource(index)
		for field, prop := range meta.Mappings.Properties {
			res.PushField(boilerplate.ExistingField{
				Name:               field,
				Nullable:           true,
				Type:               string(prop.Type),
				CharacterMaxLength: 0,
				Format:             prop.Format,
			})
		}
	}

	return nil
}

// serverInfo describes the cluster on the other end of the connection, as
// reported by the root info endpoint. It is used to distinguish Elasticsearch
// from OpenSearch (an API-compatible fork), and Elastic Cloud serverless from
// self-managed clusters.
type serverInfo struct {
	// Distribution is "opensearch" for OpenSearch clusters and empty (the field
	// is absent) for Elasticsearch.
	Distribution string
	// BuildFlavor is "serverless" for Elastic Cloud serverless clusters.
	BuildFlavor string
}

func (i serverInfo) isOpenSearch() bool {
	return strings.EqualFold(i.Distribution, "opensearch")
}

func (i serverInfo) isServerless() bool {
	return strings.EqualFold(i.BuildFlavor, "serverless")
}

func (c *client) info(ctx context.Context) (serverInfo, error) {
	res, err := c.es.Info(c.es.Info.WithContext(ctx))
	if err != nil {
		return serverInfo{}, fmt.Errorf("getting server info: %w", err)
	}
	defer res.Body.Close()
	if res.IsError() {
		return serverInfo{}, fmt.Errorf("getting server info error response [%s] %s", res.Status(), res.String())
	}

	type infoResponse struct {
		Version struct {
			Distribution string `json:"distribution"`
			BuildFlavor  string `json:"build_flavor"`
		} `json:"version"`
	}

	var info infoResponse
	if err := json.NewDecoder(res.Body).Decode(&info); err != nil {
		return serverInfo{}, fmt.Errorf("decoding server info response: %w", err)
	}

	return serverInfo{
		Distribution: info.Version.Distribution,
		BuildFlavor:  info.Version.BuildFlavor,
	}, nil
}
