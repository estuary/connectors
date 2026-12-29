package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/elastic/go-elasticsearch/v8/esapi"
	"github.com/stretchr/testify/require"
)

func TestTasksListResponseMatching(t *testing.T) {
	// Shaped like a response of Elasticsearch 8.9.0 to GET
	// _tasks?actions=indices:data/write/delete/byquery,indices:data/write/update/byquery&detailed=true,
	// with a task of another action that the filter would have left out.
	const body = `{
	"nodes": {
		"nodeA": {
			"name": "15b9bf489ebf",
			"tasks": {
				"nodeA:162": {
					"node": "nodeA",
					"id": 162,
					"action": "indices:data/write/delete/byquery",
					"description": "delete-by-query [idx]",
					"headers": {"X-Opaque-Id": "estuary-truncate:acmeCo/a:idx:1111"}
				},
				"nodeA:164": {
					"node": "nodeA",
					"id": 164,
					"action": "indices:data/write/delete/byquery",
					"headers": {}
				},
				"nodeA:165": {
					"node": "nodeA",
					"id": 165,
					"action": "indices:data/write/update/byquery",
					"description": "update-by-query [idx]",
					"headers": {"X-Opaque-Id": "estuary-truncate:acmeCo/a:idx:4444"}
				},
				"nodeA:166": {
					"node": "nodeA",
					"id": 166,
					"action": "indices:data/write/reindex",
					"headers": {"X-Opaque-Id": "estuary-truncate:acmeCo/a:idx:5555"}
				}
			}
		},
		"nodeB": {
			"tasks": {
				"nodeB:170": {
					"node": "nodeB",
					"id": 170,
					"action": "indices:data/write/delete/byquery",
					"headers": {"X-Opaque-Id": "estuary-truncate:acmeCo/a:other:2222"}
				},
				"nodeB:171": {
					"node": "nodeB",
					"id": 171,
					"action": "indices:data/write/delete/byquery",
					"headers": {"X-Opaque-Id": "estuary-truncate:acmeCo/a:idx2:3333"}
				}
			}
		}
	}
}`

	var parsed tasksListResponse
	require.NoError(t, json.Unmarshal([]byte(body), &parsed))

	for _, tt := range []struct {
		name     string
		prefixes []string
		want     map[string]string
	}{
		{
			name:     "matching tasks",
			prefixes: []string{"estuary-truncate:acmeCo/a:idx:"},
			want: map[string]string{
				"nodeA:162": "estuary-truncate:acmeCo/a:idx:1111",
				"nodeA:165": "estuary-truncate:acmeCo/a:idx:4444",
			},
		},
		{
			name:     "task on another node",
			prefixes: []string{"estuary-truncate:acmeCo/a:other:"},
			want:     map[string]string{"nodeB:170": "estuary-truncate:acmeCo/a:other:2222"},
		},
		{
			name:     "several prefixes",
			prefixes: []string{"estuary-truncate:acmeCo/a:idx:", "estuary-truncate:acmeCo/a:other:"},
			want: map[string]string{
				"nodeA:162": "estuary-truncate:acmeCo/a:idx:1111",
				"nodeA:165": "estuary-truncate:acmeCo/a:idx:4444",
				"nodeB:170": "estuary-truncate:acmeCo/a:other:2222",
			},
		},
		{
			name:     "another materialization",
			prefixes: []string{"estuary-truncate:acmeCo/b:idx:"},
			want:     map[string]string{},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, parsed.matching(tt.prefixes))
		})
	}
}

func TestByQueryResultErr(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "completed",
			body: `{
				"deleted": 10,
				"timed_out": false,
				"failures": []
			}`,
			want: "",
		},
		{
			name: "document failed",
			body: `{
				"deleted": 3,
				"failures": [{
					"index": "idx",
					"id": "abc",
					"cause": {
						"type": "mapper_parsing_exception",
						"reason": "failed to parse"
					},
					"status": 400
				}]
			}`,
			want: "failed after applying to 3 documents: mapper_parsing_exception: failed to parse",
		},
		{
			name: "search failed",
			body: `{
				"deleted": 5,
				"failures": [{
					"index": "idx",
					"shard": 0,
					"node": "n",
					"reason": {
						"type": "search_context_missing_exception",
						"reason": "no search context found"
					}
				}]
			}`,
			want: "failed after applying to 5 documents: search_context_missing_exception: no search context found",
		},
		{
			// From Elasticsearch 8.9.0 and OpenSearch 2.13.0, a delete by
			// query that found a document already deleted by another.
			name: "version conflict",
			body: `{
				"deleted": 3,
				"version_conflicts": 1,
				"failures": [{
					"index": "vc",
					"id": "437Q66EBUXbhhvU1Fl0n",
					"cause": {
						"type": "version_conflict_engine_exception",
						"reason": "[437Q66EBUXbhhvU1Fl0n]: version conflict, required seqNo [3], primary term [1]. but no document was found",
						"index_uuid": "POlmVpulRre_cAyXKfOa9A",
						"shard": "0",
						"index": "vc"
					},
					"status": 409
				}]
			}`,
			want: "failed after applying to 3 documents: version_conflict_engine_exception: [437Q66EBUXbhhvU1Fl0n]: version conflict, required seqNo [3], primary term [1]. but no document was found",
		},
		{
			name: "failed without a cause",
			body: `{
				"deleted": 6,
				"failures": [{
					"index": "idx"
				}]
			}`,
			want: "failed after applying to 6 documents",
		},
		{
			name: "timed out",
			body: `{
				"deleted": 4,
				"timed_out": true,
				"failures": []
			}`,
			want: "timed out after applying to 4 documents",
		},
		{
			// From an Elasticsearch 8.9.0 delete by query cancelled while
			// running.
			name: "cancelled",
			body: `{
				"took": 2023,
				"timed_out": false,
				"total": 10,
				"deleted": 2,
				"batches": 2,
				"version_conflicts": 0,
				"noops": 0,
				"canceled": "by user request",
				"failures": []
			}`,
			want: "was cancelled (by user request) after applying to 2 documents",
		},
		{
			// An update by query reports the documents it updated, and
			// deleted none.
			name: "update by query cancelled",
			body: `{
				"took": 2023,
				"timed_out": false,
				"total": 10,
				"updated": 3,
				"deleted": 0,
				"batches": 3,
				"version_conflicts": 0,
				"noops": 0,
				"canceled": "by user request",
				"failures": []
			}`,
			want: "was cancelled (by user request) after applying to 3 documents",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var res byQueryResult
			require.NoError(t, json.Unmarshal([]byte(tt.body), &res))
			if err := res.err(); tt.want == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tt.want)
			}
		})
	}
}

// TestApplyInferredDeletesScriptsDisallowed applies soft inferred deletes
// against a fake cluster that replays the responses of clusters that disallow
// their script. The update by query starts, and its task then completes with
// the error.
//
// This test uses a fake server since the script.allowed_types and
// script.allowed_contexts settings that disallow scripts are static, and
// change only when the cluster restarts.
func TestApplyInferredDeletesScriptsDisallowed(t *testing.T) {
	for _, tt := range []struct {
		name string
		// taskError is the error the completed task reports.
		taskError string
		want      bool
	}{
		{
			name:      "elasticsearch inline scripts disallowed",
			taskError: `{"type": "illegal_argument_exception", "reason": "cannot execute [inline] scripts"}`,
			want:      true,
		},
		{
			name:      "elasticsearch update_by_query context disallowed",
			taskError: `{"type": "illegal_argument_exception", "reason": "cannot execute scripts using [update_by_query] context"}`,
			want:      true,
		},
		{
			name:      "opensearch update context disallowed",
			taskError: `{"type": "illegal_argument_exception", "reason": "cannot execute scripts using [update] context"}`,
			want:      true,
		},
		{
			name:      "script compile error",
			taskError: `{"type": "script_exception", "reason": "compile error"}`,
			want:      false,
		},
		{
			name:      "other illegal argument",
			taskError: `{"type": "illegal_argument_exception", "reason": "field [op] not found"}`,
			want:      false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var starts int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/idx/_refresh":
					fmt.Fprint(w, `{"_shards": {"total": 1, "successful": 1, "failed": 0}}`)
				case r.Method == http.MethodPost && r.URL.Path == "/idx/_update_by_query":
					starts++
					require.Equal(t, "false", r.URL.Query().Get("wait_for_completion"))
					fmt.Fprint(w, `{"task": "node:1"}`)
				case r.Method == http.MethodGet && r.URL.Path == "/_tasks/node:1":
					fmt.Fprintf(w, `{
						"completed": true,
						"task": {
							"action": "indices:data/write/update/byquery",
							"status": {"total": 1, "updated": 0, "deleted": 0, "noops": 0}
						},
						"error": %s
					}`, tt.taskError)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer srv.Close()

			c, err := config{Endpoint: srv.URL}.toClient()
			require.NoError(t, err)

			applied, err := c.applyInferredDeletes(context.Background(), "idx", "pub", "op", time.Now(), "estuary-truncate:mat:idx:", false)
			require.Error(t, err)
			require.Zero(t, applied)
			require.Equal(t, tt.want, scriptsDisallowed(err), err.Error())
			require.Equal(t, 1, starts, "a failed task is not started again")
		})
	}

	require.False(t, scriptsDisallowed(nil))
	require.False(t, scriptsDisallowed(&responseError{status: http.StatusBadRequest, msg: "cannot execute [inline] scripts"}))
}

func TestCancelTaskResponseErr(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "cancelled",
			body: `{
				"nodes": {
					"n": {
						"tasks": {
							"n:1": {
								"action": "indices:data/write/delete/byquery",
								"cancelled": true
							}
						}
					}
				}
			}`,
			want: "",
		},
		{
			// From Elasticsearch 8.9.0 and OpenSearch 2.13.0, cancelling a
			// task that already completed.
			name: "already stopped",
			body: `{
				"node_failures": [{
					"type": "failed_node_exception",
					"reason": "Failed node [n]",
					"node_id": "n",
					"caused_by": {
						"type": "resource_not_found_exception",
						"reason": "task [n:124] is not found"
					}
				}],
				"nodes": {}
			}`,
			want: "",
		},
		{
			name: "node failure",
			body: `{
				"node_failures": [{
					"type": "failed_node_exception",
					"reason": "Failed node [n]",
					"caused_by": {
						"type": "node_disconnected_exception",
						"reason": "disconnected"
					}
				}],
				"nodes": {}
			}`,
			want: "cancelling task n:1 failed: node_disconnected_exception: disconnected",
		},
		{
			name: "task failure",
			body: `{
				"task_failures": [{
					"task_id": 1,
					"node_id": "n",
					"status": "INTERNAL_SERVER_ERROR",
					"reason": {
						"type": "illegal_state_exception",
						"reason": "task is not cancellable"
					}
				}],
				"nodes": {}
			}`,
			want: "cancelling task n:1 failed: illegal_state_exception: task is not cancellable",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var res cancelTaskResponse
			require.NoError(t, json.Unmarshal([]byte(tt.body), &res))
			if err := res.err("n:1"); tt.want == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tt.want)
			}
		})
	}
}

func TestInferredDeletesRequest(t *testing.T) {
	var before = time.Date(2026, 12, 8, 1, 2, 3, 456789000, time.FixedZone("", -8*3600))
	var header = http.Header{"X-Opaque-Id": {"tag"}}

	req, err := newInferredDeletesRequest("idx", "flow_published_at", "", before, "tag")
	require.NoError(t, err)
	hard, ok := req.Request().(esapi.DeleteByQueryRequest)
	require.True(t, ok)
	require.Equal(t, []string{"idx"}, hard.Index)
	require.True(t, *hard.Refresh)
	require.False(t, *hard.WaitForCompletion)
	require.Equal(t, header, hard.Header)
	body, err := io.ReadAll(hard.Body)
	require.NoError(t, err)
	const hardBody = `{
		"query": {"range": {"flow_published_at": {
			"lt": "2026-12-08T09:02:03.456789Z",
			"format": "strict_date_optional_time_nanos"
		}}}
	}`
	require.JSONEq(t, hardBody, string(body))

	// Another request, as for a retry, has the full body even though the
	// first one's body was read.
	body, err = io.ReadAll(req.Request().(esapi.DeleteByQueryRequest).Body)
	require.NoError(t, err)
	require.JSONEq(t, hardBody, string(body))

	req, err = newInferredDeletesRequest("idx", "flow_published_at", "_meta/op", before, "tag")
	require.NoError(t, err)
	soft, ok := req.Request().(esapi.UpdateByQueryRequest)
	require.True(t, ok)
	require.Equal(t, []string{"idx"}, soft.Index)
	require.True(t, *soft.Refresh)
	require.False(t, *soft.WaitForCompletion)
	require.Equal(t, header, soft.Header)
	body, err = io.ReadAll(soft.Body)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"query": {"bool": {
			"filter": [{"range": {"flow_published_at": {
				"lt": "2026-12-08T09:02:03.456789Z",
				"format": "strict_date_optional_time_nanos"
			}}}],
			"must_not": [{"match": {"_meta/op": "d"}}]
		}},
		"script": {
			"lang": "painless",
			"source": "ctx._source[params.field] = params.op",
			"params": {"field": "_meta/op", "op": "d"}
		}
	}`, string(body))
}
