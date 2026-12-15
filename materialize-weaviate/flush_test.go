package connector

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/gazette/message"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
)

// The public driver requires delta updates. Exercise a standard binding at
// the materializer layer, alongside an unchanged delta binding.
func standardFixture(t *testing.T, hardDelete bool, flags string) (*restFixture, *transactor) {
	t.Helper()
	ctx := t.Context()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	spec.Bindings[0].DeltaUpdates = false
	require.ErrorContains(t, validateBindings(spec), "requires delta updates")
	cfg, err := resolveEndpointConfig(spec.ConfigJson)
	require.NoError(t, err)
	cfg.HardDelete = hardDelete
	if flags != "" {
		cfg.Advanced.FeatureFlags += "," + flags
	}
	spec.ConfigJson, err = json.Marshal(cfg)
	require.NoError(t, err)
	_, err = boilerplate.RunApply(ctx, &pm.Request_Apply{Materialization: spec}, d.materializer())
	require.NoError(t, err)
	require.Equal(t, []string{"date"}, classPropertyTypes(fixture.classes["FactoryArticles"])["flow_published_at"])
	require.NotContains(t, classPropertyTypes(fixture.classes["FactoryEmbeddings"]), "flow_published_at")
	if !hardDelete {
		require.Equal(t, []string{"text"}, classPropertyTypes(fixture.classes["FactoryArticles"])["flow_op"])
	}
	tr, _, _, err := boilerplate.RunNewTransactor(ctx, pm.Request_Open{
		Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
	}, nil, d.materializer())
	require.NoError(t, err)
	t.Cleanup(tr.Destroy)
	return fixture, tr.(*transactor)
}

func TestFlushFeatureFlags(t *testing.T) {
	boundary := time.Date(2026, 9, 29, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		flags string
		want  map[int]time.Time
	}{
		{"", map[int]time.Time{0: boundary}},
		{"no_inferred_deletes", map[int]time.Time{}},
		{"no_truncate_after_backfill", map[int]time.Time{}},
		{"no_inferred_deletes,truncate_after_backfill", map[int]time.Time{0: boundary}},
		{"retain_existing_data_on_backfill", map[int]time.Time{}},
	} {
		t.Run(tc.flags, func(t *testing.T) {
			_, tr := standardFixture(t, true, tc.flags)
			require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary, 1: boundary}))
			require.Equal(t, tc.want, tr.inferredDeletes)
			require.NoError(t, tr.Flush(t.Context(), nil))
			require.Empty(t, tr.inferredDeletes)
		})
	}
	t.Run("source property collision", func(t *testing.T) {
		b, err := (&materialization{}).newBinding(boilerplate.MappedBinding[config, resource, mappedType]{
			Config: resource{Collection: "Articles"},
			MaterializationSpec_Binding: pf.MaterializationSpec_Binding{
				Collection: pf.CollectionSpec{WriteSchemaJson: json.RawMessage(`{"type":"object","properties":{"flow_published_at":{"type":"string"}}}`)},
			},
		})
		require.NoError(t, err)
		require.ErrorContains(t, b.inferredDeletesErr, "flow_published_at")
		require.Equal(t, []string{"text"}, classPropertyTypes(b.class(false))["flow_published_at"])
		tr := &transactor{bindings: []*binding{b}, inferredDeletesEnabled: true}
		require.NoError(t, tr.Flush(t.Context(), map[int]time.Time{0: boundary}))
		require.Empty(t, tr.inferredDeletes)
	})
}

// Weaviate returns the total match count but limits the objects processed
// per request. A limit of one forces the connector to drain multiple batches.
func (s *restFixture) batchDelete(req *http.Request) *models.BatchDeleteResponse {
	var body models.BatchDelete
	require.NoError(s.t, json.NewDecoder(req.Body).Decode(&body))
	require.Equal(s.t, "verbose", *body.Output)
	require.Equal(s.t, "FactoryArticles", body.Match.Class)
	where := body.Match.Where
	if *body.DryRun {
		require.Equal(s.t, "And", where.Operator)
		require.Len(s.t, where.Operands, 2)
		op := where.Operands[1]
		require.Equal(s.t, []string{"flow_op"}, op.Path)
		require.Equal(s.t, "NotEqual", op.Operator)
		require.Equal(s.t, "d", *op.ValueText)
		where = where.Operands[0]
	}
	require.Equal(s.t, []string{"flow_published_at"}, where.Path)
	require.Equal(s.t, "LessThan", where.Operator)
	before, err := time.Parse(time.RFC3339Nano, *where.ValueDate)
	require.NoError(s.t, err)

	results := &models.BatchDeleteResponseResults{Limit: 1}
	for key, object := range s.objects {
		if object.Class != body.Match.Class {
			continue
		}
		props := object.Properties.(map[string]any)
		if props["flow_published_at"] == nil || (*body.DryRun && props["flow_op"] == "d") {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, props["flow_published_at"].(string))
		require.NoError(s.t, err)
		if !at.Before(before) {
			continue
		}
		results.Matches++
		if results.Matches > results.Limit {
			continue
		}
		status := "DRYRUN"
		if !*body.DryRun {
			status = "SUCCESS"
			results.Successful++
			delete(s.objects, key)
		}
		results.Objects = append(results.Objects, &models.BatchDeleteResponseResultsObjectsItems0{ID: object.ID, Status: &status})
	}
	return &models.BatchDeleteResponse{Results: results, DryRun: body.DryRun}
}

func TestInferredDeletes(t *testing.T) {
	ctx := t.Context()
	boundary := time.Date(2026, 9, 29, 0, 0, 0, 123456700, time.UTC)
	old := boundary.Add(-100 * time.Nanosecond)
	request := func(key int64, at time.Time) pm.Request {
		id := message.BuildUUID(message.ProducerID{1}, message.NewClock(at), 0)
		doc := fmt.Sprintf(`{"doc_key":%d,"title":"article","_meta":{"uuid":"%s","op":"u"}}`, key, id)
		return storeRequest(0, tuple.Tuple{key}, doc, false)
	}
	t.Run("delta updates", func(t *testing.T) {
		fixture, spec := newRestFixture(t), fixtureSpec(t)
		d := fixture.driver()
		_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
		require.NoError(t, err)
		tr := openFixture(t, d, spec)
		require.NoError(t, storeDocuments(ctx, tr, request(1, old)))
		fixture.calls = nil
		require.NoError(t, tr.Flush(ctx, map[int]time.Time{0: boundary}))
		require.NoError(t, storeDocuments(ctx, tr))
		require.Empty(t, fixture.calls)
		require.Len(t, fixture.objects, 1)
		for _, obj := range fixture.objects {
			require.Equal(t, map[string]any{"doc_key": float64(1), "title": "article"}, obj.Properties)
		}
	})
	t.Run("failed batch prevents commit", func(t *testing.T) {
		_, tr := standardFixture(t, true, "")
		require.NoError(t, tr.Flush(ctx, map[int]time.Time{0: boundary}))
		tr.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			require.Equal(t, http.MethodDelete, req.Method)
			body := `{"results":{"failed":1,"limit":1,"matches":1,"objects":[{"status":"FAILED"}]}}`
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		require.ErrorContains(t, storeDocuments(ctx, tr), "failed 1")
	})
	for _, hardDelete := range []bool{true, false} {
		t.Run(fmt.Sprintf("hardDelete=%t", hardDelete), func(t *testing.T) {
			fixture, tr := standardFixture(t, hardDelete, "")
			object := func(key int64) *models.Object {
				return fixture.objects["FactoryArticles/"+string(objectID("FactoryArticles", tuple.Tuple{key}.Pack()))]
			}
			require.NoError(t, storeDocuments(ctx, tr, request(1, old), request(2, old), request(3, old),
				request(4, boundary), request(5, boundary.Add(time.Second)),
				storeRequest(0, tuple.Tuple{int64(6)}, `{"doc_key":6}`, false)))
			require.Equal(t, old.Format(time.RFC3339Nano), object(1).Properties.(map[string]any)["flow_published_at"])
			require.NoError(t, tr.Flush(ctx, map[int]time.Time{0: boundary, 1: boundary}))
			require.Len(t, fixture.objects, 6)
			fixture.calls = nil
			require.NoError(t, storeDocuments(ctx, tr, request(3, boundary)))
			require.Empty(t, tr.inferredDeletes)
			require.Equal(t, "POST /v1/batch/objects", fixture.calls[0])
			require.Equal(t, 2, strings.Count(strings.Join(fixture.calls, "\n"), "DELETE /v1/batch/objects"))
			for _, key := range []int64{1, 2} {
				if hardDelete {
					require.Nil(t, object(key))
				} else {
					props := object(key).Properties.(map[string]any)
					require.Equal(t, "d", props["flow_op"])
					require.Equal(t, "article", props["title"])
				}
			}
			for _, key := range []int64{3, 4, 5, 6} {
				require.NotNil(t, object(key))
				require.NotEqual(t, "d", object(key).Properties.(map[string]any)["flow_op"])
			}
			// Replay the completion in a transaction with no stores.
			require.NoError(t, tr.Flush(ctx, map[int]time.Time{0: boundary}))
			fixture.calls = nil
			require.NoError(t, storeDocuments(ctx, tr))
			require.Equal(t, []string{"DELETE /v1/batch/objects"}, fixture.calls)
		})
	}
}
