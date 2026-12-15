package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"github.com/weaviate/weaviate/entities/models"
)

const articlesSchema = `{"type":"object","required":["doc_key"],"properties":{"doc_key":{"type":"integer"},"title":{"type":"string"},"canary":{"type":"string"},"note":{"type":"string"},"active":{"type":"boolean"},"details":{"type":"object","properties":{"city":{"type":"string"},"rank":{"type":"integer"}},"additionalProperties":false}}}`
const embeddingsSchema = `{"type":"object","required":["region","seq"],"properties":{"region":{"type":"string"},"seq":{"type":"integer"},"canary":{"type":"string"},"note":{"type":"string"},"embedding":{"type":"array","items":{"type":"number"},"minItems":3,"maxItems":3}}}`

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// Exercise the official client's HTTP requests without a network listener.
type restFixture struct {
	t       *testing.T
	classes map[string]*models.Class
	objects map[string]*models.Object
	calls   []string
	batches []int

	// Fault switches, set by TestBatchFailuresAndReplay unless noted.
	// status replaces the last object's batch result status, and that object
	// is not stored.
	status string
	// short drops the last batch result.
	short bool
	// errors adds an item error to every batch result.
	errors bool
	// propertyError fails every property add with a 422 (TestApplyPropertyConflict).
	propertyError string
}

func newRestFixture(t *testing.T) *restFixture {
	return &restFixture{t: t, classes: make(map[string]*models.Class), objects: make(map[string]*models.Object)}
}

func (s *restFixture) driver() driver {
	return driver{newMaterializer: func(ctx context.Context, name string, cfg config, flags map[string]bool) (boilerplate.Materializer[config, fieldConfig, resource, mappedType], error) {
		materializer, err := NewMaterializer(ctx, name, cfg, flags)
		if err == nil {
			materializer.(*materialization).httpClient.Transport = roundTripFunc(s.roundTrip)
		}
		return materializer, err
	}}
}

func (s *restFixture) roundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	require.Equal(s.t, "Bearer made-up-key", req.Header.Get("Authorization"))
	require.Equal(s.t, "application/json", req.Header.Get("Content-Type"))
	s.calls = append(s.calls, req.Method+" "+req.URL.Path)
	w := httptest.NewRecorder()
	w.Header().Set("Content-Type", "application/json")
	write := func(value any) { require.NoError(s.t, json.NewEncoder(w).Encode(value)) }
	path := strings.TrimPrefix(req.URL.Path, "/v1/")
	switch {
	// GET /v1/meta: the client's version probe.
	case path == "meta":
		write(map[string]any{"version": "1.40.7"})
	// POST /v1/schema: create a collection.
	case path == "schema" && req.Method == http.MethodPost:
		var class models.Class
		require.NoError(s.t, json.NewDecoder(req.Body).Decode(&class))
		require.NotContains(s.t, s.classes, class.Class)
		s.classes[class.Class] = &class
		write(class)
	// /v1/schema/{class}: get or delete a collection; /properties adds a property.
	case strings.HasPrefix(path, "schema/"):
		name := strings.TrimPrefix(path, "schema/")
		if strings.HasSuffix(name, "/properties") {
			name = strings.TrimSuffix(name, "/properties")
			var property models.Property
			require.Equal(s.t, http.MethodPost, req.Method)
			require.NoError(s.t, json.NewDecoder(req.Body).Decode(&property))
			if s.propertyError != "" {
				w.WriteHeader(http.StatusUnprocessableEntity)
				write(map[string]any{"error": []any{map[string]string{"message": s.propertyError}}})
				return w.Result(), nil
			}
			for _, existing := range s.classes[name].Properties {
				if strings.EqualFold(existing.Name, property.Name) {
					w.WriteHeader(http.StatusUnprocessableEntity)
					write(map[string]any{"error": []any{map[string]string{
						"message": fmt.Sprintf("class %q: conflict for property %q: already in use or provided multiple times", name, property.Name),
					}}})
					return w.Result(), nil
				}
			}
			s.classes[name].Properties = append(s.classes[name].Properties, &property)
			write(property)
		} else if class := s.classes[name]; class == nil {
			w.WriteHeader(http.StatusNotFound)
		} else if req.Method == http.MethodDelete {
			delete(s.classes, name)
			for key, obj := range s.objects {
				if obj.Class == name {
					delete(s.objects, key)
				}
			}
			w.WriteHeader(http.StatusOK)
		} else {
			require.Equal(s.t, http.MethodGet, req.Method)
			write(class)
		}
	case path == "batch/objects" && req.Method == http.MethodDelete:
		write(s.batchDelete(req))
	case strings.HasPrefix(path, "objects/") && req.Method == http.MethodPatch:
		var patch models.Object
		require.NoError(s.t, json.NewDecoder(req.Body).Decode(&patch))
		key := strings.TrimPrefix(path, "objects/")
		require.Equal(s.t, patch.Class+"/"+string(patch.ID), key)
		require.Equal(s.t, map[string]any{"flow_op": "d"}, patch.Properties)
		require.Contains(s.t, s.objects, key)
		s.objects[key].Properties.(map[string]any)["flow_op"] = "d"
		w.WriteHeader(http.StatusNoContent)
	// POST /v1/batch/objects: upsert a batch, applying the fault switches.
	case path == "batch/objects":
		require.Equal(s.t, http.MethodPost, req.Method)
		var body struct {
			Fields  []string         `json:"fields"`
			Objects []*models.Object `json:"objects"`
		}
		require.NoError(s.t, json.NewDecoder(req.Body).Decode(&body))
		require.Equal(s.t, []string{"ALL"}, body.Fields)
		require.LessOrEqual(s.t, len(body.Objects), 100)
		s.batches = append(s.batches, len(body.Objects))
		var results []any
		for i, object := range body.Objects {
			require.Contains(s.t, s.classes, object.Class)
			status := "SUCCESS"
			if s.status != "" && i == len(body.Objects)-1 {
				status = s.status
			} else {
				s.objects[object.Class+"/"+string(object.ID)] = object
			}
			result := map[string]any{"status": status}
			if s.errors {
				result["errors"] = map[string]any{"error": []any{map[string]string{"message": "made-up item failure"}}}
			}
			results = append(results, map[string]any{"id": object.ID, "class": object.Class, "result": result})
		}
		if s.short {
			results = results[:len(results)-1]
		}
		write(results)
	// DELETE /v1/objects/{class}/{id}: hard delete; 404 when absent.
	case strings.HasPrefix(path, "objects/"):
		require.Equal(s.t, http.MethodDelete, req.Method, "Load must not read destination objects")
		key := strings.TrimPrefix(path, "objects/")
		if s.objects[key] == nil {
			w.WriteHeader(http.StatusNotFound)
		} else {
			delete(s.objects, key)
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		s.t.Fatalf("unexpected request %s %s", req.Method, req.URL)
	}
	return w.Result(), nil
}

func fixtureSpec(t *testing.T) *pf.MaterializationSpec {
	t.Helper()
	// Reuse a valid protocol envelope, replacing all connector-specific fields.
	raw, err := os.ReadFile("../materialize-boilerplate/testdata/apply/generated_specs/base.flow.proto")
	require.NoError(t, err)
	var spec pf.MaterializationSpec
	require.NoError(t, spec.Unmarshal(raw))
	spec.ConfigJson = json.RawMessage(`{"endpoint":"http://weaviate.example.test","apiKey":"made-up-key","hardDelete":true,"advanced":{"feature_flags":"allow_existing_tables_for_new_bindings"}}`)
	base := *spec.Bindings[0]
	spec.Bindings = nil
	for _, tc := range []struct {
		name, schema, resource string
		keys                   []string
	}{
		{"FactoryArticles", articlesSchema, `{"collection":"FactoryArticles"}`, []string{"doc_key"}},
		{"FactoryEmbeddings", embeddingsSchema, `{"collection":"FactoryEmbeddings","vectorField":"/embedding"}`, []string{"region", "seq"}},
	} {
		b := base
		b.Collection = base.Collection
		b.Collection.Name = pf.Collection("factory/" + tc.name)
		b.Collection.WriteSchemaJson, b.Collection.ReadSchemaJson = json.RawMessage(tc.schema), nil
		b.Collection.Key, b.Collection.Projections = nil, nil
		var schema struct {
			Properties map[string]struct{ Type string } `json:"properties"`
		}
		require.NoError(t, json.Unmarshal([]byte(tc.schema), &schema))
		for _, key := range tc.keys {
			b.Collection.Key = append(b.Collection.Key, "/"+key)
		}
		for name, property := range schema.Properties {
			key := slices.Contains(tc.keys, name)
			inference := pf.Inference{Types: []string{property.Type}, Exists: pf.Inference_MAY}
			if key {
				inference.Exists = pf.Inference_MUST
			}
			b.Collection.Projections = append(b.Collection.Projections, pf.Projection{Field: name, Ptr: "/" + name, IsPrimaryKey: key, Inference: inference})
		}
		b.Collection.Projections = append(b.Collection.Projections, pf.Projection{Field: "flow_document", Inference: pf.Inference{Types: []string{"object"}, Exists: pf.Inference_MUST}})
		slices.SortFunc(b.Collection.Projections, func(a, b pf.Projection) int { return strings.Compare(a.Field, b.Field) })
		b.ResourceConfigJson, b.ResourcePath = json.RawMessage(tc.resource), []string{tc.name}
		b.FieldSelection = pf.FieldSelection{Keys: tc.keys, Document: "flow_document"}
		b.DeltaUpdates, b.StateKey = true, tc.name
		spec.Bindings = append(spec.Bindings, &b)
	}
	require.NoError(t, spec.Validate())
	return &spec
}

func openFixture(t *testing.T, d driver, spec *pf.MaterializationSpec) m.Transactor {
	t.Helper()
	transactor, _, _, err := d.NewTransactor(context.Background(), pm.Request_Open{
		Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32},
	}, nil)
	require.NoError(t, err)
	t.Cleanup(transactor.Destroy)
	return transactor
}

type storeStream struct {
	requests []pm.Request
}

func (s *storeStream) Send(*pm.Response) error { return nil }
func (s *storeStream) RecvMsg(req *pm.Request) error {
	if len(s.requests) == 0 {
		return io.EOF
	}
	*req, s.requests = s.requests[0], s.requests[1:]
	return nil
}

func storeRequest(binding uint32, key tuple.Tuple, doc string, deleted bool) pm.Request {
	return pm.Request{Store: &pm.Request_Store{
		Binding: binding, KeyPacked: key.Pack(), ValuesPacked: tuple.Tuple{}.Pack(), DocJson: json.RawMessage(doc), Delete: deleted,
	}}
}

func storeDocuments(ctx context.Context, transactor m.Transactor, requests ...pm.Request) error {
	stream := &storeStream{requests: append(slices.Clone(requests), pm.Request{StartCommit: &pm.Request_StartCommit{}})}
	startCommit, err := transactor.Store(m.NewStoreIterator(ctx, stream, &pm.Request{Flush: &pm.Request_Flush{}}))
	if err == nil && startCommit != nil {
		return fmt.Errorf("expected writes to finish during Store")
	}
	return err
}

// TestFirstLoad guards the first sync: stable object IDs, exact properties and vectors written
// before the checkpoint, and a no-op re-Apply and replay that leave the same six objects.
func TestFirstLoad(t *testing.T) {
	ctx := context.Background()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	validation := &pm.Request_Validate{ConfigJson: spec.ConfigJson}
	for _, b := range spec.Bindings {
		validation.Bindings = append(validation.Bindings, &pm.Request_Validate_Binding{Collection: b.Collection, ResourceConfigJson: b.ResourceConfigJson})
	}
	validated, err := d.Validate(ctx, validation)
	require.NoError(t, err)
	require.Len(t, validated.Bindings, 2)
	for i, b := range validated.Bindings {
		require.True(t, b.DeltaUpdates)
		require.Equal(t, spec.Bindings[i].ResourcePath, b.ResourcePath)
	}
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	require.Len(t, fixture.classes, 2)
	transactor := openFixture(t, d, spec)

	first := []pm.Request{
		storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"title":"Copper kite","canary":"wv-a1","note":"replace-me","active":true,"details":{"city":"Zürich","rank":2},"_meta":{"op":"u"}}`, false),
		storeRequest(0, tuple.Tuple{int64(2)}, `{"doc_key":2,"title":"Paper moon","canary":"wv-a2-delete"}`, false),
		storeRequest(1, tuple.Tuple{"us", int64(7)}, `{"region":"us","seq":7,"canary":"wv-us7","note":"replace-me","embedding":[0.25,0.5,0.75]}`, false),
		storeRequest(1, tuple.Tuple{"us", int64(8)}, `{"region":"us","seq":8,"canary":"wv-us8-delete","embedding":[0.5,0.25,0.125]}`, false),
	}
	second := []pm.Request{
		storeRequest(0, tuple.Tuple{int64(3)}, `{"doc_key":3,"title":"Glass fern","canary":"wv-a3-keep","details":{"city":"Oslo","rank":3}}`, false),
		storeRequest(1, tuple.Tuple{"eu", int64(7)}, `{"region":"eu","seq":7,"canary":"wv-eu7-keep","embedding":[0.125,0.25,0.5]}`, false),
	}
	require.NoError(t, storeDocuments(ctx, transactor, first...))
	require.Len(t, fixture.objects, 4, "all writes finish before the checkpoint")
	_, err = transactor.Acknowledge(ctx, nil, nil)
	require.NoError(t, err)
	require.NoError(t, storeDocuments(ctx, transactor, second...))
	require.Len(t, fixture.objects, 6)

	ids := []string{
		"facebf40-14f9-55fa-ac1b-97a2b3ed8427", "983e811d-6084-515f-8f06-4f21e280003d",
		"158841b7-3ca8-510c-8ecf-29a9934340fe", "be5fef0d-438d-5443-8ed1-10ac969eb69d",
		"5be34aba-0421-557e-8e46-1202b5e5c71c", "003f9948-7618-5a62-9f0a-1e9f91a10b67",
	}
	for i, request := range append(slices.Clone(first), second...) {
		name := spec.Bindings[request.Store.Binding].ResourcePath[0]
		object := fixture.objects[name+"/"+ids[i]]
		require.NotNil(t, object)
		var expected map[string]any
		require.NoError(t, json.Unmarshal(request.Store.DocJson, &expected))
		delete(expected, "_meta")
		require.Equal(t, expected, object.Properties)
		if request.Store.Binding == 0 {
			require.Empty(t, object.Vector)
		} else {
			for j, value := range expected["embedding"].([]any) {
				require.Equal(t, float32(value.(float64)), object.Vector[j])
			}
		}
	}

	// Re-Apply and replay with fresh runtime state must preserve the same rows.
	response, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	require.Empty(t, response.ActionDescription)
	_, err = d.Validate(ctx, validation)
	require.NoError(t, err)
	validation.ConfigJson = json.RawMessage(`{"endpoint":"http://weaviate.example.test","apiKey":"made-up-key"}`)
	_, err = d.Validate(ctx, validation)
	require.ErrorContains(t, err, "already exists for a new binding")
	transactor = openFixture(t, d, spec)
	require.NoError(t, storeDocuments(ctx, transactor, first...))
	require.NoError(t, storeDocuments(ctx, transactor, second...))
	require.Len(t, fixture.objects, 6)
}

// TestMissingCollection guards that a deleted Weaviate class fails its binding as missing while
// other bindings still write, and that a later Apply recreates it and adds new properties.
func TestMissingCollection(t *testing.T) {
	ctx := t.Context()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	delete(fixture.classes, "FactoryEmbeddings")

	tr := openFixture(t, d, spec)
	err = storeDocuments(ctx, tr, storeRequest(1, tuple.Tuple{"eu", int64(7)}, `{"region":"eu","seq":7,"embedding":[1,2,3]}`, false))
	require.EqualError(t, err, `collection "FactoryEmbeddings" does not exist`)
	require.NoError(t, storeDocuments(ctx, tr, storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1}`, false)))
	require.Len(t, fixture.objects, 1)

	// Updating Articles drains pending state using both previous bindings.
	updated := fixtureSpec(t)
	updated.Bindings[0].Collection.WriteSchemaJson = json.RawMessage(strings.Replace(
		articlesSchema, `"properties":{`, `"properties":{"newField":{"type":"string"},`, 1))
	_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: updated, LastMaterialization: spec, StateJson: json.RawMessage(`{}`)})
	require.NoError(t, err)
	require.Contains(t, fixture.classes, "FactoryEmbeddings")
	require.Equal(t, []string{"text"}, classPropertyTypes(fixture.classes["FactoryArticles"])["newField"])
}

// TestBatchFailuresAndReplay guards that any failed, pending, errored or missing batch result
// fails the Store, and that replaying the same documents after a restart writes them all.
func TestBatchFailuresAndReplay(t *testing.T) {
	for _, mode := range []string{"FAILED", "PENDING", "errors", "short"} {
		t.Run(mode, func(t *testing.T) {
			fixture, spec := newRestFixture(t), fixtureSpec(t)
			d := fixture.driver()
			_, err := d.Apply(context.Background(), &pm.Request_Apply{Materialization: spec})
			require.NoError(t, err)
			transactor := openFixture(t, d, spec)
			requests := []pm.Request{
				storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1,"title":"First"}`, false),
				storeRequest(0, tuple.Tuple{int64(2)}, `{"doc_key":2,"title":"Second"}`, false),
			}
			switch mode {
			case "errors":
				fixture.errors = true
			case "short":
				fixture.short = true
			default:
				fixture.status = mode
			}
			require.Error(t, storeDocuments(context.Background(), transactor, requests...))
			fixture.status, fixture.errors, fixture.short = "", false, false
			transactor = openFixture(t, d, spec)
			require.NoError(t, storeDocuments(context.Background(), transactor, requests...))
			require.Len(t, fixture.objects, 2)
		})
	}
}

// TestBoundedBatchesAndKeyOrder guards the 100-object batch limit and that repeated writes and
// deletes of one key in a transaction apply in order, so the last document wins.
func TestBoundedBatchesAndKeyOrder(t *testing.T) {
	ctx := context.Background()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	transactor := openFixture(t, d, spec)
	var requests []pm.Request
	for i := range 205 {
		requests = append(requests, storeRequest(0, tuple.Tuple{int64(i)}, fmt.Sprintf(`{"doc_key":%d,"note":"old"}`, i), false))
	}
	require.NoError(t, storeDocuments(ctx, transactor, requests...))
	require.Equal(t, []int{100, 100, 5}, fixture.batches)
	require.Len(t, fixture.objects, 205)

	fixture.batches = nil
	require.NoError(t, storeDocuments(ctx, transactor,
		storeRequest(0, tuple.Tuple{int64(0)}, `{"doc_key":0,"note":"discard"}`, false),
		storeRequest(0, tuple.Tuple{int64(0)}, `{"doc_key":0,"title":"replacement"}`, false),
		storeRequest(0, tuple.Tuple{int64(0)}, `{"doc_key":0,"_meta":{"op":"d"}}`, true),
		storeRequest(0, tuple.Tuple{int64(0)}, `{"doc_key":0,"title":"last"}`, false),
	))
	require.Equal(t, []int{1, 1, 1}, fixture.batches)
	object := fixture.objects["FactoryArticles/"+string(objectID("FactoryArticles", tuple.Tuple{int64(0)}.Pack()))]
	require.Equal(t, map[string]any{"doc_key": float64(0), "title": "last"}, object.Properties)
	require.Len(t, fixture.objects, 205)
}

// TestMissingDeleteAndSoftDelete guards that hard deletes tolerate absent objects and honor _meta
// op "d", and that soft deletes write the document, so vector bindings need the vector field.
func TestMissingDeleteAndSoftDelete(t *testing.T) {
	ctx := context.Background()
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tr := openFixture(t, d, spec).(*transactor)
	deletion := storeRequest(1, tuple.Tuple{"us", int64(8)}, `{"region":"us","seq":8,"_meta":{"op":"d"}}`, true)
	require.NoError(t, storeDocuments(ctx, tr, deletion))
	require.Contains(t, fixture.calls, "DELETE /v1/objects/FactoryEmbeddings/be5fef0d-438d-5443-8ed1-10ac969eb69d")
	require.Empty(t, fixture.objects)
	deletion.Store.Delete = false
	deletion.Store.DocJson = json.RawMessage(`{"region":"us","seq":8,"_meta":{"op":"\u0064"}}`)
	require.NoError(t, storeDocuments(ctx, tr, deletion), "source deletion metadata also works without the protocol flag")
	tr.cfg.HardDelete = false
	require.ErrorContains(t, storeDocuments(ctx, tr, deletion), "nonempty array")
	deletion.Store.DocJson = json.RawMessage(`{"region":"us","seq":8,"embedding":[0.5,0.25,0.125],"_meta":{"op":"d"}}`)
	require.NoError(t, storeDocuments(ctx, tr, deletion))
	require.Len(t, fixture.objects, 1)
}

// TestCancellationAndIteratorFailure guards that a canceled context stops writes with
// context.Canceled, and that a stream ending without a commit request returns io.EOF.
func TestCancellationAndIteratorFailure(t *testing.T) {
	fixture, spec := newRestFixture(t), fixtureSpec(t)
	d := fixture.driver()
	_, err := d.Apply(context.Background(), &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tr := openFixture(t, d, spec).(*transactor)
	request := storeRequest(0, tuple.Tuple{int64(1)}, `{"doc_key":1}`, false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, storeDocuments(ctx, tr, request), context.Canceled)
	require.Empty(t, fixture.objects)

	ctx, cancel = context.WithCancel(context.Background())
	tr.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		cancel()
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	require.ErrorIs(t, storeDocuments(ctx, tr, request), context.Canceled)

	_, err = tr.Store(m.NewStoreIterator(context.Background(), &storeStream{requests: []pm.Request{request}}, &pm.Request{Flush: &pm.Request_Flush{}}))
	require.ErrorIs(t, err, io.EOF)
}
