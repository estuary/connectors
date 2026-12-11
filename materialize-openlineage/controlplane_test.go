package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// fakeControlPlane speaks just enough GraphQL to serve the two queries.
type fakeControlPlane struct {
	mu sync.Mutex
	// specs maps catalog name -> the live spec to serve. Tests mutate it
	// between polls through set and remove.
	specs map[string]fakeSpec
	// pageSize pages the discovery query. Zero serves everything at once.
	pageSize int
	// fail, when set, answers every request instead.
	fail http.HandlerFunc
	// omitDetail lists names the detail query leaves out of its answer.
	omitDetail map[string]bool

	discoveryCalls int
	// detailNames records which names each detail request asked for.
	detailNames [][]string
}

type fakeSpec struct {
	catalogType string
	buildID     string
	built       any
	// model is the spec as written. set derives one that declares every
	// binding the built spec has; setModel replaces it.
	model any
	// deleted is a spec whose row is still listed, with nothing in it.
	deleted bool
}

func newFakeControlPlane() *fakeControlPlane {
	return &fakeControlPlane{specs: map[string]fakeSpec{}}
}

func (f *fakeControlPlane) set(name, catalogType, buildID string, built any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.specs[name] = fakeSpec{catalogType: catalogType, buildID: buildID, built: built, model: modelOf(built)}
}

// setModel replaces a spec's model, as removing a binding does: the built
// spec keeps the binding among its inactive ones, and the model drops it.
func (f *fakeControlPlane) setModel(name string, model any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	spec := f.specs[name]
	spec.model = model
	f.specs[name] = spec
}

func (f *fakeControlPlane) remove(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.specs, name)
}

// delete removes a spec the way the control plane does at first: the spec is
// gone, and its name stays listed until its controller clears the row away.
func (f *fakeControlPlane) delete(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.specs[name] = fakeSpec{deleted: true}
}

// touch gives a spec a new build ID and changes nothing else, as a controller's
// touch publication does.
func (f *fakeControlPlane) touch(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	spec := f.specs[name]
	spec.buildID += "+"
	f.specs[name] = spec
}

func (f *fakeControlPlane) detailCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.detailNames)
}

func (f *fakeControlPlane) client(t *testing.T) *controlPlane {
	t.Helper()
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	return newControlPlane(controlPlaneConfig{APIKey: "test-key", Endpoint: srv.URL})
}

func (f *fakeControlPlane) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()

		if got := r.Header.Get("Authorization"); got != "Bearer test-key" {
			t.Errorf("Authorization = %q", got)
		}
		if f.fail != nil {
			f.fail(w, r)
			return
		}

		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))

		wantsBuiltSpec := strings.Contains(req.Query, "builtSpec")
		var names []string
		var hasNext bool
		var cursor string

		if wantsBuiltSpec {
			for _, n := range req.Variables["names"].([]any) {
				names = append(names, n.(string))
			}
			f.detailNames = append(f.detailNames, names)
		} else {
			f.discoveryCalls++
			prefix := req.Variables["prefix"].(string)
			for n := range f.specs {
				if strings.HasPrefix(n, prefix) {
					names = append(names, n)
				}
			}
			sort.Strings(names)
			if after, ok := req.Variables["after"].(string); ok {
				for len(names) > 0 && names[0] <= after {
					names = names[1:]
				}
			}
			if f.pageSize > 0 && len(names) > f.pageSize {
				names, hasNext = names[:f.pageSize], true
				cursor = names[len(names)-1]
			}
		}

		var edges []string
		for _, n := range names {
			spec, ok := f.specs[n]
			if !ok || (wantsBuiltSpec && f.omitDetail[n]) {
				continue
			}
			if spec.deleted {
				edges = append(edges, fmt.Sprintf(`{"node":{"catalogName":%q,"userCapability":"read","liveSpec":null}}`, n))
				continue
			}
			live := fmt.Sprintf(`{"catalogType":%q,"lastBuildId":%q,"updatedAt":"2026-08-01T00:00:00Z"`, spec.catalogType, spec.buildID)
			if wantsBuiltSpec {
				built, err := json.Marshal(spec.built)
				require.NoError(t, err)
				model, err := json.Marshal(spec.model)
				require.NoError(t, err)
				live += fmt.Sprintf(`,"model":%s,"builtSpec":%s`, model, built)
			}
			edges = append(edges, fmt.Sprintf(`{"node":{"catalogName":%q,"userCapability":"read","liveSpec":%s}}`, n, live+"}"))
		}

		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"data":{"liveSpecs":{"pageInfo":{"hasNextPage":%t,"endCursor":%q},"edges":[%s]}}}`,
			hasNext, cursor, strings.Join(edges, ","))
	}
}

func TestDiscoveryFollowsEveryPage(t *testing.T) {
	fake := newFakeControlPlane()
	fake.pageSize = 2
	for i := 0; i < 5; i++ {
		fake.set(fmt.Sprintf("acmeCo/prod/spec-%d", i), "capture", "b1", nil)
	}
	fake.set("otherCo/elsewhere", "capture", "b1", nil)

	got, err := fake.client(t).discover(context.Background(), "acmeCo/prod/")
	require.NoError(t, err)
	require.Len(t, got, 5)
	require.Equal(t, 3, fake.discoveryCalls)
	require.Equal(t, "b1", got["acmeCo/prod/spec-4"].LastBuildID)
}

// builtSpec is large, so it is asked for a bounded number of specs at a time.
func TestDetailIsFetchedInChunks(t *testing.T) {
	fake := newFakeControlPlane()
	var names []string
	for i := 0; i < 120; i++ {
		name := fmt.Sprintf("acmeCo/prod/spec-%03d", i)
		names = append(names, name)
		fake.set(name, "capture", "b1", map[string]any{})
	}

	got, err := fake.client(t).detail(context.Background(), names)
	require.NoError(t, err)
	require.Len(t, got, 120)
	require.Len(t, fake.detailNames, 3)
	require.Len(t, fake.detailNames[0], 50)
	require.Len(t, fake.detailNames[2], 20)

	none, err := fake.client(t).detail(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, none)
	require.Len(t, fake.detailNames, 3, "asked the API for nothing")
}

// GraphQL errors arrive as HTTP 200 with data: null.
func TestGraphQLErrorAtHTTP200IsAnError(t *testing.T) {
	fake := newFakeControlPlane()
	fake.fail = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"must provide at least one of 'names' or 'prefix'"}]}`))
	}
	_, err := fake.client(t).discover(context.Background(), "acmeCo/prod/")
	require.ErrorContains(t, err, "must provide at least one", "the API's own message was dropped")
	require.NotErrorAs(t, err, &deniedError{})
}

// Only answers that will not change until the configuration does are denials.
func TestControlPlaneRefusalsAreTellableFromOutages(t *testing.T) {
	for _, tc := range []struct {
		name    string
		answer  http.HandlerFunc
		denied  bool
		message string
	}{{
		name: "unknown or revoked key",
		answer: func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "invalid, expired, or unknown credential", http.StatusUnauthorized)
		},
		denied: true, message: "check control_plane.api_key",
	}, {
		name: "key in the wrong form",
		answer: func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "invalid bearer token: expected value at line 1 column 1", http.StatusBadRequest)
		},
		denied: true, message: "check control_plane.api_key",
	}, {
		// Some other 400, from a proxy for instance, says nothing about the key.
		name:   "an unexplained bad request",
		answer: func(w http.ResponseWriter, r *http.Request) { http.Error(w, "Bad Request", http.StatusBadRequest) },
	}, {
		name: "prefix the key cannot read",
		answer: func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"data":null,"errors":[{"message":"PermissionDenied: svc is not authorized to access prefix or name 'acmeCo/prod/' with required capability read"}]}`))
		},
		denied: true, message: "grant the API key's service account 'read'",
	}, {
		name: "server error",
		answer: func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "upstream timed out", http.StatusBadGateway)
		},
	}, {
		name: "not JSON",
		answer: func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`<html>maintenance</html>`))
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeControlPlane()
			fake.fail = tc.answer
			_, err := fake.client(t).discover(context.Background(), "acmeCo/prod/")
			require.Error(t, err)
			if tc.denied {
				require.ErrorAs(t, err, &deniedError{})
				require.ErrorContains(t, err, tc.message)
			} else {
				require.NotErrorAs(t, err, &deniedError{})
			}
		})
	}
}

// The API answers a request it cannot yet authorize with a redirect back to
// itself, and decides once its view of the caller's grants is fresh.
func TestControlPlaneFollowsTheAuthorizationRedirect(t *testing.T) {
	fake := newFakeControlPlane()
	fake.set("acmeCo/prod/capture", "capture", "b1", nil)
	inner := fake.handler(t)

	var redirected, bodies int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("started") == "" {
			redirected++
			w.Header().Set("Retry-After", "1")
			http.Redirect(w, r, r.URL.Path+"?started=1&retryAfter=2", http.StatusTemporaryRedirect)
			return
		}
		// The retry must carry the query again, and the key.
		if r.ContentLength > 0 {
			bodies++
		}
		inner(w, r)
	}))
	defer srv.Close()

	cp := newControlPlane(controlPlaneConfig{APIKey: "test-key", Endpoint: srv.URL + "/api/graphql"})
	got, err := cp.discover(context.Background(), "acmeCo/prod/")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, 1, redirected)
	require.Equal(t, 1, bodies)
}

// Specs reached through a reference, which the key cannot read, come back
// with userCapability and liveSpec null. One outside the prefix is not this
// connector's to publish. One inside it must not pass for a spec that was
// removed, or its lineage would be deleted.
func TestUnreadableSpecs(t *testing.T) {
	serve := func(edges string) *controlPlane {
		fake := newFakeControlPlane()
		fake.fail = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"data":{"liveSpecs":{"pageInfo":{"hasNextPage":false,"endCursor":""},"edges":[
			  {"node":{"catalogName":"acmeCo/prod/mine","userCapability":"read","liveSpec":{"catalogType":"capture","lastBuildId":"b1","updatedAt":"2026-08-01T00:00:00Z"}}},
			  %s
			]}}}`, edges)
		}
		return fake.client(t)
	}

	got, err := serve(`{"node":{"catalogName":"otherCo/theirs","userCapability":null,"liveSpec":null}}`).discover(context.Background(), "acmeCo/prod/")
	require.NoError(t, err)
	require.Len(t, got, 1, "an unreadable spec was not skipped")
	require.Contains(t, got, "acmeCo/prod/mine", "dropped the readable spec")

	_, err = serve(`{"node":{"catalogName":"acmeCo/prod/restricted/theirs","userCapability":null,"liveSpec":null}}`).discover(context.Background(), "acmeCo/prod/")
	require.ErrorAs(t, err, &deniedError{})
	require.ErrorContains(t, err, "acmeCo/prod/restricted/theirs")

	// A spec that has been deleted stays listed, with the key's capability and
	// no spec, until its controller clears the row away. It is gone as far as
	// lineage goes, and is no reason to fail a task or a publication.
	got, err = serve(`{"node":{"catalogName":"acmeCo/prod/deleted","userCapability":"read","liveSpec":null}}`).discover(context.Background(), "acmeCo/prod/")
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.NotContains(t, got, "acmeCo/prod/deleted")

	// The legacy capability can be missing for a spec the key does read.
	got, err = serve(`{"node":{"catalogName":"acmeCo/prod/other","userCapability":null,"liveSpec":{"catalogType":"collection","lastBuildId":"b1"}}}`).discover(context.Background(), "acmeCo/prod/")
	require.NoError(t, err)
	require.Len(t, got, 2)
}

// What the control plane says when it fails is put in an error a person will
// read: a page of HTML is reduced to its title, and a request that could not
// be made names the host and none of the URL.
func TestControlPlaneErrorsAreShort(t *testing.T) {
	fake := newFakeControlPlane()
	fake.fail = func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		fmt.Fprint(w, `<!DOCTYPE html><html><head><title>502 Bad Gateway</title><style>`+strings.Repeat(".x{margin:0}", 100)+`</style></head><body><h1>Bad Gateway</h1></body></html>`)
	}
	_, err := fake.client(t).discover(context.Background(), "acmeCo/prod/")
	require.EqualError(t, err, "control-plane returned HTTP 502: 502 Bad Gateway")

	gone := httptest.NewServer(http.NotFoundHandler())
	endpoint := gone.URL + "/api/graphql"
	gone.Close()
	_, err = newControlPlane(controlPlaneConfig{APIKey: "k", Endpoint: endpoint}).discover(context.Background(), "acmeCo/prod/")
	require.ErrorContains(t, err, "calling the Estuary control plane at "+strings.TrimPrefix(gone.URL, "http://")+": ")
	require.NotContains(t, err.Error(), "/api/graphql")
	require.NotContains(t, err.Error(), "http://")
}
