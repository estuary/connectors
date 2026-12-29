package connector

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSnapshotTestResource guards cursor paging through every object with auth and the base path,
// keeping large integers exact and returning an empty vector when an object has none.
func TestSnapshotTestResource(t *testing.T) {
	cfg := config{Endpoint: "http://weaviate.example.test/prefix/", ApiKey: "made-up-key"}
	m, err := NewMaterializer(t.Context(), "test", cfg, nil)
	require.NoError(t, err)
	defer m.Close(context.Background())
	materializer := m.(*materialization)
	ids := []string{"003f9948-7618-5a62-9f0a-1e9f91a10b67", "158841b7-3ca8-510c-8ecf-29a9934340fe", "be5fef0d-438d-5443-8ed1-10ac969eb69d"}
	var cursors []string
	materializer.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodGet, req.Method)
		require.Equal(t, "/prefix/v1/objects", req.URL.Path)
		require.Equal(t, "Bearer made-up-key", req.Header.Get("Authorization"))
		query := req.URL.Query()
		require.Equal(t, "FactoryEmbeddings", query.Get("class"))
		require.Equal(t, "2", query.Get("limit"))
		require.Equal(t, "vector", query.Get("include"))
		cursors = append(cursors, query.Get("after"))
		body := `{"objects":[]}`
		switch query.Get("after") {
		case "":
			body = `{"objects":[{"class":"FactoryEmbeddings","id":"` + ids[0] + `","properties":{"seq":9007199254740993,"details":{"city":"Zürich"}},"vector":[0.125,0.25,0.5]},` +
				`{"class":"FactoryEmbeddings","id":"` + ids[1] + `","properties":{"seq":7},"vector":[0.25,0.5,0.75]}]}`
		case ids[1]:
			body = `{"objects":[{"class":"FactoryEmbeddings","id":"` + ids[2] + `","properties":{"seq":8}}]}`
		case ids[2]:
		default:
			t.Fatalf("unexpected cursor %q", query.Get("after"))
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})
	columns, rows, err := m.SnapshotTestResource(t.Context(), []string{"FactoryEmbeddings"})
	require.NoError(t, err)
	require.Equal(t, []string{"class", "uuid", "value", "vector"}, columns)
	require.Equal(t, []string{"", ids[1], ids[2]}, cursors)
	require.Equal(t, [][]any{
		{"FactoryEmbeddings", ids[0], map[string]any{"seq": json.Number("9007199254740993"), "details": map[string]any{"city": "Zürich"}}, []float32{0.125, 0.25, 0.5}},
		{"FactoryEmbeddings", ids[1], map[string]any{"seq": json.Number("7")}, []float32{0.25, 0.5, 0.75}},
		{"FactoryEmbeddings", ids[2], map[string]any{"seq": json.Number("8")}, []float32{}},
	}, rows)
}

// TestSnapshotFailures guards that snapshots fail on HTTP errors, bad JSON, null, id-less or
// wrong-class objects, a repeated object that would page forever, bad paths and a canceled context.
func TestSnapshotFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		err    string
	}{
		{"http error", http.StatusForbidden, `{}`, "HTTP status 403"},
		{"invalid JSON", http.StatusOK, `{`, "unexpected EOF"},
		{"wrong collection", http.StatusOK, `{"objects":[{"class":"Other","id":"facebf40-14f9-55fa-ac1b-97a2b3ed8427"}]}`, "invalid or repeated object"},
		{"missing id", http.StatusOK, `{"objects":[{"class":"FactoryArticles"}]}`, "invalid or repeated object"},
		{"null object", http.StatusOK, `{"objects":[null]}`, "invalid or repeated object"},
		{"repeated cursor", http.StatusOK, `{"objects":[{"class":"FactoryArticles","id":"facebf40-14f9-55fa-ac1b-97a2b3ed8427"}]}`, "invalid or repeated object"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := NewMaterializer(t.Context(), "test", config{Endpoint: "http://weaviate.example.test", ApiKey: "made-up-key"}, nil)
			require.NoError(t, err)
			defer m.Close(context.Background())
			m.(*materialization).httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body)), Header: make(http.Header)}, nil
			})
			_, _, err = m.SnapshotTestResource(t.Context(), []string{"FactoryArticles"})
			require.ErrorContains(t, err, tc.err)
		})
	}

	t.Run("invalid path", func(t *testing.T) {
		for _, path := range [][]string{nil, {"Bad", "Path"}, {"lowercase"}} {
			_, _, err := (&materialization{}).SnapshotTestResource(t.Context(), path)
			require.ErrorContains(t, err, "invalid collection path")
		}
	})
	t.Run("canceled", func(t *testing.T) {
		m, err := NewMaterializer(t.Context(), "test", config{Endpoint: "http://weaviate.example.test", ApiKey: "made-up-key"}, nil)
		require.NoError(t, err)
		defer m.Close(context.Background())
		m.(*materialization).httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			require.ErrorIs(t, req.Context().Err(), context.Canceled)
			return nil, req.Context().Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, err = m.SnapshotTestResource(ctx, []string{"FactoryArticles"})
		require.ErrorIs(t, err, context.Canceled)
	})
}
