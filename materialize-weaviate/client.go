package connector

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/weaviate/weaviate-go-client/v5/weaviate"
	"github.com/weaviate/weaviate-go-client/v5/weaviate/fault"
)

func (c config) client() (*weaviate.Client, *http.Client, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil {
		return nil, nil, err
	}

	httpClient := &http.Client{
		Transport: http.DefaultTransport.(*http.Transport).Clone(),
		// The Weaviate client's 60s default applies only to an HTTP client it
		// builds itself, so set the same timeout on ours.
		Timeout: time.Minute,
	}
	client, err := weaviate.NewClient(weaviate.Config{
		Scheme:           u.Scheme,
		Host:             u.Host + strings.TrimRight(u.EscapedPath(), "/"),
		ConnectionClient: httpClient,
		Headers:          map[string]string{"Authorization": "Bearer " + c.ApiKey},
	})
	return client, httpClient, err
}

func isNotFound(err error) bool {
	var clientErr *fault.WeaviateClientError
	return errors.As(err, &clientErr) && clientErr.StatusCode == http.StatusNotFound
}

// requestError returns ctx.Err() once ctx is done: fault.WeaviateClientError
// has no Unwrap, so errors.Is(err, context.Canceled) would otherwise fail.
func requestError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// newRequest builds a raw REST request with the headers the Weaviate client
// sends, for calls that bypass the client (see deleteObject for why).
func (c config) newRequest(ctx context.Context, method, pathAndQuery string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.Endpoint, "/")+pathAndQuery, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.ApiKey)
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}
