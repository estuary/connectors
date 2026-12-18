package main

import (
	"context"
	"errors"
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
		Timeout:   time.Minute,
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

func requestError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}
