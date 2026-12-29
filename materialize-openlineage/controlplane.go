package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// The control-plane GraphQL API has no published schema, so these queries are
// written by hand.
//
// `builtSpec` dominates the payload, so the discovery pass omits it to learn
// which specs were rebuilt, and the detail pass fetches only those. The detail
// pass also fetches `model`, the spec as its author wrote it, which is the only
// place a disabled binding can be told from a removed one.
const discoveryQuery = `
query($prefix: Prefix!, $after: String) {
  liveSpecs(by: {prefix: $prefix}, first: 500, after: $after) {
    pageInfo { hasNextPage endCursor }
    edges { node {
      catalogName
      userCapability
      liveSpec { catalogType lastBuildId }
    } }
  }
}`

const detailQuery = `
query($names: [Name!]!) {
  liveSpecs(by: {names: $names}, first: 500) {
    pageInfo { hasNextPage endCursor }
    edges { node {
      catalogName
      userCapability
      liveSpec { catalogType lastBuildId updatedAt model builtSpec }
    } }
  }
}`

type liveSpec struct {
	CatalogType string          `json:"catalogType"`
	LastBuildID string          `json:"lastBuildId"`
	UpdatedAt   string          `json:"updatedAt"`
	Model       json.RawMessage `json:"model"`
	BuiltSpec   json.RawMessage `json:"builtSpec"`
}

type specNode struct {
	CatalogName string `json:"catalogName"`
	// UserCapability is null for a spec the key has no grant on. LiveSpec is
	// null for such a spec, and for one that has been deleted. See discover.
	UserCapability *string   `json:"userCapability"`
	LiveSpec       *liveSpec `json:"liveSpec"`
}

type graphqlResponse struct {
	Data *struct {
		LiveSpecs struct {
			PageInfo struct {
				HasNextPage bool   `json:"hasNextPage"`
				EndCursor   string `json:"endCursor"`
			} `json:"pageInfo"`
			Edges []struct {
				Node specNode `json:"node"`
			} `json:"edges"`
		} `json:"liveSpecs"`
	} `json:"data"`
	Errors []struct {
		Message string `json:"message"`
	} `json:"errors"`
}

// deniedError marks an answer that will not change until the configuration
// does: the API key is refused, or it has no read access to what was asked for.
type deniedError struct {
	err error
	// A refused key affects every prefix. A missing grant affects only this one.
	keyRejected bool
}

func (e deniedError) Error() string { return e.err.Error() }
func (e deniedError) Unwrap() error { return e.err }

type controlPlane struct {
	endpoint string
	apiKey   string
	client   *http.Client
}

func newControlPlane(cfg controlPlaneConfig) *controlPlane {
	return &controlPlane{
		endpoint: cfg.endpointURL(),
		apiKey:   cfg.APIKey,
		// An API key works directly as a bearer token. Its validity window
		// restarts on every use, so a running task keeps its own key alive.
		//
		// The client follows redirects: the API answers a request it cannot yet
		// authorize with a 307 back to itself, and holds the retry until it has a
		// fresh view of the caller's grants.
		client: &http.Client{Timeout: 120 * time.Second},
	}
}

func (cp *controlPlane) query(ctx context.Context, query string, vars map[string]any) (*graphqlResponse, error) {
	body, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	if err != nil {
		return nil, fmt.Errorf("marshalling request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cp.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+cp.apiKey)
	req.Header.Set("Content-Type", "application/json")

	res, err := cp.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("calling the Estuary control plane at %s: %w", req.URL.Host, withoutURL(err))
	}
	defer res.Body.Close()

	payload, err := io.ReadAll(io.LimitReader(res.Body, 32*1024*1024))
	if err != nil {
		return nil, fmt.Errorf("reading control-plane response (HTTP %d): %w", res.StatusCode, err)
	}

	// A rejected credential returns plain text.
	snippet := plainSnippet(string(payload[:min(len(payload), 2048)]))
	switch res.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, deniedError{keyRejected: true, err: fmt.Errorf("the control plane refused the API key (HTTP %d: %s): check control_plane.api_key, and that the key has not expired or been revoked", res.StatusCode, snippet)}
	}

	var out graphqlResponse
	if err := json.Unmarshal(payload, &out); err != nil {
		if lower := strings.ToLower(snippet); res.StatusCode == http.StatusBadRequest &&
			(strings.Contains(lower, "invalid bearer token") || strings.Contains(lower, "invalid base64")) {
			// A key that is not in the form the API issues is turned away before
			// GraphQL sees the request.
			return nil, deniedError{keyRejected: true, err: fmt.Errorf("the control plane could not read the API key (HTTP 400: %s): check control_plane.api_key", snippet)}
		} else if res.StatusCode < 200 || res.StatusCode >= 300 {
			return nil, fmt.Errorf("control-plane returned HTTP %d: %s", res.StatusCode, snippet)
		}
		return nil, fmt.Errorf("decoding control-plane response (HTTP %d): %w", res.StatusCode, err)
	}

	// GraphQL errors arrive as HTTP 200 with `data: null`.
	if len(out.Errors) > 0 {
		var msgs []string
		for _, e := range out.Errors {
			msgs = append(msgs, e.Message)
		}
		err := fmt.Errorf("control-plane API error (HTTP %d): %s", res.StatusCode, strings.Join(msgs, "; "))
		if joined := strings.ToLower(strings.Join(msgs, "; ")); strings.Contains(joined, "permissiondenied") || strings.Contains(joined, "not authorized") {
			return nil, deniedError{err: fmt.Errorf("%w: grant the API key's service account 'read' on the prefix", err)}
		}
		return nil, err
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return nil, fmt.Errorf("control-plane returned HTTP %d", res.StatusCode)
	}
	if out.Data == nil {
		return nil, fmt.Errorf("control-plane returned no data (HTTP %d)", res.StatusCode)
	}
	return &out, nil
}

// discover lists every spec under prefix with its lastBuildId, without paying
// for builtSpec.
//
// A prefix the key cannot read fails the whole request, as a deniedError. A
// spec under it that comes back with no liveSpec is one of two things. With a
// capability, it has been deleted: the control plane keeps a deleted spec's
// row, and lists it, until its controller clears it away, and serves no spec
// for it. It is left out, as it will be once the row is gone. Without a
// capability it is one the key cannot read, and skipping that would read as
// the spec having been removed, so it is a deniedError.
func (cp *controlPlane) discover(ctx context.Context, prefix string) (map[string]*liveSpec, error) {
	out := make(map[string]*liveSpec)
	var after *string

	for {
		vars := map[string]any{"prefix": prefix}
		if after != nil {
			vars["after"] = *after
		}
		res, err := cp.query(ctx, discoveryQuery, vars)
		if err != nil {
			return nil, err
		}

		conn := res.Data.LiveSpecs
		for _, e := range conn.Edges {
			switch node := e.Node; {
			case node.LiveSpec != nil:
				out[node.CatalogName] = node.LiveSpec
			case !strings.HasPrefix(node.CatalogName, prefix):
				// Reached by a reference from a spec under the prefix, and not
				// this prefix's to publish.
			case node.UserCapability != nil:
				log.WithField("catalogName", node.CatalogName).Debug("left out a spec that has been deleted")
			default:
				return nil, deniedError{err: fmt.Errorf("the API key cannot read %s: grant its service account 'read' on the whole of %q", node.CatalogName, prefix)}
			}
		}
		if !conn.PageInfo.HasNextPage {
			return out, nil
		}
		cursor := conn.PageInfo.EndCursor
		after = &cursor
	}
}

// detail fetches the model and builtSpec of the named specs. A name missing from the result
// could not be read.
func (cp *controlPlane) detail(ctx context.Context, names []string) (map[string]*liveSpec, error) {
	out := make(map[string]*liveSpec)
	if len(names) == 0 {
		return out, nil
	}

	const chunkSize = 50
	for start := 0; start < len(names); start += chunkSize {
		end := min(start+chunkSize, len(names))
		res, err := cp.query(ctx, detailQuery, map[string]any{"names": names[start:end]})
		if err != nil {
			return nil, err
		}
		for _, e := range res.Data.LiveSpecs.Edges {
			if e.Node.LiveSpec == nil {
				log.WithField("catalogName", e.Node.CatalogName).Debug("the control plane returned no spec for a name it was asked for")
				continue
			}
			out[e.Node.CatalogName] = e.Node.LiveSpec
		}
	}
	return out, nil
}
