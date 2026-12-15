package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/go-openapi/strfmt"
	"github.com/weaviate/weaviate-go-client/v5/weaviate/filters"
	"github.com/weaviate/weaviate/entities/models"
)

func (t *transactor) applyInferredDeletes(ctx context.Context, collection string, boundary time.Time) (int64, error) {
	where := filters.Where().WithPath([]string{publishedAtField}).WithOperator(filters.LessThan).WithValueDate(boundary.UTC())
	want := "SUCCESS"
	if !t.cfg.HardDelete {
		// A verbose dry run lists the UUIDs to patch. Exclude marked objects
		// so subsequent batches and replays skip them.
		where = filters.Where().WithOperator(filters.And).WithOperands([]*filters.WhereBuilder{
			where,
			filters.Where().WithPath([]string{opField}).WithOperator(filters.NotEqual).WithValueText("d"),
		})
		want = "DRYRUN"
	}

	var applied, remaining int64
	for {
		resp, err := t.client.Batch().ObjectsBatchDeleter().WithClassName(collection).
			WithWhere(where).WithDryRun(!t.cfg.HardDelete).WithOutput("verbose").Do(ctx)
		if err != nil {
			return 0, requestError(ctx, err)
		}
		results := resp.Results
		if results == nil {
			return 0, fmt.Errorf("batch delete returned no results")
		}
		// Weaviate counts all matches but processes at most QUERY_MAXIMUM_RESULTS.
		count := int64(len(results.Objects))
		if results.Failed != 0 || count != min(results.Matches, results.Limit) || (results.Matches > 0 && count == 0) {
			return 0, fmt.Errorf("batch delete matched %d objects with limit %d, returned %d results and failed %d", results.Matches, results.Limit, count, results.Failed)
		}
		if t.cfg.HardDelete && results.Successful != count {
			return 0, fmt.Errorf("batch delete succeeded for %d of %d objects", results.Successful, count)
		}
		if applied > 0 && results.Matches > remaining {
			return 0, fmt.Errorf("batch delete still matches %d objects, expected at most %d", results.Matches, remaining)
		}
		for _, item := range results.Objects {
			if item == nil || !strfmt.IsUUID(string(item.ID)) || item.Status == nil || *item.Status != want || item.Errors != nil {
				detail, err := json.Marshal(item)
				if err != nil {
					return 0, fmt.Errorf("encoding unexpected batch delete result: %w", err)
				}
				return 0, fmt.Errorf("unexpected batch delete result: %s", detail)
			}
			if !t.cfg.HardDelete {
				if err := t.markDeleted(ctx, collection, item.ID); err != nil {
					return 0, fmt.Errorf("marking object %s deleted: %w", item.ID, err)
				}
			}
		}
		applied += count
		remaining = results.Matches - count
		if remaining == 0 {
			return applied, nil
		}
	}
}

func (t *transactor) markDeleted(ctx context.Context, collection string, id strfmt.UUID) error {
	// PATCH preserves the object's business properties and supplied vector.
	body, err := json.Marshal(models.Object{Class: collection, ID: id, Properties: map[string]string{opField: "d"}})
	if err != nil {
		return err
	}
	req, err := t.cfg.newRequest(ctx, http.MethodPatch, "/v1/objects/"+collection+"/"+string(id), bytes.NewReader(body))
	if err != nil {
		return err
	}
	resp, err := t.httpClient.Do(req)
	if err != nil {
		return requestError(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
	}
	return nil
}
