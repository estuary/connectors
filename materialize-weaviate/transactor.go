package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"github.com/weaviate/weaviate-go-client/v5/weaviate"
	"github.com/weaviate/weaviate/entities/models"
)

const batchSize = 100

type binding struct {
	resource   resource
	schema     *propertySchema
	schemaErr  error
	path       []string
	dimensions int
}

type transactor struct {
	client     *weaviate.Client
	httpClient *http.Client
	bindings   []*binding
	cfg        config
	be         *m.BindingEvents
}

func (t *transactor) UnmarshalState(json.RawMessage) error           { return nil }
func (t *transactor) Flush(context.Context, map[int]time.Time) error { return nil }
func (t *transactor) Acknowledge(context.Context, []json.RawMessage, []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	for it.Next() {
		return fmt.Errorf("driver only supports delta updates")
	}
	return it.Err()
}

func objectID(collection string, packedKey []byte) strfmt.UUID {
	return strfmt.UUID(uuid.NewSHA1(uuid.NameSpaceURL, []byte(collection+"\x00"+hex.EncodeToString(packedKey))).String())
}

func (t *transactor) Store(it *m.StoreIterator) (m.StartCommitFunc, error) {
	ctx := it.Context()
	var batch []*models.Object
	var lastBinding = -1
	seen := make(map[strfmt.UUID]bool)
	counts := make([]int64, len(t.bindings))
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := t.sendBatch(ctx, batch); err != nil {
			return err
		}
		counts[lastBinding] += int64(len(batch))
		batch = nil
		clear(seen)
		return nil
	}

	for it.Next(false) {
		if err := ctx.Err(); err != nil {
			return nil, err
		} else if it.Binding < 0 || it.Binding >= len(t.bindings) {
			return nil, fmt.Errorf("invalid binding index %d", it.Binding)
		}
		b := t.bindings[it.Binding]
		if b.schemaErr != nil {
			return nil, b.schemaErr
		}
		id := objectID(b.resource.Collection, it.PackedKey)
		// Batches are synchronous and contain each key at most once, preserving
		// operation order even when the runtime supplies a key more than once.
		if it.Binding != lastBinding || seen[id] {
			if err := flush(); err != nil {
				return nil, err
			}
			lastBinding = it.Binding
		}

		if t.cfg.HardDelete && (it.Delete || gjson.GetBytes(it.RawJSON, "_meta.op").String() == "d") {
			if err := flush(); err != nil {
				return nil, err
			}
			if err := t.deleteObject(ctx, b.resource.Collection, id); err != nil {
				return nil, fmt.Errorf("deleting object %s from %s: %w", id, b.resource.Collection, requestError(ctx, err))
			}
			counts[it.Binding]++
			continue
		}

		object, err := b.object(id, it.RawJSON)
		if err != nil {
			return nil, fmt.Errorf("collection %q object %s: %w", b.resource.Collection, id, err)
		}
		batch = append(batch, object)
		seen[id] = true
		if len(batch) == batchSize {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := it.Err(); err != nil {
		return nil, err
	} else if err := ctx.Err(); err != nil {
		return nil, err
	} else if err := flush(); err != nil {
		return nil, err
	}
	if t.be != nil {
		for i, count := range counts {
			if count > 0 {
				t.be.ReportRowStats(it.Round, t.bindings[i].path, m.TotalRowStats(count))
			}
		}
	}
	return nil, nil
}

func (t *transactor) deleteObject(ctx context.Context, collection string, id strfmt.UUID) error {
	// The client's deleter probes the server version with context.Background()
	// and can fall back to an unqualified UUID path if the probe fails.
	url := strings.TrimRight(t.cfg.Endpoint, "/") + "/v1/objects/" + collection + "/" + string(id)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+t.cfg.ApiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
		_, err := io.Copy(io.Discard, resp.Body)
		return err
	}
	return fmt.Errorf("unexpected HTTP status %d", resp.StatusCode)
}

func (t *transactor) sendBatch(ctx context.Context, objects []*models.Object) error {
	results, err := t.client.Batch().ObjectsBatcher().WithObjects(objects...).Do(ctx)
	if err != nil {
		return fmt.Errorf("upserting batch: %w", requestError(ctx, err))
	} else if len(results) != len(objects) {
		return fmt.Errorf("batch returned %d results for %d objects", len(results), len(objects))
	}
	for i, result := range results {
		if result.Result == nil || result.Result.Status == nil || *result.Result.Status != "SUCCESS" || (result.Result.Errors != nil && len(result.Result.Errors.Error) != 0) {
			detail, _ := json.Marshal(result.Result)
			return fmt.Errorf("batch object %s in %s failed: %s", objects[i].ID, objects[i].Class, detail)
		} else if result.ID != objects[i].ID || result.Class != objects[i].Class {
			return fmt.Errorf("batch result %d did not match object %s in %s", i, objects[i].ID, objects[i].Class)
		}
	}
	return nil
}

func (b *binding) object(id strfmt.UUID, raw json.RawMessage) (*models.Object, error) {
	var doc map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("decoding document: %w", err)
	} else if doc == nil {
		return nil, fmt.Errorf("document must be an object")
	}
	delete(doc, "_meta")
	object := &models.Object{Class: b.resource.Collection, ID: id}
	if b.resource.VectorField != "" {
		vector, err := suppliedVector(pointerValue(doc, b.resource.VectorField))
		if err != nil {
			return nil, fmt.Errorf("vectorField %q: %w", b.resource.VectorField, err)
		} else if b.dimensions != 0 && len(vector) != b.dimensions {
			return nil, fmt.Errorf("vector dimensions changed: got %d, expected %d", len(vector), b.dimensions)
		}
		object.Vector = vector
	}
	properties, err := b.schema.value(doc, "")
	if err != nil {
		return nil, err
	}
	object.Properties = properties
	if len(object.Vector) != 0 {
		b.dimensions = len(object.Vector)
	}
	return object, nil
}

func suppliedVector(value any) ([]float32, error) {
	array, ok := value.([]any)
	if !ok || len(array) == 0 {
		return nil, fmt.Errorf("must be a nonempty array of finite float32 numbers")
	}
	vector := make([]float32, len(array))
	for i, value := range array {
		number, ok := value.(json.Number)
		if !ok {
			return nil, fmt.Errorf("element %d must be a finite float32 number", i)
		}
		f, err := number.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || math.IsInf(float64(float32(f)), 0) {
			return nil, fmt.Errorf("element %d must be a finite float32 number", i)
		}
		vector[i] = float32(f)
	}
	return vector, nil
}

func (s *propertySchema) value(value any, path string) (any, error) {
	if s.items != nil {
		array, ok := value.([]any)
		if ok {
			out := make([]any, len(array))
			for i, value := range array {
				v, err := s.items.value(value, fmt.Sprintf("%s/%d", path, i))
				if err != nil {
					return nil, err
				}
				out[i] = v
			}
			return out, nil
		}
	} else {
		switch s.dataType {
		case "object":
			if object, ok := value.(map[string]any); ok {
				out := make(map[string]any, len(object))
				for name, value := range object {
					property, ok := s.properties[name]
					if !ok {
						return nil, fmt.Errorf("undeclared property %q", path+"/"+name)
					} else if value == nil {
						continue
					}
					converted, err := property.value(value, path+"/"+name)
					if err != nil {
						return nil, err
					}
					out[name] = converted
				}
				return out, nil
			}
		case "text":
			if _, ok := value.(string); ok {
				return value, nil
			}
		case "boolean":
			if _, ok := value.(bool); ok {
				return value, nil
			}
		case "int", "number":
			if number, ok := value.(json.Number); ok {
				if s.dataType == "int" {
					if _, err := number.Int64(); err == nil {
						return number, nil
					}
				} else if f, err := number.Float64(); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
					return number, nil
				}
			}
		}
	}
	return nil, fmt.Errorf("property %q does not match schema type %s", path, strings.TrimSuffix(s.dataType, "[]"))
}

func (t *transactor) Destroy() { t.httpClient.CloseIdleConnections() }

func (t *transactor) RecoverCheckpoint(context.Context, pf.MaterializationSpec, pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}
