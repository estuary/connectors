package connector

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	"github.com/estuary/flow/go/gazette/message"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/go-openapi/strfmt"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
	"github.com/tidwall/gjson"
	"github.com/weaviate/weaviate-go-client/v5/weaviate"
	"github.com/weaviate/weaviate/entities/models"
)

// Objects per batch request; 100 follows materialize-pinecone and is not
// tuned for Weaviate.
const batchSize = 100

const (
	publishedAtField = "flow_published_at"
	opField          = "flow_op"
)

type binding struct {
	resource           resource
	schema             *propertySchema
	schemaErr          error
	path               []string
	dimensions         int
	deltaUpdates       bool
	inferredDeletesErr error
}

type transactor struct {
	client     *weaviate.Client
	httpClient *http.Client
	bindings   []*binding
	cfg        config
	be         *m.BindingEvents

	inferredDeletesEnabled bool
	inferredDeletes        map[int]time.Time
}

// No connector state: Store writes synchronously, so a restart may replay the
// last transaction, which objectID and deleteObject make safe.
func (t *transactor) UnmarshalState(json.RawMessage) error { return nil }
func (t *transactor) Acknowledge(context.Context, []json.RawMessage, []string) (*pf.ConnectorState, error) {
	return nil, nil
}

func (t *transactor) Flush(_ context.Context, completes map[int]time.Time) error {
	t.inferredDeletes = make(map[int]time.Time, len(completes))
	for idx, boundary := range completes {
		if idx < 0 || idx >= len(t.bindings) {
			return fmt.Errorf("invalid binding index %d", idx)
		}
		b := t.bindings[idx]
		if b.deltaUpdates {
			continue
		} else if !t.inferredDeletesEnabled {
			log.WithFields(log.Fields{
				"collection": b.resource.Collection,
				"boundary":   boundary,
			}).Info("inferred deletes are disabled by feature flags")
			continue
		} else if b.inferredDeletesErr != nil {
			t.be.Warn(b.resource.Collection, fmt.Sprintf("Inferred deletes were not applied to collection %q because %s.", b.resource.Collection, b.inferredDeletesErr))
			continue
		}
		t.inferredDeletes[idx] = boundary
	}
	return nil
}

func (t *transactor) Load(it *m.LoadIterator, loaded func(int, json.RawMessage) error) error {
	for it.Next() {
		return fmt.Errorf("driver only supports delta updates")
	}
	return it.Err()
}

// Weaviate IDs must be UUIDs. A hash of collection and key makes a replayed
// write overwrite the same object; the NUL keeps the two parts from running
// together.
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
		// A batch holds one binding's objects, so flush can credit its rows to
		// lastBinding. A repeated key also ends the batch: each request then carries
		// a key at most once, and writes to that key apply in the order the runtime
		// sent them instead of the server picking one copy within a batch.
		if it.Binding != lastBinding || seen[id] {
			if err := flush(); err != nil {
				return nil, err
			}
			lastBinding = it.Binding
		}

		// With hardDelete on, the runtime's delete flag or _meta.op "d" in the
		// document means delete. Flush first so an earlier pending write to this
		// key cannot land after the delete.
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
		if !b.deltaUpdates && b.inferredDeletesErr == nil {
			if err := setPublicationMetadata(object, it.RawJSON, t.cfg.HardDelete); err != nil {
				return nil, fmt.Errorf("collection %q object %s: %w", b.resource.Collection, id, err)
			}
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
	// A replacement in the final batch may refresh an otherwise stale object.
	for idx, boundary := range t.inferredDeletes {
		b := t.bindings[idx]
		applied, err := t.applyInferredDeletes(ctx, b.resource.Collection, boundary)
		if err != nil {
			return nil, fmt.Errorf("applying inferred deletes to collection %q: %w", b.resource.Collection, err)
		}
		boilerplate.LogInferredDeletes(map[string]any{
			"collection": b.resource.Collection,
			"boundary":   boundary,
		}, applied, t.cfg.HardDelete)
		t.be.ReportRowStats(it.Round, b.path, m.TotalRowStats(0).WithTruncated(applied))
	}
	clear(t.inferredDeletes)
	if t.be != nil {
		for i, count := range counts {
			if count > 0 {
				t.be.ReportRowStats(it.Round, t.bindings[i].path, m.TotalRowStats(count))
			}
		}
	}
	return nil, nil
}

// Flow encodes the publication time in the document UUID. Leave objects
// without a UUID out of the date filter.
func setPublicationMetadata(object *models.Object, raw json.RawMessage, hardDelete bool) error {
	properties := object.Properties.(map[string]any)
	if value := gjson.GetBytes(raw, "_meta.uuid"); value.Type != gjson.Null {
		id, err := uuid.Parse(value.String())
		if err != nil {
			return fmt.Errorf("parsing /_meta/uuid: %w", err)
		} else if id.Version() != 1 {
			return fmt.Errorf("/_meta/uuid must be a version 1 UUID to determine the publication time")
		}
		properties[publishedAtField] = message.GetClock(id).AsTime().UTC().Format(time.RFC3339Nano)
	}
	if !hardDelete {
		properties[opField] = gjson.GetBytes(raw, "_meta.op").String()
	}
	return nil
}

func (t *transactor) deleteObject(ctx context.Context, collection string, id strfmt.UUID) error {
	// The client's deleter probes the server version with context.Background()
	// and can fall back to an unqualified UUID path if the probe fails.
	req, err := t.cfg.newRequest(ctx, http.MethodDelete, "/v1/objects/"+collection+"/"+string(id), nil)
	if err != nil {
		return err
	}
	resp, err := t.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// 404 means already gone (a replayed delete, or never written).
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
	}
	// The endpoint answers 200 even when objects fail and the client checks
	// only that, so require one SUCCESS result per object, in order.
	if len(results) != len(objects) {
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

func (t *transactor) Destroy() { t.httpClient.CloseIdleConnections() }

func (t *transactor) RecoverCheckpoint(context.Context, pf.MaterializationSpec, pf.RangeSpec) (m.RuntimeCheckpoint, error) {
	return nil, nil
}
