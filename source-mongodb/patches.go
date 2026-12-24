package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	pf "github.com/estuary/flow/go/protocols/flow"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readconcern"
	"go.mongodb.org/mongo-driver/mongo/readpref"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
)

// patchMarker is a root property of every patch, and of no other document. An update
// becomes a patchReset, a patchSet, or both in that order. The transcoder drops a
// property of this name from source documents.
//
// The "_meta" prefix keeps it out of the default field selection of materializations.
const (
	patchMarker = "_meta_mongo_patch"
	patchReset  = "reset"
	patchSet    = "set"
)

// patchMinVersion is the first MongoDB version whose change events have the
// `disambiguatedPaths` that tell a field named "a.b" from field "b" of "a".
var patchMinVersion = []int{6, 1}

type obj = map[string]any

// patchRules are the reductions by which patches become the full document. They are
// part of every discovered schema, and only apply to documents with a patchMarker.
//
// Objects merge by field and arrays by position. Otherwise:
//   - In patchReset, a null field is deleted, a null item keeps the existing one, and
//     an empty object or array replaces what's there.
//   - In patchSet, a null item keeps the existing one.
//
// The marker is not associative, so that patches of different kinds, or a patch and a
// full document, aren't combined before the stored document is known. The result would
// be a full document with nulls for removed fields, or a patch that does not replace.
func patchRules() obj {
	const id = "flow://source-mongodb/patch/"
	var strategy = func(name string) obj { return obj{"strategy": name} }
	// Validation walks every branch of an "if", so keep these shallow and
	// apply to children outside of them.
	var node = func(name, field, item string, merged obj, leaf obj) (string, obj) {
		return name, obj{
			"$id":                  id + name,
			"additionalProperties": obj{"$ref": id + field},
			"items":                obj{"$ref": id + item},
			"if":                   merged,
			"then":                 obj{"reduce": strategy("merge")},
			"else":                 leaf,
		}
	}
	var replace = obj{"reduce": strategy("lastWriteWins")}
	var whenNull = func(reduce obj) obj {
		return obj{"if": obj{"type": "null"}, "then": obj{"reduce": reduce}, "else": replace}
	}
	var deleteNull = obj{
		"if":   obj{"type": "null"},
		"then": obj{"reduce": obj{"strategy": "lastWriteWins", "delete": true}},
	}
	var container = obj{"type": []any{"object", "array"}}
	var nonEmpty = obj{"type": []any{"object", "array"}, "minProperties": 1, "minItems": 1}

	var root = func(kind, field string, otherwise obj) obj {
		return obj{
			"if": obj{"properties": obj{patchMarker: obj{"const": kind}}},
			"then": obj{
				"reduce": strategy("merge"),
				"properties": obj{
					idProperty:  obj{"type": "string"},
					patchMarker: obj{"reduce": obj{"strategy": "lastWriteWins", "associative": false, "delete": true}},
					metaProperty: obj{
						"reduce":     strategy("merge"),
						"properties": obj{beforeProperty: deleteNull, snapshotProperty: deleteNull},
					},
				},
				"additionalProperties": obj{"$ref": id + field},
			},
			"else": otherwise,
		}
	}
	var defs = obj{}
	for _, def := range []func() (string, obj){
		func() (string, obj) {
			return node("reset-field", "reset-field", "reset-item", nonEmpty, whenNull(obj{"strategy": "lastWriteWins", "delete": true}))
		},
		func() (string, obj) {
			return node("reset-item", "reset-field", "reset-item", nonEmpty, whenNull(strategy("firstWriteWins")))
		},
		func() (string, obj) { return node("set-field", "set-field", "set-item", container, replace) },
		func() (string, obj) {
			return node("set-item", "set-field", "set-item", container, whenNull(strategy("firstWriteWins")))
		},
	} {
		name, schema := def()
		defs[name] = schema
	}
	// Unlike "if", dependentSchemas are walked only if the document has the property.
	return obj{
		"$defs":            defs,
		"dependentSchemas": obj{patchMarker: root(patchReset, "reset-field", root(patchSet, "set-field", obj{}))},
	}
}

// validatePatchCollection checks that patches can be reduced in the collection.
func validatePatchCollection(collection pf.CollectionSpec) error {
	if !slices.Equal(collection.Key, []string{"/" + idProperty}) {
		return fmt.Errorf("collection %q must have the key [/%s], but has %q", collection.Name, idProperty, collection.Key)
	}
	for _, field := range collection.PartitionFields {
		if p := collection.GetProjection(field); p == nil || !strings.HasPrefix(p.Ptr, "/"+metaProperty+"/"+sourceProperty+"/") {
			return fmt.Errorf("collection %q is partitioned on %q, which patches may not have", collection.Name, field)
		}
	}

	var want any
	if raw, err := json.Marshal(patchRules()); err != nil {
		return err
	} else if err := json.Unmarshal(raw, &want); err != nil {
		return err
	}
	var schema any
	if err := json.Unmarshal(collection.WriteSchemaJson, &schema); err != nil {
		return fmt.Errorf("parsing the write schema of %q: %w", collection.Name, err)
	}
	var found bool
	walkSchema(schema, func(s map[string]any) { found = found || reflect.DeepEqual(s["else"], want) })
	if !found {
		return fmt.Errorf("the schema of collection %q doesn't have the reductions that patches need: refresh the capture's collections to update it", collection.Name)
	}
	return nil
}

// checkPatchSupport returns an error if the server's change events can't become
// patches. Compatible databases report the version of MongoDB that they imitate, so
// it also opens a stream of the kind that patches need.
func checkPatchSupport(ctx context.Context, client *mongo.Client, database string, server *serverInfo) error {
	if slices.Compare(server.versionArray, patchMinVersion) < 0 {
		return fmt.Errorf("requires MongoDB 6.1 or later, but the server's version is %s", server.version)
	}
	cs, err := client.Database(database).Watch(ctx,
		mongo.Pipeline{{{Key: "$project", Value: changeEventProjection([]string{""})}}},
		options.ChangeStream().SetShowExpandedEvents(true))
	if _, ok := errors.AsType[mongo.CommandError](err); ok && !mongo.IsNetworkError(err) {
		return fmt.Errorf("is not supported by this server, which may be a database that is only compatible with MongoDB: %w", err)
	} else if err != nil {
		return fmt.Errorf("opening change stream: %w", err)
	}
	return cs.Close(ctx)
}

// changeEventProjection is the `$project` stage for a database's change stream. It
// leaves out fields that aren't used, because a large field that is updated would
// otherwise be in the event twice and can take it over the 16MB limit of a document.
// So an update has either its description, if it's of a patched collection, or its
// full document.
func changeEventProjection(patched []string) bson.M {
	project := bson.M{
		"documentKey":              1,
		"operationType":            1,
		"fullDocument":             1,
		"ns":                       1,
		"fullDocumentBeforeChange": 1,
		"splitEvent":               1,
	}
	if len(patched) > 0 {
		isPatch := bson.D{{Key: "$and", Value: bson.A{
			bson.D{{Key: "$eq", Value: bson.A{"$operationType", "update"}}},
			bson.D{{Key: "$in", Value: bson.A{"$ns.coll", patched}}},
		}}}
		project["updateDescription"] = bson.D{{Key: "$cond", Value: bson.A{isPatch, "$updateDescription", "$$REMOVE"}}}
		project["fullDocument"] = bson.D{{Key: "$cond", Value: bson.A{isPatch, "$$REMOVE", "$fullDocument"}}}
	}
	return project
}

// patchedCollections returns the captured collections of a database whose updates
// are captured as patches, and those having updates of the whole document.
func patchedCollections(bindings []bindingInfo, database string) (patched, whole []string) {
	patched = []string{}
	for _, b := range bindings {
		if b.resource.Database != database {
			continue
		} else if b.resource.PatchUpdates {
			patched = append(patched, b.resource.Collection)
		} else {
			whole = append(whole, b.resource.Collection)
		}
	}
	return patched, whole
}

// Documents are looked up a few at a time: at most maxLookups, and fewer if they're so
// large that they may exceed maxLookupBytes.
const (
	maxLookups     = 32
	maxLookupBytes = 32 * 1024 * 1024
)

// docID identifies a document of a database.
type docID struct{ collection, id string }

func lookupID(resp *TranscoderResponse) docID {
	id := resp.LookupEvent.Lookup("documentKey", "_id")
	return docID{resp.Collection, string(id.Type) + string(id.Value)}
}

// mergeLookups makes skips of the responses that need a lookup of a document which a
// later response looks up too. All of them would be the same full document, unless they
// have a pre-image.
func (c *capture) mergeLookups(responses []*TranscoderResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var seen = make(map[docID]bool)
	for i := len(responses) - 1; i >= 0; i-- {
		if responses[i].LookupEvent == nil {
			continue
		}
		c.lookedUpDocs[responses[i].LookupReason]++
		if _, err := responses[i].LookupEvent.LookupErr("fullDocumentBeforeChange"); err == nil {
			continue
		}
		if id := lookupID(responses[i]); seen[id] {
			responses[i] = &TranscoderResponse{IsSkip: true}
		} else {
			seen[id] = true
		}
	}
}

// lookupDocuments replaces the first responses to updates which can't be patches, up to
// limit of them, with their full documents. Those of documents which no longer exist
// become skips, because the event of their deletion follows. All responses are of the
// same database. It returns the limit for the next call, given the size of these documents.
func (c *capture) lookupDocuments(ctx context.Context, responses []*TranscoderResponse, opts []transcodeOptions, limit int) (int, error) {
	var largest = 1
	var indexes = make(map[string][]int) // By collection.
	var count int
	for i, resp := range responses {
		if resp.LookupEvent != nil {
			indexes[resp.Collection] = append(indexes[resp.Collection], i)
			if count++; count == limit {
				break
			}
		}
	}

	for collection, indexes := range indexes {
		var database = responses[indexes[0]].Database
		var ids = bson.A{}
		for _, i := range indexes {
			ids = append(ids, responses[i].LookupEvent.Lookup("documentKey", "_id"))
		}

		// Events are majority-committed, so a majority read of the primary has them.
		cursor, err := c.client.Database(database).Collection(collection,
			options.Collection().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()),
		).Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
		if err != nil {
			return 0, fmt.Errorf("looking up updated documents of %s.%s: %w", database, collection, err)
		}
		var docs []bson.Raw
		if err := cursor.All(ctx, &docs); err != nil {
			return 0, fmt.Errorf("reading updated documents of %s.%s: %w", database, collection, err)
		}
		var byID = make(map[docID]bson.Raw, len(docs))
		for _, doc := range docs {
			id := doc.Lookup("_id")
			largest = max(largest, len(doc))
			byID[docID{collection, string(id.Type) + string(id.Value)}] = doc
		}

		var events []bson.Raw
		var eventOpts []transcodeOptions
		var eventIndexes []int
		for _, i := range indexes {
			doc, ok := byID[lookupID(responses[i])]
			if !ok {
				responses[i] = &TranscoderResponse{IsSkip: true}
				continue
			}
			// Append raw bytes, because marshalling would walk all of a large document.
			lookup := responses[i].LookupEvent
			event := append(bson.Raw(nil), lookup[:len(lookup)-1]...)
			event = bsoncore.AppendDocumentElement(event, "fullDocument", bsoncore.Document(doc))
			event = append(event, 0)
			binary.LittleEndian.PutUint32(event, uint32(len(event)))

			eventOpt := opts[i]
			eventOpt.lookedUp = true
			events, eventOpts, eventIndexes = append(events, event), append(eventOpts, eventOpt), append(eventIndexes, i)
		}

		looked, err := c.transcoder.TranscodeBatch(events, eventOpts)
		if err != nil {
			return 0, fmt.Errorf("transcoding looked-up documents: %w", err)
		}
		for j, i := range eventIndexes {
			responses[i] = looked[j]
		}
	}
	return min(maxLookups, max(1, maxLookupBytes/largest)), nil
}
