package main

import (
	"encoding/json"
	"fmt"
)

// declaresClusterTime reports whether a collection's write schema has a
// `_meta.source.clusterTime` property, and has it everywhere that it would
// otherwise reject one.
//
// Discovered schemas don't allow additional properties of `_meta.source`, so
// documents with a cluster time fail the validation of a collection that was
// discovered before the property existed. Those collections go without it until
// they are discovered again, instead of failing the capture.
func declaresClusterTime(writeSchema json.RawMessage) (bool, error) {
	var schema any
	if err := json.Unmarshal(writeSchema, &schema); err != nil {
		return false, fmt.Errorf("parsing schema: %w", err)
	}

	var declares, rejects bool
	walkSchema(schema, func(s map[string]any) {
		source, ok := lookupSchema(s, "properties", metaProperty, "properties", sourceProperty).(map[string]any)
		if !ok {
			return
		}
		if lookupSchema(source, "properties", clusterTimeProperty) != nil {
			declares = true
		} else if source["additionalProperties"] == false {
			rejects = true
		}
	})
	return declares && !rejects, nil
}

// walkSchema calls fn with every object nested within a JSON schema. Write
// schemas are bundled, so the discovered schema may be at any depth.
func walkSchema(node any, fn func(map[string]any)) {
	switch node := node.(type) {
	case map[string]any:
		fn(node)
		for _, child := range node {
			walkSchema(child, fn)
		}
	case []any:
		for _, child := range node {
			walkSchema(child, fn)
		}
	}
}

func lookupSchema(node any, path ...string) any {
	for _, key := range path {
		obj, ok := node.(map[string]any)
		if !ok {
			return nil
		}
		node = obj[key]
	}
	return node
}
