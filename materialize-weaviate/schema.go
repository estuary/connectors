package connector

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/weaviate/weaviate/entities/models"
)

// Weaviate lowercases the first letter of property names. Reject names which
// would be changed, rather than silently changing the source document.
var propertyNamePattern = regexp.MustCompile(`^[a-z_][A-Za-z0-9_]*$`)

type propertySchema struct {
	dataType   string
	properties map[string]*propertySchema
	items      *propertySchema
	dimensions int
}

func collectionSchema(collection pf.CollectionSpec, res resource) (*propertySchema, error) {
	var root map[string]any
	if err := json.Unmarshal(collection.GetReadSchemaJson(), &root); err != nil {
		return nil, fmt.Errorf("decoding source schema: %w", err)
	}
	schema, err := parseSchema(root, root, "", nil)
	if err != nil {
		return nil, err
	} else if schema.dataType != "object" {
		return nil, fmt.Errorf("source schema must describe an object")
	}
	if res.VectorField != "" {
		vector := schema.atPointer(res.VectorField)
		if vector == nil || (vector.dataType != "number[]" && vector.dataType != "int[]") {
			return nil, fmt.Errorf("vectorField %q must select an array of numbers in the source schema", res.VectorField)
		}
	}
	return schema, nil
}

func parseSchema(raw map[string]any, root map[string]any, path string, refs []string) (*propertySchema, error) {
	if ref, ok := raw["$ref"].(string); ok {
		if !strings.HasPrefix(ref, "#/") || slices.Contains(refs, ref) {
			return nil, fmt.Errorf("property %q has an external or recursive schema reference", path)
		}
		target, ok := pointerValue(root, strings.TrimPrefix(ref, "#")).(map[string]any)
		if !ok {
			return nil, fmt.Errorf("property %q has an unresolved schema reference", path)
		}
		resolved := maps.Clone(target)
		for k, v := range raw {
			if k != "$ref" {
				resolved[k] = v
			}
		}
		delete(resolved, "$ref")
		return parseSchema(resolved, root, path, append(slices.Clone(refs), ref))
	}
	for _, keyword := range []string{"allOf", "anyOf", "oneOf", "patternProperties"} {
		if _, ok := raw[keyword]; ok {
			return nil, fmt.Errorf("property %q uses unsupported schema keyword %q; declare a single type and explicit properties", path, keyword)
		}
	}

	var types []string
	switch value := raw["type"].(type) {
	case string:
		types = []string{value}
	case []any:
		for _, v := range value {
			if typ, ok := v.(string); ok {
				types = append(types, typ)
			}
		}
	}
	types = slices.DeleteFunc(types, func(t string) bool { return t == "null" })
	// A type of only "null" becomes a placeholder: Weaviate has no null data
	// type, so class() leaves it out, and value() drops its null values.
	if len(types) == 0 && raw["type"] != nil {
		return &propertySchema{dataType: "null"}, nil
	} else if len(types) != 1 {
		return nil, fmt.Errorf("property %q must declare a single non-null type", path)
	}

	out := &propertySchema{}
	switch types[0] {
	case "string":
		out.dataType = "text"
	case "integer":
		out.dataType = "int"
	case "number", "boolean":
		out.dataType = types[0]
	case "object":
		out.dataType = "object"
		out.properties = make(map[string]*propertySchema)
		properties, _ := raw["properties"].(map[string]any)
		for _, name := range slices.Sorted(maps.Keys(properties)) {
			if path == "" && name == "_meta" {
				continue
			}
			// Weaviate rejects id, _id and _additional as property names (its
			// reservedPropertyNames list). We refuse them at every level, including
			// nested ones, which is stricter than Weaviate.
			if !propertyNamePattern.MatchString(name) || name == "id" || name == "_id" || name == "_additional" {
				return nil, fmt.Errorf("invalid or reserved property name %q at %q", name, path)
			}
			child, ok := properties[name].(map[string]any)
			if !ok {
				return nil, fmt.Errorf("property %q must declare a schema", path+"/"+name)
			}
			parsed, err := parseSchema(child, root, path+"/"+name, refs)
			if err != nil {
				return nil, err
			}
			out.properties[name] = parsed
		}
		// Weaviate rejects an object or object[] property with no nested properties,
		// and fields typed only "null" do not count, since class() leaves them out.
		if path != "" && len(out.nestedProperties()) == 0 {
			return nil, fmt.Errorf("object property %q must declare non-null nested properties", path)
		}
	case "array":
		items, ok := raw["items"].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("array property %q must declare homogeneous items", path)
		}
		parsed, err := parseSchema(items, root, path+"/*", refs)
		if err != nil {
			return nil, err
		} else if parsed.dataType == "null" || strings.HasSuffix(parsed.dataType, "[]") {
			return nil, fmt.Errorf("array property %q has unsupported items", path)
		}
		out.dataType, out.items = parsed.dataType+"[]", parsed
		out.properties = parsed.properties
		// minItems == maxItems fixes the vector length (enforced by
		// checkVectorChange and binding.object).
		if minItems, ok := raw["minItems"].(float64); ok && minItems > 0 && raw["maxItems"] == minItems {
			out.dimensions = int(minItems)
		}
	default:
		return nil, fmt.Errorf("property %q has unsupported type %q", path, types[0])
	}
	return out, nil
}

func (s *propertySchema) nestedProperties() []*models.NestedProperty {
	var properties []*models.NestedProperty
	for _, name := range slices.Sorted(maps.Keys(s.properties)) {
		p := s.properties[name]
		if p.dataType != "null" {
			properties = append(properties, &models.NestedProperty{
				Name: name, DataType: []string{p.dataType}, NestedProperties: p.nestedProperties(),
			})
		}
	}
	return properties
}

// value checks a decoded document value against the schema and returns what
// is sent to Weaviate. Null object properties are left out of the result.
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

func (s *propertySchema) class(res resource) *models.Class {
	class := &models.Class{
		Class:             res.Collection,
		Vectorizer:        "none",
		VectorIndexType:   "hnsw",
		ReplicationConfig: &models.ReplicationConfig{Factor: 1},
	}
	if res.VectorField == "" {
		class.VectorIndexConfig = map[string]any{"skip": true}
	} else {
		class.VectorIndexConfig = map[string]any{"distance": "cosine"}
	}
	for _, p := range s.nestedProperties() {
		class.Properties = append(class.Properties, &models.Property{
			Name: p.Name, DataType: p.DataType, NestedProperties: p.NestedProperties,
		})
	}
	return class
}

func pointerTokens(pointer string) []string {
	if pointer == "" {
		return nil
	}
	tokens := strings.Split(pointer[1:], "/")
	for i, token := range tokens {
		tokens[i] = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
	}
	return tokens
}

func pointerValue(value any, pointer string) any {
	for _, token := range pointerTokens(pointer) {
		switch v := value.(type) {
		case map[string]any:
			value = v[token]
		case []any:
			index, err := strconv.Atoi(token)
			if err != nil || index < 0 || index >= len(v) || strconv.Itoa(index) != token {
				return nil
			}
			value = v[index]
		default:
			return nil
		}
	}
	return value
}

func (s *propertySchema) atPointer(pointer string) *propertySchema {
	for _, token := range pointerTokens(pointer) {
		if s == nil {
			return nil
		} else if s.items != nil {
			index, err := strconv.Atoi(token)
			if err != nil || index < 0 || strconv.Itoa(index) != token {
				return nil
			}
			s = s.items
		} else {
			s = s.properties[token]
		}
	}
	return s
}
