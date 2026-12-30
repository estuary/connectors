package connector

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type record map[string]any

// The packed values lose the distinction between a missing projection and
// an explicit null. Read the selected locations from the document instead.
func decodeDocument(raw json.RawMessage) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if dec.Decode(&doc) != nil || doc == nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected a JSON object as the root document")
	}
	return doc, nil
}

func lookup(doc any, ptr string) (any, bool) {
	for token := range strings.SplitSeq(strings.TrimPrefix(ptr, "/"), "/") {
		token = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
		switch node := doc.(type) {
		case map[string]any:
			var ok bool
			if doc, ok = node[token]; !ok {
				return nil, false
			}
		case []any:
			i, err := strconv.Atoi(token)
			if err != nil || i < 0 || i >= len(node) || strconv.Itoa(i) != token {
				return nil, false
			}
			doc = node[i]
		default:
			return nil, false
		}
	}
	return doc, true
}

func (f field) numberParent() bool {
	return f.parentKey != "" && f.Type == "double"
}

func (b *binding) checkParentKeys(doc map[string]any) error {
	for _, m := range b.values {
		f := m.field
		if !f.numberParent() {
			continue
		}
		v, _ := lookup(doc, m.ptr)
		if n, ok := v.(json.Number); ok && !roundTrips(n, true) {
			return fmt.Errorf("%s.%s.%s would lose precision in Salesforce. Use a Text External ID instead", b.resource.Object, f.RelationshipName, f.parentKey)
		}
	}
	return nil
}

// newRecord has only the match key.
func (b *binding) newRecord(key any) record {
	match := b.key.Name
	if match == "Id" {
		match = "id"
	}
	return record{
		"attributes": map[string]string{"type": b.resource.Object},
		match:        key,
	}
}

func (b *binding) convert(key any, doc map[string]any) (record, error) {
	rec := b.newRecord(key)
	if b.resource.DeletedField != "" {
		rec[b.resource.DeletedField] = false
	}
	for _, m := range b.values {
		v, present := lookup(doc, m.ptr)
		if !present || (v == nil && b.resource.NullValues == "keep") {
			continue
		}
		f := m.field
		value, err := f.convert(v)
		if err != nil {
			return nil, fmt.Errorf("%s.%s %w", b.resource.Object, f.Name, err)
		}
		if f.parentKey != "" && value != nil {
			rec[f.RelationshipName] = record{f.parentKey: value}
		} else {
			rec[f.Name] = value
		}
	}

	// Salesforce may convert amounts omitted from a currency change.
	if _, changing := rec["CurrencyIsoCode"]; changing {
		for _, f := range b.fields {
			if _, ok := rec[f.Name]; f.Type == "currency" && b.writable(f) && !ok {
				return nil, fmt.Errorf("%s.%s must be supplied with CurrencyIsoCode. Add a number to every document that has a code. A null works only with 'null_values' set to 'clear'", b.resource.Object, f.Name)
			}
		}
	}
	return rec, nil
}

var (
	recordID  = regexp.MustCompile(`^[A-Za-z0-9]{15}([A-Za-z0-9]{3})?$`)
	timestamp = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)
)

func validRecordID(id string) bool {
	if !recordID.MatchString(id) {
		return false
	}
	// Each suffix character encodes which letters in a group of five are uppercase.
	for i := range id[15:] {
		var mask int
		for j := range 5 {
			if c := id[5*i+j]; c >= 'A' && c <= 'Z' {
				mask |= 1 << j
			}
		}
		if id[15+i] != "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"[mask] {
			return false
		}
	}
	return true
}

func (f field) convert(v any) (any, error) {
	if v == nil {
		if f.Type == "boolean" {
			return nil, errors.New("cannot be null. Set the checkbox to true or false, or omit it")
		}
		if !f.Nillable {
			return nil, errors.New("REQUIRED_FIELD_MISSING: you cannot clear this field because it cannot be null")
		}
		return nil, nil
	}
	wrongType := func() error {
		return fmt.Errorf("INVALID_TYPE_ON_FIELD_IN_RECORD: expected a Salesforce %s", f.Type)
	}
	switch f.Type {
	case "boolean":
		if _, ok := v.(bool); !ok {
			return nil, wrongType()
		}
		return v, nil
	case "int", "long", "double", "currency", "percent":
		n, ok := v.(json.Number)
		if !ok {
			return nil, wrongType()
		}
		if !f.numberParent() && !roundTrips(n, false) {
			return nil, errors.New("would lose precision in Salesforce. Send a string and map it to a Text field")
		}
		// Salesforce drops the higher bits of a number that doesn't fit, and any
		// fraction. A real org stored 4294967303 as 7 without an error.
		if v, _ := n.Float64(); f.Type == "int" && (math.Trunc(v) != v || v < math.MinInt32 || v > math.MaxInt32) {
			return nil, errors.New("NUMBER_OUTSIDE_VALID_RANGE: expected a whole number from -2147483648 to 2147483647")
		} else if f.Type == "long" && (math.Trunc(v) != v || math.Abs(v) >= 1<<63) {
			return nil, errors.New("NUMBER_OUTSIDE_VALID_RANGE: expected a whole number that fits in 64 bits")
		}
		return n, nil
	}

	s, ok := v.(string)
	if !ok {
		return nil, wrongType()
	}
	switch f.Type {
	case "string", "textarea", "email", "phone", "url", "encryptedstring", "combobox", "picklist", "multipicklist":
	case "reference":
		if !validRecordID(s) {
			return nil, errors.New("MALFORMED_ID: use a 15- or 18-character Salesforce record ID with its original capitalization")
		}
	case "date":
		if _, err := time.Parse(time.DateOnly, s); err != nil {
			return nil, errors.New("expected a date in YYYY-MM-DD format")
		}
	case "datetime":
		t, err := time.Parse(time.RFC3339, s)
		if err != nil || !timestamp.MatchString(s) {
			return nil, errors.New("expected an RFC3339 timestamp with an offset")
		}
		return t.UTC().Format("2006-01-02T15:04:05.000Z"), nil
	case "time":
		t, err := time.Parse("15:04:05.999Z", s)
		if err != nil || len(s) < 9 || s[2] != ':' || strings.Contains(s, ",") {
			return nil, errors.New("expected a time in HH:MM:SS.sssZ format")
		}
		return t.Format("15:04:05.000Z"), nil
	default:
		return nil, wrongType()
	}
	return s, nil
}

var errNumberKey = errors.New("requires an integer from -9007199254740991 to 9007199254740991. Use a Text External ID for larger IDs")

// Bound the magnitude before expanding an exponent with big.Rat. The exact
// decimal must still be an integer, even if the double rounded to one.
func numberKey(value any) (int64, error) {
	n, ok := value.(json.Number)
	if !ok {
		return 0, errNumberKey
	}
	f, err := n.Float64()
	if err != nil || math.Abs(f) >= 1<<53 || math.Trunc(f) != f || !sameDecimal(n, f) {
		return 0, errNumberKey
	}
	return int64(f), nil
}

// Salesforce stores doubles. Compare the shortest round-trip decimal so
// values like 0.1 are accepted even though their binary expansion is inexact.
func roundTrips(n json.Number, parentKey bool) bool {
	f, err := n.Float64()
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return false
	}
	// Above the safe integer range the shortest decimal can hide rounding.
	// Compare the parent ID to the exact integer stored in the double.
	if parentKey && math.Abs(f) >= 1<<53 {
		r, ok := new(big.Rat).SetString(n.String())
		return ok && r.Cmp(new(big.Rat).SetFloat64(f)) == 0
	}
	return sameDecimal(n, f)
}

func sameDecimal(n json.Number, f float64) bool {
	if f == 0 {
		// ParseFloat also returns zero for a nonzero number that underflows.
		mantissa, _, _ := strings.Cut(strings.ToLower(n.String()), "e")
		return !strings.ContainsAny(mantissa, "123456789")
	}
	shortest := strconv.FormatFloat(f, 'g', -1, 64)
	if n.String() == shortest {
		return true
	}
	source, ok := new(big.Rat).SetString(n.String())
	dest, valid := new(big.Rat).SetString(shortest)
	return ok && valid && source.Cmp(dest) == 0
}
