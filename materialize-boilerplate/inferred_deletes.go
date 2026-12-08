package boilerplate

import (
	"errors"
	"fmt"

	pf "github.com/estuary/flow/go/protocols/flow"
	log "github.com/sirupsen/logrus"
)

// ErrPublishedAtExcluded is the reason given when no selected field projects
// /_meta/uuid.
var ErrPublishedAtExcluded = errors.New("the binding excludes the flow_published_at field, which must be included to apply inferred deletes")

// ErrMetaOpExcluded is the reason given when no selected field projects
// /_meta/op.
var ErrMetaOpExcluded = errors.New("the binding excludes the _meta/op field, which must be included to apply inferred deletes as soft deletes")

// PublishedAtMismatch returns why a projection of /_meta/uuid cannot be
// compared as each document's publication time, or nil if it can. The error
// is a clause suited for an operator to act on.
func PublishedAtMismatch(p *pf.Projection) error {
	var s = p.Inference.String_
	if s == nil {
		return fmt.Errorf("field %q projects /_meta/uuid without a string type, where a date-time with uuid encoding is required", p.Field)
	}
	if s.Format != "date-time" || s.ContentEncoding != "uuid" {
		return fmt.Errorf("field %q projects /_meta/uuid with the unexpected format %q and content encoding %q, where a date-time with uuid encoding is required", p.Field, s.Format, s.ContentEncoding)
	}
	return nil
}

// MetaOpMismatch returns why a projection of /_meta/op cannot be set to 'd' to
// mark a document deleted, or nil if it can. Only a plain string maps to a
// text column, where other types map to a JSON, numeric, temporal or binary
// column, depending on the destination. The error is a clause suited for an
// operator to act on.
func MetaOpMismatch(p *pf.Projection) error {
	var types = getTypesWithoutNull(p.Inference.Types)
	if len(types) != 1 || types[0] != "string" {
		return fmt.Errorf(
			"field %q projects /_meta/op with the types %q, where a string is required",
			p.Field, types)
	}
	var s = p.Inference.String_
	if s != nil && (s.Format != "" || s.ContentEncoding != "") {
		return fmt.Errorf(
			"field %q projects /_meta/op with the unexpected format %q and content "+
				"encoding %q, where a plain string is required",
			p.Field, s.Format, s.ContentEncoding)
	}
	return nil
}

// LogInferredDeletes logs that inferred deletes were applied, with fields
// describing them. The count is reported as "deleted" when the rows were
// deleted, or as "softDeleted" when they were marked with _meta/op 'd'.
func LogInferredDeletes(fields map[string]any, count int64, hardDelete bool) {
	var countKey = "softDeleted"
	if hardDelete {
		countKey = "deleted"
	}
	log.WithFields(fields).WithField(countKey, count).Info("applied inferred deletes")
}
