package connector

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

const collectionsPath = apiPath + "/composite/sobjects"

type result struct {
	ID      string     `json:"id"`
	Success *bool      `json:"success"`
	Errors  []rowError `json:"errors"`
}

type rowError struct {
	Code    string   `json:"statusCode"`
	Fields  []string `json:"fields"`
	Message string   `json:"message"`
}

// Salesforce quotes the missing key in the message and leaves fields empty.
// Only a single selected parent mapping identifies the relationship unambiguously.
func (b *binding) missingParent(e rowError) string {
	if e.Code != "INVALID_FIELD" || e.Fields == nil || len(e.Fields) != 0 || !strings.HasPrefix(e.Message, "Foreign key external ID:") {
		return ""
	}
	var target string
	for _, m := range b.values {
		if m.field.parentKey == "" {
			continue
		}
		if target != "" {
			return b.resource.Object
		}
		target = b.resource.Object + "." + m.field.RelationshipName
	}
	return target
}

func (b *binding) createOnlyAdvice(e rowError) string {
	if e.Code != "INVALID_FIELD_FOR_INSERT_UPDATE" || len(e.Fields) == 0 {
		return ""
	}
	subject := "parent"
	for _, name := range e.Fields {
		if !slices.ContainsFunc(b.values, func(m mappedField) bool {
			return m.field.Name == name && m.field.Createable && !m.field.Updateable
		}) {
			return ""
		}
		if b.fields[name].Type != "reference" {
			subject = "field"
		}
	}
	return "The " + subject + " cannot change after creation" + b.skipAdvice()
}

// skipAdvice names the one way out that also works for a task that already stopped.
func (b *binding) skipAdvice() string {
	if b.resource.RejectedRecords == "skip" {
		return ""
	}
	return ". To continue, set rejected_records to skip. This leaves the record unchanged"
}

func (b *binding) noMatch(e rowError, r row, id string) bool {
	// A matched update returns its Id even if it fails, for example when it
	// refers to a deleted Account or an unknown owner (tested on a real org).
	// Only an unknown parent External ID omits it, reported as INVALID_FIELD.
	if !b.updateOnly(r) || id != "" {
		return false
	}
	if b.key.Name != "Id" {
		return e.Code == "NOT_FOUND" && len(e.Fields) == 0
	}
	gone := e.Code == "ENTITY_IS_DELETED" || e.Code == "INVALID_CROSS_REFERENCE_KEY"
	return gone && (len(e.Fields) == 0 || (len(e.Fields) == 1 && strings.EqualFold(e.Fields[0], "Id")))
}

func (b *binding) referenceError(e rowError, r row, id string) bool {
	switch e.Code {
	case "INVALID_CROSS_REFERENCE_KEY":
		// A missing target was already handled by noMatch.
		if id == "" {
			return true
		}
	case "ENTITY_IS_DELETED", crossReferenceAccess:
		if len(e.Fields) != 0 {
			return false
		}
	default:
		return false
	}
	for _, m := range b.values {
		f := m.field
		if (f.Type == "reference" && r.values[f.Name] != nil) || (f.parentKey != "" && r.values[f.RelationshipName] != nil) {
			return true
		}
	}
	return false
}

// Messages can quote the rejected value. Only report field names we saw in
// Describe and a status code. Salesforce may omit the affected fields.
func (b *binding) rejection(e rowError, r row, id string) rejection {
	if target := b.missingParent(e); target != "" {
		const advice = "Create the parent first or check its External ID"
		reason := target + " PARENT_NOT_FOUND"
		return rejection{
			skippable: true,
			fields:    target,
			warning:   reason + ". " + advice,
			err:       fmt.Errorf("%s at %s. %s", reason, r.position(), advice),
		}
	}

	var names []string
	for _, name := range e.Fields {
		if _, ok := b.fields[name]; ok {
			names = append(names, b.resource.Object+"."+name)
		}
	}
	if len(names) == 0 {
		names = append(names, b.resource.Object)
	}
	code := e.Code
	info, ok := errorCodes[code]
	if !ok {
		code = safeStatusCode(code)
		info.advice = "Look up this Salesforce error code. Check permissions and validation rules"
	} else if advice := b.createOnlyAdvice(e); advice != "" {
		info.skippable = true
		info.advice = advice
	} else if b.referenceError(e, r, id) {
		info.skippable = true
		info.advice = referenceAdvice
	}
	fields := strings.Join(names, ", ")
	return rejection{
		skippable: info.skippable,
		duplicate: code == "DUPLICATE_VALUE" || code == "DUPLICATES_DETECTED",
		fields:    fields,
		warning:   code + ". " + info.advice,
		err:       fmt.Errorf("%s %s at %s. %s", fields, code, r.position(), info.advice),
	}
}

// A delete never creates a record. Rows of the two kinds are never in one request.
func (b *binding) updateOnly(r row) bool {
	return b.resource.UpdateOnly || r.deleted
}

func (b *binding) send(ctx context.Context, c *client, budget *retryBudget, rows []row) ([]result, error) {
	var results []result
	var body bytes.Buffer
	body.WriteString(upsertPrefix)
	for i, r := range rows {
		if i != 0 {
			body.WriteByte(',')
		}
		body.Write(r.encoded)
	}
	body.WriteString(upsertSuffix)
	path := collectionsPath
	if b.key.Name != "Id" {
		path += "/" + b.resource.Object + "/" + b.key.Name
		if b.updateOnly(rows[0]) {
			// In a real org on v62.0, a missing key returned NOT_FOUND and created no record.
			path += "?updateOnly=true"
		}
	}
	err := c.authenticated(ctx, budget, http.MethodPatch, path, body.Bytes(), &results)
	return results, err
}

func (s *bindingStore) write(ctx context.Context, c *client, rows []row) error {
	// Keep each Id's owner across retries, so two documents in this batch cannot
	// claim the same record.
	ids := make(map[string]int)
	budget := newRetryBudget()
	return budget.retry(ctx, rowRetry, "writing "+s.resource.Object, func(ctx context.Context) error {
		results, err := s.send(ctx, c, budget, rows)
		if err != nil {
			return fmt.Errorf("writing %s: %w", s.resource.Object, err)
		}
		if err := s.checkResults(rows, results, ids); err != nil {
			return err
		}
		// A rejected row can precede successes in the same batch.
		for _, res := range results {
			if *res.Success {
				s.stored++
			}
		}

		// Collections returns one result per input, in request order. Once
		// the outcome is known, never include successes in the next request.
		var again []row
		var cause error
		for i, res := range results {
			r := rows[i]
			if *res.Success {
				continue
			}

			var permanent []rejection
			var transient error
			for _, e := range res.Errors {
				switch {
				case s.noMatch(e, r, res.ID):
					continue
				case e.Code == "UNABLE_TO_LOCK_ROW" || e.Code == "SERVER_UNAVAILABLE" || e.Code == "MAINTENANCE":
					transient = s.rejection(e, r, res.ID).err
				default:
					reason := s.rejection(e, r, res.ID)
					if !reason.skippable {
						return reason.err
					}
					permanent = append(permanent, reason)
				}
			}
			switch {
			case len(permanent) != 0:
				if s.holdRefused(r, permanent) {
					continue
				}
				if err := s.reject(permanent...); err != nil {
					return err
				}
			case transient != nil:
				cause = transient
				again = append(again, r)
			default:
				s.miss()
			}
		}
		if len(again) == 0 {
			return nil
		}
		rows = again
		return &transientRowError{cause}
	})
}

// The last three characters of an 18-character Id encode the case of the first 15.
func idKey(id string) string {
	if len(id) == 18 {
		return id[:15]
	}
	return id
}

func (s *bindingStore) checkResults(rows []row, results []result, ids map[string]int) error {
	if len(results) != len(rows) {
		return fmt.Errorf("Salesforce returned %d results for %d %s records", len(results), len(rows), s.resource.Object)
	}

	for i, res := range results {
		r := rows[i]
		if res.Success == nil || res.Errors == nil || *res.Success != (len(res.Errors) == 0) {
			return fmt.Errorf("invalid Salesforce result for %s at %s", s.resource.Object, r.position())
		}
		// A failed update can still identify the matched record.
		if *res.Success && res.ID == "" {
			return fmt.Errorf("missing Salesforce Id for %s at %s", s.resource.Object, r.position())
		}
		if res.ID != "" {
			id := idKey(res.ID)
			owner, seen := ids[id]
			if !validRecordID(res.ID) || (seen && owner != r.document) || (s.key.Name == "Id" && idKey(r.key) != id) {
				return fmt.Errorf("unexpected Salesforce Id for %s at %s", s.resource.Object, r.position())
			}
			ids[id] = r.document
		}
	}
	return nil
}
