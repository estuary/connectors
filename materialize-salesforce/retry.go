package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/estuary/connectors/go/retry"
)

var requestRetry = retry.Policy{
	Classify:       classify,
	RetryAmbiguous: true,
	MaxAttempts:    5,
	InitialBackoff: 2 * time.Second,
	MaxBackoff:     30 * time.Second,
	Jitter:         0.5,
}

// HTTP retries, row retries and session renewal share one attempt limit per
// setup request, write batch or lookup page. Grants and quota polls do not count.
type retryBudget struct {
	deadline      time.Time
	attempts      int
	renewed       bool
	polling       bool
	writeTimedOut bool
}

func newRetryBudget() *retryBudget {
	return &retryBudget{deadline: time.Now().Add(3 * time.Minute)}
}

func (b *retryBudget) exhausted() bool {
	return b.attempts >= requestRetry.MaxAttempts
}

func (b *retryBudget) excludeWait(start time.Time) {
	b.deadline = b.deadline.Add(time.Since(start))
}

func (b *retryBudget) retry(ctx context.Context, policy retry.Policy, operation string, fn func(context.Context) error) error {
	backoff := policy.InitialBackoff
	return policy.Do(ctx, operation, func(ctx context.Context) error {
		if time.Until(b.deadline) <= 0 {
			return retry.Permanent(context.DeadlineExceeded)
		}
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if b.exhausted() {
			return retry.Permanent(err)
		}
		// The policy draws jitter after the attempt. Reserve its upper bound.
		delay := min(time.Duration(float64(backoff)*(1+policy.Jitter)), policy.MaxBackoff)
		backoff = min(2*backoff, policy.MaxBackoff)
		if d, ok := errors.AsType[retry.Delayer](err); ok {
			delay = max(delay, d.RetryDelay())
		}
		if delay >= time.Until(b.deadline) {
			return retry.Permanent(err)
		}
		return err
	})
}

// The retry policy logs errors. Keep URLs, response bodies and transport
// messages out of the error, including when the connection fails.
type requestError struct {
	status  int
	codes   []string
	network retry.Outcome
}

var statusCode = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,79}$`)

func safeStatusCode(code string) string {
	// Uppercase record Ids can also match the status code format.
	if !statusCode.MatchString(code) || recordID.MatchString(code) {
		return "UNKNOWN_STATUS_CODE"
	}
	return code
}

func responseCodes(data []byte) []string {
	var response []struct {
		Code string `json:"errorCode"`
	}
	if json.Unmarshal(data, &response) != nil {
		return nil
	}
	var codes []string
	seen := make(map[string]bool)
	for _, item := range response {
		code := safeStatusCode(item.Code)
		if !seen[code] {
			seen[code] = true
			codes = append(codes, code)
		}
	}
	return codes
}

func (e *requestError) onlyCode(code string) bool {
	return len(e.codes) == 1 && e.codes[0] == code
}

type objectAccessError struct{ *requestError }

func (e *requestError) objectUnavailable() bool {
	return (e.status == http.StatusForbidden || e.status == http.StatusNotFound) &&
		!slices.Contains(e.codes, "REQUEST_LIMIT_EXCEEDED") && !slices.Contains(e.codes, "INVALID_SESSION_ID") &&
		!slices.Contains(e.codes, "API_DISABLED_FOR_ORG")
}

func (e *requestError) Error() string {
	if e.status == 0 {
		return "could not reach Salesforce. Check the hostname and TLS certificate"
	}
	msg := fmt.Sprintf("Salesforce returned HTTP %d", e.status)
	var details, unlisted []string
	for _, code := range e.codes {
		if info, ok := errorCodes[code]; ok {
			details = append(details, code+". "+info.advice)
		} else {
			unlisted = append(unlisted, safeStatusCode(code))
		}
	}
	switch {
	case e.status >= 300 && e.status < 400:
		msg += ". The connector does not follow redirects. Check my_domain and advanced.endpoint"
	case e.status == 413:
		msg += ". Reduce advanced.max_batch_bytes or advanced.batch_size"
	case e.status == 401:
		msg += ". Check your app credentials and integration user"
	case e.status == 403 && !e.onlyCode("REQUEST_LIMIT_EXCEEDED"):
		msg += ". Check the integration user's permissions"
	case len(details) == 0 && e.status == 400:
		msg += ". Check your field mappings, data types and Salesforce validation rules"
	case len(details) == 0:
		msg += ". Check your Salesforce endpoint and API access, then retry"
	}
	if len(unlisted) != 0 {
		details = append(details, strings.Join(unlisted, ", ")+". Look up the error code in the Salesforce documentation")
	}
	if len(details) != 0 {
		return msg + ". " + strings.Join(details, ". ")
	}
	return msg
}

func classify(err error) retry.Outcome {
	if errors.Is(err, context.DeadlineExceeded) {
		return retry.Ambiguous
	}
	if e, ok := errors.AsType[*requestError](err); ok {
		switch e.status {
		case 0:
			return e.network
		case 429, 500, 502, 503, 504:
			return retry.HTTPStatus(e.status)
		}
	}
	return retry.Fatal
}

// HTTP attempts already have their own deadlines and retry policy. A
// successful HTTP response can leave just a subset of rows to retry.
var rowRetry = func() retry.Policy {
	p := requestRetry
	p.RetryAmbiguous = false
	p.Classify = func(err error) retry.Outcome {
		if _, ok := errors.AsType[*transientRowError](err); ok {
			return retry.Retryable
		}
		return retry.Fatal
	}
	return p
}()

type transientRowError struct{ error }

const (
	crossReferenceAccess = "INSUFFICIENT_ACCESS_ON_CROSS_REFERENCE_ENTITY"
	referenceAdvice      = "Check the parent and owner references in the row. Verify that the referenced record exists and is visible"
)

// Only known data errors are eligible for rejected_records=skip.
var errorCodes = map[string]struct {
	skippable bool
	advice    string
}{
	"DUPLICATE_VALUE":                         {true, "Check unique fields for duplicate values. The existing record may be hidden from the integration user"},
	"DUPLICATES_DETECTED":                     {true, "Check Salesforce duplicate rules and existing records"},
	"ENTITY_IS_LOCKED":                        {true, "Unlock the record in Salesforce"},
	"FIELD_CUSTOM_VALIDATION_EXCEPTION":       {true, "Check the Salesforce validation rules for this object"},
	"FIELD_FILTER_VALIDATION_EXCEPTION":       {true, "Check the lookup filter and referenced record"},
	"FIELD_INTEGRITY_EXCEPTION":               {true, "Check that dates are between 1700 and 4000, each parent Id is for the expected object, and the currency matches related records such as line items and price book entries"},
	"CANNOT_UPDATE_CONVERTED_LEAD":            {true, "Update the resulting contact or account instead of the converted lead"},
	"INACTIVE_OWNER_OR_USER":                  {true, "Choose an active owner or user"},
	"CANNOT_INSERT_UPDATE_ACTIVATE_ENTITY":    {false, "Ask your Salesforce administrator to check the failing Apex trigger"},
	"CANNOT_EXECUTE_FLOW_TRIGGER":             {false, "Ask your Salesforce administrator to check the failing flow"},
	"STORAGE_LIMIT_EXCEEDED":                  {false, "Free up Salesforce storage or increase your org's storage limit"},
	"INVALID_CROSS_REFERENCE_KEY":             {false, "Check the Salesforce record Id and the integration user's access"},
	crossReferenceAccess:                      {false, "Check the integration user's access to the referenced record"},
	"INVALID_ID_FIELD":                        {true, "Use a Salesforce Id for the selected object"},
	"NOT_FOUND":                               {false, "Check that the Salesforce object or record exists and the integration user can access it"},
	"INVALID_EMAIL_ADDRESS":                   {true, "Supply a valid email address"},
	"INVALID_TYPE_ON_FIELD_IN_RECORD":         {true, "Check that your values match the Salesforce field types"},
	"INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST": {true, "Use an allowed picklist API value for this record type"},
	"MALFORMED_ID":                            {true, "Use a 15- or 18-character Salesforce record ID with its original capitalization"},
	"NUMBER_OUTSIDE_VALID_RANGE":              {true, "Check the numeric field's range and scale"},
	"REQUIRED_FIELD_MISSING":                  {true, "Supply all required fields"},
	"STRING_TOO_LONG":                         {true, "Shorten the supplied text or increase the Salesforce field length"},
	"INVALID_FIELD":                           {false, "Check the selected field API names and write permissions"},
	"INVALID_FIELD_FOR_INSERT_UPDATE":         {false, "Check the selected field API names and write permissions"},
	"JSON_PARSER_ERROR":                       {false, "Check that your values match the Salesforce field types"},
	"DUPLICATE_EXTERNAL_ID":                   {false, "Select a unique External ID field"},
	"ENTITY_IS_DELETED":                       {false, "Check that the record is active in Salesforce"},
	"INSUFFICIENT_ACCESS_OR_READONLY":         {false, "Check the integration user's write permissions and access to the record"},
	"INSUFFICIENT_ACCESS":                     {false, "Check the integration user's permissions"},
	"API_DISABLED_FOR_ORG":                    {false, "Check that the integration user and your Salesforce org have API access"},
	"INVALID_SESSION_ID":                      {false, "Check your app credentials and integration user"},
	"REQUEST_LIMIT_EXCEEDED":                  {false, "Check the daily API allocation for your Salesforce org"},
	"UNABLE_TO_LOCK_ROW":                      {false, "Check for other writers updating this record"},
	"SERVER_UNAVAILABLE":                      {false, "Check Salesforce availability and retry"},
	"MAINTENANCE":                             {false, "Retry after Salesforce maintenance ends"},
}
