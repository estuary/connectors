package connector

import (
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/estuary/connectors/go/retry"
)

// putRetry retries PUTs to the internal stage. A PUT run again writes the same
// file to the same name with OVERWRITE=TRUE, so ambiguous failures are retried
// too.
var putRetry = retry.Policy{
	Classify:       classifyPut,
	RetryAmbiguous: true,
	MaxAttempts:    4,
	InitialBackoff: time.Second,
	MaxBackoff:     4 * time.Second,
	Jitter:         0.5,
}

// classifyPut treats every failure as possibly applied, because the driver
// reports a failed upload only as a message.
func classifyPut(error) retry.Outcome {
	return retry.Ambiguous
}

// endpointConnectRetry retries logging in to Snowflake and reading
// TIMESTAMP_TYPE_MAPPING when a task starts during an outage. Both only read,
// so ambiguous failures are retried too.
var endpointConnectRetry = retry.Policy{
	Classify:       classifyEndpointConnect,
	RetryAmbiguous: true,
	MaxElapsed:     10 * time.Minute,
	InitialBackoff: 5 * time.Second,
	MaxBackoff:     time.Minute,
	Jitter:         0.5,
}

// endpointConnectTimeout bounds the driver's own retries of the login and of
// the query, so that each attempt of endpointConnectRetry ends promptly.
const endpointConnectTimeout = time.Minute

// classifyEndpointConnect retries failures to reach Snowflake. Everything
// Snowflake answers with, such as a rejected login, is Fatal.
func classifyEndpointConnect(err error) retry.Outcome {
	// The driver reports only by this message that it gave up retrying 5xx
	// and 429 responses.
	if strings.Contains(err.Error(), "Hanging?") {
		return retry.Retryable
	}
	return retry.Network(err)
}

// pipeVisibleRetry waits out the eventual consistency of CREATE PIPE.
var pipeVisibleRetry = retry.Policy{
	Classify:       classifyPipeVisible,
	MaxElapsed:     10 * time.Minute,
	InitialBackoff: 5 * time.Second,
	MaxBackoff:     5 * time.Second,
	Jitter:         0.5,
}

var errPipeNotVisible = errors.New("pipe does not exist yet")

func classifyPipeVisible(err error) retry.Outcome {
	if errors.Is(err, errPipeNotVisible) {
		return retry.Retryable
	}
	return retry.Fatal
}

// streamRetry retries Snowpipe Streaming requests that leave the same result
// when repeated: configuring the client, and opening or dropping a channel.
var streamRetry = retry.Policy{
	Classify:       classifyStream,
	RetryAmbiguous: true,
	MaxAttempts:    6,
	InitialBackoff: time.Second,
	MaxBackoff:     30 * time.Second,
	Jitter:         0.5,
}

// streamWriteRetry retries registering a blob only when Snowflake did not
// receive the request or refused it, since a repeat of one it acted on would
// register the blob twice.
var streamWriteRetry = retry.Policy{
	Classify:       classifyStream,
	MaxAttempts:    6,
	InitialBackoff: time.Second,
	MaxBackoff:     30 * time.Second,
	Jitter:         0.5,
}

// classifyStream classifies a failed Snowpipe Streaming request. Snowflake
// asks for a request that failed with status code 10 to be retried, but may
// have acted on part of it.
func classifyStream(err error) retry.Outcome {
	if resErr, ok := errors.AsType[*streamResponseError](err); ok {
		return retry.HTTPStatus(resErr.StatusCode)
	} else if errors.Is(err, ErrTemporary) {
		return retry.Ambiguous
	}
	return retry.Network(err)
}

// tokenPersistedRetry polls a Snowpipe Streaming channel until it has
// persisted the offset token of the last file registered to it. Polling only
// reads the channel's status, so ambiguous failures are retried too.
var tokenPersistedRetry = retry.Policy{
	Classify:       classifyTokenPersisted,
	RetryAmbiguous: true,
	MaxElapsed:     5 * time.Minute,
	InitialBackoff: 100 * time.Millisecond,
	MaxBackoff:     2 * time.Second,
	QuietRetries:   10,
}

var errTokenNotPersisted = errors.New("channel offset token not persisted yet")

func classifyTokenPersisted(err error) retry.Outcome {
	if errors.Is(err, errTokenNotPersisted) {
		return retry.Retryable
	}
	return classifyStream(err)
}

// streamV2CommitRetry polls Snowpipe Streaming channels until they commit the
// offset tokens a transaction awaits. Snowflake usually commits within a second
// of an append, so the first polls come quickly.
var streamV2CommitRetry = retry.Policy{
	Classify:       classifyStreamV2Commit,
	MaxElapsed:     10 * time.Minute,
	InitialBackoff: 100 * time.Millisecond,
	MaxBackoff:     2 * time.Second,
	QuietRetries:   10,
}

var errStreamV2NotCommitted = errors.New("offset tokens not committed yet")

func classifyStreamV2Commit(err error) retry.Outcome {
	if errors.Is(err, errStreamV2NotCommitted) {
		return retry.Retryable
	}
	return retry.Fatal
}

// streamV2Retry retries Snowpipe Streaming requests, ambiguous failures
// included. An append of rows or of a staged file presents the channel's
// continuation token, and Snowflake buffers a repeat of the same token and rows
// once. Every other request reads state, mints a credential, or opens or drops
// a channel, which a repeat does again to the same effect.
//
// Each attempt has its own deadline, because one append carries megabytes and
// may need all of it.
var streamV2Retry = retry.Policy{
	Classify:       classifyStreamV2,
	RetryAmbiguous: true,
	MaxAttempts:    6,
	InitialBackoff: time.Second,
	MaxBackoff:     30 * time.Second,
	Jitter:         0.5,
	AttemptTimeout: 2 * time.Minute,
}

// streamV2MaxRetryAfter caps the delay a Retry-After header can ask for.
const streamV2MaxRetryAfter = time.Minute

func classifyStreamV2(err error) retry.Outcome {
	if apiErr, ok := errors.AsType[*streamV2APIError](err); ok {
		return apiErr.outcome
	} else if _, ok := errors.AsType[*streamV2ReadError](err); ok {
		return retry.Ambiguous
	}
	return retry.Network(err)
}

// streamV2Outcome classifies a failed response under Snowflake's retry policy.
// A 408 refused the request. A 499 is a proxy's, which may have passed the
// request on. A 404 whose body is not one of the API's error responses came
// from a proxy that did not pass the request on.
//
// https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-error-handling#retry-policy
func streamV2Outcome(res *http.Response, body []byte) retry.Outcome {
	switch res.StatusCode {
	case http.StatusRequestTimeout:
		return retry.Retryable
	case 499:
		return retry.Ambiguous
	case http.StatusNotFound:
		var mediaType, _, _ = mime.ParseMediaType(res.Header.Get("Content-Type"))
		var e struct{ Code, Message string }
		if mediaType == "text/html" ||
			mediaType == "application/json" && json.Unmarshal(body, &e) == nil && e.Code == "" && e.Message == "" {
			return retry.Retryable
		}
		return retry.Fatal
	}
	return retry.HTTPStatus(res.StatusCode)
}
