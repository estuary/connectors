package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"syscall"
	"testing"

	"github.com/estuary/connectors/go/retry"
	"github.com/stretchr/testify/require"
)

func TestClassify(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want retry.Outcome
	}{
		{"rate limited", &responseError{status: http.StatusTooManyRequests}, retry.Retryable},
		{"bad gateway", fmt.Errorf("bulk: %w", &responseError{status: http.StatusBadGateway}), retry.Ambiguous},
		{"service unavailable", &responseError{status: http.StatusServiceUnavailable}, retry.Ambiguous},
		{"gateway timeout", &responseError{status: http.StatusGatewayTimeout}, retry.Ambiguous},
		{"internal server error", &responseError{status: http.StatusInternalServerError}, retry.Fatal},
		{"bad request", &responseError{status: http.StatusBadRequest}, retry.Fatal},
		{"transient bulk items", &bulkItemsError{count: 1, err: errors.New("(index) retry_on_primary_exception: r")}, retry.Retryable},
		{"connection refused", &transportError{&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}}, retry.Retryable},
		{"connection reset", &transportError{&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}, retry.Ambiguous},
		{"EOF", fmt.Errorf("bulk: %w", &transportError{io.EOF}), retry.Ambiguous},
		{"HTTP/2 stream error", &transportError{errors.New("stream error: stream ID 3; INTERNAL_ERROR")}, retry.Ambiguous},
		{"request deadline", &transportError{context.DeadlineExceeded}, retry.Ambiguous},
		{"context cancelled", &transportError{context.Canceled}, retry.Fatal},
		{"undecodable response", errors.New("failed to decode bulk response: unexpected EOF"), retry.Fatal},
		{"terminal bulk item", errors.New("(index) mapper_parsing_exception: r"), retry.Fatal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, classify(tt.err))
		})
	}
}

func TestClassifyTaskPoll(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want retry.Outcome
	}{
		{"task running", &taskRunningError{taskID: "node:1"}, retry.Retryable},
		{"gateway timeout", &responseError{status: http.StatusGatewayTimeout}, retry.Ambiguous},
		{"task not found", &responseError{status: http.StatusNotFound}, retry.Fatal},
		{"task failed", errors.New("inferred deletes task node:1 failed: {}"), retry.Fatal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, classifyTaskPoll(tt.err))
		})
	}
}

func TestErrorBodyMessage(t *testing.T) {
	for _, tt := range []struct {
		name string
		body string
		want string
	}{
		{
			name: "same root cause",
			body: `{"error":{"root_cause":[{"type":"security_exception","reason":"action [indices:admin/refresh] is unauthorized"}],"type":"security_exception","reason":"action [indices:admin/refresh] is unauthorized"},"status":403}`,
			want: "security_exception: action [indices:admin/refresh] is unauthorized",
		},
		{
			name: "different root cause",
			body: `{"error":{"root_cause":[{"type":"query_shard_exception","reason":"failed to create query"}],"type":"search_phase_execution_exception","reason":"all shards failed"},"status":400}`,
			want: "search_phase_execution_exception: all shards failed (root cause query_shard_exception: failed to create query)",
		},
		{
			name: "no root cause",
			body: `{"error":{"type":"resource_not_found_exception","reason":"task not found"},"status":404}`,
			want: "resource_not_found_exception: task not found",
		},
		{
			name: "error as a string",
			body: `{"error":"Not Found"}`,
			want: `{"error":"Not Found"}`,
		},
		{
			name: "not JSON",
			body: `<html>Bad Gateway</html>`,
			want: `<html>Bad Gateway</html>`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, errorBodyMessage([]byte(tt.body)))
		})
	}
}
