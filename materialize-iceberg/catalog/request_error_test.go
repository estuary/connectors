package catalog

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRefused(t *testing.T) {
	for code, want := range map[int]bool{400: true, 403: true, 404: true, 408: false, 429: false, 500: false, 503: false} {
		err := fmt.Errorf("wrapped: %w", &RequestError{StatusCode: code, msg: "refused"})
		require.Equal(t, want, Refused(err), code)
	}
	require.False(t, Refused(ErrAlreadyExists))
	require.False(t, Refused(fmt.Errorf("network")))
}
