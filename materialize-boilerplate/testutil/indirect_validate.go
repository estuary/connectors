package testutil

import (
	"encoding/json"
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

// IndirectValidateReq rewrites a single-binding inline Validate request in place
// into indirect form and returns it. The binding's collection moves to
// LinkedCollections, and a second binding with resource config secondResource
// shares it, so a test can exercise several bindings of one linked collection.
func IndirectValidateReq(t *testing.T, req *pm.Request_Validate, secondResource json.RawMessage) *pm.Request_Validate {
	t.Helper()
	require.Len(t, req.Bindings, 1)

	var first = req.Bindings[0]
	var second = *first
	second.ResourceConfigJson = secondResource

	req.LinkedCollections = []pf.CollectionSpec{first.Collection}
	req.Bindings = append(req.Bindings, &second)
	for _, b := range req.Bindings {
		b.Collection = pf.CollectionSpec{}
		b.CollectionIndex = 0
	}
	return req
}
