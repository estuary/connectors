package connector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func linkContacts(tx *transactor) {
	b := tx.bindings[1]
	b.resource.Object = "Contact"
	b.values = append(b.values, mappedField{ptr: "/account", field: field{
		Name: "AccountId", Type: "string", RelationshipName: "Account", ReferenceTo: []string{"Account"}, parentKey: keyName,
		Createable: true, Updateable: true, Nillable: true,
	}})
}

func patchObject(t *testing.T, req *http.Request) string {
	t.Helper()
	switch req.URL.Path {
	case collectionsPath + "/Account/" + keyName:
		return "Account"
	case collectionsPath + "/Contact/" + keyName:
		return "Contact"
	default:
		t.Fatal("unexpected write route")
		return ""
	}
}

func TestParentsBeforeChildren(t *testing.T) {
	var writes []string
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		object := patchObject(t, req)
		var results []string
		for i, raw := range rows {
			var rec record
			require.NoError(t, json.Unmarshal(raw, &rec))
			if object == "Contact" {
				require.NotNil(t, rec["Account"])
			}
			results = append(results, success(i))
		}
		writes = append(writes, fmt.Sprintf("%s %d", object, len(rows)))
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	linkContacts(tx)
	tx.client.cfg.Advanced.BatchSize = 5
	var docs []pm.Request
	for i := range 3 {
		docs = append(docs, storeRequest(0, fmt.Sprint(i), `"Name":"new"`))
	}
	for i := range 6 {
		docs = append(docs, storeRequest(1, fmt.Sprint(i), fmt.Sprintf(`"account":"%d"`, i/2)))
	}
	require.NoError(t, store(t.Context(), tx, docs...))
	require.Equal(t, []string{"Account 3", "Contact 5", "Contact 1"}, writes)
}
