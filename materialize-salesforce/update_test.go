package connector

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"

	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestUpdateOnlyPermissions(t *testing.T) {
	_, err := parseResource([]byte(`{"object":"Account","external_id_field":"Id"}`))
	require.ErrorContains(t, err, "update_only")
	for _, key := range []string{keyName, "Id"} {
		t.Run(key, func(t *testing.T) {
			r, err := parseResource([]byte(fmt.Sprintf(`{"object":"Account","external_id_field":%q,"update_only":true}`, key)))
			require.NoError(t, err)
			obj := testObject("Account")
			obj.Createable = false
			obj.Fields[0].Createable = false
			obj.Fields[1].Updateable = false // Name is required only on insert.
			obj.Fields[2].Createable = false
			b, err := obj.bind(r)
			require.NoError(t, err)
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			out, err := b.constraints(c, nil, nil, nil)
			require.NoError(t, err)
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, out["Name"][0].Type)
			require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, out["Signal__c"][0].Type)
			sel := spec.Bindings[0].FieldSelection
			sel.Values = []string{"Name"}
			require.ErrorContains(t, b.selectFields(c, sel, nil), "update_only")
			sel.Values = []string{"Signal__c"}
			require.NoError(t, b.selectFields(c, sel, nil))

			obj.Updateable = false
			_, err = obj.bind(r)
			require.ErrorContains(t, err, "update access")
		})
	}
}

func updateTransactor(t *testing.T, key, mode string, send roundTripFunc) *transactor {
	t.Helper()
	tx := testTransactor(t, send)
	obj := testObject("Account")
	r := tx.bindings[0].resource
	r.ExternalIDField, r.UpdateOnly, r.RejectedRecords = key, true, mode
	b, err := obj.bind(r)
	require.NoError(t, err)
	spec := testSpec()
	require.NoError(t, b.selectFields(&spec.LinkedCollections[0], spec.Bindings[0].FieldSelection, nil))
	tx.bindings[0] = b
	return tx
}

func TestUpdateOnlyMissing(t *testing.T) {
	const missing = `{"success":false,"errors":[{"statusCode":"NOT_FOUND","fields":[],"message":"private"}]}`
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				hook := captureEntries(t)
				var calls int
				tx := updateTransactor(t, keyName, mode, func(req *http.Request) (*http.Response, error) {
					require.Equal(t, collectionsPath+"/Account/"+keyName+"?updateOnly=true", req.URL.RequestURI())
					rows := readPatch(t, req)
					calls++
					switch calls {
					case 1:
						require.Len(t, rows, 3)
						require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"known","Signal__c":"LIVE"}`, string(rows[0]))
						return reply(200, "["+success(1)+","+missing+","+locked+"]")
					case 2:
						require.Len(t, rows, 1)
						require.Contains(t, string(rows[0]), "locked")
						return reply(200, "["+success(2)+"]")
					default:
						require.Len(t, rows, 1)
						return reply(200, "["+missing+"]")
					}
				})
				tx.client.cfg.Advanced.BatchSize = 3
				require.NoError(t, store(t.Context(), tx,
					storeRequest(0, "known", `"Signal__c":"LIVE"`),
					storeRequest(0, "private", `"Name":"first"`),
					storeRequest(0, "locked", `"Name":"retry"`),
					storeRequest(0, "other", `"Name":"last"`)))
				require.Equal(t, 3, calls)
				requireUnmatched(t, hook.AllEntries(), 2)
				require.NotContains(t, logs.String(), "rejected")
				require.NotContains(t, logs.String(), "private")
			})
		})
	}
	for _, update := range []bool{true, false} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			if update {
				return reply(200, "["+strings.Replace(missing, "[]", `["Name"]`, 1)+"]")
			}
			return reply(200, "["+missing+"]")
		})
		tx.bindings[0].resource.UpdateOnly = update
		tx.bindings[0].resource.RejectedRecords = "skip"
		require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, "key", `"Name":"x"`)), "NOT_FOUND")
	}
	tx := updateTransactor(t, keyName, "skip", func(req *http.Request) (*http.Response, error) {
		return reply(200, `[{"id":"001000000000001AAA","success":false,"errors":[{"statusCode":"NOT_FOUND","fields":[]}]}]`)
	})
	require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, "key", `"Name":"x"`)), "NOT_FOUND")
}

func TestUpdateByID(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			hook := captureEntries(t)
			var calls int
			tx := updateTransactor(t, "Id", mode, func(req *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, collectionsPath, req.URL.RequestURI())
				rows := readPatch(t, req)
				require.Len(t, rows, 3)
				require.JSONEq(t, `{"attributes":{"type":"Account"},"id":"001000000000001AAA","Name":"last","Canary__c":"first"}`, string(rows[0]))
				return reply(200, "["+success(1)+`,
					{"success":false,"errors":[{"statusCode":"INVALID_CROSS_REFERENCE_KEY","fields":[]}]},
					{"success":false,"errors":[{"statusCode":"ENTITY_IS_DELETED","fields":["Id"]}]}]`)
			})
			for range 2 {
				require.NoError(t, store(t.Context(), tx,
					storeRequest(0, "001000000000001AAA", `"Name":"first","canary":"first"`),
					storeRequest(0, "001000000000001AAA", `"Name":"last"`),
					storeRequest(0, "001000000000002", `"Name":"unknown"`),
					storeRequest(0, "001000000000003AAA", `"Name":"deleted"`)))
			}
			require.Equal(t, 2, calls)
			requireUnmatched(t, hook.AllEntries(), 2, 2)
			require.NotContains(t, logs.String(), "rejected")
			require.NotContains(t, logs.String(), "001000")
		})
	}
}

func TestInvalidID(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			tx := updateTransactor(t, "Id", mode, func(req *http.Request) (*http.Response, error) {
				t.Fatal("sent invalid Id")
				return nil, nil
			})
			flagDeletes(tx.bindings...)
			for _, key := range []string{"private", "00100000000000#", "0010000000000001", " 001000000000001",
				"001abCdefGHIJKLIR5", "001AbCdefGHIJKLIA5", "001AbCdefGHIJKLIRA", "001000000000001aaa"} {
				for _, values := range []string{`"Name":"secret"`, tombstone} {
					logs.Reset()
					err := store(t.Context(), tx, storeRequest(0, key, values))
					if mode == "fail" {
						require.ErrorContains(t, err, "MALFORMED_ID")
					} else {
						require.NoError(t, err)
						require.Contains(t, logs.String(), "MALFORMED_ID")
					}
					require.NotContains(t, fmt.Sprint(err)+logs.String(), key)
				}
			}
			err := store(t.Context(), tx, storeRequest(0, " ", tombstone))
			if mode == "skip" {
				require.NoError(t, err)
				require.Contains(t, logs.String(), "nonempty")
			} else {
				require.ErrorContains(t, err, "nonempty")
			}
		})
	}
	tx := updateTransactor(t, "Id", "skip", func(req *http.Request) (*http.Response, error) {
		return reply(200, "["+success(2)+","+success(1)+"]")
	})
	require.ErrorContains(t, store(t.Context(), tx,
		storeRequest(0, "001000000000001", `"Name":"first"`),
		storeRequest(0, "001000000000002", `"Name":"second"`)), "unexpected Salesforce Id")
}

func TestIDCase(t *testing.T) {
	tx := updateTransactor(t, "Id", "fail", func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		require.Len(t, rows, 2)
		require.Contains(t, string(rows[0]), `"Name":"last"`)
		require.Contains(t, string(rows[1]), `"Name":"distinct"`)
		return reply(200, `[{"id":"001AbCdefGHIJKLIR5","success":true,"errors":[]},
			{"id":"001abCdefGHIJKL","success":true,"errors":[]}]`)
	})
	require.NoError(t, store(t.Context(), tx,
		storeRequest(0, "001AbCdefGHIJKL", `"Name":"first"`),
		storeRequest(0, "001abCdefGHIJKLAR5", `"Name":"distinct"`),
		storeRequest(0, "001AbCdefGHIJKL", `"Name":"last"`)))
}

func TestReferenceRejections(t *testing.T) {
	const parent = `"parent":"001000000000009"`
	for _, key := range []string{"Id", keyName} {
		docs := []pm.Request{storeRequest(0, "001000000000001", `"Name":"ok"`), storeRequest(0, "001000000000002", parent)}
		var matched, missing string
		if key == "Id" {
			docs = append(docs, storeRequest(0, "001000000000003", parent), storeRequest(0, "001000000000004", parent))
			matched = `"id":"001000000000002AAA",`
			missing = `,{"success":false,"errors":[{"statusCode":"INVALID_CROSS_REFERENCE_KEY","fields":[]}]},
				{"success":false,"errors":[{"statusCode":"ENTITY_IS_DELETED","fields":[]}]}`
		}
		for _, code := range []string{"ENTITY_IS_DELETED", "INVALID_CROSS_REFERENCE_KEY", "INSUFFICIENT_ACCESS_ON_CROSS_REFERENCE_ENTITY"} {
			t.Run(key+"/"+code, func(t *testing.T) {
				logs := captureLogs(t)
				hook := captureEntries(t)
				tx := updateTransactor(t, key, "fail", func(req *http.Request) (*http.Response, error) {
					rows := readPatch(t, req)
					require.Len(t, rows, len(docs))
					require.Contains(t, string(rows[1]), "AccountId")
					return reply(200, fmt.Sprintf(`[%s,{%s"success":false,"errors":[{"statusCode":%q,"fields":[],"message":"private"}]}%s]`,
						success(1), matched, code, missing))
				})
				b := tx.bindings[0]
				ref := field{Name: "AccountId", Type: "reference", Updateable: true}
				b.fields[ref.Name] = ref
				b.values = append(b.values, mappedField{ptr: "/parent", field: ref})

				err := store(t.Context(), tx, docs...)
				require.ErrorContains(t, err, code)
				b.resource.RejectedRecords = "skip"
				require.NoError(t, store(t.Context(), tx, docs...))
				require.Contains(t, logs.String(), "(1 in this transaction)")
				if key == "Id" {
					requireUnmatched(t, hook.AllEntries(), 2)
				} else {
					requireUnmatched(t, hook.AllEntries())
				}
				for _, msg := range []string{err.Error(), logs.String()} {
					require.Contains(t, msg, code+" at document 2")
					require.Contains(t, msg, "parent and owner references")
					require.NotContains(t, msg, "private")
					require.NotContains(t, msg, "001000")
				}
			})
		}
	}
}

func TestReferenceErrorScope(t *testing.T) {
	for _, code := range []string{"ENTITY_IS_DELETED", "INSUFFICIENT_ACCESS_ON_CROSS_REFERENCE_ENTITY"} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, fmt.Sprintf(`[{"success":false,"errors":[{"statusCode":%q,"fields":[]}]}]`, code))
		})
		b := tx.bindings[0]
		b.resource.RejectedRecords = "skip"
		ref := field{Name: "ParentId", Type: "string", RelationshipName: "Parent", parentKey: keyName}
		b.values = append(b.values, mappedField{ptr: "/parent", field: ref})
		require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, "key", `"Name":"other"`)), code)
		require.NoError(t, store(t.Context(), tx, storeRequest(0, "key", `"parent":"bad"`)))
	}
}

func TestMatchedReferenceErrorScope(t *testing.T) {
	const id = "001000000000001AAA"
	for _, key := range []string{"Id", keyName} {
		for _, code := range []string{"ENTITY_IS_DELETED", "INVALID_CROSS_REFERENCE_KEY", crossReferenceAccess} {
			t.Run(key+"/"+code, func(t *testing.T) {
				tx := updateTransactor(t, key, "skip", func(req *http.Request) (*http.Response, error) {
					return reply(200, fmt.Sprintf(`[{"id":%q,"success":false,"errors":[{"statusCode":%q,"fields":[]}]}]`, id, code))
				})
				b := tx.bindings[0]
				b.values = append(b.values,
					mappedField{ptr: "/owner", field: field{Name: "OwnerId", Type: "reference", Nillable: true}},
					mappedField{ptr: "/parent", field: field{Name: "ParentId", Type: "string", RelationshipName: "Parent", parentKey: keyName, Nillable: true}})
				for _, values := range []string{`"Name":"other"`, `"owner":null`, `"parent":null`} {
					require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, id, values)), code)
				}
				require.NoError(t, store(t.Context(), tx, storeRequest(0, id, `"parent":"other"`)))
			})
		}
	}
}

func TestMalformedReferenceID(t *testing.T) {
	const bad = "001abCdefGHIJKLIR5"
	logs := captureLogs(t)
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		t.Fatal("sent malformed reference")
		return nil, nil
	})
	b := tx.bindings[0]
	b.values = append(b.values, mappedField{ptr: "/parent", field: field{Name: "ParentId", Type: "reference"}})
	doc := storeRequest(0, "key", `"parent":"`+bad+`"`)
	err := store(t.Context(), tx, doc)
	require.ErrorContains(t, err, "Account.ParentId MALFORMED_ID")
	require.NotContains(t, err.Error(), bad)
	b.resource.RejectedRecords = "skip"
	require.NoError(t, store(t.Context(), tx, doc))
	require.Contains(t, logs.String(), "Account.ParentId MALFORMED_ID")
	require.NotContains(t, logs.String(), bad)
}

func TestIDUpdateRejections(t *testing.T) {
	for _, tc := range []struct{ code, field string }{
		{"INVALID_ID_FIELD", "Id"},
		{"INVALID_CROSS_REFERENCE_KEY", "AccountId"},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.code+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				hook := captureEntries(t)
				tx := updateTransactor(t, "Id", mode, func(req *http.Request) (*http.Response, error) {
					require.Len(t, readPatch(t, req), 1)
					return reply(200, fmt.Sprintf(`[{"success":false,"errors":[{"statusCode":%q,"fields":[%q]}]}]`, tc.code, tc.field))
				})
				b := tx.bindings[0]
				ref := field{Name: "AccountId", RelationshipName: "Account", Type: "string", parentKey: keyName}
				b.fields[ref.Name] = ref
				b.values = append(b.values, mappedField{ptr: "/parent", field: ref})
				err := store(t.Context(), tx, storeRequest(0, "001000000000001", `"parent":"private"`))
				if mode == "fail" {
					require.ErrorContains(t, err, tc.code)
				} else {
					require.NoError(t, err)
					require.Contains(t, logs.String(), tc.code)
				}
				requireUnmatched(t, hook.AllEntries())
				require.NotContains(t, fmt.Sprint(err)+logs.String(), "private")
			})
		}
	}
}
