package connector

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

// A delete checks the Deleted Field and nothing else, whatever its document holds.
func TestDeleteOnlyFlagsRecord(t *testing.T) {
	hook := captureEntries(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	tx := o.transactor("fail")
	docs := []pm.Request{storeRequest(0, "p", canary("p")), storeRequest(1, "c", canary("c")+`,"account":"p"`)}
	require.NoError(t, store(t.Context(), tx, docs...))
	parent, child := maps.Clone(o.records["Account"]["p"]), maps.Clone(o.records["Contact"]["c"])
	require.Equal(t, false, parent["Deleted__c"])

	o.ops = nil
	parent["Deleted__c"] = true
	for range 2 {
		require.NoError(t, store(t.Context(), tx, storeRequest(0, "gone", tombstone),
			storeRequest(0, "p", tombstone+`,"canary":"last"`)))
		require.Equal(t, parent, o.records["Account"]["p"])
		require.Equal(t, child, o.records["Contact"]["c"])
	}
	require.Equal(t, []string{"FLAG Account 2", "FLAG Account 2"}, o.ops)
	require.NotContains(t, o.records["Account"], "gone")
	requireUnmatched(t, hook.AllEntries(), 1, 1)

	// Any later write clears it and is otherwise a partial update.
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "p", `"Name":"back"`)))
	parent["Deleted__c"], parent["Name"] = false, "back"
	require.Equal(t, parent, o.records["Account"]["p"])
}

// The last change wins, wherever batch limits, transactions or a restart split the changes.
func TestLastChangeWins(t *testing.T) {
	first, second := strings.Repeat("x", 100), strings.Repeat("y", 100)
	write1 := storeRequest(0, "k", canary(first))
	write2 := storeRequest(0, "k", fmt.Sprintf(`"Name":%q`, second))
	gone := storeRequest(0, "k", tombstone)
	other := storeRequest(0, "l", canary("other"))
	for _, tc := range []struct {
		name string
		docs []pm.Request
		want record // nil if there is no record
	}{
		{"delete", []pm.Request{gone}, nil},
		{"write", []pm.Request{write1}, record{"Canary__c": first, "Deleted__c": false}},
		{"write, delete", []pm.Request{write1, gone}, record{"Canary__c": first, "Deleted__c": true}},
		{"delete, write", []pm.Request{gone, write1}, record{"Canary__c": first, "Deleted__c": false}},
		{"write, delete, write", []pm.Request{write1, gone, write2}, record{"Canary__c": first, "Name": second, "Deleted__c": false}},
		{"delete, write, delete", []pm.Request{gone, write1, gone, gone}, record{"Canary__c": first, "Deleted__c": true}},
		{"write, write, delete", []pm.Request{write1, write2, gone}, record{"Canary__c": first, "Name": second, "Deleted__c": true}},
		{"write, delete, write, delete", []pm.Request{write1, gone, write2, gone}, record{"Canary__c": first, "Name": second, "Deleted__c": true}},
	} {
		for _, split := range []string{"together", "one per batch", "bytes", "transactions"} {
			for _, exists := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/exists=%t", tc.name, split, exists), func(t *testing.T) {
					o := newTestOrg(t, "DUPLICATE_VALUE")
					tx := o.transactor("fail")
					want := maps.Clone(tc.want)
					if exists {
						o.add("Account", "k", "before")
						o.records["Account"]["k"]["Phone"] = "typed by a person"
						if want == nil {
							want = record{"Canary__c": "before", "Deleted__c": true}
						}
						want["Phone"] = "typed by a person"
					}
					rounds := [][]pm.Request{append(append([]pm.Request{}, tc.docs...), other)}
					switch split {
					case "one per batch":
						tx.client.cfg.Advanced.BatchSize = 1
					case "bytes":
						tx.client.cfg.Advanced.MaxBatchBytes = 280
					case "transactions":
						rounds = nil
						for _, doc := range tc.docs {
							rounds = append(rounds, []pm.Request{doc})
						}
					}
					for _, docs := range rounds {
						for range 2 { // the second time is a restart
							require.NoError(t, store(t.Context(), tx, docs...))
						}
					}
					got := maps.Clone(o.records["Account"]["k"])
					for _, name := range []string{"Id", keyName, "attributes"} {
						delete(got, name)
					}
					require.Equal(t, want, record(got))
				})
			}
		}
	}
}

// Deletes wait for a batch of their own, so they don't add a request each.
func TestFlagRequests(t *testing.T) {
	o := newTestOrg(t, "DUPLICATE_VALUE")
	var docs []pm.Request
	for i := range 450 {
		docs = append(docs, storeRequest(0, fmt.Sprintf("%03d", i), canary(fmt.Sprint(i))), storeRequest(0, fmt.Sprintf("%03d", i), tombstone))
	}
	docs = append(docs, storeRequest(0, "999", canary("last")))
	require.NoError(t, store(t.Context(), o.transactor("fail"), docs...))
	require.Equal(t, []string{"PATCH Account 200", "PATCH Account 1", "FLAG Account 200",
		"PATCH Account 200", "FLAG Account 200", "PATCH Account 50", "FLAG Account 50"}, o.ops)
	for key, rec := range o.records["Account"] {
		require.Equal(t, key != "999", rec["Deleted__c"], key)
	}
}

// Salesforce applied each write and delete, but the first answers were lost.
func TestFlagAfterLostAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := newTestOrg(t, "DUPLICATE_VALUE")
		tx := o.transactor("fail")
		calls := 0
		tx.client.http.Transport = func(send http.RoundTripper) roundTripFunc {
			return func(req *http.Request) (*http.Response, error) {
				res, err := send.RoundTrip(req)
				if req.Method == "PATCH" {
					if calls++; calls%2 == 1 {
						return nil, io.ErrUnexpectedEOF
					}
				}
				return res, err
			}
		}(tx.client.http.Transport)
		require.NoError(t, store(t.Context(), tx, storeRequest(0, "k", canary("k")), storeRequest(0, "k", tombstone)))
		require.Equal(t, []string{"PATCH Account 1", "PATCH Account 1", "FLAG Account 1", "FLAG Account 1"}, o.ops)
		require.Equal(t, true, o.records["Account"]["k"]["Deleted__c"])
	})
}

// A refused write must not take the delete that follows with it.
func TestDeleteAfterRefusedWrite(t *testing.T) {
	for name, bad := range map[string]string{"by Salesforce": canary("taken"), "by the connector": `"Name":5`} {
		for _, size := range []int{1, 200} {
			t.Run(fmt.Sprintf("%s/batch=%d", name, size), func(t *testing.T) {
				logs := captureLogs(t)
				o := newTestOrg(t, "DUPLICATE_VALUE")
				o.add("Account", "a", "a")
				o.add("Account", "z", "taken")
				tx := o.transactor("skip")
				tx.client.cfg.Advanced.BatchSize = size
				require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", bad), storeRequest(0, "a", tombstone), storeRequest(0, "b", canary("b"))))
				require.Equal(t, true, o.records["Account"]["a"]["Deleted__c"])
				require.Equal(t, "a", o.records["Account"]["a"]["Canary__c"])
				require.Contains(t, logs.String(), "Skipped rejected records for Account (1 in this transaction)")
			})
		}
	}
}

// A write waits for its unique value. A delete or write after it must stay last.
func TestHeldKeyDeleted(t *testing.T) {
	for _, back := range []bool{false, true} {
		for _, size := range []int{1, 200} {
			t.Run(fmt.Sprintf("back=%t/batch=%d", back, size), func(t *testing.T) {
				logs := captureLogs(t)
				o := newTestOrg(t, "DUPLICATE_VALUE")
				o.add("Account", "a", "before")
				o.add("Account", "z", "moved")
				tx := o.transactor("skip")
				tx.client.cfg.Advanced.BatchSize = size
				docs := []pm.Request{storeRequest(0, "a", canary("moved")), storeRequest(0, "a", tombstone)}
				if back {
					docs = append(docs, storeRequest(0, "a", `"Name":"back"`))
				}
				docs = append(docs, storeRequest(0, "b", canary("b")), storeRequest(0, "z", canary("next")))
				require.NoError(t, store(t.Context(), tx, docs...))
				require.Equal(t, map[string]string{"a": "moved", "b": "b", "z": "next"}, o.values("Account"))
				require.Equal(t, !back, o.records["Account"]["a"]["Deleted__c"])
				require.NotContains(t, logs.String(), "ejected")
			})
		}
	}
}

// A validation rule can refuse the checkbox itself.
func TestRefusedDelete(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		logs := captureLogs(t)
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, `[{"id":"001000000000001AAA","success":false,"errors":[{"statusCode":"FIELD_CUSTOM_VALIDATION_EXCEPTION","fields":["Deleted__c"]}]}]`)
		})
		flagDeletes(tx.bindings...)
		tx.bindings[0].resource.RejectedRecords = mode
		err := store(t.Context(), tx, storeRequest(0, "a", tombstone))
		const want = "Account.Deleted__c FIELD_CUSTOM_VALIDATION_EXCEPTION at document 1"
		if mode == "fail" {
			require.ErrorContains(t, err, want)
		} else {
			require.NoError(t, err)
			require.Contains(t, logs.String(), want)
		}
	}
}

func TestDeleteByID(t *testing.T) {
	hook := captureEntries(t)
	var sent []string
	tx := updateTransactor(t, "Id", "fail", func(req *http.Request) (*http.Response, error) {
		require.Equal(t, collectionsPath, req.URL.Path)
		require.Equal(t, "PATCH", req.Method)
		for _, raw := range readPatch(t, req) {
			sent = append(sent, string(raw))
		}
		if len(sent) == 1 {
			return reply(200, "["+success(1)+"]")
		}
		return reply(200, "["+success(1)+`,{"success":false,"errors":[{"statusCode":"ENTITY_IS_DELETED"}]}]`)
	})
	flagDeletes(tx.bindings...)
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "001000000000001", `"Name":"before"`),
		storeRequest(0, "001000000000001", tombstone), storeRequest(0, "001000000000002", tombstone)))
	require.Len(t, sent, 3)
	require.JSONEq(t, `{"attributes":{"type":"Account"},"id":"001000000000001","Name":"before","Deleted__c":false}`, sent[0])
	require.JSONEq(t, `{"attributes":{"type":"Account"},"id":"001000000000001","Deleted__c":true}`, sent[1])
	requireUnmatched(t, hook.AllEntries(), 1)
}

// Flow sorts 1 before 1.0 whatever their order in the source, so the older change can
// arrive last.
func TestMixedKeyForms(t *testing.T) {
	name, back := `"Name":"first"`, `"Name":"second"`
	number := []pm.Request{keyRequest(1, "1", back), keyRequest(1.0, "1.0", name)}
	id := []pm.Request{storeRequest(0, "001AbCdefGHIJKL", back), storeRequest(0, "001AbCdefGHIJKLIR5", name)}
	for _, mode := range []string{"fail", "skip"} {
		tx := testTransactor(t, func(*http.Request) (*http.Response, error) {
			return reply(200, "["+success(1)+"]")
		})
		b := tx.bindings[0]
		flagDeletes(b)
		b.key.Type, b.resource.RejectedRecords = "double", mode
		require.ErrorContains(t, store(t.Context(), tx, number...), "such as 1 and 1.0, at document 2")
		require.ErrorContains(t, store(t.Context(), tx, number[0], keyRequest(1.0, "1.0", tombstone)), "such as 1 and 1.0, at document 2")
		require.ErrorContains(t, store(t.Context(), tx, keyRequest(0.0, "0.0", name), keyRequest(0, "0", name)), "such as 1 and 1.0")
		for _, doc := range number {
			require.NoError(t, store(t.Context(), tx, doc, doc))
		}

		tx = updateTransactor(t, "Id", mode, func(*http.Request) (*http.Response, error) {
			return reply(200, `[{"id":"001AbCdefGHIJKLIR5","success":true,"errors":[]}]`)
		})
		err := store(t.Context(), tx, id...)
		require.ErrorContains(t, err, "15 and 18 characters at document 2")
		require.NotContains(t, err.Error(), "001Ab")
	}
}

// Validate, Apply and Open all check the checkbox before the task writes anything.
func TestDeletedField(t *testing.T) {
	for _, tc := range []struct {
		name       string
		field      field
		updateOnly bool
		want       string
	}{
		{"checkbox", field{Type: "boolean", Createable: true, Updateable: true}, false, ""},
		{"update only", field{Type: "boolean", Updateable: true}, true, ""},
		{"text", field{Type: "string", Createable: true, Updateable: true}, false, "Account.Gone__c cannot mark deleted records"},
		{"read-only", field{Type: "boolean", Createable: true}, false, "Account.Gone__c cannot mark deleted records"},
		{"not on create", field{Type: "boolean", Updateable: true}, false, "Account.Gone__c cannot mark deleted records"},
		{"formula", field{Type: "boolean", Createable: true, Updateable: true, Calculated: true}, false, "Account.Gone__c cannot mark deleted records"},
		{"missing", field{Name: "Other__c", Type: "boolean", Createable: true, Updateable: true}, false, "Account.Gone__c cannot mark deleted records"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.field.Name == "" {
				tc.field.Name = "Gone__c"
			}
			var calls []string
			d := metadataDriver(t, &calls, func(name string) object {
				obj := testObject(name)
				obj.Fields = append(obj.Fields, tc.field)
				return obj
			})
			spec := testSpec()
			spec.Bindings = spec.Bindings[:1]
			spec.Bindings[0].ResourceConfigJson = []byte(fmt.Sprintf(
				`{"object":"Account","external_id_field":"External_Key__c","update_only":%t,"delete_mode":"flag","deleted_field":"Gone__c"}`, tc.updateOnly))
			_, validateErr := d.Validate(t.Context(), validateRequest(spec))
			_, applyErr := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
			tx, _, _, openErr := d.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
			if tx != nil {
				tx.Destroy()
			}
			for _, err := range []error{validateErr, applyErr, openErr} {
				if tc.want == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.want)
				}
			}
		})
	}
}

// A collection field with the same name would overwrite the mark.
func TestDeletedFieldIsNotSelectable(t *testing.T) {
	r, err := parseResource(flagSpec().Bindings[0].ResourceConfigJson)
	require.NoError(t, err)
	b, err := testObject("Account").bind(r)
	require.NoError(t, err)
	spec := testSpec()
	c := &spec.LinkedCollections[0]
	addProjection(c, "Deleted__c", "/deleted", "boolean")
	out, err := b.constraints(c, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_FORBIDDEN, out["Deleted__c"][0].Type)
	sel := spec.Bindings[0].FieldSelection
	sel.Values = append(sel.Values, "Deleted__c")
	require.ErrorContains(t, b.selectFields(c, sel, nil), "The connector sets this checkbox")
}

// Without /_meta/op, a deleted document would look like any other write.
func TestFlagNeedsDeleteMarker(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec *pf.MaterializationSpec
		ptr  string
		want string
	}{
		{"flag", flagSpec(), "/_meta/op", ""},
		{"flag without it", flagSpec(), "", "has no /_meta/op in its schema, so the connector cannot tell which documents are deletions. Set 'delete_mode' to 'ignore' and remove 'deleted_field' for Account"},
		{"flag with another marker", flagSpec(), "/is_deleted", "has no /_meta/op"},
		{"ignore without it", testSpec(), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			d := metadataDriver(t, &calls, testObject)
			tc.spec.Bindings = tc.spec.Bindings[:1]
			c := &tc.spec.LinkedCollections[0]
			i := slices.IndexFunc(c.Projections, func(p pf.Projection) bool { return p.Ptr == "/_meta/op" })
			if tc.ptr == "" {
				c.Projections = slices.Delete(c.Projections, i, i+1)
			} else {
				c.Projections[i].Ptr = tc.ptr
			}
			_, validateErr := d.Validate(t.Context(), validateRequest(tc.spec))
			_, applyErr := d.Apply(t.Context(), &pm.Request_Apply{Materialization: tc.spec})
			tx, _, _, openErr := d.NewTransactor(t.Context(), openRequest(tc.spec), m.NewBindingEvents())
			if tx != nil {
				tx.Destroy()
			}
			for _, err := range []error{validateErr, applyErr, openErr} {
				if tc.want == "" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, tc.want)
				}
			}
		})
	}
}

// The task already writes the checkbox from the collection, so the two would conflict.
func TestDeletedFieldAlreadyFilled(t *testing.T) {
	for _, filled := range []bool{false, true} {
		t.Run(fmt.Sprint(filled), func(t *testing.T) {
			var calls []string
			d := metadataDriver(t, &calls, testObject)
			last, next := testSpec(), flagSpec()
			for _, spec := range []*pf.MaterializationSpec{last, next} {
				spec.Bindings = spec.Bindings[:1]
				addProjection(&spec.LinkedCollections[0], "Deleted__c", "/deleted", "boolean")
			}
			if filled {
				sel := &last.Bindings[0].FieldSelection
				sel.Values = append(sel.Values, "Deleted__c")
			}
			req := validateRequest(next)
			req.LastMaterialization = last
			_, err := d.Validate(t.Context(), req)
			if filled {
				require.ErrorContains(t, err, "your collection already fills Account.Deleted__c")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
