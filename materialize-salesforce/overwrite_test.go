package connector

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"testing"

	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

// lockParent makes Contact.Account a parent that can only be set on create.
func lockParent(t *testing.T, o *testOrg, tx *transactor) {
	b := tx.bindings[1]
	for i := range b.values {
		if f := &b.values[i].field; f.parentKey != "" {
			f.Createable, f.Updateable = true, false
			described := *f
			described.Type = "reference"
			b.fields[f.Name] = described
		}
	}
	send := tx.client.http.Transport
	tx.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != "PATCH" || !strings.Contains(req.URL.Path, "/Contact/") {
			return send.RoundTrip(req)
		}
		var results []string
		for _, raw := range readPatch(t, req) {
			var row record
			require.NoError(t, json.Unmarshal(raw, &row))
			old := o.records["Contact"][row[keyName].(string)]
			if old != nil && row["Account"] != nil && fmt.Sprint(old["Account"]) != fmt.Sprint(row["Account"]) {
				results = append(results, fmt.Sprintf(`{"id":%q,"success":false,"errors":[{"statusCode":"INVALID_FIELD_FOR_INSERT_UPDATE","fields":["AccountId"]}]}`, old["Id"]))
			} else {
				results = append(results, o.save("Contact", row))
			}
		}
		o.ops = append(o.ops, fmt.Sprintf("PATCH Contact %d", len(results)))
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
}

// newParentOrg has a contact under account p that can't move to another account.
func newParentOrg(t *testing.T, mode string) (*testOrg, *transactor) {
	o := newTestOrg(t, "DUPLICATE_VALUE")
	for _, key := range []string{"p", "q", "r"} {
		o.add("Account", key, key)
	}
	o.add("Contact", "c", "old")
	o.records["Contact"]["c"]["Account"] = map[string]any{keyName: "p"}
	tx := o.transactor(mode)
	lockParent(t, o, tx)
	o.ops = nil
	return o, tx
}

// The connector never deletes a record to create it again, even if a delete came first.
// Skipping the change is the way to get a stopped task going.
func TestNewParentIsRefused(t *testing.T) {
	moved := storeRequest(1, "c", canary("new")+`,"account":"q"`)
	for name, docs := range map[string][]pm.Request{
		"update":       {moved},
		"delete first": {storeRequest(1, "c", tombstone), moved},
	} {
		t.Run(name, func(t *testing.T) {
			logs := captureLogs(t)
			o, tx := newParentOrg(t, "fail")
			before := maps.Clone(o.records["Contact"]["c"])
			err := store(t.Context(), tx, docs...)
			require.ErrorContains(t, err, "The parent cannot change after creation. To continue, set rejected_records to skip")

			tx.bindings[1].resource.RejectedRecords = "skip"
			require.NoError(t, store(t.Context(), tx, docs...))
			require.Contains(t, logs.String(), "(1 in this transaction)")
			require.Contains(t, logs.String(), "The parent cannot change after creation")
			require.NotContains(t, logs.String(), "To continue")
			require.NotContains(t, fmt.Sprint(o.ops), "DELETE")
			require.Equal(t, before, o.records["Contact"]["c"])
		})
	}
}

// The byte limit can send two writes of one key in separate requests. If Salesforce
// refuses the second, the values of the first must stay.
func TestNewParentInLaterWrite(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			o, tx := newParentOrg(t, mode)
			id := o.records["Contact"]["c"]["Id"]
			tx.client.cfg.Advanced.MaxBatchBytes = 400
			first, name := strings.Repeat("x", 200), strings.Repeat("y", 200)
			err := store(t.Context(), tx, storeRequest(1, "c", tombstone),
				storeRequest(1, "c", canary(first)+`,"account":"p"`), storeRequest(1, "c", fmt.Sprintf(`"Name":%q,"account":"q"`, name)))
			if mode == "fail" {
				require.ErrorContains(t, err, "cannot change after creation")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, []string{"PATCH Contact 1", "PATCH Contact 1"}, o.ops)
			require.Equal(t, map[string]string{"c": first}, o.values("Contact"))
			require.Equal(t, id, o.records["Contact"]["c"]["Id"])
			require.Equal(t, map[string]any{keyName: "p"}, o.records["Contact"]["c"]["Account"])
		})
	}
}

// Amounts must not be stored in another currency than the collection says.
func TestCurrencyCodeNotWritable(t *testing.T) {
	code := field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, Updateable: true, DefaultedOnCreate: true}
	revenue := field{Name: "AnnualRevenue", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	other := field{Name: "Budget__c", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	readOnly := code
	readOnly.Createable, readOnly.Updateable = false, false
	for _, tc := range []struct {
		name     string
		fields   []field
		selected []string
		want     string
	}{
		{"another amount is not mapped", []field{code, revenue, other}, []string{"AnnualRevenue"}, "Project a compatible amount for Account.Budget__c"},
		{"no edit access", []field{readOnly, revenue}, []string{"AnnualRevenue"}, "edit access"},
		{"not visible", []field{revenue}, []string{"AnnualRevenue"}, "the integration user can see it"},
		{"no amount selected", []field{readOnly, revenue}, nil, ""},
		{"excluded on purpose", []field{code, revenue}, []string{"AnnualRevenue"}, ""},
		{"selected", []field{code, revenue}, []string{"AnnualRevenue", "CurrencyIsoCode"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := parseResource([]byte(accountConfig))
			require.NoError(t, err)
			obj := testObject("Account")
			obj.Fields = append(obj.Fields, tc.fields...)
			b, err := obj.bind(r)
			require.NoError(t, err)
			spec := testSpec()
			c := &spec.LinkedCollections[0]
			addProjection(c, "CurrencyIsoCode", "/code", "string")
			addProjection(c, "AnnualRevenue", "/amount", "number")
			sel := pf.FieldSelection{Keys: []string{keyName}, Document: "flow_document", Values: append([]string{"Name"}, tc.selected...)}
			err = b.selectFields(c, sel, nil)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "Account.CurrencyIsoCode")
			require.ErrorContains(t, err, "Account.AnnualRevenue")
			require.ErrorContains(t, err, tc.want)
		})
	}
}
