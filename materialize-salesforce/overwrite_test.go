package connector

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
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

// Amounts must not be stored in another currency than the collection says. The check uses
// the fields Flow selected, at publication (Apply) and at every start (Open).
func TestAmountsNeedCurrencyCode(t *testing.T) {
	code := field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, Updateable: true, DefaultedOnCreate: true}
	createOnly := code
	createOnly.Updateable = false
	readOnly := createOnly
	readOnly.Createable = false
	revenue := field{Name: "AnnualRevenue", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	required := revenue
	required.Nillable = false
	budget := revenue
	budget.Name = "Budget__c"
	unmapped := revenue
	unmapped.Name = "Unmapped__c"
	const twoWaysOut = "Select CurrencyIsoCode with fields.include, or set 'allow_missing_currency' to true"
	amount := []string{"AnnualRevenue"}
	for _, tc := range []struct {
		name     string
		fields   []field
		selected []string
		want     string
	}{
		{"code not selected", []field{code, revenue}, amount, twoWaysOut},
		{"required amount", []field{code, required}, amount, twoWaysOut},
		{"code selected as another field only", []field{code, revenue, {Name: "Source_Currency__c", Type: "string", Createable: true, Updateable: true, Nillable: true}}, []string{"AnnualRevenue", "Source_Currency__c"}, twoWaysOut},
		{"one of two amounts", []field{code, revenue, budget}, amount, "Select CurrencyIsoCode and Budget__c with fields.include, or set 'allow_missing_currency' to true"},
		{"create-only code, two amounts", []field{createOnly, revenue, budget}, amount, "To create records in the right currency, select CurrencyIsoCode and Budget__c with fields.include"},
		{"create-only code", []field{createOnly, revenue}, amount, "exclude CurrencyIsoCode with fields.exclude"},
		{"another amount is not mapped", []field{code, revenue, unmapped}, amount, "Project a compatible amount for Account.Unmapped__c"},
		{"no edit access", []field{readOnly, revenue}, amount, "edit access"},
		{"not visible", []field{revenue}, amount, "the integration user can see it"},
		{"no amount selected", []field{code, revenue}, nil, ""},
		{"code selected", []field{code, revenue}, []string{"AnnualRevenue", "CurrencyIsoCode"}, ""},
		{"code selected without another amount", []field{code, revenue, budget}, []string{"AnnualRevenue", "CurrencyIsoCode"}, "select Account.Budget__c along with CurrencyIsoCode"},
	} {
		for _, settings := range []string{"", `,"update_only":true`, `,"allow_missing_currency":true`, `,"update_only":true,"allow_missing_currency":true`} {
			t.Run(tc.name+settings, func(t *testing.T) {
				account := testObject("Account")
				account.Fields = append(account.Fields, tc.fields...)
				d := republishDriver(t, account, false)
				spec, last := testSpec(), testSpec()
				c := &spec.LinkedCollections[0]
				for name, ptr := range map[string]string{"CurrencyIsoCode": "/CurrencyIsoCode", "Source_Currency__c": "/CurrencyIsoCode"} {
					addProjection(c, name, ptr, "string")
				}
				addProjection(c, "AnnualRevenue", "/amount", "number")
				addProjection(c, "Budget__c", "/budget", "number")
				spec.Bindings[0].ResourceConfigJson = json.RawMessage(strings.TrimSuffix(accountConfig, "}") + settings + "}")
				spec.Bindings[0].FieldSelection.Values = append(tc.selected[:len(tc.selected):len(tc.selected)], "Name")
				slices.Sort(spec.Bindings[0].FieldSelection.Values)

				want := tc.want
				updateOnly, allowed := strings.Contains(settings, "update_only"), strings.Contains(settings, "allow_missing_currency")
				outcome := "new records get the integration user's default currency and existing records keep theirs"
				if updateOnly {
					outcome = "records keep the currency they have"
					if tc.name == "create-only code, two amounts" {
						want = "exclude CurrencyIsoCode with fields.exclude"
					}
				}
				if tc.name == "create-only code" && !updateOnly {
					want = "To create records in the right currency, select CurrencyIsoCode with fields.include, but the task then stops at records that already exist"
				}

				// The last specification has no code yet, as when a source starts to send it.
				_, applied := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec, LastMaterialization: last, Version: "1"})
				_, _, _, opened := d.NewTransactor(t.Context(), pm.Request_Open{Materialization: spec, Version: "1", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}, nil)
				for _, err := range []error{applied, opened} {
					if want == "" || allowed && !strings.HasPrefix(want, "select") {
						require.NoError(t, err)
						continue
					}
					if !strings.HasPrefix(want, "select") {
						require.ErrorContains(t, err, "Account.AnnualRevenue")
					}
					require.ErrorContains(t, err, "CurrencyIsoCode")
					require.ErrorContains(t, err, "'allow_missing_currency' to true")
					require.ErrorContains(t, err, outcome)
					require.ErrorContains(t, err, want)
				}
			})
		}
	}

	t.Run("the source has no code", func(t *testing.T) {
		account := testObject("Account")
		account.Fields = append(account.Fields, code, revenue)
		spec := testSpec()
		addProjection(&spec.LinkedCollections[0], "AnnualRevenue", "/amount", "number")
		spec.Bindings[0].FieldSelection.Values = []string{"AnnualRevenue", "Name"}
		_, err := republishDriver(t, account, false).Apply(t.Context(), &pm.Request_Apply{Materialization: spec, Version: "1"})
		require.NoError(t, err)
	})
}

// A task runs without a code in its source. Later the source sends one, and Flow doesn't
// select it, because recommended is false.
func TestCurrencyCodeArrivesLater(t *testing.T) {
	account := testObject("Account")
	account.Fields = append(account.Fields,
		field{Name: "CurrencyIsoCode", Type: "picklist", Createable: true, Updateable: true, DefaultedOnCreate: true},
		field{Name: "AnnualRevenue", Type: "currency", Createable: true, Updateable: true, Nillable: true})
	d := republishDriver(t, account, false)
	published := func(code, setting bool, backfill uint32) *pf.MaterializationSpec {
		spec := testSpec()
		addProjection(&spec.LinkedCollections[0], "AnnualRevenue", "/amount", "number")
		if code {
			addProjection(&spec.LinkedCollections[0], "CurrencyIsoCode", "/CurrencyIsoCode", "string")
		}
		if setting {
			spec.Bindings[0].ResourceConfigJson = json.RawMessage(strings.TrimSuffix(accountConfig, "}") + `,"allow_missing_currency":true}`)
		}
		spec.Bindings[0].Backfill = backfill
		spec.Bindings[0].FieldSelection.Values = []string{"AnnualRevenue", "Name"}
		return spec
	}
	start := func(spec, last *pf.MaterializationSpec) error {
		_, err := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec, LastMaterialization: last, Version: "1"})
		_, _, _, opened := d.NewTransactor(t.Context(), pm.Request_Open{Materialization: spec, Version: "1", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}, nil)
		require.Equal(t, err == nil, opened == nil, "a restart must agree with the publication")
		return err
	}
	for _, setting := range []bool{false, true} {
		before := published(false, setting, 0)
		require.NoError(t, start(before, nil))
		require.NoError(t, start(before, before), "republish without a change")
		for _, backfill := range []uint32{0, 1} {
			after := published(true, setting, backfill)
			for _, name := range []string{"CurrencyIsoCode", "AnnualRevenue"} {
				require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, validateAccount(t, d, after, before)[name].Type)
			}
			for _, last := range []*pf.MaterializationSpec{before, after} {
				if err := start(after, last); setting {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "Account.AnnualRevenue is selected without its currency code")
				}
			}
		}
	}
	// Turning the setting on gets the stopped task going.
	require.NoError(t, start(published(true, true, 0), published(true, false, 0)))
}

// The code was selected, but can't be written any more. Flow keeps it selected, so the
// setting works only if the code is also excluded. The error must say both.
func TestSelectedCurrencyCodeLost(t *testing.T) {
	account := testObject("Account")
	account.Fields = append(account.Fields, field{Name: "AnnualRevenue", Type: "currency", Createable: true, Updateable: true, Nillable: true})
	d := republishDriver(t, account, false)
	published := func(setting string, values ...string) *pf.MaterializationSpec {
		spec := testSpec()
		addProjection(&spec.LinkedCollections[0], "AnnualRevenue", "/amount", "number")
		addProjection(&spec.LinkedCollections[0], "CurrencyIsoCode", "/CurrencyIsoCode", "string")
		spec.Bindings[0].ResourceConfigJson = json.RawMessage(strings.TrimSuffix(accountConfig, "}") + setting + "}")
		spec.Bindings[0].FieldSelection.Values = append(values, "Name")
		return spec
	}
	last := published("", "AnnualRevenue", "CurrencyIsoCode")
	apply := func(spec *pf.MaterializationSpec) error {
		_, err := d.Apply(t.Context(), &pm.Request_Apply{Materialization: spec, LastMaterialization: last, Version: "1"})
		return err
	}
	for _, setting := range []string{"", `,"allow_missing_currency":true`} {
		err := apply(published(setting, "AnnualRevenue", "CurrencyIsoCode"))
		require.ErrorContains(t, err, "cannot write Account.CurrencyIsoCode")
		require.ErrorContains(t, err, "Account.AnnualRevenue")
		require.ErrorContains(t, err, "exclude CurrencyIsoCode with fields.exclude")
		require.ErrorContains(t, err, "'allow_missing_currency' to true")
		require.ErrorContains(t, err, "default currency")
	}
	require.NoError(t, apply(published(`,"allow_missing_currency":true`, "AnnualRevenue")))
	require.NoError(t, apply(published("")), "both the code and the amounts excluded")
}

// The code of a line item can't be written by anyone, and it follows the parent record.
func TestLineItemCurrency(t *testing.T) {
	price := field{Name: "UnitPrice", Type: "currency", Createable: true, Updateable: true}
	for _, object := range []string{"OpportunityLineItem", "QuoteLineItem", "OrderItem"} {
		b := &binding{resource: resource{Object: object}, values: []mappedField{{field: price}},
			fields: map[string]field{"CurrencyIsoCode": {Name: "CurrencyIsoCode", Type: "picklist"}, "UnitPrice": price}}
		constraints := map[string][]*pm.Response_Validated_Constraint{"CurrencyIsoCode": {{Type: pm.Response_Validated_Constraint_FIELD_FORBIDDEN, Reason: "Check the integration user's edit access to it"}}}
		err := b.checkCurrency(constraints, map[string]bool{"UnitPrice": true})
		require.ErrorContains(t, err, object+".UnitPrice")
		require.ErrorContains(t, err, "'allow_missing_currency' to true")
		require.ErrorContains(t, err, "line items use the currency of their opportunity, quote or order")
		require.NotContains(t, err.Error(), "edit access")
		require.NotContains(t, err.Error(), "default currency")
	}
}

// Salesforce refuses an update with a create-only currency code even if the code is the
// same. That is a setup problem of every update, so skip mode must stop too.
func TestCreateOnlyCurrencyAdvice(t *testing.T) {
	fields := map[string]field{
		"CurrencyIsoCode": {Name: "CurrencyIsoCode", Type: "picklist", Createable: true},
		"Pricebook2Id":    {Name: "Pricebook2Id", Type: "reference", Createable: true},
		"Product2Id":      {Name: "Product2Id", Type: "reference", Createable: true},
		"UnitPrice":       {Name: "UnitPrice", Type: "currency", Createable: true, Updateable: true},
	}
	const setup = "set 'update_only' and 'allow_missing_currency' to true and exclude CurrencyIsoCode, Pricebook2Id and Product2Id with fields.exclude. Existing records keep the currency they have"
	const generic = "Check the selected field API names and write permissions"
	for _, mode := range []string{"fail", "skip"} {
		b := &binding{resource: resource{Object: "PricebookEntry", RejectedRecords: mode}, fields: fields}
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			b.values = append(b.values, mappedField{field: fields[name]})
		}
		for _, tc := range []struct {
			named []string
			also  string
		}{
			{[]string{"CurrencyIsoCode"}, ""},
			{[]string{"CurrencyIsoCode", "UnitPrice"}, generic},
			{[]string{"UnitPrice", "CurrencyIsoCode"}, generic},
			{[]string{"CurrencyIsoCode", "private"}, generic},
			{[]string{"Product2Id", "CurrencyIsoCode"}, "The parent cannot change after creation"},
		} {
			r := b.rejection(rowError{Code: "INVALID_FIELD_FOR_INSERT_UPDATE", Fields: tc.named}, row{document: 1}, "")
			require.False(t, r.skippable, tc.named)
			require.ErrorContains(t, r.err, "PricebookEntry.CurrencyIsoCode")
			require.ErrorContains(t, r.err, setup)
			require.NotContains(t, r.err.Error(), "skip")
			require.NotContains(t, r.err.Error(), "private")
			for _, other := range []string{generic, "The parent cannot change after creation"} {
				require.Equal(t, other == tc.also, strings.Contains(r.err.Error(), other), "%v: %s", tc.named, r.err)
			}
		}
		// Without the code in the error, nothing changes.
		r := b.rejection(rowError{Code: "INVALID_FIELD_FOR_INSERT_UPDATE", Fields: []string{"Product2Id"}}, row{document: 1}, "")
		require.True(t, r.skippable)
		require.NotContains(t, r.err.Error(), "currency")
		r = b.rejection(rowError{Code: "INVALID_FIELD_FOR_INSERT_UPDATE", Fields: []string{"UnitPrice"}}, row{document: 1}, "")
		require.False(t, r.skippable)
		require.ErrorContains(t, r.err, generic)
	}
}
