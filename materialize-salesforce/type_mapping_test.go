package connector

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPresence(t *testing.T) {
	doc, err := decodeDocument([]byte(`{"a/b":{"~field":[null,false,0,"",9007199254740994]},"ignored":"ignored","other":null}`))
	require.NoError(t, err)
	b := &binding{
		resource: resource{Object: "Account", NullValues: "keep"},
		key:      field{Name: keyName},
		values: []mappedField{
			{"/a~1b/~0field/0", field{Name: "Memo__c", Type: "string", Nillable: true}},
			{"/a~1b/~0field/1", field{Name: "Active__c", Type: "boolean"}},
			{"/a~1b/~0field/2", field{Name: "Units__c", Type: "int"}},
			{"/a~1b/~0field/3", field{Name: "BillingCity", Type: "string"}},
			{"/a~1b/~0field/4", field{Name: "Serial__c", Type: "double"}},
			{"/absent", field{Name: "Phone", Type: "phone"}},
		},
	}
	want := record{
		"attributes": map[string]string{"type": "Account"}, keyName: "null", "Active__c": false,
		"Units__c": json.Number("0"), "BillingCity": "", "Serial__c": json.Number("9007199254740994"),
	}
	got, err := b.convert("null", doc)
	require.NoError(t, err)
	require.Equal(t, want, got)
	b.resource.NullValues = "clear"
	got, err = b.convert("null", doc)
	require.NoError(t, err)
	want["Memo__c"] = nil
	require.Equal(t, want, got)
	b.values[0].field.Nillable = false
	_, err = b.convert("null", doc)
	require.ErrorContains(t, err, "Account.Memo__c REQUIRED_FIELD_MISSING")
	got, err = b.convert("next", map[string]any{})
	require.NoError(t, err)
	require.Equal(t, record{"attributes": map[string]string{"type": "Account"}, keyName: "next"}, got)
	for _, raw := range []string{"", "null", "[]", "{} {}", "{\"broken\":"} {
		_, err = decodeDocument([]byte(raw))
		require.Error(t, err)
	}
}

func TestScalarConversion(t *testing.T) {
	picklist := field{Type: "picklist"}
	multiple := field{Type: "multipicklist"}
	for _, tc := range []struct {
		f        field
		in, want any
	}{
		{field{Type: "string"}, "é東", "é東"},
		{field{Type: "string"}, "é東京", "é東京"},
		{field{Type: "boolean"}, "false", nil},
		{field{Type: "int"}, json.Number("2147483648"), nil},
		{field{Type: "long"}, json.Number("1e20"), nil},
		{field{Type: "long"}, json.Number("9007199254740993"), nil},
		{field{Type: "currency", Scale: 2}, json.Number("-999.99"), json.Number("-999.99")},
		{field{Type: "currency", Scale: 2}, json.Number("1000.00"), json.Number("1000.00")},
		{field{Type: "percent", Scale: 2}, json.Number("0.001"), json.Number("0.001")},
		{field{Type: "double", Scale: 3}, json.Number("100e-5"), json.Number("100e-5")},
		{field{Type: "double", Scale: 3}, json.Number("1e-4"), json.Number("1e-4")},
		{field{Type: "double", Scale: 3}, json.Number("0.0000"), json.Number("0.0000")},
		{field{Type: "double"}, json.Number("1.00E-01"), json.Number("1.00E-01")},
		{field{Type: "double"}, json.Number("0.10000000000000001"), nil},
		{field{Type: "currency"}, json.Number("-9.007199254740993e15"), nil},
		{field{Type: "percent"}, json.Number("1e-9999"), nil},
		{field{Type: "double"}, json.Number("NaN"), nil},
		{field{Type: "double"}, json.Number("Inf"), nil},
		{field{Type: "double"}, json.Number("1e9999999999"), nil},
		{field{Type: "date"}, "2024-02-29", "2024-02-29"},
		{field{Type: "date"}, "2023-02-29", nil},
		{field{Type: "datetime"}, "2024-03-01T00:30:00.123+02:00", "2024-02-29T22:30:00.123Z"},
		{field{Type: "datetime"}, "2024-03-10T03:30:00-07:00", "2024-03-10T10:30:00.000Z"},
		{field{Type: "datetime"}, "2024-02-29T05:00:00", nil},
		{field{Type: "datetime"}, "2024-02-29T05:00:00.0001Z", "2024-02-29T05:00:00.000Z"},
		{field{Type: "datetime"}, "2024-02-29T05:00:00+24:00", nil},
		{field{Type: "time"}, "17:15:30.007Z", "17:15:30.007Z"},
		{field{Type: "time"}, "17:15:30.0001Z", "17:15:30.000Z"},
		{field{Type: "picklist"}, "free", "free"},
		{picklist, "LIVE", "LIVE"},
		{picklist, "In use", "In use"},
		{picklist, "OLD", "OLD"},
		{multiple, "LIVE;NEW", "LIVE;NEW"},
		{multiple, "LIVE;OLD", "LIVE;OLD"},
		{multiple, []string{"LIVE"}, nil},
		{field{Type: "reference"}, "001000000000001AAA", "001000000000001AAA"},
		{field{Type: "reference"}, "not an id", nil},
		{field{Type: "reference"}, map[string]string{keyName: "key"}, nil},
		{field{Type: "address"}, map[string]string{"city": "somewhere"}, nil},
	} {
		got, err := tc.f.convert(tc.in)
		if tc.want == nil {
			require.Error(t, err, "%s %v", tc.f.Type, tc.in)
		} else {
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		}
	}
}

func TestFractionalSeconds(t *testing.T) {
	for _, tc := range []struct{ kind, input, want string }{
		{"datetime", "2024-03-01T00:30:00.999999999999+02:00", "2024-02-29T22:30:00.999Z"},
		{"datetime", "2024-03-01T00:30:00.1234+01:60", ""},
		{"datetime", "2024-03-01T00:30:00,1234Z", ""},
		{"datetime", "2024-03-01T00:30:00.Z", ""},
		{"time", "23:59:59.999999999999Z", "23:59:59.999Z"},
		{"time", "00:00:00.1Z", "00:00:00.100Z"},
		{"time", "01:02:03.1234+00:00", ""},
		{"time", "01:02:03,1234Z", ""},
		{"time", "01:02:03.Z", ""},
		{"time", "1:02:03.1234Z", ""},
		{"time", "24:00:00.1234Z", ""},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			got, err := (field{Type: tc.kind}).convert(tc.input)
			if tc.want == "" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			}
		})
	}
}

func TestCurrencyChange(t *testing.T) {
	code := field{Name: "CurrencyIsoCode", Type: "picklist"}
	amount := field{Name: "Amount", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	b := &binding{resource: resource{Object: "Opportunity", NullValues: "keep"}, key: field{Name: keyName},
		fields: map[string]field{"CurrencyIsoCode": code, "Amount": amount, "Formula": {Type: "currency", Calculated: true}},
		values: []mappedField{{"/code", code}, {"/amount", amount}}}
	doc := map[string]any{"code": "USD", "amount": nil}
	_, err := b.convert("key", doc)
	require.ErrorContains(t, err, "Opportunity.Amount must be supplied with CurrencyIsoCode")
	require.ErrorContains(t, err, "'null_values' set to 'clear'")
	b.resource.NullValues = "clear"
	_, err = b.convert("key", doc)
	require.NoError(t, err)
	b.resource.NullValues = "keep"
	doc["amount"] = json.Number("1.23")
	_, err = b.convert("key", doc)
	require.NoError(t, err)
}

// Without its code, Salesforce would store the amount in another currency.
func TestCurrencyCodeStaysWithAmount(t *testing.T) {
	code := field{Name: "CurrencyIsoCode", Type: "picklist"}
	amount := field{Name: "Amount", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	b := &binding{resource: resource{Object: "Opportunity", NullValues: "keep"}, key: field{Name: keyName},
		fields: map[string]field{"CurrencyIsoCode": code, "Amount": amount},
		values: []mappedField{{"/CurrencyIsoCode", code}, {"/Amount", amount}}}
	rec, err := b.convert("key", map[string]any{"CurrencyIsoCode": "EUR", "Amount": json.Number("5")})
	require.NoError(t, err)
	require.Equal(t, "EUR", rec["CurrencyIsoCode"])
	require.Equal(t, json.Number("5"), rec["Amount"])
}

// A new code can convert an amount that isn't sent, so a null that would be left out is refused.
func TestNullAmountWithCurrencyCode(t *testing.T) {
	code := field{Name: "CurrencyIsoCode", Type: "picklist"}
	amount := field{Name: "Amount", Type: "currency", Createable: true, Updateable: true, Nillable: true}
	b := &binding{resource: resource{Object: "Opportunity", NullValues: "keep"}, key: field{Name: keyName},
		fields: map[string]field{"CurrencyIsoCode": code, "Amount": amount},
		values: []mappedField{{"/CurrencyIsoCode", code}, {"/Amount", amount}}}
	doc := map[string]any{"CurrencyIsoCode": "EUR", "Amount": nil}
	_, err := b.convert("key", doc)
	require.ErrorContains(t, err, "Opportunity.Amount must be supplied with CurrencyIsoCode")
	b.resource.NullValues = "clear"
	rec, err := b.convert("key", doc)
	require.NoError(t, err)
	require.Equal(t, "EUR", rec["CurrencyIsoCode"])
	require.Contains(t, rec, "Amount")
	require.Nil(t, rec["Amount"])
}
