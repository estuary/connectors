package connector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func keyRequest(packed any, raw, fields string) pm.Request {
	r := storeRequest(0, "", fields)
	r.Store.KeyPacked = tuple.Tuple{packed}.Pack()
	r.Store.DocJson = []byte(fmt.Sprintf(`{"External_Key__c":%s,%s}`, raw, fields))
	return r
}

func TestNumberKey(t *testing.T) {
	var calls int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		calls++
		rows := readPatch(t, req)
		want := []string{"1", "0", "-9007199254740991", "9007199254740991"}
		require.Len(t, rows, len(want))
		var results []string
		for i, key := range want {
			var rec map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(rows[i], &rec))
			require.Equal(t, key, string(rec[keyName]))
			require.Equal(t, `"original"`, string(rec["Name"]))
			if i < 2 {
				require.Equal(t, `"LIVE"`, string(rec["Signal__c"]))
			}
			results = append(results, success(i))
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	tx.bindings[0].key.Type = "double"
	for range 2 {
		require.NoError(t, store(t.Context(), tx,
			keyRequest(1.0, "1.0", `"Name":"original"`),
			keyRequest(1.0, "1", `"Signal__c":"LIVE"`),
			keyRequest(0, "-0", `"Name":"original"`),
			keyRequest(0, "0.0", `"Signal__c":"LIVE"`),
			keyRequest(-9007199254740991, "-9007199254740991", `"Name":"original"`),
			keyRequest(9007199254740991, "9.007199254740991e15", `"Name":"original"`)))
	}
	require.Equal(t, 2, calls)
}

func TestInvalidNumberKey(t *testing.T) {
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		t.Fatalf("unexpected %s", req.Method)
		return nil, nil
	})
	b := tx.bindings[0]
	b.key.Type = "double"
	flagDeletes(b)
	for _, mode := range []string{"fail", "skip"} {
		b.resource.RejectedRecords = mode
		for _, raw := range []string{
			"-9007199254740992", "9007199254740992", "9007199254740993", "9007199254740994",
			"1.5", "1.00000000000000001", "1e-400", "1e99", `"1"`, "null", "true",
		} {
			for _, fields := range []string{`"Name":"bad"`, tombstone} {
				err := store(t.Context(), tx, keyRequest(1, raw, fields))
				require.ErrorContains(t, err, "Account.External_Key__c", raw)
				require.ErrorContains(t, err, "Text External ID", raw)
				require.ErrorContains(t, err, "document 1")
				require.NotContains(t, err.Error(), raw)
			}
		}
		for _, packed := range []tuple.Tuple{{2}, {1.1}, {"1"}, {1, 1}, {nil}} {
			r := keyRequest(1, "1.0", tombstone)
			r.Store.KeyPacked = packed.Pack()
			require.ErrorContains(t, store(t.Context(), tx, r), "matching the value")
		}
	}
}

func TestNumberKeyExtremeExponents(t *testing.T) {
	for _, raw := range []json.Number{"1e100000", "-1e-100000"} {
		_, err := numberKey(raw)
		require.ErrorIs(t, err, errNumberKey)
		// Expanding the exponent into a big.Rat would allocate large integers.
		allocs := testing.AllocsPerRun(10, func() { _, _ = numberKey(raw) })
		require.Less(t, allocs, 10.0, raw)
	}
}

func TestExternalIDTypes(t *testing.T) {
	for _, tc := range []struct {
		kind, typ, wrong, raw string
		packed                any
	}{
		{"double", "integer", "number", "-9007199254740991", -9007199254740991},
		{"email", "string", "integer", `"User@example.org"`, "User@example.org"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			spec := testSpec()
			spec.Bindings = spec.Bindings[:1]
			cfg := spec.Bindings[0]
			c := &spec.LinkedCollections[0]
			obj := testObject("Account")
			obj.Fields[0].Type = tc.kind
			obj.Fields = append(obj.Fields,
				field{Name: "Other__c", Type: tc.kind, Createable: true, Updateable: true, Nillable: true},
				field{Name: "ParentId", Type: "reference", RelationshipName: "Parent", ReferenceTo: []string{"Account"}, Createable: true, Updateable: true, Nillable: true})
			addProjection(c, "Other__c", "/other", tc.typ)
			addProjection(c, "Parent."+keyName, "/parent", tc.typ)
			cfg.FieldSelection.Values = []string{"Name", "Other__c", "Parent." + keyName}
			var calls []string
			driver := metadataDriver(t, &calls, func(string) object { return obj })
			ctx := t.Context()
			key := c.GetProjection(keyName)
			key.Inference.Types = []string{tc.wrong}
			_, err := driver.Validate(ctx, validateRequest(spec))
			require.ErrorContains(t, err, "non-null "+tc.typ)
			key.Inference.Types = []string{tc.typ}
			_, err = driver.Validate(ctx, validateRequest(spec))
			require.NoError(t, err)
			if tc.kind == "double" {
				obj.Fields[0].Scale = 2
				_, err = driver.Validate(ctx, validateRequest(spec))
				require.ErrorContains(t, err, "whole-number field")
				obj.Fields[0].Scale = 0
			}
			cfg.ResourceConfigJson = []byte(strings.Replace(accountConfig, "{", `{"update_only":true,`, 1))
			obj.Fields[0].Createable = false
			_, err = driver.Validate(ctx, validateRequest(spec))
			require.NoError(t, err)
			_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
			require.NoError(t, err)
			tx, _, _, err := driver.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
			require.NoError(t, err)
			defer tx.Destroy()
			tr := tx.(*transactor)
			var writes int
			tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				writes++
				require.Equal(t, collectionsPath+"/Account/"+keyName+"?updateOnly=true", req.URL.RequestURI())
				rows := readPatch(t, req)
				require.Len(t, rows, 1)
				require.JSONEq(t, fmt.Sprintf(`{"attributes":{"type":"Account"},"External_Key__c":%[1]s,
					"Other__c":%[1]s,"Parent":{"External_Key__c":%[1]s}}`, tc.raw), string(rows[0]))
				return reply(200, `[{"success":false,"errors":[{"statusCode":"NOT_FOUND","fields":[]}]}]`)
			})
			hook := captureEntries(t)
			for _, mode := range []string{"fail", "skip"} {
				tr.bindings[0].resource.RejectedRecords = mode
				require.NoError(t, store(ctx, tr, keyRequest(tc.packed, tc.raw, `"other":`+tc.raw+`,"parent":`+tc.raw)))
				if tc.kind == "double" {
					for _, bad := range []string{"9007199254740993", "-9007199254740993", "9.007199254740993e15"} {
						err = store(ctx, tr, keyRequest(1, "1", `"parent":`+bad))
						require.ErrorContains(t, err, "Account.Parent.External_Key__c")
						require.ErrorContains(t, err, "Text External ID")
						require.NotContains(t, err.Error(), bad)
					}
				}
			}
			require.Equal(t, 2, writes)
			requireUnmatched(t, hook.AllEntries(), 1, 1)
		})
	}
}

func TestNumberParent(t *testing.T) {
	spec, child := childSpec()
	c := &spec.LinkedCollections[1]
	for _, name := range []string{accountProjection, parentProjection} {
		c.GetProjection(name).Inference.Types = []string{"number"}
	}
	var calls []string
	driver := metadataDriver(t, &calls, func(name string) object {
		if name == child.Name {
			return child
		}
		parent := testObject(name)
		parent.Fields[0].Type, parent.Fields[0].Scale = "double", 2
		return parent
	})
	ctx := t.Context()
	validated, err := driver.Validate(ctx, validateRequest(spec))
	require.NoError(t, err)
	got := make(map[string]pm.Response_Validated_Constraint_Type)
	for _, p := range validated.Bindings[0].ProjectionConstraints {
		got[p.Field] = p.Constraint.Type
	}
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, got[parentProjection])
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, got[accountProjection])
	_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tx, _, _, err := driver.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	tr := tx.(*transactor)
	var writes int
	tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		writes++
		rows := readPatch(t, req)
		require.Len(t, rows, 2)
		require.Contains(t, string(rows[0]), `"Parent__r":{"External_Key__c":0.5}`)
		require.Contains(t, string(rows[0]), `"Account":{"External_Key__c":12.34}`)
		require.Contains(t, string(rows[1]), `"Parent__r":{"External_Key__c":9007199254740994}`)
		require.Contains(t, string(rows[1]), `"Account":{"External_Key__c":-9007199254740992}`)
		return reply(200, "["+success(1)+","+success(2)+"]")
	})
	require.NoError(t, store(ctx, tr,
		storeRequest(0, "decimal", `"parent":0.5,"account":12.34`),
		storeRequest(0, "exact", `"parent":9007199254740994,"account":-9007199254740992`)))
	require.Equal(t, 1, writes)
}

func TestNumberParentBeforeRowRejection(t *testing.T) {
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		t.Fatalf("unexpected %s", req.Method)
		return nil, nil
	})
	b := tx.bindings[0]
	parent := field{Name: "ParentId", RelationshipName: "Parent", Type: "double", parentKey: keyName}
	b.values = append(b.values, mappedField{ptr: "/parent", field: parent})
	for _, mode := range []string{"fail", "skip"} {
		b.resource.RejectedRecords = mode
		for _, bad := range []string{"9007199254740993", "-9007199254740993.0", "100000000000000020"} {
			err := store(t.Context(), tx, storeRequest(0, "child", `"Name":false,"parent":`+bad))
			require.ErrorContains(t, err, "Account.Parent.External_Key__c")
			require.ErrorContains(t, err, "Text External ID")
			require.ErrorContains(t, err, "document 1")
			require.NotContains(t, err.Error(), bad)
		}
	}
}

func TestEmailKey(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				rows := readPatch(t, req)
				require.Len(t, rows, 2)
				require.Contains(t, string(rows[0]), `"External_Key__c":"invalid"`)
				require.Contains(t, string(rows[1]), `"External_Key__c":"User@example.org"`)
				return reply(200, `[{"success":false,"errors":[{"statusCode":"INVALID_EMAIL_ADDRESS","fields":["External_Key__c"],"message":"private"}]},`+success(1)+"]")
			})
			b := tx.bindings[0]
			flagDeletes(b)
			b.key.Type, b.resource.RejectedRecords = "email", mode
			require.True(t, b.key.CaseSensitive)
			good := storeRequest(0, "User@example.org", `"Name":"good"`)
			err := store(t.Context(), tx, storeRequest(0, "invalid", `"Name":"bad"`), good)
			if mode == "fail" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Contains(t, logs.String(), "1 in this transaction")
			}
			msg := fmt.Sprint(err) + logs.String()
			require.Contains(t, msg, "Account.External_Key__c INVALID_EMAIL_ADDRESS at document 1")
			require.NotContains(t, msg, "private")
			err = store(t.Context(), tx, storeRequest(0, "  ", tombstone))
			if mode == "skip" {
				require.NoError(t, err)
				require.Contains(t, logs.String(), "nonempty string")
			} else {
				require.ErrorContains(t, err, "nonempty string")
			}

			err = store(t.Context(), tx, good, storeRequest(0, "user@EXAMPLE.ORG", tombstone))
			require.ErrorContains(t, err, "would merge distinct keys")
			require.NotContains(t, err.Error(), "@")
			tx.client.cfg.Advanced.BatchSize = 1
			tx.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				require.Len(t, readPatch(t, req), 1)
				return reply(200, "["+success(1)+"]")
			})
			require.ErrorContains(t, store(t.Context(), tx, good, storeRequest(0, "other@example.org", `"Name":"other"`),
				storeRequest(0, "user@example.org", tombstone)), "would merge distinct keys")
		})
	}
}

func TestInvalidEmailKey(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			var writes int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				rows := readPatch(t, req)
				require.Len(t, rows, 1)
				require.Contains(t, strings.ToLower(string(rows[0])), `"external_key__c":"user@example.org"`)
				writes++
				return reply(200, "["+success(1)+"]")
			})
			b := tx.bindings[0]
			flagDeletes(b)
			b.key.Type, b.resource.RejectedRecords = "email", mode
			good := storeRequest(0, "User@example.org", `"Name":"good"`)
			keys := []string{
				" User@example.org", "User@example.org\t", " User@example.org ",
				"İ@example.org", "straße@example.org", "é@example.org", "Σ@example.org",
				"K@example.org", "user@exämple.com",
			}
			for _, key := range keys {
				for _, fields := range []string{`"Name":"bad"`, tombstone} {
					logs.Reset()
					err := store(t.Context(), tx, good, storeRequest(0, key, fields))
					if mode == "fail" {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
						require.Contains(t, logs.String(), "1 in this transaction")
					}
					msg := fmt.Sprint(err) + logs.String()
					require.Contains(t, msg, "Account.External_Key__c INVALID_EMAIL_ADDRESS at document 2")
					require.NotContains(t, msg, "@")
				}
			}
			if mode == "skip" {
				require.Equal(t, 2*len(keys), writes)
			} else {
				require.Zero(t, writes)
			}
		})
	}
}

func TestTextKeyWhitespace(t *testing.T) {
	t.Run("distinct writes", func(t *testing.T) {
		var sent []string
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			for _, raw := range readPatch(t, req) {
				var rec record
				require.NoError(t, json.Unmarshal(raw, &rec))
				sent = append(sent, rec[keyName].(string))
			}
			return reply(200, "["+success(1)+","+success(2)+"]")
		})
		require.NoError(t, store(t.Context(), tx, storeRequest(0, "B1", `"Name":"one"`), storeRequest(0, "B1\u00a0", `"Name":"two"`)))
		require.True(t, len(sent) == 2 && sent[0] == "B1" && sent[1] == "B1\u00a0")
	})
	t.Run("blank", func(t *testing.T) {
		tx := testTransactor(t, func(*http.Request) (*http.Response, error) {
			t.Fatal("sent blank key")
			return nil, nil
		})
		for _, key := range []string{"\u00a0", "\u001c"} {
			require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, key, `"Name":"one"`)), "nonempty")
		}
	})
}
