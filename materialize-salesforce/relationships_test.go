package connector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

const (
	parentProjection  = "Parent__r.External_Key__c"
	accountProjection = "Account.External_Key__c"
)

func childSpec() (*pf.MaterializationSpec, object) {
	spec := testSpec()
	spec.Bindings = spec.Bindings[1:]
	c := &spec.LinkedCollections[1]
	addProjection(c, parentProjection, "/parent", "string")
	addProjection(c, accountProjection, "/account", "string")
	spec.Bindings[0].FieldSelection.Values = []string{accountProjection, "Name", parentProjection}
	child := testObject("Factory_Item__c")
	child.Fields = append(child.Fields,
		field{Name: "AccountId", Type: "reference", RelationshipName: "Account", ReferenceTo: []string{"Account"}, Createable: true, Updateable: true, Nillable: true},
		field{Name: "Parent__c", Type: "reference", RelationshipName: "Parent__r", ReferenceTo: []string{"Account"}, Createable: true})
	return spec, child
}

func TestParentByExternalID(t *testing.T) {
	spec, child := childSpec()
	var calls []string
	driver := metadataDriver(t, &calls, func(name string) object {
		if name == child.Name {
			return child
		}
		parent := testObject(name)
		parent.Createable, parent.Updateable = false, false
		parent.Fields[0].Createable, parent.Fields[0].Updateable = false, false
		return parent
	})
	ctx := t.Context()
	validated, err := driver.Validate(ctx, validateRequest(spec))
	require.NoError(t, err)
	got := make(map[string]*pm.Response_Validated_Constraint)
	for _, p := range validated.Bindings[0].ProjectionConstraints {
		got[p.Field] = p.Constraint
	}
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_REQUIRED, got[parentProjection].Type)
	require.Equal(t, "Parent__c", got[parentProjection].FoldedField)
	require.Equal(t, pm.Response_Validated_Constraint_FIELD_OPTIONAL, got[accountProjection].Type)
	_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.NoError(t, err)
	tx, _, _, err := driver.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	require.Equal(t, 3, strings.Count(strings.Join(calls, "\n"), "/Account/describe"))

	tr := tx.(*transactor)
	var writes int
	tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		writes++
		rows := readPatch(t, req)
		require.Len(t, rows, 2)
		require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"new","Name":"First",
			"Parent__r":{"External_Key__c":"master"},"Account":{"External_Key__c":"lookup"}}`, string(rows[0]))
		require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"existing","Name":"Changed"}`, string(rows[1]))
		return reply(200, "["+success(1)+","+success(2)+"]")
	})
	for range 2 {
		require.NoError(t, store(ctx, tr,
			storeRequest(0, "new", `"Name":"First","parent":"master","account":"lookup"`),
			storeRequest(0, "existing", `"Name":"Changed"`)))
	}
	require.Equal(t, 2, writes)

	c, sel := &spec.LinkedCollections[1], &spec.Bindings[0].FieldSelection
	addProjection(c, "Parent__c", "/id", "string")
	sel.Values = []string{"Name", "Parent__c", parentProjection}
	_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.ErrorContains(t, err, "map Factory_Item__c.Parent__c only once")
	for _, name := range []string{"Parent__c", parentProjection} {
		sel.Values = []string{"Name", name}
		_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
		require.NoError(t, err)
	}
	sel.Values = []string{"Name"}
	_, err = driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
	require.ErrorContains(t, err, "requires on create")
}

func TestRequiredReferenceChoice(t *testing.T) {
	const direct = "Parent__c"
	for _, tc := range []struct {
		name, previous, want string
		include              []string
	}{
		{"unspecified", "", "", nil},
		{"both", direct, "", []string{direct, parentProjection}},
		{"previous", parentProjection, parentProjection, nil},
		{"direct", parentProjection, direct, []string{direct}},
		{"external", direct, parentProjection, []string{parentProjection}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, child := childSpec()
			addProjection(&spec.LinkedCollections[1], direct, "/id", "string")
			var calls []string
			d := metadataDriver(t, &calls, func(name string) object {
				if name == child.Name {
					return child
				}
				return testObject(name)
			})
			req := validateRequest(spec)
			req.Bindings[0].FieldConfigJsonMap = make(map[string]json.RawMessage)
			for _, name := range tc.include {
				req.Bindings[0].FieldConfigJsonMap[name] = json.RawMessage(`{}`)
			}
			if tc.previous != "" {
				spec.Bindings[0].FieldSelection.Values = []string{"Name", tc.previous}
				req.LastMaterialization = spec
			}
			out, err := d.Validate(t.Context(), req)
			if tc.want == "" {
				require.ErrorContains(t, err, direct)
				require.ErrorContains(t, err, parentProjection)
				require.ErrorContains(t, err, "require one")
				return
			}
			require.NoError(t, err)
			var required []string
			for _, p := range out.Bindings[0].ProjectionConstraints {
				if p.Constraint.FoldedField == direct && p.Constraint.Type == pm.Response_Validated_Constraint_FIELD_REQUIRED {
					required = append(required, p.Field)
				}
			}
			require.Equal(t, []string{tc.want}, required)
		})
	}
}

func TestUnavailableRequiredReference(t *testing.T) {
	const direct = "Parent__c"
	for _, tc := range []struct{ previous, other, directType, reason string }{
		{parentProjection, direct, "string", "HTTP 403"},
		{direct, parentProjection, "integer", "cannot be written"},
		{direct, parentProjection, "", "no longer in the collection"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			last, child := childSpec()
			addProjection(&last.LinkedCollections[1], direct, "/id", "string")
			last.Bindings[0].FieldSelection.Values = []string{"Name", tc.previous}
			spec, _ := childSpec()
			if tc.directType != "" {
				addProjection(&spec.LinkedCollections[1], direct, "/id", tc.directType)
			}
			var calls []string
			base := metadataDriver(t, &calls, func(name string) object {
				if name == child.Name {
					return child
				}
				return testObject(name)
			})
			d := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if tc.previous == parentProjection && req.URL.Path == apiPath+"/sobjects/Account/describe" {
					return reply(403, `[{"errorCode":"INSUFFICIENT_ACCESS"}]`)
				}
				return base.transport.RoundTrip(req)
			})}
			req := validateRequest(spec)
			req.LastMaterialization = last
			_, err := d.Validate(t.Context(), req)
			require.ErrorContains(t, err, tc.previous)
			require.ErrorContains(t, err, tc.reason)
			require.ErrorContains(t, err, "fields.include")
			require.ErrorContains(t, err, "require "+tc.other)

			req.Bindings[0].FieldConfigJsonMap = map[string]json.RawMessage{tc.other: json.RawMessage(`{}`)}
			out, err := d.Validate(t.Context(), req)
			require.NoError(t, err)
			var required []string
			for _, p := range out.Bindings[0].ProjectionConstraints {
				if p.Constraint.FoldedField == direct && p.Constraint.Type == pm.Response_Validated_Constraint_FIELD_REQUIRED {
					required = append(required, p.Field)
				}
			}
			require.Equal(t, []string{tc.other}, required)
		})
	}
}

func TestDescribeCache(t *testing.T) {
	var calls int
	c := testClient(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == tokenPath {
			return reply(200, `{"access_token":"mock"}`)
		}
		calls++
		if calls == 1 {
			return reply(404, `[{"errorCode":"NOT_FOUND"}]`)
		}
		return reply(200, `{"name":"Account","fields":[]}`)
	})
	_, err := c.describe(t.Context(), "Account")
	require.ErrorContains(t, err, "HTTP 404")
	for _, name := range []string{"Account", "account", "ACCOUNT"} {
		obj, err := c.describe(t.Context(), name)
		require.NoError(t, err)
		require.Equal(t, "Account", obj.Name)
	}
	require.Equal(t, 2, calls)
}

func TestParentAccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		fatal  string
	}{
		{"forbidden", 403, `[{"errorCode":"INSUFFICIENT_ACCESS"}]`, ""},
		{"not found", 404, `[{"errorCode":"NOT_FOUND"}]`, ""},
		{"expired", 401, expired, "INVALID_SESSION_ID"},
		{"quota", 403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`, "REQUEST_LIMIT_EXCEEDED"},
		{"reserve", 403, `[{"errorCode":"INSUFFICIENT_ACCESS"}]`, "api_request_reserve"},
		{"wrong object", 200, `{"name":"Other"}`, "wrong object"},
		{"transport", 0, "", "could not reach Salesforce"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, child := childSpec()
			child.Fields[len(child.Fields)-2].ReferenceTo = []string{"Contact"}
			var calls []string
			base := metadataDriver(t, &calls, func(name string) object {
				if name == child.Name {
					return child
				}
				return testObject(name)
			})
			var attempts int
			d := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != apiPath+"/sobjects/Contact/describe" {
					return base.transport.RoundTrip(req)
				}
				attempts++
				if tc.status == 0 {
					return nil, fmt.Errorf("private")
				}
				resp, err := reply(tc.status, tc.body)
				if tc.name == "reserve" {
					resp.Header.Set("Sforce-Limit-Info", "api-usage=14000/15000")
				}
				return resp, err
			})}
			ctx := t.Context()
			out, err := d.Validate(ctx, validateRequest(spec))
			if tc.fatal != "" {
				require.ErrorContains(t, err, tc.fatal)
				return
			}
			require.NoError(t, err)
			var forbidden string
			for _, p := range out.Bindings[0].ProjectionConstraints {
				if p.Field == accountProjection && p.Constraint.Type == pm.Response_Validated_Constraint_FIELD_FORBIDDEN {
					forbidden = p.Constraint.Reason
				}
			}
			require.Contains(t, forbidden, "Contact")
			require.Contains(t, forbidden, fmt.Sprintf("HTTP %d", tc.status))
			_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
			require.ErrorContains(t, err, "Contact")
			_, _, _, err = d.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
			require.ErrorContains(t, err, "Contact")
			require.Equal(t, 3, attempts)
			spec.Bindings[0].FieldSelection.Values = []string{"Name", parentProjection}
			_, err = d.Apply(ctx, &pm.Request_Apply{Materialization: spec})
			require.NoError(t, err)
			tx, _, _, err := d.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
			require.NoError(t, err)
			tx.Destroy()
			require.Equal(t, 3, attempts)
		})
	}
}

func TestParentMetadata(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*field, *field)
		want   string
	}{
		{"polymorphic", func(ref, key *field) { ref.ReferenceTo = []string{"Account", "Contact"} }, "polymorphic"},
		{"no object", func(ref, key *field) { ref.ReferenceTo = nil }, "referenced object"},
		{"not reference", func(ref, key *field) { ref.Type = "string" }, "exact Salesforce API name"},
		{"read only", func(ref, key *field) { ref.Createable = false }, "setting this field"},
		{"not external", func(ref, key *field) { key.ExternalID = false }, "External ID"},
		{"wrong type", func(ref, key *field) { key.Type = "double" }, "double"},
		{"fractional key with string projection", func(ref, key *field) { key.Type, key.Scale = "double", 2 }, "double"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, child := childSpec()
			child.Fields[len(child.Fields)-1].ReferenceTo = []string{"User"}
			parent := testObject("Account")
			tc.change(&child.Fields[len(child.Fields)-2], &parent.Fields[0])
			var calls []string
			driver := metadataDriver(t, &calls, func(name string) object {
				if name == child.Name {
					return child
				}
				if name == "User" {
					return testObject(name)
				}
				return parent
			})
			_, err := driver.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
			require.ErrorContains(t, err, tc.want)
			spec.Bindings[0].FieldSelection.Values = []string{"Name", parentProjection}
			_, err = driver.Apply(t.Context(), &pm.Request_Apply{Materialization: spec})
			require.NoError(t, err, "an unused projection must not block the other parent")
		})
	}
}

func TestParentClear(t *testing.T) {
	spec, child := childSpec()
	var calls []string
	driver := metadataDriver(t, &calls, func(name string) object {
		if name == child.Name {
			return child
		}
		return testObject(name)
	})
	tx, _, _, err := driver.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	tr := tx.(*transactor)
	tr.bindings[0].resource.NullValues = "clear"
	tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		require.Len(t, rows, 2)
		require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"clear","AccountId":null}`, string(rows[0]))
		require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"set","Account":{"External_Key__c":"new"}}`, string(rows[1]))
		return reply(200, "["+success(1)+","+success(2)+"]")
	})
	require.NoError(t, store(t.Context(), tr,
		storeRequest(0, "clear", `"account":"old"`), storeRequest(0, "clear", `"account":null`),
		storeRequest(0, "set", `"account":null`), storeRequest(0, "set", `"account":"new"`)))
	require.ErrorContains(t, store(t.Context(), tr, storeRequest(0, "bad", `"parent":null`)), "Parent__c REQUIRED_FIELD_MISSING")
}

func TestParentNotFound(t *testing.T) {
	const missing = `{"success":false,"created":true,"errors":[{"statusCode":"INVALID_FIELD","fields":[],
		"message":"Foreign key external ID: private not found for field External_Key__c in entity Account"}]}`
	for _, tc := range []struct {
		name   string
		values []string
		target string
	}{
		{"master-detail", []string{"Name", parentProjection}, "Factory_Item__c.Parent__r"},
		{"lookup", []string{accountProjection, "Name", "Parent__c"}, "Factory_Item__c.Account"},
		{"multiple", []string{accountProjection, "Name", parentProjection}, "Factory_Item__c"},
		{"direct Id only", []string{"Name", "Parent__c"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, child := childSpec()
			addProjection(&spec.LinkedCollections[1], "Parent__c", "/id", "string")
			spec.Bindings[0].FieldSelection.Values = tc.values
			var calls []string
			driver := metadataDriver(t, &calls, func(name string) object {
				if name == child.Name {
					return child
				}
				return testObject(name)
			})
			tx, _, _, err := driver.NewTransactor(t.Context(), openRequest(spec), m.NewBindingEvents())
			require.NoError(t, err)
			defer tx.Destroy()
			tr := tx.(*transactor)
			var writes int
			tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				writes++
				require.Len(t, readPatch(t, req), 2)
				return reply(200, "["+success(1)+","+missing+"]")
			})
			logs := captureLogs(t)
			for _, mode := range []string{"fail", "skip"} {
				logs.Reset()
				tr.bindings[0].resource.RejectedRecords = mode
				err := store(t.Context(), tr,
					storeRequest(0, "ok", `"Name":"first","parent":"known","account":"known","id":"001000000000001AAA"`),
					storeRequest(0, "bad", `"Name":"second","parent":"private","account":"private","id":"001000000000002AAA"`))
				msg := fmt.Sprint(err) + logs.String()
				require.NotContains(t, msg, "Foreign key external ID:")
				require.NotContains(t, msg, "private")
				if tc.target == "" {
					require.ErrorContains(t, err, "Factory_Item__c INVALID_FIELD at document 2")
					continue
				}
				if mode == "fail" {
					require.ErrorContains(t, err, "PARENT_NOT_FOUND")
				} else {
					require.NoError(t, err)
					require.Contains(t, logs.String(), "Skipped rejected records for Factory_Item__c (1 in this transaction)")
				}
				require.Contains(t, msg, tc.target+" PARENT_NOT_FOUND at document 2")
				require.Contains(t, msg, "Create the parent first")
			}
			require.Equal(t, 2, writes)
		})
	}
}

func TestInvalidFieldWithParent(t *testing.T) {
	for _, detail := range []string{
		`"fields":["AccountId"],"message":"Foreign key external ID: private"`,
		`"fields":[],"message":"Other: Foreign key external ID: private"`,
		`"fields":[],"message":"Foreign key external Id: private"`,
		`"message":"Foreign key external ID: private"`,
	} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, `[{"success":false,"errors":[{"statusCode":"INVALID_FIELD",`+detail+`}]}]`)
		})
		b := tx.bindings[1]
		b.resource.RejectedRecords = "skip"
		ref := field{Name: "AccountId", RelationshipName: "Account", Type: "string", parentKey: keyName}
		b.values = append(b.values, mappedField{ptr: "/parent", field: ref})
		err := store(t.Context(), tx, storeRequest(1, "key", `"parent":"private"`))
		require.ErrorContains(t, err, "INVALID_FIELD")
		require.NotContains(t, err.Error(), "private")
	}
}

func TestChildRowErrors(t *testing.T) {
	for _, tc := range []struct{ code, fields, advice string }{
		{"INVALID_FIELD_FOR_INSERT_UPDATE", `["Parent__c"]`, "parent cannot change after creation"},
		{"INVALID_FIELD_FOR_INSERT_UPDATE", `["Parent__c","Other__c"]`, "parent cannot change after creation"},
		{"INVALID_CROSS_REFERENCE_KEY", `["Parent__c"]`, "referenced record"},
		{"FIELD_CUSTOM_VALIDATION_EXCEPTION", `["Name"]`, "validation rules"},
		{"REQUIRED_FIELD_MISSING", `["Parent__c"]`, "required fields"},
		{"DUPLICATES_DETECTED", `[]`, "duplicate rules"},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.code+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				var calls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					rows := readPatch(t, req)
					refused := fmt.Sprintf(`{"id":"001000000000002AAA","success":false,
						"errors":[{"statusCode":%q,"fields":%s,"message":"private"}]}`, tc.code, tc.fields)
					if calls++; calls == 1 {
						require.Len(t, rows, 2)
						refused = success(1) + "," + refused
					} else {
						// In skip mode, a duplicate gets a second attempt.
						require.Equal(t, "DUPLICATES_DETECTED/skip", tc.code+"/"+mode)
						require.Len(t, rows, 1)
					}
					require.Contains(t, string(rows[len(rows)-1]), `"Parent__c":"001000000000003AAA"`)
					return reply(200, "["+refused+"]")
				})
				b := tx.bindings[1]
				b.resource.RejectedRecords = mode
				for _, name := range []string{"Parent__c", "Other__c"} {
					f := field{Name: name, Type: "reference", Createable: true}
					b.fields[name] = f
					b.values = append(b.values, mappedField{ptr: "/" + name, field: f})
				}
				err := store(t.Context(), tx, storeRequest(1, "ok", `"Name":"first"`),
					storeRequest(1, "private", `"Parent__c":"001000000000003AAA","Other__c":"001000000000004AAA"`))
				if mode == "fail" {
					require.ErrorContains(t, err, tc.code)
				} else {
					require.NoError(t, err)
					require.Contains(t, logs.String(), "Skipped rejected records for Factory_Item__c (1 in this transaction)")
				}
				msg := fmt.Sprint(err) + logs.String()
				require.Contains(t, msg, tc.code+" at document 2")
				require.Contains(t, msg, tc.advice)
				require.NotContains(t, msg, "private")
				require.NotContains(t, msg, "001000")
			})
		}
	}
}

func TestCreateOnlyAdvice(t *testing.T) {
	_, child := childSpec()
	child.Fields = append(child.Fields, field{Name: "Serial__c", Type: "string", Createable: true})
	b, err := child.bind(resource{ExternalIDField: keyName})
	require.NoError(t, err)
	parent := b.fields["Parent__c"]
	parent.Type, parent.parentKey = "string", keyName
	b.values = []mappedField{{field: parent}, {field: b.fields["Serial__c"]}}
	for _, fields := range [][]string{{"Parent__c"}, {"Serial__c"}, {"Parent__c", "Serial__c"}} {
		r := b.rejection(rowError{Code: "INVALID_FIELD_FOR_INSERT_UPDATE", Fields: fields}, row{document: 1}, "")
		require.True(t, r.skippable)
		if fields[0] == "Parent__c" && len(fields) == 1 {
			require.Contains(t, r.warning, "parent cannot change after creation")
		} else {
			require.ErrorContains(t, r.err, "Factory_Item__c.Serial__c")
			require.Contains(t, r.warning, "field cannot change after creation")
			require.NotContains(t, r.warning, "parent")
		}
	}
}

func TestCreateOnlyErrorScope(t *testing.T) {
	for _, fields := range []string{`[]`, `["Unselected__c"]`, `["Parent__c","private"]`, `["Parent__c","Name"]`} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, `[{"success":false,"errors":[{"statusCode":"INVALID_FIELD_FOR_INSERT_UPDATE","fields":`+fields+`}]}]`)
		})
		b := tx.bindings[0]
		b.resource.RejectedRecords = "skip"
		for _, name := range []string{"Parent__c", "Unselected__c"} {
			b.fields[name] = field{Name: name, Type: "reference", Createable: true}
		}
		b.values = append(b.values, mappedField{ptr: "/parent", field: b.fields["Parent__c"]})
		err := store(t.Context(), tx, storeRequest(0, "key", `"parent":"001000000000001AAA"`))
		require.ErrorContains(t, err, "write permissions")
		require.NotContains(t, err.Error(), "private")
	}
}
