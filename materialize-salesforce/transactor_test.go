package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/estuary/flow/go/protocols/fdb/tuple"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	log "github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/require"
)

type storeStream struct {
	requests  []pm.Request
	responses []pm.Response
}

func (s *storeStream) Send(res *pm.Response) error {
	s.responses = append(s.responses, *res)
	return nil
}

func (s *storeStream) RecvMsg(req *pm.Request) error {
	if len(s.requests) == 0 {
		return io.EOF
	}
	*req, s.requests = s.requests[0], s.requests[1:]
	return nil
}

// A delete must not read any other field.
const tombstone = `"_meta":{"op":"d"},"Name":null,"Signal__c":{"not":"a scalar"}`

func storeRequest(binding uint32, key string, fields string) pm.Request {
	quoted, _ := json.Marshal(key)
	doc := fmt.Sprintf(`{"External_Key__c":%s,%s}`, quoted, fields)
	return pm.Request{Store: &pm.Request_Store{
		Binding: binding, KeyPacked: tuple.Tuple{key}.Pack(), ValuesPacked: tuple.Tuple{nil, nil, nil}.Pack(),
		DocJson: json.RawMessage(doc),
	}}
}

// flagDeletes turns on delete_mode flag.
func flagDeletes(bindings ...*binding) {
	for _, b := range bindings {
		b.resource.DeleteMode, b.resource.DeletedField = "flag", "Deleted__c"
	}
}

func flagSpec() *pf.MaterializationSpec {
	spec := testSpec()
	spec.Bindings[0].ResourceConfigJson = []byte(strings.Replace(accountConfig, "{", `{"delete_mode":"flag","deleted_field":"Deleted__c",`, 1))
	return spec
}

func store(ctx context.Context, tx *transactor, requests ...pm.Request) error {
	stream := &storeStream{requests: append(requests, pm.Request{StartCommit: &pm.Request_StartCommit{}})}
	_, err := tx.Store(m.NewStoreIterator(ctx, stream, &pm.Request{Flush: &pm.Request_Flush{}}))
	return err
}

func testTransactor(t *testing.T, send roundTripFunc) *transactor {
	t.Helper()
	c := testClient(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == tokenPath {
			return reply(200, `{"access_token":"mock-token"}`)
		}
		require.Equal(t, "Bearer mock-token", req.Header.Get("Authorization"))
		require.Equal(t, "factory-salesforce:8000", req.Host)
		return send(req)
	})
	tx := &transactor{client: c, be: m.NewBindingEvents()}
	t.Cleanup(tx.Destroy)
	spec := testSpec()
	for i, specBinding := range spec.Bindings {
		res, err := parseResource(specBinding.ResourceConfigJson)
		require.NoError(t, err)
		b, err := testObject(res.Object).bind(res)
		require.NoError(t, err)
		require.NoError(t, b.selectFields(&spec.LinkedCollections[i], specBinding.FieldSelection, nil))
		tx.bindings = append(tx.bindings, b)
	}
	return tx
}

func readPatch(t *testing.T, req *http.Request) []json.RawMessage {
	t.Helper()
	require.Equal(t, http.MethodPatch, req.Method)
	require.Equal(t, "application/json", req.Header.Get("Content-Type"))
	var body struct {
		AllOrNone *bool             `json:"allOrNone"`
		Records   []json.RawMessage `json:"records"`
	}
	dec := json.NewDecoder(req.Body)
	dec.DisallowUnknownFields()
	require.NoError(t, dec.Decode(&body))
	require.NotNil(t, body.AllOrNone)
	require.False(t, *body.AllOrNone)
	require.NotEmpty(t, body.Records)
	for _, raw := range body.Records {
		var rec struct {
			Attributes struct{ Type string }
		}
		require.NoError(t, json.Unmarshal(raw, &rec))
		want := []string{"FALSE"}
		if rec.Attributes.Type == "Account" {
			want = nil // it would also stop territory rules
		}
		require.Equal(t, want, req.Header.Values("Sforce-Auto-Assign"))
	}
	return body.Records
}

func success(id int) string {
	return fmt.Sprintf(`{"id":"001%012dAAA","success":true,"errors":[]}`, id)
}

const locked = `{"id":null,"success":false,"errors":[{"statusCode":"UNABLE_TO_LOCK_ROW","message":"private value","fields":[]}]}`

func TestStorePartialSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var first json.RawMessage
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			require.Equal(t, collectionsPath+"/Account/"+keyName, req.URL.Path)
			rows := readPatch(t, req)
			calls++
			switch calls {
			case 1:
				require.Len(t, rows, 2)
				first = rows[0]
				require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"A'01","Name":"Café Nimbus","Signal__c":"LIVE","Canary__c":"alias","Serial__c":9007199254740994}`, string(first))
				require.Contains(t, string(first), `"Serial__c":9007199254740994`)
				require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"hand","Name":"Sea Glass"}`, string(rows[1]))
				return reply(200, "["+locked+","+success(1)+"]")
			case 2:
				require.Equal(t, []json.RawMessage{first}, rows)
				return reply(200, "["+success(2)+"]")
			default:
				t.Fatal("replayed a successful row")
				return nil, nil
			}
		})
		b := tx.bindings[0]
		b.values = append(b.values, mappedField{ptr: "/Serial__c", field: field{Name: "Serial__c", Type: "double"}})
		require.NoError(t, store(t.Context(), tx,
			storeRequest(0, "A'01", `"Name":"Café Nimbus","Signal__c":"LIVE","Serial__c":9007199254740994,"canary":"alias","Id":"not selected","_meta":{"op":"c"}`),
			storeRequest(0, "hand", `"Name":"Sea Glass","Phone":"not selected"`)))
		require.Equal(t, 2, calls)
	})
}

func TestEveryLockedRowIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		var first []json.RawMessage
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			rows := readPatch(t, req)
			if calls++; calls == 1 {
				require.Len(t, rows, 4)
				first = rows
				return reply(200, "["+locked+","+success(1)+","+locked+","+locked+"]")
			}
			require.Equal(t, []json.RawMessage{first[0], first[2], first[3]}, rows)
			return reply(200, "["+success(2)+","+success(3)+","+success(4)+"]")
		})
		var docs []pm.Request
		for i := range 4 {
			docs = append(docs, storeRequest(0, fmt.Sprint(i), `"Name":"new"`))
		}
		require.NoError(t, store(t.Context(), tx, docs...))
		require.Equal(t, 2, calls)
	})
}

// Dropping a waiting row fills the gap with the last one. All others must stay.
func TestBatchDrop(t *testing.T) {
	s := &bindingStore{binding: &binding{}}
	for _, key := range []string{"a", "b", "c", "d"} {
		added, err := s.add(row{key: key, encoded: json.RawMessage(key)}, advancedConfig{BatchSize: 10, MaxBatchBytes: 1000})
		require.NoError(t, err)
		require.True(t, added)
	}
	for _, tc := range []struct{ drop, want string }{{"a", "dbc"}, {"b", "dc"}, {"c", "d"}, {"d", ""}} {
		require.True(t, s.upserts.drop(tc.drop))
		require.False(t, s.upserts.drop(tc.drop))
		var keys string
		for i, r := range s.upserts.rows {
			keys += r.key
			require.Equal(t, i, s.upserts.index[r.key])
			require.Equal(t, r.key, string(r.encoded))
		}
		require.Equal(t, tc.want, keys)
	}
}

func TestAssignmentRules(t *testing.T) {
	for _, tc := range []struct {
		object, key string
		want        []string
	}{
		{"Lead", keyName, []string{"FALSE"}},
		{"Case", "Id", []string{"FALSE"}},
		{"Contact", keyName, []string{"FALSE"}},
		{"Account", keyName, nil},
		{"Account", "Id", nil},
	} {
		t.Run(tc.object+" by "+tc.key, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var writes int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					require.Equal(t, tc.want, req.Header.Values("Sforce-Auto-Assign"))
					writes++
					switch writes {
					case 1:
						return reply(503, "[]")
					case 2:
						return reply(401, expired)
					}
					return reply(200, `[{"id":"001000000000001AAA","success":true,"errors":[]}]`)
				})
				b := tx.bindings[0]
				b.resource.Object = tc.object
				if tc.key == "Id" {
					b.resource.ExternalIDField, b.resource.UpdateOnly = "Id", true
					b.key = field{Name: "Id", Type: "id"}
				}
				flagDeletes(b)
				require.NoError(t, store(t.Context(), tx,
					storeRequest(0, "001000000000001", `"Name":"test"`), storeRequest(0, "001000000000001", tombstone)))
				require.Equal(t, 4, writes) // two retries, the update and the delete
			})
		})
	}
}

// These codes and messages come from a real org, where a trigger or flow updated a locked
// parent.
func TestLockInsideAutomation(t *testing.T) {
	const (
		exception = "Update failed. First exception on row 0 with id 001000000000001AAA; first error: UNABLE_TO_LOCK_ROW, unable to obtain exclusive access to this record or 1 records: 001000000000001AAA: []"
		update    = "unable to obtain exclusive access to this record or 1 records: 001000000000001AAA"
		query     = "Record Currently Unavailable: The record you are attempting to edit, or one of its related records, is currently being modified by another user. Please try again."
	)
	for _, tc := range []struct{ name, code, message string }{
		{"caught exception", "FIELD_CUSTOM_VALIDATION_EXCEPTION", exception},
		{"caught update", "FIELD_CUSTOM_VALIDATION_EXCEPTION", update},
		{"caught query", "FIELD_CUSTOM_VALIDATION_EXCEPTION", query},
		{"trigger fails", "CANNOT_INSERT_UPDATE_ACTIVATE_ENTITY", "Touch: execution of AfterUpdate caused by: System.DmlException: " + exception},
		{"flow fails", "UNABLE_TO_LOCK_ROW", "We can't save this record because the Touch process failed. CANNOT_EXECUTE_FLOW_TRIGGER: This error occurred when the flow tried to update records: " + update},
	} {
		failed := fmt.Sprintf(`[{"id":"001000000000002AAA","success":false,"errors":[{"statusCode":%q,"message":%q,"fields":[]}]}]`, tc.code, tc.message)
		for _, mode := range []string{"fail", "skip"} {
			for _, locks := range []int{1, 5} {
				t.Run(fmt.Sprintf("%s, %s, %d", tc.name, mode, locks), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						var calls int
						tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
							calls++
							if calls <= locks {
								return reply(200, failed)
							}
							return reply(200, "["+success(2)+"]")
						})
						tx.bindings[0].resource.RejectedRecords = mode
						err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"test"`))
						if locks == 1 {
							require.NoError(t, err)
							require.Equal(t, 2, calls)
							return
						}
						// A lock that stays never drops the record, even in skip mode.
						require.ErrorContains(t, err, "Account UNABLE_TO_LOCK_ROW inside a trigger or flow at document 1. Check for other writers updating a related record")
						require.NotContains(t, err.Error(), "001000000000001AAA")
						require.Equal(t, 5, calls)
					})
				})
			}
		}
	}
}

// Salesforce can quote a refused value, and that value can contain anything.
func TestLockTextInValue(t *testing.T) {
	var calls int
	logs := captureLogs(t)
	tx := testTransactor(t, func(*http.Request) (*http.Response, error) {
		calls++
		return reply(200, `[{"id":null,"success":false,"errors":[{"statusCode":"STRING_TOO_LONG","message":"Name: data value too large: job failed: UNABLE_TO_LOCK_ROW (max length=20)","fields":["Name"]}]}]`)
	})
	tx.bindings[0].resource.RejectedRecords = "skip"
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", `"Name":"job failed: UNABLE_TO_LOCK_ROW"`)))
	require.Equal(t, 1, calls)
	require.Contains(t, logs.String(), "Account.Name STRING_TOO_LONG")
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	logs := new(bytes.Buffer)
	prev := log.StandardLogger().Out
	log.SetOutput(logs)
	t.Cleanup(func() { log.SetOutput(prev) })
	return logs
}

func captureEntries(t *testing.T) *logtest.Hook {
	t.Helper()
	prev := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	t.Cleanup(func() { log.StandardLogger().ReplaceHooks(prev) })
	return logtest.NewGlobal()
}

func requireUnmatched(t *testing.T, entries []*log.Entry, want ...int) {
	t.Helper()
	var counts []int
	for _, e := range entries {
		if count, ok := e.Data["unmatched"]; ok {
			require.IsType(t, 0, count)
			counts = append(counts, count.(int))
		}
	}
	require.Equal(t, want, counts)
}

func TestStoreNumberPrecision(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			var calls int
			accepted := []string{"0.1", "1e15", "1.5", "9007199254740994", "100000000000000020"}
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				rows := readPatch(t, req)
				require.Len(t, rows, len(accepted))
				var results []string
				for i, n := range accepted {
					var rec map[string]json.RawMessage
					require.NoError(t, json.Unmarshal(rows[i], &rec))
					require.Equal(t, n, string(rec["Serial__c"]))
					results = append(results, success(i))
				}
				return reply(200, "["+strings.Join(results, ",")+"]")
			})
			b := tx.bindings[0]
			b.resource.RejectedRecords = mode
			b.values = append(b.values, mappedField{"/Serial__c", field{Name: "Serial__c", Type: "double", Scale: 0}})
			bad := storeRequest(0, "sensitive", `"Serial__c":9007199254740993`)
			var good []pm.Request
			for i, n := range accepted {
				good = append(good, storeRequest(0, fmt.Sprint(i), `"Serial__c":`+n))
			}
			err := store(t.Context(), tx, append([]pm.Request{bad}, good...)...)
			if mode == "fail" {
				require.Error(t, err)
				require.Zero(t, calls)
				require.NoError(t, store(t.Context(), tx, good...))
			} else {
				require.NoError(t, err)
				require.Contains(t, logs.String(), "1 in this transaction")
			}
			require.Equal(t, 1, calls)
			msg := fmt.Sprint(err) + logs.String()
			require.Contains(t, msg, "Account.Serial__c")
			require.Contains(t, msg, "Text field")
			require.Contains(t, msg, "document 1")
			require.NotContains(t, msg, "9007199254740993")
			require.NotContains(t, msg, "sensitive")
		})
	}
}

// Salesforce keeps only the lowest 32 bits of a larger number, so 4294967303 became 7
// in a real org.
func TestWholeNumberRange(t *testing.T) {
	for _, tc := range []struct {
		kind, value string
		fits        bool
	}{
		{"int", "2147483647", true}, {"int", "2147483648", false}, {"int", "4294967303", false},
		{"int", "-2147483648", true}, {"int", "-2147483649", false}, {"int", "-4294967289", false},
		{"int", "2.147483647e9", true}, {"int", "2.147483648e9", false}, {"int", "1e300", false},
		{"int", "0", true}, {"int", "100.0", true}, {"int", "100.5", false},
		// The closest numbers to the 64-bit limits that double precision keeps.
		{"long", "9223372036854775000", true}, {"long", "9223372036854776000", false},
		{"long", "-9223372036854775000", true}, {"long", "-9223372036854776000", false}, {"long", "1e19", false},
		{"double", "4294967303", true}, {"double", "100.5", true},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.kind+" "+tc.value+" "+mode, func(t *testing.T) {
				var sent []string
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					var results []string
					for i, row := range readPatch(t, req) {
						sent = append(sent, string(row))
						results = append(results, success(i))
					}
					return reply(200, "["+strings.Join(results, ",")+"]")
				})
				b := tx.bindings[0]
				b.resource.RejectedRecords = mode
				b.values = []mappedField{{ptr: "/employees", field: field{Name: "NumberOfEmployees", Type: tc.kind, Nillable: true}}}
				hook := captureEntries(t)
				err := store(t.Context(), tx, storeRequest(0, "a", `"employees":`+tc.value), storeRequest(0, "b", `"employees":7`))
				const want = "Account.NumberOfEmployees NUMBER_OUTSIDE_VALID_RANGE"
				switch {
				case tc.fits:
					require.NoError(t, err)
					require.Contains(t, strings.Join(sent, ""), `"NumberOfEmployees":`+tc.value)
				case mode == "fail":
					require.ErrorContains(t, err, want)
					require.ErrorContains(t, err, "at document 1")
					require.Empty(t, sent)
				default:
					require.NoError(t, err)
					require.Len(t, sent, 1)
					require.Contains(t, sent[0], `"External_Key__c":"b"`)
					require.Contains(t, fmt.Sprint(hook.LastEntry().Message), want)
				}
			})
		}
	}
}

func TestBlankTextAndCheckbox(t *testing.T) {
	for _, mode := range []string{"keep", "clear"} {
		t.Run(mode, func(t *testing.T) {
			var calls int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				rows := readPatch(t, req)
				require.Len(t, rows, 2)
				require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"first","Canary__c":""}`, string(rows[0]))
				require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"second","Canary__c":" \t\n "}`, string(rows[1]))
				return reply(200, "["+success(1)+","+success(2)+"]")
			})
			tx.bindings[1].resource.NullValues = mode
			require.NoError(t, store(t.Context(), tx,
				storeRequest(1, "first", `"canary":""`),
				storeRequest(1, "second", `"canary":" \t\n "`)))
			if mode == "clear" {
				for _, nillable := range []bool{false, true} {
					tx.bindings[1].values = []mappedField{{"/Signal__c", field{Name: "Signal__c", Type: "boolean", Nillable: nillable}}}
					err := store(t.Context(), tx, storeRequest(1, "private", `"Signal__c":null`))
					require.ErrorContains(t, err, "Factory_Item__c.Signal__c cannot be null")
					require.NotContains(t, err.Error(), "private")
				}
			}
			require.Equal(t, 1, calls)
		})
	}
}

func TestStoreRejections(t *testing.T) {
	for _, tc := range []struct {
		field field
		value string
		code  string
	}{
		{field{Name: "Signal__c", Type: "picklist"}, `"sensitive"`, "INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST"},
		{field{Name: "Name", Type: "string"}, `"sensitive long text"`, "STRING_TOO_LONG"},
		{field{Name: "Serial__c", Type: "double"}, "12345678", "NUMBER_OUTSIDE_VALID_RANGE"},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.code+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				var calls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls++
					rows := readPatch(t, req)
					require.Len(t, rows, 1)
					require.JSONEq(t, fmt.Sprintf(`{"attributes":{"type":"Account"},"External_Key__c":"sensitive-key","%s":%s}`, tc.field.Name, tc.value), string(rows[0]))
					return reply(200, fmt.Sprintf(`[{"success":false,"created":true,"errors":[{"statusCode":"%s","fields":["%s","sensitive"],"message":"private message 001000000000001AAA"}]}]`, tc.code, tc.field.Name))
				})
				b := tx.bindings[0]
				b.resource.RejectedRecords = mode
				b.fields[tc.field.Name] = tc.field
				b.values = []mappedField{{ptr: "/value", field: tc.field}}
				err := store(t.Context(), tx, storeRequest(0, "sensitive-key", `"value":`+tc.value))
				require.Equal(t, 1, calls)
				want := "Account." + tc.field.Name + " " + tc.code + " at document 1"
				if mode == "fail" {
					require.ErrorContains(t, err, want)
				} else {
					require.NoError(t, err)
					require.Contains(t, logs.String(), "Skipped rejected records for Account (1 in this transaction). "+want)
				}
				for _, sensitive := range []string{"sensitive", "12345678", "private message", "001000000000001AAA"} {
					require.NotContains(t, fmt.Sprint(err), sensitive)
					require.NotContains(t, logs.String(), sensitive)
				}
			})
		}
	}
}

func TestMixedRowRejections(t *testing.T) {
	const response = `[
		{"success":true,"id":"001000000000001AAA","errors":[]},
		{"success":false,"id":"001000000000002AAA","created":false,"errors":[{"statusCode":"STRING_TOO_LONG","fields":["Name"],"message":"private"}]},
		{"success":false,"created":true,"errors":[{"statusCode":"DUPLICATES_DETECTED","fields":[],"message":"private"}]}
	]`
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			calls := 0
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				rows := readPatch(t, req)
				if calls == 2 {
					// In skip mode, the duplicate gets a second attempt.
					require.Len(t, rows, 1)
					return reply(200, `[{"success":false,"errors":[{"statusCode":"DUPLICATES_DETECTED","fields":[],"message":"private"}]}]`)
				}
				require.Len(t, rows, 3)
				return reply(200, response)
			})
			tx.bindings[0].resource.RejectedRecords = mode
			err := store(t.Context(), tx,
				storeRequest(0, "one", `"Name":"first"`),
				storeRequest(0, "private-key", `"Name":"private-value"`),
				storeRequest(0, "three", `"Name":"third"`))
			want := "Account.Name STRING_TOO_LONG at document 2"
			if mode == "skip" {
				require.Equal(t, 2, calls)
				require.NoError(t, err)
				require.Contains(t, logs.String(), want)
				require.Contains(t, logs.String(), "Skipped rejected records for Account (2 in this transaction)")
			} else {
				require.Equal(t, 1, calls)
				require.ErrorContains(t, err, want)
			}
			for _, sensitive := range []string{"private", "001000000000002AAA"} {
				require.NotContains(t, fmt.Sprint(err), sensitive)
				require.NotContains(t, logs.String(), sensitive)
			}
		})
	}
}

func TestSkippedWarnings(t *testing.T) {
	logs := captureLogs(t)
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		require.Len(t, readPatch(t, req), 1)
		return reply(200, `[{"success":false,"id":"","created":true,"errors":[{"statusCode":"DUPLICATES_DETECTED","fields":[],"message":"private"}]}]`)
	})
	tx.client.cfg.Advanced.BatchSize = 1
	for _, b := range tx.bindings {
		b.resource.RejectedRecords = "skip"
	}
	for range 2 {
		logs.Reset()
		require.NoError(t, store(t.Context(), tx,
			storeRequest(0, "one", `"Name":"first"`),
			storeRequest(1, "two", `"Name":"second"`),
			storeRequest(0, "three", `"Name":"third"`)))
		require.Equal(t, 3, strings.Count(logs.String(), "\n"))
		require.Equal(t, 2, strings.Count(logs.String(), "were skipped"))
		require.Equal(t, 2, strings.Count(logs.String(), "in this transaction"))
		require.Contains(t, logs.String(), "Skipped rejected records for Account (2 in this transaction). Account DUPLICATES_DETECTED at document 1")
		require.Contains(t, logs.String(), "Skipped rejected records for Factory_Item__c (1 in this transaction). Factory_Item__c DUPLICATES_DETECTED at document 2")
		require.NotContains(t, logs.String(), "private")
	}
}

func TestSkippedReasons(t *testing.T) {
	for _, first := range []string{"STRING_TOO_LONG", "FIELD_INTEGRITY_EXCEPTION"} {
		t.Run(first, func(t *testing.T) {
			codes := []string{"STRING_TOO_LONG", "FIELD_INTEGRITY_EXCEPTION", "ENTITY_IS_LOCKED", "INVALID_EMAIL_ADDRESS", "INACTIVE_OWNER_OR_USER", "MALFORMED_ID"}
			if first == codes[1] {
				codes[0], codes[1] = codes[1], codes[0]
			}
			var docs []pm.Request
			for i := range len(codes) + 1 {
				docs = append(docs, storeRequest(0, fmt.Sprint(i), `"Name":"private"`))
			}
			spec := testSpec()
			spec.Bindings[0].ResourceConfigJson = []byte(strings.Replace(accountConfig, "{", `{"rejected_records":"skip",`, 1))
			entries := runStoreRounds(t, spec, func(req *http.Request) (*http.Response, error) {
				var results []string
				for _, code := range append([]string{first}, codes...) {
					results = append(results, fmt.Sprintf(`{"success":false,"errors":[{"statusCode":%q,"fields":["Name","private"],"message":"private"}]}`, code))
				}
				return reply(200, "["+strings.Join(results, ",")+"]")
			}, docs)
			var summaries, warnings int
			for _, e := range entries {
				require.NotContains(t, e.Message, "private")
				if e.Level != log.WarnLevel {
					continue
				}
				if e.Data["eventType"] == "connectorStatus" {
					warnings++
					require.Contains(t, e.Message, first)
					require.NotContains(t, e.Message, codes[1])
					continue
				}
				summaries++
				require.Contains(t, e.Message, "(7 in this transaction)")
				for i, code := range codes[:5] {
					require.Equal(t, 1, strings.Count(e.Message, code))
					require.Contains(t, e.Message, fmt.Sprintf("Account.Name %s at document %d. %s", code, []int{1, 3, 4, 5, 6}[i], errorCodes[code].advice))
				}
				require.NotContains(t, e.Message, codes[5])
			}
			require.Equal(t, 1, summaries)
			require.Equal(t, 1, warnings)
		})
	}
}

func TestUnknownBadRequest(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		for _, body := range []string{`[{"errorCode":"INVALID_INPUT","message":"private"}]`, "private"} {
			t.Run(mode, func(t *testing.T) {
				logs := captureLogs(t)
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					return reply(400, body)
				})
				tx.bindings[0].resource.RejectedRecords = mode
				err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
				require.ErrorContains(t, err, "HTTP 400")
				require.ErrorContains(t, err, "field mappings, data types and Salesforce validation rules")
				require.NotContains(t, err.Error()+logs.String(), "private")
				if strings.Contains(body, "INVALID_INPUT") {
					require.ErrorContains(t, err, "INVALID_INPUT")
				}
			})
		}
	}
}

func TestStoreBadRequest(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			var calls int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				require.Len(t, readPatch(t, req), 1)
				return reply(400, `[{"errorCode":"STRING_TOO_LONG","message":"private message with sensitive value and 001000000000001AAA"}]`)
			})
			tx.bindings[0].resource.RejectedRecords = mode
			err := store(t.Context(), tx, storeRequest(0, "private-key", `"Name":"sensitive value"`))
			require.Equal(t, 1, calls)
			require.ErrorContains(t, err, "Account")
			require.ErrorContains(t, err, "HTTP 400")
			require.ErrorContains(t, err, "STRING_TOO_LONG")
			require.ErrorContains(t, err, "Shorten")
			require.ErrorContains(t, err, "Salesforce field length")
			for _, s := range []string{"private", "sensitive", "001000000000001AAA"} {
				require.NotContains(t, err.Error(), s)
				require.NotContains(t, logs.String(), s)
			}
		})
	}
}

func TestCaseCollisionAcrossBatches(t *testing.T) {
	var calls int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		calls++
		return reply(200, "["+success(calls)+"]")
	})
	tx.client.cfg.Advanced.BatchSize = 1
	tx.bindings[1].resource.RejectedRecords = "skip"
	err := store(t.Context(), tx,
		storeRequest(1, "Straße", `"Name":"first"`),
		storeRequest(1, "another", `"Name":"second"`),
		storeRequest(1, "STRASSE", `"Name":"last"`))
	require.ErrorContains(t, err, "Factory_Item__c.External_Key__c")
	require.NotContains(t, err.Error(), "Straße")
	require.NotContains(t, err.Error(), "STRASSE")
	require.Equal(t, 1, calls)
	require.NoError(t, store(t.Context(), tx, storeRequest(1, "STRASSE", `"Name":"next transaction"`)))
}

func TestKeyComparison(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		sensitive, folded   bool
	}{
		{"trim", " \tprivate-key\n", "private-key", true, true},
		{"line feed", "private\nkey", "private key", true, true},
		{"accented case", "private-É", "private-é", false, true},
		{"sharp s", "private-ß", "private-SS", false, true},
		{"dotted i", "private-İ", "private-i", false, false},
		{"different accents", "private-e", "private-é", false, false},
	} {
		for binding, collision := range []bool{tc.sensitive, tc.folded} {
			for _, size := range []int{1, 200} {
				t.Run(fmt.Sprintf("%s/binding=%d/batch=%d", tc.name, binding, size), func(t *testing.T) {
					var sent []string
					tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
						var results []string
						for _, raw := range readPatch(t, req) {
							var rec record
							require.NoError(t, json.Unmarshal(raw, &rec))
							sent = append(sent, rec[keyName].(string))
							results = append(results, success(len(sent)))
						}
						return reply(200, "["+strings.Join(results, ",")+"]")
					})
					tx.client.cfg.Advanced.BatchSize = size
					b := tx.bindings[binding]
					b.resource.RejectedRecords = "skip"
					err := store(t.Context(), tx,
						storeRequest(uint32(binding), tc.first, `"Name":"first"`),
						storeRequest(uint32(binding), "other", `"Name":"other"`),
						storeRequest(uint32(binding), tc.second, `"Name":"last"`))
					if !collision {
						require.NoError(t, err)
						require.Equal(t, []string{tc.first, "other", tc.second}, sent)
						return
					}
					require.ErrorContains(t, err, b.resource.Object+"."+keyName)
					require.NotContains(t, err.Error(), "private")
					if size == 1 {
						require.Equal(t, []string{tc.first}, sent)
					} else {
						require.Empty(t, sent)
					}
				})
			}
		}
	}
}

func TestBatchLimits(t *testing.T) {
	var counts []int
	var sizes []int64
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		counts = append(counts, len(rows))
		sizes = append(sizes, req.ContentLength)
		results := make([]string, len(rows))
		for i := range rows {
			results[i] = success(i)
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	var requests []pm.Request
	for i := range 201 {
		requests = append(requests, storeRequest(0, fmt.Sprintf("%03d", i), `"Name":"éé<&"`))
	}
	require.NoError(t, store(t.Context(), tx, requests...))
	require.Equal(t, []int{200, 1}, counts)
	tx.client.cfg.Advanced.MaxBatchBytes = int(sizes[1])
	require.NoError(t, store(t.Context(), tx, requests[:2]...))
	require.Equal(t, []int{200, 1, 1, 1}, counts)
	tx.client.cfg.Advanced.MaxBatchBytes--
	require.ErrorContains(t, store(t.Context(), tx, requests[0]), "advanced.max_batch_bytes")
	require.Len(t, counts, 4)
}

type generatedStoreStream func() pm.Request

func (s generatedStoreStream) RecvMsg(req *pm.Request) error {
	*req = s()
	return nil
}

func (generatedStoreStream) Send(*pm.Response) error { return nil }

func TestPendingBytesAcrossBindings(t *testing.T) {
	const width = 120 << 10
	const capacity = maxPendingBytes / width
	var read, written int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		require.Equal(t, http.MethodPatch, req.Method)
		require.Greater(t, req.ContentLength, int64(width))
		require.Equal(t, fmt.Sprintf("%s/Object%04d__c/%s", collectionsPath, written, keyName), req.URL.Path)
		written++
		return reply(200, "["+success(written)+"]")
	})
	template := *tx.bindings[0]
	tx.bindings = nil
	for i := range 2 * capacity {
		b := template
		b.resource.Object = fmt.Sprintf("Object%04d__c", i)
		tx.bindings = append(tx.bindings, &b)
	}
	fields := fmt.Sprintf(`"canary":%q`, strings.Repeat("x", width))
	stream := generatedStoreStream(func() pm.Request {
		require.LessOrEqual(t, (read-written)*width, maxPendingBytes)
		if read == capacity+1 {
			require.Equal(t, capacity, written)
		}
		if read == len(tx.bindings) {
			return pm.Request{StartCommit: &pm.Request_StartCommit{}}
		}
		read++
		return storeRequest(uint32(read-1), "key", fields)
	})
	_, err := tx.Store(m.NewStoreIterator(t.Context(), stream, &pm.Request{Flush: &pm.Request_Flush{}}))
	require.NoError(t, err)
	require.Equal(t, len(tx.bindings), written)
}

func TestStoreRequestCount(t *testing.T) {
	for _, bindings := range []int{1, 2} {
		t.Run(fmt.Sprintf("bindings=%d", bindings), func(t *testing.T) {
			counts := make(map[string][]int)
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				rows := readPatch(t, req)
				counts[req.URL.Path] = append(counts[req.URL.Path], len(rows))
				results := make([]string, len(rows))
				for i := range rows {
					results[i] = success(i)
				}
				return reply(200, "["+strings.Join(results, ",")+"]")
			})
			var requests []pm.Request
			for i := range 1000 {
				requests = append(requests, storeRequest(uint32(i/(1000/bindings)), fmt.Sprintf("key-%04d", i), `"Name":"small"`))
			}
			require.NoError(t, store(t.Context(), tx, requests...))
			require.Len(t, counts, bindings)
			for _, b := range tx.bindings[:bindings] {
				got := counts[collectionsPath+"/"+b.resource.Object+"/"+keyName]
				if bindings == 1 {
					require.Equal(t, []int{200, 200, 200, 200, 200}, got)
				} else {
					require.Len(t, got, 3)
					require.Equal(t, []int{200, 200, 100}, got)
				}
			}
		})
	}
}

// Count the data session separately from preview-next's empty recovery
// session, which repeats Apply and Open.
func TestSessionRequestCount(t *testing.T) {
	var startup []string
	driver := metadataDriver(t, &startup, testObject)
	tx, _, _, err := driver.NewTransactor(t.Context(), openRequest(testSpec()), m.NewBindingEvents())
	require.NoError(t, err)
	defer tx.Destroy()
	require.Len(t, startup, 5) // grant, versions, limits and two describes

	tr := tx.(*transactor)
	var sizes []int
	tr.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		sizes = append(sizes, len(rows))
		results := make([]string, len(rows))
		for i := range rows {
			results[i] = success(i)
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	fields := fmt.Sprintf(`"canary":%q`, strings.Repeat("x", 1024))
	for round, n := range []int{2000, 2000, 1000} {
		docs := make([]pm.Request, n)
		for i := range docs {
			docs[i] = storeRequest(uint32(i/(n/2)), fmt.Sprintf("%d-%04d", round, i), fields)
		}
		require.NoError(t, store(t.Context(), tr, docs...))
	}
	require.Len(t, sizes, 26)
	for _, size := range sizes[:20] {
		require.Equal(t, 200, size)
	}
	require.Equal(t, []int{200, 200, 100, 200, 200, 100}, sizes[20:])
}

func TestStoreMergesPartialUpdates(t *testing.T) {
	for _, separate := range []bool{false, true} {
		t.Run(fmt.Sprintf("clearInNextTransaction=%t", separate), func(t *testing.T) {
			var calls int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				rows := readPatch(t, req)
				calls++
				switch calls {
				case 1:
					require.Len(t, rows, 2)
					if separate {
						require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"Key","Name":"second","Canary__c":"first","Signal__c":"NEW"}`, string(rows[0]))
					} else {
						require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"Key","Name":"second","Canary__c":null,"Signal__c":"NEW"}`, string(rows[0]))
					}
					require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"key","Name":"neighbor"}`, string(rows[1]))
					return reply(200, "["+success(1)+","+success(2)+"]")
				case 2:
					require.Len(t, rows, 1)
					require.JSONEq(t, `{"attributes":{"type":"Factory_Item__c"},"External_Key__c":"null","Name":"first","Canary__c":"","Signal__c":false}`, string(rows[0]))
				case 3:
					require.Len(t, rows, 1)
					require.JSONEq(t, `{"attributes":{"type":"Account"},"External_Key__c":"Key","Canary__c":null}`, string(rows[0]))
				}
				return reply(200, "["+success(1)+"]")
			})
			updates := []pm.Request{
				storeRequest(0, "Key", `"Name":"first","canary":"first"`),
				storeRequest(0, "Key", `"Name":"second","Signal__c":"NEW"`),
			}
			clearCanary := storeRequest(0, "Key", `"canary":null`)
			if !separate {
				updates = append(updates, clearCanary)
			}
			updates = append(updates,
				storeRequest(0, "key", `"Name":"neighbor"`),
				storeRequest(1, "null", `"Name":"first","canary":"","Signal__c":true`),
				storeRequest(1, "null", `"canary":null,"Signal__c":false`))
			require.NoError(t, store(t.Context(), tx, updates...))
			if separate {
				require.NoError(t, store(t.Context(), tx, clearCanary))
				require.Equal(t, 3, calls)
			} else {
				require.Equal(t, 2, calls)
			}
		})
	}
}

func TestRejectInvalidDocuments(t *testing.T) {
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		t.Fatalf("unexpected write %s", req.Method)
		return nil, nil
	})
	for _, doc := range []string{`{}`, `{"External_Key__c":null}`, `{"External_Key__c":""}`, `{"External_Key__c":3}`, `{"External_Key__c":"different"}`} {
		r := storeRequest(0, "secret", `"Name":"private"`)
		r.Store.DocJson = []byte(doc)
		err := store(t.Context(), tx, r)
		require.ErrorContains(t, err, "Account.External_Key__c")
		require.NotContains(t, err.Error(), "secret")
	}
	r := storeRequest(0, "secret", `"Name":"private"`)
	r.Store.KeyPacked = tuple.Tuple{"secret", "extra"}.Pack()
	require.ErrorContains(t, store(t.Context(), tx, r), "one nonempty string key")
	require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, "secret", `"Name":null`)), "cannot clear")
	require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, "secret", `"Name":{"nested":"private"}`)), "Account.Name")
	for i, b := range tx.bindings {
		for _, mode := range []string{"fail", "skip"} {
			b.resource.RejectedRecords = mode
			for _, key := range []string{"", " \t\n", "\u2003"} {
				for _, fields := range []string{`"Name":"private"`, tombstone} {
					err := store(t.Context(), tx, storeRequest(uint32(i), key, fields))
					if mode == "skip" || (fields == tombstone && b.resource.DeleteMode == "ignore") {
						require.NoError(t, err)
					} else {
						require.ErrorContains(t, err, "one nonempty string key")
					}
				}
			}
		}
	}
}

func TestStoreProtocolErrors(t *testing.T) {
	for _, body := range []string{
		"[]", "[" + success(1) + "," + success(2) + "]", "[null]",
		`[{"success":true,"errors":[]}]`,
		`[{"success":true,"id":"invalid","errors":[]}]`,
		`[{"success":true,"id":"001000000000001AAB","errors":[]}]`,
		`[{"success":true,"id":"001000000000001AAA"}]`,
		`[{"success":false,"errors":[]}]`,
		`[{"success":false,"id":"invalid","errors":[{"statusCode":"STRING_TOO_LONG"}]}]`,
		`[{"success":false,"id":"001000000000001AAB","errors":[{"statusCode":"STRING_TOO_LONG"}]}]`,
		`[{"success":false,"created":true,"errors":[{"statusCode":"INVALID_FIELD"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"INVALID_FIELD_FOR_INSERT_UPDATE"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"JSON_PARSER_ERROR"}]}]`,
		`[{"success":true,"id":"001000000000001AAA","errors":[{"statusCode":"ENTITY_IS_LOCKED"}]}]`,
		`[{"errors":[{"statusCode":"DUPLICATE_VALUE"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"DUPLICATE_VALUE"},{"statusCode":"INSUFFICIENT_ACCESS_OR_READONLY"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"INVALID_SESSION_ID"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"REQUEST_LIMIT_EXCEEDED"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"DUPLICATE_EXTERNAL_ID"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"UNRECOGNIZED_CODE","fields":["private"],"message":"private"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"private value"}]}]`,
		`[{"success":false,"errors":[{"statusCode":"A01000000000001AAA"}]}]`,
	} {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			return reply(200, body)
		})
		tx.bindings[0].resource.RejectedRecords = "skip"
		err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
		require.ErrorContains(t, err, "Account", body)
		require.NotContains(t, err.Error(), "private")
		require.NotContains(t, err.Error(), "A01000000000001AAA")
		require.Equal(t, 1, calls)
	}
}

func TestStaleReplay(t *testing.T) {
	var calls int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		calls++
		rows := readPatch(t, req)
		if bytes.Contains(rows[0], []byte("repaired")) {
			return reply(200, "["+success(1)+"]")
		}
		return reply(200, `[{"success":false,"errors":[{"statusCode":"FIELD_CUSTOM_VALIDATION_EXCEPTION","fields":["Name"],"message":"sensitive"}]}]`)
	})
	old := storeRequest(0, "k", `"Name":"sensitive"`)
	for range 2 {
		err := store(t.Context(), tx, old)
		require.ErrorContains(t, err, "Account.Name FIELD_CUSTOM_VALIDATION_EXCEPTION at document 1")
		require.NotContains(t, err.Error(), "sensitive")
	}
	tx.bindings[0].resource.RejectedRecords = "skip"
	require.NoError(t, store(t.Context(), tx, old))
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "k", `"Name":"repaired"`)))
	require.Equal(t, 4, calls)
}

// The server can apply a patch before the connection fails. Flow must get
// no commit response until a replay has resolved the outcome.
func TestIntegrationRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local Salesforce transaction test")
	}
	// RunTransactions starts a process-lifetime progress logger, so it
	// cannot run under synctest. Keep all attempts and shorten the wait.
	backoff := requestRetry.InitialBackoff
	t.Cleanup(func() { requestRetry.InitialBackoff = backoff })
	requestRetry.InitialBackoff = time.Millisecond
	open := &pm.Request_Open{Materialization: testSpec(), Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
	saved := map[string]string{}
	var writes int
	for _, replay := range []bool{false, true} {
		driver := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case tokenPath:
				return reply(200, `{"access_token":"test"}`)
			case "/services/data/":
				return reply(200, `[{"version":"62.0"}]`)
			case apiPath + "/limits":
				return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":9999}}`)
			case apiPath + "/sobjects/Account/describe", apiPath + "/sobjects/Factory_Item__c/describe":
				body, err := json.Marshal(testObject(strings.Split(req.URL.Path, "/")[5]))
				require.NoError(t, err)
				return reply(200, string(body))
			case collectionsPath + "/Account/" + keyName:
				rows := readPatch(t, req)
				require.Len(t, rows, 1)
				var rec struct {
					Key  string `json:"External_Key__c"`
					Name string `json:"Name"`
				}
				require.NoError(t, json.Unmarshal(rows[0], &rec))
				saved[rec.Key] = rec.Name
				writes++
				if !replay {
					return nil, io.ErrUnexpectedEOF
				}
				return reply(200, "["+success(1)+"]")
			default:
				t.Fatal("unexpected request")
				return nil, nil
			}
		})}
		stream := &storeStream{requests: []pm.Request{
			{Acknowledge: &pm.Request_Acknowledge{}},
			{Flush: &pm.Request_Flush{}},
			storeRequest(0, "key", `"Name":"saved"`),
			{StartCommit: &pm.Request_StartCommit{}},
			{Acknowledge: &pm.Request_Acknowledge{}},
		}}
		err := m.RunTransactions(t.Context(), driver, stream, open, log.InfoLevel)
		if !replay {
			require.ErrorContains(t, err, "transactor.Store")
			require.Len(t, stream.responses, 3)
			require.Equal(t, 5, writes)
		} else {
			require.NoError(t, err)
			require.Len(t, stream.responses, 5)
			require.NotNil(t, stream.responses[3].StartedCommit)
			require.Nil(t, stream.responses[3].StartedCommit.State)
			require.NotNil(t, stream.responses[4].Acknowledged)
			require.Equal(t, 6, writes)
		}
		require.Nil(t, stream.responses[0].Opened.RuntimeCheckpoint)
		require.NotNil(t, stream.responses[1].Acknowledged)
		require.NotNil(t, stream.responses[2].Flushed)
		require.Equal(t, map[string]string{"key": "saved"}, saved)
	}
}

func runStoreRounds(t *testing.T, spec *pf.MaterializationSpec, send roundTripFunc, rounds ...[]pm.Request) []*log.Entry {
	t.Helper()
	stream, entries, err := runTransactions(t, spec, send, rounds...)
	require.NoError(t, err)
	require.Len(t, stream.responses, 2+3*len(rounds))
	for i := range rounds {
		require.NotNil(t, stream.responses[3+3*i].StartedCommit)
		require.NotNil(t, stream.responses[4+3*i].Acknowledged)
	}
	return entries
}

func runTransactions(t *testing.T, spec *pf.MaterializationSpec, send roundTripFunc, rounds ...[]pm.Request) (*storeStream, []*log.Entry, error) {
	t.Helper()
	prev := log.StandardLogger().ReplaceHooks(make(log.LevelHooks))
	defer log.StandardLogger().ReplaceHooks(prev)
	hook := logtest.NewGlobal()
	var calls []string
	metadata := metadataDriver(t, &calls, testObject)
	driver := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == "PATCH" {
			return send(req)
		}
		return metadata.transport.RoundTrip(req)
	})}
	open := &pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
	ack := pm.Request{Acknowledge: &pm.Request_Acknowledge{}}
	stream := &storeStream{requests: []pm.Request{ack}}
	for _, docs := range rounds {
		stream.requests = append(stream.requests, pm.Request{Flush: &pm.Request_Flush{}})
		stream.requests = append(stream.requests, docs...)
		stream.requests = append(stream.requests, pm.Request{StartCommit: &pm.Request_StartCommit{}}, ack)
	}
	err := m.RunTransactions(t.Context(), driver, stream, open, log.InfoLevel)
	return stream, hook.AllEntries(), err
}

func TestSkippedTransactions(t *testing.T) {
	spec := testSpec()
	spec.Bindings[0].ResourceConfigJson = json.RawMessage(strings.Replace(accountConfig, "{", `{"rejected_records":"skip",`, 1))
	first := storeRequest(0, "private", `"Name":"first"`)
	second := storeRequest(0, "other", `"Name":"second"`)
	entries := runStoreRounds(t, spec, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		if len(rows) == 1 {
			return reply(200, `[{"success":false,"errors":[{"statusCode":"DUPLICATE_VALUE","message":"private"}]}]`)
		}
		require.Len(t, rows, 2)
		return reply(200, `[{"success":false,"errors":[{"statusCode":"STRING_TOO_LONG","message":"private"}]},{"success":false,"errors":[{"statusCode":"ENTITY_IS_LOCKED"}]}]`)
	}, []pm.Request{first}, []pm.Request{first, second})
	var statuses, summaries []string
	for _, e := range entries {
		require.NotContains(t, e.Message, "private")
		if e.Level == log.WarnLevel {
			if e.Data["eventType"] == "connectorStatus" {
				statuses = append(statuses, e.Message)
			} else {
				summaries = append(summaries, e.Message)
			}
		}
		if e.Message == "transaction health" {
			require.Equal(t, "unchecked", e.Data["verdict"])
		}
	}
	require.Len(t, statuses, 1)
	require.Contains(t, statuses[0], "Account")
	require.Contains(t, statuses[0], "DUPLICATE_VALUE")
	require.Contains(t, statuses[0], "duplicate")
	require.Len(t, summaries, 2)
	require.Contains(t, summaries[0], "(1 in this transaction). Account DUPLICATE_VALUE at document 1")
	require.Contains(t, summaries[1], "(2 in this transaction). Account STRING_TOO_LONG at document 1")
}

func TestStoreRowStats(t *testing.T) {
	one := storeRequest(0, "one", `"Name":"first"`)
	for _, tc := range []struct {
		name string
		docs []pm.Request
	}{
		{"merged", []pm.Request{one, storeRequest(0, "one", `"canary":"next"`)}},
		{"ignored", []pm.Request{storeRequest(1, "one", `"Name":"first"`), storeRequest(1, "two", tombstone)}},
		{"unmatched", []pm.Request{one, storeRequest(0, "two", tombstone)}},
		{"missing then created", []pm.Request{storeRequest(0, "one", tombstone), one}},
		{"one-to-one", []pm.Request{one, storeRequest(0, "two", `"Name":"second"`)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := runStoreRounds(t, flagSpec(), func(req *http.Request) (*http.Response, error) {
				var results []string
				for i := range readPatch(t, req) {
					if req.URL.Query().Has("updateOnly") {
						results = append(results, refusedRow("NOT_FOUND", ""))
					} else {
						results = append(results, success(i))
					}
				}
				return reply(200, "["+strings.Join(results, ",")+"]")
			}, tc.docs)
			var judged int
			for _, e := range entries {
				if e.Message != "transaction health" || e.Data["recovery"] == true {
					continue
				}
				judged++
				if tc.name == "one-to-one" {
					require.Equal(t, "ok", e.Data["verdict"])
					require.Equal(t, m.FidelityTotal, e.Data["fidelity"])
				} else {
					require.Equal(t, "unchecked", e.Data["verdict"])
					require.Equal(t, m.FidelityNone, e.Data["fidelity"])
				}
			}
			require.Equal(t, 1, judged)
		})
	}
}

func TestAlreadyGoneRowStats(t *testing.T) {
	for _, key := range []string{"Id", keyName} {
		t.Run(key, func(t *testing.T) {
			spec := testSpec()
			spec.Bindings[0].ResourceConfigJson = []byte(fmt.Sprintf(`{"object":"Account","external_id_field":%q,"update_only":true,"delete_mode":"flag","deleted_field":"Deleted__c"}`, key))
			entries := runStoreRounds(t, spec, func(req *http.Request) (*http.Response, error) {
				require.Len(t, readPatch(t, req), 2)
				if key == keyName {
					return reply(200, "["+refusedRow("NOT_FOUND", "")+","+refusedRow("NOT_FOUND", "")+"]")
				}
				return reply(200, `[{"success":false,"errors":[{"statusCode":"ENTITY_IS_DELETED"}]},
					{"success":false,"errors":[{"statusCode":"INVALID_CROSS_REFERENCE_KEY"}]}]`)
			}, []pm.Request{storeRequest(0, "001000000000001", tombstone), storeRequest(0, "001000000000002", tombstone)})
			requireUnmatched(t, entries, 2)
			var verdicts []any
			for _, e := range entries {
				if e.Message == "transaction health" && e.Data["recovery"] != true {
					verdicts = append(verdicts, e.Data["verdict"])
				}
			}
			require.Equal(t, []any{"unchecked"}, verdicts)
		})
	}
}

func TestOversizeReplay(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			var calls int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				rows := readPatch(t, req)
				require.Len(t, rows, 1)
				require.Contains(t, string(rows[0]), "valid")
				return reply(200, "["+success(1)+"]")
			})
			tx.client.cfg.Advanced.MaxBatchBytes = 160
			tx.bindings[0].resource.RejectedRecords = mode
			bad := storeRequest(0, "private", fmt.Sprintf(`"Name":%q`, strings.Repeat("x", 100)))
			good := storeRequest(0, "valid", `"Name":"ok"`)
			for range 2 {
				err := store(t.Context(), tx, bad, good)
				if mode == "fail" {
					require.ErrorContains(t, err, "advanced.max_batch_bytes")
					require.NotContains(t, err.Error(), "private")
				} else {
					require.NoError(t, err)
				}
			}
			if mode == "skip" {
				require.Equal(t, 2, calls)
				require.Equal(t, 2, strings.Count(logs.String(), "(1 in this transaction)"))
				require.Equal(t, 2, strings.Count(logs.String(), "advanced.max_batch_bytes"))
				require.NotContains(t, logs.String(), "private")
			} else {
				require.Zero(t, calls)
			}
		})
	}
}

func TestRowErrorClassification(t *testing.T) {
	for _, code := range []string{"ENTITY_IS_LOCKED", "DUPLICATE_VALUE", "MAINTENANCE", "SERVER_UNAVAILABLE"} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(code+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					logs := captureLogs(t)
					var batches []int
					var rejected json.RawMessage
					tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
						rows := readPatch(t, req)
						batches = append(batches, len(rows))
						failure := fmt.Sprintf(`{"success":false,"errors":[{"statusCode":%q,"fields":[]}]}`, code)
						if len(batches) == 1 {
							require.Len(t, rows, 2)
							rejected = rows[1]
							return reply(200, "["+success(1)+","+failure+"]")
						}
						require.Equal(t, []json.RawMessage{rejected}, rows)
						return reply(200, "["+failure+"]")
					})
					tx.bindings[0].resource.RejectedRecords = mode
					err := store(t.Context(), tx, storeRequest(0, "one", `"Name":"ok"`), storeRequest(0, "two", `"Name":"bad"`))
					if code == "MAINTENANCE" || code == "SERVER_UNAVAILABLE" {
						require.ErrorContains(t, err, "after 5 attempts")
						require.ErrorContains(t, err, code)
						require.Equal(t, []int{2, 1, 1, 1, 1}, batches)
						require.NotContains(t, logs.String(), "Skipped")
					} else {
						want := []int{2}
						if code == "DUPLICATE_VALUE" && mode == "skip" {
							want = []int{2, 1} // a duplicate gets a second attempt
						}
						require.Equal(t, want, batches)
						if mode == "fail" {
							require.ErrorContains(t, err, code)
							require.NotContains(t, logs.String(), "Skipped")
						} else {
							require.NoError(t, err)
							require.Equal(t, 1, strings.Count(logs.String(), "(1 in this transaction). Account "+code+" at document 2"))
						}
					}
				})
			})
		}
	}
}

// A refused currency code has its own advice. Other picklists keep theirs.
func TestRefusedCurrencyCode(t *testing.T) {
	const currency = "Activate this currency in Salesforce or correct the code"
	const picklist = "Use an allowed picklist API value for this record type"
	for _, tc := range []struct{ field, want, other string }{
		{"CurrencyIsoCode", currency, picklist},
		{"Signal__c", picklist, currency},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.field+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				tx := testTransactor(t, func(*http.Request) (*http.Response, error) {
					return reply(200, fmt.Sprintf(`[{"success":false,"errors":[{"statusCode":"INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST","fields":[%q],"message":"private"}]}]`, tc.field))
				})
				b := tx.bindings[0]
				b.fields["CurrencyIsoCode"] = field{Name: "CurrencyIsoCode", Type: "picklist"}
				b.resource.RejectedRecords = mode
				err := store(t.Context(), tx, storeRequest(0, "one", `"Name":"new"`))
				text := logs.String()
				if mode == "fail" {
					require.Error(t, err)
					text = err.Error()
				} else {
					require.NoError(t, err)
				}
				require.Contains(t, text, "Account."+tc.field+" INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST at document 1. "+tc.want)
				require.NotContains(t, text, tc.other)
				require.NotContains(t, text, "private")
			})
		}
	}
}

func TestRowErrorDetails(t *testing.T) {
	const length = `{"statusCode":"STRING_TOO_LONG","fields":["Name"],"message":"private"}`
	const picklist = `{"statusCode":"INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST","fields":["Signal__c"]}`
	for _, tc := range []struct {
		name, failures string
		want           []string
	}{
		{"empty", `{"statusCode":"INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST","fields":[]}`, []string{"Account INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST"}},
		{"unknown", `{"statusCode":"INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST","fields":["private"]}`, []string{"Account INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST"}},
		{"length first", length + "," + picklist, []string{"Account.Name STRING_TOO_LONG", "Account.Signal__c INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST"}},
		{"length last", picklist + "," + length, []string{"Account.Name STRING_TOO_LONG", "Account.Signal__c INVALID_OR_NULL_FOR_RESTRICTED_PICKLIST"}},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					return reply(200, `[{"success":false,"errors":[`+tc.failures+`]}]`)
				})
				tx.bindings[0].resource.RejectedRecords = mode
				err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
				if mode == "skip" {
					require.NoError(t, err)
					require.Equal(t, 1, strings.Count(logs.String(), "(1 in this transaction)"))
				} else {
					require.Error(t, err)
				}
				message := fmt.Sprint(err) + logs.String()
				for _, want := range tc.want {
					require.Contains(t, message, want+" at document 1")
				}
				require.NotContains(t, message, keyName)
				require.NotContains(t, message, "private")
			})
		}
	}
}

func TestSkippedPatchKeepsBatches(t *testing.T) {
	var batches []int
	var flagged []string
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		var results []string
		if req.URL.Query().Has("updateOnly") {
			for _, raw := range rows {
				var rec record
				require.NoError(t, json.Unmarshal(raw, &rec))
				flagged = append(flagged, rec[keyName].(string))
			}
		} else {
			batches = append(batches, len(rows))
		}
		for i := range rows {
			results = append(results, success(i))
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	tx.client.cfg.Advanced.MaxBatchBytes = 250
	flagDeletes(tx.bindings[0])
	tx.bindings[0].resource.RejectedRecords = "skip"
	big := fmt.Sprintf(`"Name":%q`, strings.Repeat("x", 200))
	require.NoError(t, store(t.Context(), tx,
		storeRequest(0, "a", `"Name":"ok"`), storeRequest(0, "b", big),
		storeRequest(0, "c", `"Name":"ok"`), storeRequest(0, "d", tombstone),
		storeRequest(0, "d", big), storeRequest(0, "e", tombstone)))
	require.Equal(t, []int{2}, batches)
	require.Equal(t, []string{"d", "e"}, flagged)
}

func TestMergedPatchOverflow(t *testing.T) {
	var patches []string
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		require.Len(t, rows, 1)
		patches = append(patches, string(rows[0]))
		return reply(200, "["+success(1)+"]")
	})
	tx.client.cfg.Advanced.MaxBatchBytes = 130
	require.NoError(t, store(t.Context(), tx,
		storeRequest(0, "a", `"Name":"twenty characters..."`),
		storeRequest(0, "a", `"canary":"another twenty chars"`)))
	require.Len(t, patches, 2)
	require.Contains(t, patches[0], "Name")
	require.Contains(t, patches[1], "Canary__c")
	require.NotContains(t, patches[1], "Name")
}

func heapBytes() int64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

func TestKeyMemory(t *testing.T) {
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		var results []string
		for i := range readPatch(t, req) {
			results = append(results, success(i))
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	retained := func(width int) int64 {
		before := heapBytes()
		var read int
		var size int64
		stream := generatedStoreStream(func() pm.Request {
			if read == 2048 {
				size = heapBytes() - before
				return pm.Request{StartCommit: &pm.Request_StartCommit{}}
			}
			read++
			return storeRequest(0, fmt.Sprintf("%0*d", width, read), `"Name":"x"`)
		})
		_, err := tx.Store(m.NewStoreIterator(t.Context(), stream, &pm.Request{Flush: &pm.Request_Flush{}}))
		require.NoError(t, err)
		return size
	}
	short, long := retained(16), retained(4096)
	// Retaining the long strings alone would add 8 MiB.
	require.Less(t, long-short, int64(2<<20))
}

// Each binding's keys are released when its documents end, before the next binding.
func TestKeysReleasedPerBinding(t *testing.T) {
	const keys = 20000
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		var results []string
		for i := range readPatch(t, req) {
			results = append(results, success(i))
		}
		return reply(200, "["+strings.Join(results, ",")+"]")
	})
	before := heapBytes()
	var read int
	var first, second int64
	stream := generatedStoreStream(func() pm.Request {
		switch read++; read {
		case keys:
			first = heapBytes() - before
		case keys + 202: // the second binding has started
			second = heapBytes() - before
			return pm.Request{StartCommit: &pm.Request_StartCommit{}}
		}
		return storeRequest(uint32((read-1)/keys), fmt.Sprintf("%08d", read), `"Name":"x"`)
	})
	_, err := tx.Store(m.NewStoreIterator(t.Context(), stream, &pm.Request{Flush: &pm.Request_Flush{}}))
	require.NoError(t, err)
	require.Less(t, second, first/2, "%d bytes in the first binding, %d in the second", first, second)
}

func TestCollisionAfterSkippedRows(t *testing.T) {
	for _, first := range []string{tombstone, `"Signal__c":"invalid"`} {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			return reply(200, "["+success(calls)+"]")
		})
		tx.client.cfg.Advanced.BatchSize = 1
		tx.bindings[1].resource.RejectedRecords = "skip"
		flagDeletes(tx.bindings[1])
		err := store(t.Context(), tx, storeRequest(1, "Straße", first),
			storeRequest(1, "a", `"Name":"first"`), storeRequest(1, "b", `"Name":"second"`),
			storeRequest(1, "STRASSE", tombstone))
		require.ErrorContains(t, err, "would merge distinct keys")
	}
}

func TestResultIDOwnership(t *testing.T) {
	const failed = `{"id":"001000000000001AAA","success":false,"errors":[{"statusCode":"STRING_TOO_LONG"}]}`
	short := strings.Replace(failed, "001000000000001AAA", "001000000000001", 1)
	for _, results := range []string{
		failed + "," + success(1), success(1) + "," + failed, failed + "," + failed,
		short + "," + success(1), success(1) + "," + short,
	} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, "["+results+"]")
		})
		tx.bindings[0].resource.RejectedRecords = "skip"
		err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"first"`), storeRequest(0, "b", `"Name":"second"`))
		require.ErrorContains(t, err, "unexpected Salesforce Id")
	}
	for _, retryID := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			var calls int
			var second json.RawMessage
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				rows := readPatch(t, req)
				if calls == 1 {
					require.Len(t, rows, 2)
					second = rows[1]
					return reply(200, "["+success(2)+","+strings.Replace(failed, "STRING_TOO_LONG", "UNABLE_TO_LOCK_ROW", 1)+"]")
				}
				require.Equal(t, []json.RawMessage{second}, rows)
				return reply(200, "["+success(retryID)+"]")
			})
			err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"first"`), storeRequest(0, "b", `"Name":"second"`))
			if retryID == 2 {
				require.ErrorContains(t, err, "unexpected Salesforce Id")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 2, calls)
		})
	}
}

func TestMergedRejection(t *testing.T) {
	for _, mode := range []string{"fail", "skip"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				rows := readPatch(t, req)
				require.Len(t, rows, 1)
				require.Contains(t, string(rows[0]), "Name")
				return reply(200, `[{"success":false,"errors":[{"statusCode":"STRING_TOO_LONG","fields":["Name"]}]}]`)
			})
			tx.bindings[0].resource.RejectedRecords = mode
			err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"sensitive"`),
				storeRequest(0, "private", `"canary":"other"`))
			if mode == "fail" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			msg := fmt.Sprint(err) + logs.String()
			require.Regexp(t, "Account.Name STRING_TOO_LONG at key hash [0-9a-f]{12}", msg)
			require.Contains(t, msg, "Shorten")
			for _, s := range []string{"document", "private", "sensitive"} {
				require.NotContains(t, msg, s)
			}
		})
	}
}

func TestRowAdvice(t *testing.T) {
	for _, tc := range []struct{ code, want string }{
		{"INVALID_FIELD_FOR_INSERT_UPDATE", "write permissions"},
		{"CUSTOMER_PRIVATE_KEY", "CUSTOMER_PRIVATE_KEY"},
		{"CUSTOMER_PRIVATE-KEY", "UNKNOWN_STATUS_CODE"},
	} {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			return reply(200, `[{"success":false,"errors":[{"statusCode":"`+tc.code+`","fields":[]}]}]`)
		})
		tx.bindings[0].resource.RejectedRecords = "skip"
		err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
		require.ErrorContains(t, err, tc.want)
		require.ErrorContains(t, err, "at document 1")
		if tc.want == "UNKNOWN_STATUS_CODE" {
			require.NotContains(t, err.Error(), "PRIVATE")
		}
	}
}

func TestRowErrorAdvice(t *testing.T) {
	for _, tc := range []struct {
		code, advice string
		skip         bool
	}{
		{"FIELD_INTEGRITY_EXCEPTION", "1700", true},
		{"CANNOT_UPDATE_CONVERTED_LEAD", "converted", true},
		{"INACTIVE_OWNER_OR_USER", "active", true},
		{"CANNOT_INSERT_UPDATE_ACTIVATE_ENTITY", "Apex trigger", false},
		{"CANNOT_EXECUTE_FLOW_TRIGGER", "flow", false},
		{"STORAGE_LIMIT_EXCEEDED", "storage", false},
		{"UNLISTED_123", "error code", false},
	} {
		for _, mode := range []string{"fail", "skip"} {
			t.Run(tc.code+"/"+mode, func(t *testing.T) {
				logs := captureLogs(t)
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					return reply(200, `[{"success":false,"errors":[{"statusCode":"`+tc.code+`","message":"private","fields":["private"]}]}]`)
				})
				tx.bindings[0].resource.RejectedRecords = mode
				err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
				if tc.skip && mode == "skip" {
					require.NoError(t, err)
					require.Contains(t, logs.String(), "Skipped rejected records")
				} else {
					require.Error(t, err)
				}
				message := fmt.Sprint(err) + logs.String()
				require.NotContains(t, message, "private")
				require.Contains(t, message, tc.code)
				require.Contains(t, message, tc.advice)
				if tc.code == "FIELD_INTEGRITY_EXCEPTION" {
					require.Contains(t, message, "4000")
					require.Contains(t, message, "parent")
					require.Contains(t, message, "currency")
				}
			})
		}
	}
}

func TestStaleReplayCommit(t *testing.T) {
	spec := testSpec()
	old := storeRequest(0, "private", `"Name":"stale"`)
	fixed := storeRequest(0, "private", `"Name":"repaired"`)
	var writes int
	send := func(req *http.Request) (*http.Response, error) {
		writes++
		if bytes.Contains(readPatch(t, req)[0], []byte("repaired")) {
			return reply(200, "["+success(1)+"]")
		}
		return reply(200, `[{"success":false,"errors":[{"statusCode":"FIELD_CUSTOM_VALIDATION_EXCEPTION","fields":["Name"]}]}]`)
	}
	for range 2 {
		stream, _, err := runTransactions(t, spec, send, []pm.Request{old}, []pm.Request{fixed})
		require.ErrorContains(t, err, "FIELD_CUSTOM_VALIDATION_EXCEPTION")
		for _, res := range stream.responses {
			require.Nil(t, res.StartedCommit)
		}
	}
	require.Equal(t, 2, writes)
	spec.Bindings[0].ResourceConfigJson = []byte(strings.Replace(accountConfig, "{", `{"rejected_records":"skip",`, 1))
	entries := runStoreRounds(t, spec, send, []pm.Request{old}, []pm.Request{fixed})
	require.Equal(t, 4, writes)
	var warnings int
	for _, e := range entries {
		if e.Level == log.WarnLevel && e.Data["eventType"] == "connectorStatus" {
			warnings++
			require.Contains(t, e.Message, "FIELD_CUSTOM_VALIDATION_EXCEPTION")
			require.Contains(t, e.Message, "validation rule")
			require.NotContains(t, e.Message, "private")
		}
	}
	require.Equal(t, 1, warnings)
}

func TestInterleavedCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var active atomic.Int32
		order := map[string][]string{}
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			require.EqualValues(t, 1, active.Add(1))
			defer active.Add(-1)
			time.Sleep(time.Millisecond)
			rows := readPatch(t, req)
			require.Len(t, rows, 1)
			var r struct {
				Key  string `json:"External_Key__c"`
				Name string
			}
			require.NoError(t, json.Unmarshal(rows[0], &r))
			order[r.Key] = append(order[r.Key], r.Name)
			if r.Name == "cancel" {
				time.AfterFunc(time.Millisecond, cancel)
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			return reply(200, "["+success(1)+"]")
		})
		tx.client.cfg.Advanced.BatchSize = 1
		var docs []pm.Request
		for _, name := range []string{"first", "second", "cancel", "never"} {
			for i, key := range []string{"a", "b", "c", "d"} {
				docs = append(docs, storeRequest(uint32(i%2), key, `"Name":"`+name+`"`))
			}
		}
		require.ErrorIs(t, store(ctx, tx, docs...), context.Canceled)
		require.Zero(t, active.Load())
		require.Equal(t, map[string][]string{
			"a": {"first", "second", "cancel"}, "b": {"first", "second"},
			"c": {"first", "second"}, "d": {"first", "second"},
		}, order)
	})
}

func TestIgnoredDeleteKeys(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		request    pm.Request
	}{
		{"blank", "string", storeRequest(0, "", tombstone)},
		{"malformed", "string", keyRequest("packed", "null", tombstone)},
		{"unsafe number", "double", keyRequest(1, "9007199254740993", tombstone)},
		{"padded email", "email", storeRequest(0, " user@example.org", tombstone)},
		{"invalid Id", "id", storeRequest(0, "invalid", tombstone)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			tx := testTransactor(t, func(*http.Request) (*http.Response, error) {
				t.Fatal("sent ignored delete")
				return nil, nil
			})
			b := tx.bindings[0]
			b.resource.DeleteMode, b.key.Type = "ignore", tc.kind
			if tc.kind == "id" {
				b.key.Name, b.resource.UpdateOnly = "Id", true
			}
			for _, mode := range []string{"skip", "fail"} {
				b.resource.RejectedRecords = mode
				require.NoError(t, store(t.Context(), tx, tc.request))
				require.Zero(t, logs.Len())
			}
		})
	}
	t.Run("case insensitive", func(t *testing.T) {
		var writes int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			rows := readPatch(t, req)
			require.Len(t, rows, 1)
			require.True(t, strings.Contains(string(rows[0]), `"External_Key__c":"Ann"`))
			writes++
			return reply(200, "["+success(1)+"]")
		})
		require.NoError(t, store(t.Context(), tx, storeRequest(1, "ann", tombstone), storeRequest(1, "Ann", `"Name":"new"`)))
		require.Equal(t, 1, writes)
	})
}

func TestStoreFailureAfterSuccess(t *testing.T) {
	const rejected = `{"success":false,"errors":[{"statusCode":"INVALID_FIELD","message":"private"}]}`
	for _, pos := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("rejection %d", pos+1), func(t *testing.T) {
			var calls int
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 {
					require.Len(t, readPatch(t, req), 3)
					return reply(200, "["+success(1)+","+success(2)+","+success(3)+"]")
				}
				require.Len(t, readPatch(t, req), 3)
				results := []string{success(4), success(5), success(6)}
				results[pos] = rejected
				return reply(200, "["+strings.Join(results, ",")+"]")
			})
			tx.client.cfg.Advanced.BatchSize = 3
			var docs []pm.Request
			for i := range 6 {
				docs = append(docs, storeRequest(0, fmt.Sprintf("private-%d", i), `"Name":"private"`))
			}
			err := store(t.Context(), tx, docs...)
			require.Error(t, err)
			require.True(t, strings.HasPrefix(err.Error(), fmt.Sprintf("Account INVALID_FIELD at document %d", 4+pos)))
			require.NotContains(t, err.Error(), "private")
			require.NotContains(t, err.Error(), "001000")
			require.ErrorContains(t, err, "Salesforce already applied 5 changes in this transaction")
			require.ErrorContains(t, err, "Each restart sends the whole transaction again")
		})
	}
	t.Run("request failure", func(t *testing.T) {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return reply(200, "["+success(1)+"]")
			}
			return reply(400, `[{"errorCode":"INVALID_FIELD","message":"private"}]`)
		})
		tx.client.cfg.Advanced.BatchSize = 1
		err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"one"`), storeRequest(0, "b", `"Name":"two"`))
		var cause *requestError
		require.ErrorAs(t, err, &cause)
		require.ErrorContains(t, err, "Salesforce already applied 1 change in this transaction")
		require.ErrorContains(t, err, "Each restart sends the whole transaction again")
		err = store(t.Context(), tx, storeRequest(0, "b", `"Name":"two"`))
		require.ErrorAs(t, err, &cause)
		require.NotContains(t, err.Error(), "restart")
		require.NotContains(t, err.Error(), "saved")
	})
}

// finalMessage returns what the connector logs as it exits.
func finalMessage(t *testing.T, err error) (message string) {
	t.Helper()
	hook := captureEntries(t)
	logger := log.StandardLogger()
	prev := logger.ExitFunc
	defer func() {
		logger.ExitFunc = prev
		require.NotNil(t, recover(), "did not exit through the logger")
		message = hook.LastEntry().Message
	}()
	// The default would end the test process.
	logger.ExitFunc = func(int) { panic("exit") }
	cerrors.HandleFinalError(err)
	return ""
}

func TestFinalErrorCount(t *testing.T) {
	const suffix = "Salesforce already applied 1 change in this transaction. Each restart sends the whole transaction again"
	for _, tc := range []struct{ name, want string }{
		{"refused sign-in", "Salesforce refused the client credentials grant"},
		{"quota", "Lower advanced.api_request_reserve below 1000"},
	} {
		for _, written := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/written=%t", tc.name, written), func(t *testing.T) {
				captureLogs(t)
				var writes, grants int
				c := testClient(t, func(req *http.Request) (*http.Response, error) {
					switch req.URL.Path {
					case tokenPath:
						if grants++; grants > 1 {
							return reply(400, `[{"errorCode":"PRIVATE","message":"private"}]`)
						}
						return reply(200, `{"access_token":"mock"}`)
					case limitsPath:
						return reply(200, `{"DailyApiRequests":{"Max":1000,"Remaining":900}}`)
					}
					if writes++; writes == 1 && written {
						res, err := reply(200, "["+success(1)+"]")
						if tc.name == "quota" {
							res.Header.Set("Sforce-Limit-Info", "api-usage=100/1000")
						}
						return res, err
					}
					if tc.name == "quota" {
						return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
					}
					return reply(401, expired)
				})
				if tc.name == "quota" && !written {
					c.refresh.Store(true)
				}
				tx := &transactor{client: c, bindings: testTransactor(t, nil).bindings, be: m.NewBindingEvents()}
				tx.client.cfg.Advanced.BatchSize = 1
				synctest.Test(t, func(t *testing.T) {
					err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"private"`), storeRequest(0, "b", `"Name":"private"`))
					message := finalMessage(t, fmt.Errorf("transactor.Store: %w", err))
					require.Contains(t, message, tc.want)
					require.NotContains(t, message, "private")
					if !written {
						require.NotContains(t, message, "already applied")
						return
					}
					require.True(t, strings.HasSuffix(message, suffix), message)
					counted, ok := errors.AsType[*cerrors.UserError](err)
					require.True(t, ok)
					cause, ok := errors.AsType[*cerrors.UserError](counted.Source())
					require.True(t, ok)
					require.True(t, strings.HasPrefix(cause.Error(), tc.want), cause.Error())
					require.ErrorIs(t, err, cause)
				})
			})
		}
	}
}

func TestSkipBlankKey(t *testing.T) {
	logs := captureLogs(t)
	var writes int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		rows := readPatch(t, req)
		require.Len(t, rows, 1)
		require.True(t, strings.Contains(string(rows[0]), `"External_Key__c":"good"`))
		writes++
		return reply(200, "["+success(1)+"]")
	})
	b := tx.bindings[0]
	flagDeletes(b)
	b.resource.RejectedRecords = "skip"
	require.NoError(t, store(t.Context(), tx,
		storeRequest(0, "", `"Name":"private"`), storeRequest(0, " \t", tombstone), storeRequest(0, "good", `"Name":"valid"`)))
	require.Equal(t, 1, writes)
	require.Contains(t, logs.String(), "2 in this transaction")
	require.Contains(t, logs.String(), "nonempty string key")
	require.NotContains(t, logs.String(), "private")
	for _, mode := range []string{"skip", "fail"} {
		b.resource.RejectedRecords = mode
		for _, req := range []pm.Request{keyRequest("packed", `""`, tombstone), keyRequest("", "null", tombstone), keyRequest("", `"different"`, tombstone)} {
			require.ErrorContains(t, store(t.Context(), tx, req), "matching the value")
		}
	}
	require.ErrorContains(t, store(t.Context(), tx, storeRequest(0, " ", tombstone)), "nonempty string key")
	require.Equal(t, 1, writes)
}

func TestUnmatchedByObject(t *testing.T) {
	hook := captureEntries(t)
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		require.Len(t, readPatch(t, req), 1)
		return reply(200, `[{"success":false,"errors":[{"statusCode":"NOT_FOUND"}]}]`)
	})
	tx.bindings[0].resource.UpdateOnly = true
	flagDeletes(tx.bindings...)
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", `"Name":"update"`), storeRequest(0, "b", tombstone), storeRequest(1, "c", tombstone)))
	entries := hook.AllEntries()
	require.Len(t, entries, 2)
	for i, object := range []string{"Account", "Factory_Item__c"} {
		require.Equal(t, log.InfoLevel, entries[i].Level)
		require.Equal(t, object, entries[i].Data["object"])
		require.Equal(t, 2-i, entries[i].Data["unmatched"])
		require.Equal(t, "Skipped updates or deletes with no matching Salesforce record visible to the integration user in this transaction", entries[i].Message)
	}
}
