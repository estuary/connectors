package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

// testOrg keeps records in memory. Canary__c is unique within each object and a child
// needs its Account. It accepts nothing but writes, so any lookup or delete fails.
type testOrg struct {
	t       *testing.T
	code    string // refuses a value another record holds
	records map[string]map[string]record
	created int
	ops     []string
}

func newTestOrg(t *testing.T, code string) *testOrg {
	return &testOrg{t: t, code: code, records: make(map[string]map[string]record)}
}

func (o *testOrg) transactor(mode string) *transactor {
	tx := testTransactor(o.t, o.send)
	linkContacts(tx)
	flagDeletes(tx.bindings...)
	for _, b := range tx.bindings {
		b.resource.RejectedRecords = mode
	}
	return tx
}

func (o *testOrg) add(object, key, value string) {
	require.Contains(o.t, o.save(object, record{keyName: key, "Canary__c": value}), `"success":true`)
}

func (o *testOrg) values(object string) map[string]string {
	values := make(map[string]string)
	for key, rec := range o.records[object] {
		values[key] = fmt.Sprint(rec["Canary__c"])
	}
	return values
}

func (o *testOrg) send(req *http.Request) (*http.Response, error) {
	require.Equal(o.t, "PATCH", req.Method)
	object, updateOnly, op := strings.Split(req.URL.Path, "/")[6], req.URL.Query().Get("updateOnly") == "true", "PATCH"
	var results []string
	for _, raw := range readPatch(o.t, req) {
		var row record
		require.NoError(o.t, json.Unmarshal(raw, &row))
		if row["Deleted__c"] == true {
			op = "FLAG"
			require.Len(o.t, row, 3, "a delete must not touch other fields")
			require.True(o.t, updateOnly, "a delete must not create a record")
		}
		if updateOnly && o.records[object][row[keyName].(string)] == nil {
			results = append(results, refusedRow("NOT_FOUND", "private"))
		} else {
			results = append(results, o.save(object, row))
		}
	}
	o.ops = append(o.ops, fmt.Sprintf("%s %s %d", op, object, len(results)))
	return reply(200, "["+strings.Join(results, ",")+"]")
}

func (o *testOrg) save(object string, row record) string {
	key := row[keyName].(string)
	if parent, ok := row["Account"].(map[string]any); ok && o.records["Account"][parent[keyName].(string)] == nil {
		return refusedRow("INVALID_FIELD", "Foreign key external ID: private not found for field External_Key__c in entity Account")
	}
	for other, rec := range o.records[object] {
		if value := row["Canary__c"]; value != nil && other != key && rec["Canary__c"] == value {
			return refusedRow(o.code, "duplicate private value")
		}
	}
	if o.records[object] == nil {
		o.records[object] = make(map[string]record)
	}
	rec := o.records[object][key]
	if rec == nil {
		o.created++
		rec = record{"Id": fmt.Sprintf("001%012dAAA", o.created)}
		o.records[object][key] = rec
	}
	maps.Copy(rec, row)
	if value, set := row["AccountId"]; set && value == nil {
		delete(rec, "Account")
	}
	return fmt.Sprintf(`{"id":%q,"success":true,"errors":[]}`, rec["Id"])
}

func refusedRow(code, message string) string {
	return fmt.Sprintf(`{"success":false,"errors":[{"statusCode":%q,"fields":[],"message":%q}]}`, code, message)
}

func canary(value string) string { return fmt.Sprintf(`"canary":%q`, value) }

// The second attempt comes before the next binding needs the record.
func TestRealDuplicate(t *testing.T) {
	for _, code := range []string{"DUPLICATE_VALUE", "DUPLICATES_DETECTED"} {
		for _, mode := range []string{"fail", "skip"} {
			for _, deletes := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/deletes=%t", code, mode, deletes), func(t *testing.T) {
					logs := captureLogs(t)
					o := newTestOrg(t, code)
					o.add("Account", "101", "taken")
					docs := []pm.Request{storeRequest(0, "205", canary("taken"))}
					flag := []string{}
					if deletes {
						docs = append(docs, storeRequest(0, "999", tombstone))
						flag = append(flag, "FLAG Account 1")
					}
					docs = append(docs, storeRequest(1, "child", canary("child")))
					err := store(t.Context(), o.transactor(mode), docs...)
					want := "Account " + code + " at document 1"
					if mode == "fail" {
						require.ErrorContains(t, err, want)
						require.NotContains(t, err.Error(), "already applied")
						require.Equal(t, []string{"PATCH Account 1"}, o.ops)
					} else {
						require.NoError(t, err)
						require.Contains(t, logs.String(), "Skipped rejected records for Account (1 in this transaction). "+want)
						require.Equal(t, slices.Concat([]string{"PATCH Account 1"}, flag, []string{"PATCH Account 1", "PATCH Contact 1"}), o.ops)
					}
					require.Equal(t, map[string]string{"101": "taken"}, o.values("Account"))
					require.NotContains(t, fmt.Sprint(err)+logs.String(), "private")
				})
			}
		}
	}
}

func TestHeldKeyWrittenAgain(t *testing.T) {
	long := strings.Repeat("x", 100)
	for _, tc := range []struct {
		name           string
		between        []pm.Request
		rows, maxBytes int
	}{
		{"row limit", []pm.Request{storeRequest(0, "206", canary("other"))}, 1, 1 << 20},
		{"byte limit", nil, 200, 260},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := newTestOrg(t, "DUPLICATE_VALUE")
			o.add("Account", "105", "moved")
			tx := o.transactor("skip")
			tx.client.cfg.Advanced.BatchSize = tc.rows
			tx.client.cfg.Advanced.MaxBatchBytes = tc.maxBytes
			docs := []pm.Request{storeRequest(0, "205", fmt.Sprintf(`"Signal__c":%q,%s`, long, canary("moved")))}
			docs = append(docs, tc.between...)
			docs = append(docs, storeRequest(0, "205", fmt.Sprintf(`"Name":%q,"Signal__c":"newest"`, long)), storeRequest(0, "105", canary("next")))
			require.NoError(t, store(t.Context(), tx, docs...))
			rec := o.records["Account"]["205"]
			require.Equal(t, "moved", rec["Canary__c"])
			require.Equal(t, "newest", rec["Signal__c"])
			require.Equal(t, long, rec["Name"])
		})
	}
}

// The later write replaces the refused value.
func TestWriteAfterRealDuplicate(t *testing.T) {
	logs := captureLogs(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	o.add("Account", "101", "taken")
	tx := o.transactor("skip")
	tx.client.cfg.Advanced.BatchSize = 1
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "205", canary("taken")),
		storeRequest(0, "206", canary("other")), storeRequest(0, "205", canary("free"))))
	require.Equal(t, map[string]string{"101": "taken", "205": "free", "206": "other"}, o.values("Account"))
	require.NotContains(t, logs.String(), "ejected")
}

// When a later write does not fit, the held writes go out first so that they
// cannot overwrite the later one.
func TestLaterWriteOverHeldBytes(t *testing.T) {
	logs := captureLogs(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	o.add("Account", "z", "moved")
	tx := o.transactor("skip")
	tx.client.cfg.Advanced.BatchSize = 1
	tx.client.cfg.Advanced.MaxBatchBytes = 10 << 20
	name := func(size int) string { return fmt.Sprintf(`"Name":%q,`, strings.Repeat("x", size)) }
	require.NoError(t, store(t.Context(), tx,
		storeRequest(0, "a", name(9<<20)+canary("moved")), storeRequest(0, "b", canary("b")),
		storeRequest(0, "a", canary("later")), storeRequest(0, "a", name(8<<20)+canary("last")),
		storeRequest(0, "c", canary("c")), storeRequest(0, "z", canary("next"))))
	require.Equal(t, map[string]string{"a": "last", "b": "b", "c": "c", "z": "next"}, o.values("Account"))
	require.NotContains(t, logs.String(), "ejected")
}

// Neither the held budget nor one record has room for the later write. The refused
// write must not be held again, or the two would alternate forever.
func TestHeldKeyOverBothLimits(t *testing.T) {
	logs := captureLogs(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	big, half, later := strings.Repeat("x", 1_000_000), strings.Repeat("x", 500_000), strings.Repeat("y", 600_000)
	o.add("Account", "y", big)
	o.add("Account", "z", half)
	tx := o.transactor("skip")
	send, requests := tx.client.http.Transport, 0
	tx.client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if requests++; requests > 100 {
			return nil, errors.New("request loop")
		}
		return send.RoundTrip(req)
	})
	var docs []pm.Request
	for i := range 16 {
		docs = append(docs, storeRequest(0, fmt.Sprintf("k%02d", i), canary(big)))
	}
	docs = append(docs, storeRequest(0, "m", canary(half)), storeRequest(0, "m", fmt.Sprintf(`"Name":%q`, later)),
		storeRequest(0, "n", canary("n")))
	require.NoError(t, store(t.Context(), tx, docs...))
	require.Equal(t, later, o.records["Account"]["m"]["Name"])
	require.Equal(t, "n", o.values("Account")["n"])
	require.Contains(t, logs.String(), "Skipped rejected records for Account (17 in this transaction)")
}

// By default a real duplicate must fail before the rest of the binding is
// written, because every restart repeats those writes.
func TestRealDuplicateFailsFirst(t *testing.T) {
	o := newTestOrg(t, "DUPLICATES_DETECTED")
	o.add("Account", "taken", "taken")
	docs := []pm.Request{storeRequest(0, "a000", tombstone), storeRequest(0, "a001", canary("taken"))}
	for i := range 1000 {
		docs = append(docs, storeRequest(0, fmt.Sprintf("b%04d", i), canary(fmt.Sprint(i))))
	}
	tx := o.transactor("fail")
	for range 2 {
		o.ops = nil
		require.ErrorContains(t, store(t.Context(), tx, docs...), "Account DUPLICATES_DETECTED")
		require.Equal(t, []string{"PATCH Account 200"}, o.ops)
	}
}

// In skip mode another update can free the value, whatever the delete mode.
func TestValueFreedByUpdate(t *testing.T) {
	for _, mode := range []string{"ignore", "flag"} {
		for _, size := range []int{1, 200} {
			t.Run(fmt.Sprintf("%s/batch=%d", mode, size), func(t *testing.T) {
				logs := captureLogs(t)
				o := newTestOrg(t, "DUPLICATE_VALUE")
				o.add("Account", "z", "moved")
				tx := o.transactor("skip")
				if mode == "ignore" {
					tx.bindings[0].resource.DeleteMode, tx.bindings[0].resource.DeletedField = mode, ""
				}
				tx.client.cfg.Advanced.BatchSize = size
				require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", canary("moved")), storeRequest(0, "z", canary("next"))))
				require.Equal(t, map[string]string{"a": "moved", "z": "next"}, o.values("Account"))
				require.NotContains(t, logs.String(), "ejected")
			})
		}
	}
}

// Only skip mode retries a moved value. By default a restart would repeat every write
// before the error.
func TestMovedValueStopsByDefault(t *testing.T) {
	o := newTestOrg(t, "DUPLICATE_VALUE")
	o.add("Account", "305", "moved")
	docs := []pm.Request{storeRequest(0, "205", canary("moved")), storeRequest(0, "305", canary("next")), storeRequest(1, "c", canary("c"))}
	require.ErrorContains(t, store(t.Context(), o.transactor("fail"), docs...), "Account DUPLICATE_VALUE at document 1")
	require.NotContains(t, o.ops, "PATCH Contact 1")
}

// Freeing the value cannot fix the length error.
func TestDuplicateWithOtherError(t *testing.T) {
	var calls int
	tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
		calls++
		return reply(200, `[{"success":false,"errors":[{"statusCode":"DUPLICATE_VALUE"},{"statusCode":"STRING_TOO_LONG"}]}]`)
	})
	tx.bindings[0].resource.RejectedRecords = "skip"
	require.NoError(t, store(t.Context(), tx, storeRequest(0, "205", canary("private"))))
	require.Equal(t, 1, calls)
}

func TestHeldBytes(t *testing.T) {
	logs := captureLogs(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	tx := o.transactor("skip")
	tx.client.cfg.Advanced.MaxBatchBytes = 3 << 19
	name := strings.Repeat("x", 1<<20)
	var docs []pm.Request
	for i := range 20 {
		o.add("Account", fmt.Sprintf("z%02d", i), fmt.Sprint(i))
		docs = append(docs, storeRequest(0, fmt.Sprintf("a%02d", i), fmt.Sprintf(`"Name":%q,%s`, name, canary(fmt.Sprint(i)))))
	}
	for i := range 20 {
		docs = append(docs, storeRequest(0, fmt.Sprintf("z%02d", i), canary(fmt.Sprint("next", i))))
	}
	require.NoError(t, store(t.Context(), tx, docs...))
	// The 16 MiB limit fits 15 of these rows.
	require.Len(t, o.values("Account"), 35)
	require.Contains(t, logs.String(), "Skipped rejected records for Account (5 in this transaction). Account DUPLICATE_VALUE at document 16")
}

// The limit covers all bindings, so each must give its memory back when its rows are sent.
func TestHeldBytesAreGivenBack(t *testing.T) {
	logs := captureLogs(t)
	o := newTestOrg(t, "DUPLICATE_VALUE")
	name := strings.Repeat("x", 1<<20)
	var docs []pm.Request
	for binding, object := range []string{"Account", "Contact"} {
		for i := range 10 {
			o.add(object, fmt.Sprintf("z%02d", i), fmt.Sprint(i))
			docs = append(docs, storeRequest(uint32(binding), fmt.Sprintf("a%02d", i), fmt.Sprintf(`"Name":%q,%s`, name, canary(fmt.Sprint(i)))))
		}
		for i := range 10 {
			docs = append(docs, storeRequest(uint32(binding), fmt.Sprintf("z%02d", i), canary(fmt.Sprint("next", i))))
		}
	}
	tx := o.transactor("skip")
	tx.client.cfg.Advanced.MaxBatchBytes = 3 << 19
	require.NoError(t, store(t.Context(), tx, docs...))
	require.Len(t, o.values("Account"), 20)
	require.Len(t, o.values("Contact"), 20)
	require.NotContains(t, logs.String(), "ejected")
}
