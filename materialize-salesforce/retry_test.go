package connector

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	m "github.com/estuary/connectors/go/materialize"
	pf "github.com/estuary/flow/go/protocols/flow"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func TestSetupAttempts(t *testing.T) {
	for _, path := range []string{"/services/data/", limitsPath, apiPath + "/sobjects/Account/describe"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls []string
				var attempts int
				base := metadataDriver(t, &calls, testObject)
				d := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != path {
						return base.transport.RoundTrip(req)
					}
					attempts++
					if attempts == 1 && strings.HasSuffix(path, "/describe") {
						resp, err := reply(503, "[]")
						resp.Header.Set("Sforce-Limit-Info", "api-usage=invalid")
						return resp, err
					}
					if attempts == 3 {
						return reply(401, expired)
					}
					return reply(503, "[]")
				})}
				_, err := d.Validate(t.Context(), validateRequest(testSpec()))
				require.ErrorContains(t, err, "HTTP 503")
				require.Equal(t, 5, attempts)
				require.Equal(t, 2, strings.Count(strings.Join(calls, "\n"), tokenPath))
				if strings.HasSuffix(path, "/describe") {
					require.Equal(t, 2, strings.Count(strings.Join(calls, "\n"), limitsPath))
				}
			})
		})
	}
}

// Without a reserve, only a refusal pauses the task. It tries again after each wait,
// because the count can stay negative while Salesforce accepts requests.
func TestNoReserveOverAllocation(t *testing.T) {
	for _, remaining := range []int{-20, 1} {
		t.Run(fmt.Sprint(remaining), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				captureLogs(t)
				start := time.Now()
				var writes int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == apiPath+"/limits" {
						return reply(200, fmt.Sprintf(`{"DailyApiRequests":{"Max":10000,"Remaining":%d}}`, remaining))
					}
					if writes++; writes > 1 && writes < 10 {
						return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
					}
					resp, err := reply(200, "["+success(writes)+"]")
					resp.Header.Set("Sforce-Limit-Info", fmt.Sprintf("api-usage=%d/10000", 10000-remaining))
					return resp, err
				})
				tx.client.cfg.Advanced.APIRequestReserve = 0
				require.NoError(t, tx.client.checkLimits(t.Context(), newRetryBudget()))
				require.NoError(t, store(t.Context(), tx, storeRequest(0, "one", `"Name":"one"`)))
				require.Less(t, time.Since(start), time.Minute)
				ctx, cancel := context.WithTimeout(t.Context(), 24*time.Hour)
				defer cancel()
				require.NoError(t, store(ctx, tx, storeRequest(0, "two", `"Name":"two"`)))
				require.Equal(t, 10, writes)
				require.WithinDuration(t, start.Add(2*time.Hour), time.Now(), time.Minute)
			})
		})
	}
}

func TestSetupQuota(t *testing.T) {
	const refused, overLimit = -1, -2
	for _, tc := range []struct {
		name, path, want string
		reserve          int
	}{
		{"reserve", limitsPath, "advanced.api_request_reserve", 1000},
		{"maximum", limitsPath, "below 15000", 15000},
		{"above maximum", limitsPath, "below 15000", 15001},
		{"zero reserve", limitsPath, "", 0},
		{"zero reserve, over the allocation", limitsPath, "", overLimit},
		{"limits exhausted", limitsPath, "REQUEST_LIMIT_EXCEEDED", refused},
		{"describe exhausted", apiPath + "/sobjects/Account/describe", "REQUEST_LIMIT_EXCEEDED", refused},
		{"describe header", apiPath + "/sobjects/Factory_Item__c/describe", "advanced.api_request_reserve", 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls []string
				base := metadataDriver(t, &calls, testObject)
				driver := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != tc.path {
						return base.transport.RoundTrip(req)
					}
					if tc.reserve == refused {
						res, err := reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
						if tc.path != limitsPath {
							res.Header.Set("Sforce-Limit-Info", "api-usage=15000/15000")
						}
						return res, err
					}
					if tc.path == limitsPath {
						if tc.reserve == overLimit {
							return reply(200, `{"DailyApiRequests":{"Max":15000,"Remaining":-20}}`)
						}
						if tc.reserve == 0 {
							return reply(200, `{"DailyApiRequests":{"Max":15000,"Remaining":1}}`)
						}
						return reply(200, `{"DailyApiRequests":{"Max":15000,"Remaining":1000}}`)
					}
					res, err := base.transport.RoundTrip(req)
					res.Header.Set("Sforce-Limit-Info", "api-usage=14000/15000")
					return res, err
				})}
				spec := testSpec()
				if tc.reserve != refused && tc.reserve != 1000 {
					spec.ConfigJson = []byte(strings.Replace(string(spec.ConfigJson), `"endpoint"`, fmt.Sprintf(`"api_request_reserve":%d,"endpoint"`, max(0, tc.reserve)), 1))
				}
				start := time.Now()
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
				defer cancel()
				_, validateErr := driver.Validate(ctx, validateRequest(spec))
				_, applyErr := driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
				tx, _, _, openErr := driver.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
				if tx != nil {
					defer tx.Destroy()
				}
				for _, err := range []error{validateErr, applyErr, openErr} {
					if tc.want == "" {
						require.NoError(t, err)
					} else {
						require.ErrorContains(t, err, tc.want)
					}
				}
				require.Less(t, time.Since(start), time.Second)
			})
		})
	}
}

func TestSetupQuotaStopsRetries(t *testing.T) {
	for _, path := range []string{apiPath + "/sobjects/Account/describe", limitsPath} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls []string
				base := metadataDriver(t, &calls, testObject)
				driver := Driver{transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					res, err := base.transport.RoundTrip(req)
					if req.URL.Path == path {
						res.Header.Set("Sforce-Limit-Info", "api-usage=14000/15000")
						if path == limitsPath {
							res.Body = io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))
						} else {
							res.StatusCode = 401
							res.Body = io.NopCloser(strings.NewReader(expired))
						}
					}
					return res, err
				})}
				ctx, spec := t.Context(), testSpec()
				_, validateErr := driver.Validate(ctx, validateRequest(spec))
				_, applyErr := driver.Apply(ctx, &pm.Request_Apply{Materialization: spec})
				tx, _, _, openErr := driver.NewTransactor(ctx, openRequest(spec), m.NewBindingEvents())
				require.Nil(t, tx)
				for _, err := range []error{validateErr, applyErr, openErr} {
					require.ErrorContains(t, err, "advanced.api_request_reserve")
				}
				want := []string{"POST " + tokenPath, "GET /services/data/", "GET " + limitsPath}
				if path != limitsPath {
					want = append(want, "GET "+path)
				}
				require.Equal(t, slices.Repeat(want, 3), calls)
			})
		})
	}
}

func TestQuota(t *testing.T) {
	for _, trigger := range []string{"reserve", "header", "403", "negative"} {
		t.Run(trigger, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				start := time.Now()
				var writes, checks int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == apiPath+"/limits" {
						checks++
						remaining := 1000
						if time.Since(start) >= 45*time.Minute {
							remaining++
						} else if trigger == "negative" {
							remaining = -1
						}
						return reply(200, fmt.Sprintf(`{"DailyApiRequests":{"Max":10000,"Remaining":%d}}`, remaining))
					}
					writes++
					if (trigger == "403" || trigger == "negative") && writes == 1 {
						return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
					}
					if trigger == "header" && writes == 1 {
						resp, err := reply(200, "["+success(1)+"]")
						resp.Header.Set("Sforce-Limit-Info", "api-usage=9000/10000; per-app-api-usage=1/10")
						return resp, err
					}
					require.GreaterOrEqual(t, time.Since(start), 45*time.Minute)
					return reply(200, "["+success(2)+"]")
				})
				ctx := t.Context()
				if trigger == "reserve" {
					require.NoError(t, tx.client.checkLimits(ctx, newRetryBudget()))
				} else if trigger == "header" {
					require.NoError(t, store(ctx, tx, storeRequest(0, "one", `"Name":"one"`)))
				}
				require.NoError(t, store(ctx, tx, storeRequest(0, "two", `"Name":"two"`)))
				require.WithinDuration(t, start.Add(45*time.Minute), time.Now(), time.Second)
				if trigger == "403" {
					require.Contains(t, logs.String(), "refused a request for exceeding an API limit")
				} else if trigger == "negative" {
					require.Contains(t, logs.String(), "remaining=0")
				} else {
					require.Contains(t, logs.String(), "at or below the reserve")
				}
				if trigger == "reserve" {
					require.Equal(t, 3, checks)
					require.Equal(t, 1, writes)
				} else {
					require.Equal(t, 2, checks)
					require.Equal(t, 2, writes)
				}
			})
		})
	}
}

func TestCancelDuringWait(t *testing.T) {
	for _, status := range []int{200, 403, 429, 503} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls++
					if status == 200 {
						return reply(status, "["+locked+"]")
					}
					return reply(status, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
				})
				ctx, cancel := context.WithCancel(t.Context())
				time.AfterFunc(500*time.Millisecond, cancel)
				err := store(ctx, tx, storeRequest(0, "one", `"Name":"one"`))
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, calls)
			})
		})
	}
}

func TestTransportReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first []byte
		var calls int
		var previous time.Time
		applied := map[string]bool{}
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.NoError(t, req.Body.Close())
			if calls == 1 {
				first = body
				applied[string(body)] = true
				return nil, io.ErrUnexpectedEOF
			}
			require.Equal(t, first, body)
			now := time.Now()
			if calls == 3 || calls == 4 {
				require.GreaterOrEqual(t, now.Sub(previous), 20*time.Second)
			}
			previous = now
			switch calls {
			case 2, 3:
				res, err := reply(429, "[]")
				delay := "20"
				if calls == 3 {
					delay = now.Add(21 * time.Second).UTC().Format(http.TimeFormat)
				}
				res.Header.Set("Retry-After", delay)
				return res, err
			case 4:
				return reply(503, "[]")
			case 5:
				return reply(401, expired)
			default:
				applied[string(body)] = true
				return reply(200, "["+success(1)+"]")
			}
		})
		doc := storeRequest(0, "example", `"Name":"test"`)
		require.ErrorContains(t, store(t.Context(), tx, doc), "401")
		require.Equal(t, 5, calls)
		// Only a new transaction may replay the ambiguous write after exhaustion.
		require.NoError(t, store(t.Context(), tx, doc))
		require.Equal(t, 6, calls)
		require.Len(t, applied, 1)
	})
}

func TestMixedWriteAttempts(t *testing.T) {
	// RunTransactions starts a process-lifetime logger outside synctest.
	httpBackoff, rowBackoff := requestRetry.InitialBackoff, rowRetry.InitialBackoff
	t.Cleanup(func() { requestRetry.InitialBackoff, rowRetry.InitialBackoff = httpBackoff, rowBackoff })
	requestRetry.InitialBackoff, rowRetry.InitialBackoff = time.Millisecond, time.Millisecond
	for _, tc := range []struct {
		name, method string
		status       []int
		want         string
	}{
		{"mixed", "PATCH", []int{503, 200, 503, 200, 503}, "503"},
		{"locked delete", "FLAG", []int{429, 401, 200, 429, 200}, "UNABLE_TO_LOCK_ROW"},
		{"session", "PATCH", []int{503, 401, 503, 503, 503}, "503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := storeRequest(0, "a", `"Name":"test"`)
			if tc.method == "FLAG" {
				doc = storeRequest(0, "a", tombstone)
			}
			var writes int
			stream, _, err := runTransactions(t, flagSpec(), func(req *http.Request) (*http.Response, error) {
				require.Equal(t, "PATCH", req.Method)
				require.Equal(t, tc.method == "FLAG", req.URL.Query().Get("updateOnly") == "true")
				writes++
				if writes > len(tc.status) {
					return reply(200, "["+success(1)+"]")
				}
				switch status := tc.status[writes-1]; status {
				case 200:
					return reply(200, "["+locked+"]")
				case 401:
					return reply(401, expired)
				default:
					return reply(status, "[]")
				}
			}, []pm.Request{doc})
			require.ErrorContains(t, err, tc.want)
			require.Equal(t, 5, writes)
			require.Len(t, stream.responses, 3)
			require.NotNil(t, stream.responses[2].Flushed)
		})
	}
}

func TestRetryBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			return reply(200, "["+locked+"]")
		})
		tx.bindings[0].resource.RejectedRecords = "skip"
		err := store(t.Context(), tx, storeRequest(0, "secret", `"Name":"secret"`))
		require.ErrorContains(t, err, "after 5 attempts")
		require.NotContains(t, err.Error(), "secret")
		require.NotContains(t, err.Error(), "private value")
		require.Equal(t, 5, calls)
	})
}

func TestQuotaBeforeReplay(t *testing.T) {
	for _, status := range []int{401, 429, 503, 200} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var writes, polls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == apiPath+"/limits" {
						polls++
						require.GreaterOrEqual(t, time.Since(start), 15*time.Minute)
						return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":5000}}`)
					}
					writes++
					require.Len(t, readPatch(t, req), 1)
					switch writes {
					case 1:
						body := "[]"
						if status == 401 {
							body = expired
						} else if status == 200 {
							body = "[" + locked + "]"
						}
						res, err := reply(status, body)
						res.Header.Set("Sforce-Limit-Info", "api-usage=9000/10000")
						return res, err
					case 2:
						require.Equal(t, 1, polls)
						if status == 200 {
							return reply(200, "["+locked+"]")
						}
						return reply(503, "[]")
					default:
						return reply(200, "["+success(1)+"]")
					}
				})
				require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`)))
				require.Equal(t, 3, writes)
				require.Equal(t, 1, polls)
			})
		})
	}
}

func TestInvalidUsage(t *testing.T) {
	for _, value := range []string{"private/10000", "9000/private", "100", "-1/100", "1/0"} {
		t.Run(value, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				logs := captureLogs(t)
				var calls []string
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls = append(calls, req.Method)
					if req.Method == "GET" {
						require.Equal(t, apiPath+"/limits", req.URL.Path)
						return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":9000}}`)
					}
					res, err := reply(200, "["+success(1)+"]")
					res.Header.Set("Sforce-Limit-Info", "per-app-api-usage=1/10; api-usage="+value)
					return res, err
				})
				for range 3 {
					require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`)))
				}
				require.Equal(t, []string{"PATCH", "GET", "PATCH", "GET", "PATCH"}, calls)
				require.Equal(t, 1, strings.Count(logs.String(), "Sforce-Limit-Info"))
				require.NotContains(t, logs.String(), "private")
			})
		})
	}
}

func TestPacing(t *testing.T) {
	for _, rps := range []float64{0.01, 5} {
		t.Run(fmt.Sprint(rps), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls []string
				driver := metadataDriver(t, &calls, testObject)
				spec := testSpec()
				spec.ConfigJson = []byte(strings.Replace(string(spec.ConfigJson), "100000", fmt.Sprint(rps), 1))
				start := time.Now()
				open := pm.Request_Open{Materialization: spec, Version: "test", Range: &pf.RangeSpec{KeyEnd: math.MaxUint32, RClockEnd: math.MaxUint32}}
				tx, _, _, err := driver.NewTransactor(t.Context(), open, m.NewBindingEvents())
				require.NoError(t, err)
				defer tx.Destroy()
				require.Len(t, calls, 5)
				interval := time.Duration(float64(time.Second) / rps)
				require.Equal(t, 4*interval, time.Since(start))
				var writes int
				tx.(*transactor).client.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
					writes++
					deadline, ok := req.Context().Deadline()
					require.True(t, ok)
					require.Equal(t, time.Minute, time.Until(deadline))
					if writes == 1 {
						return reply(503, "[]")
					}
					return reply(200, "["+success(1)+"]")
				})
				require.NoError(t, store(t.Context(), tx.(*transactor), storeRequest(0, "a", `"Name":"ok"`)))
				require.Equal(t, 2, writes)
				require.GreaterOrEqual(t, time.Since(start), 6*interval-time.Nanosecond)
			})
		})
	}
}

func TestCancelPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			calls++
			return reply(200, `{"access_token":"mock"}`)
		})
		c.limiter = rate.NewLimiter(0.01, 1)
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()
		time.AfterFunc(time.Second, cancel)
		require.ErrorIs(t, c.checkPrerequisites(ctx), context.Canceled)
		require.Equal(t, time.Second, time.Since(start))
		require.Equal(t, 1, calls)
	})
}

func TestTruncatedResponse(t *testing.T) {
	for _, status := range []int{400, 429, 503, 200} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var calls, closed int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls++
					res, err := reply(200, "["+success(1)+"]")
					if calls == 1 {
						res.StatusCode = status
						res.Header.Set("Retry-After", "120")
						res.Body = io.NopCloser(io.MultiReader(strings.NewReader("private"), iotest.ErrReader(io.ErrUnexpectedEOF)))
					}
					res.Body = &countClose{res.Body, &closed}
					return res, err
				})
				err := store(t.Context(), tx, storeRequest(0, "key", `"Name":"ok"`))
				require.Equal(t, calls, closed)
				if status == 400 {
					require.ErrorContains(t, err, "HTTP 400")
					require.NotContains(t, err.Error(), "private")
					require.Equal(t, 1, calls)
				} else {
					require.NoError(t, err)
					require.Equal(t, 2, calls)
					if status != 200 {
						require.GreaterOrEqual(t, time.Since(start), 120*time.Second)
					}
				}
			})
		})
	}
}

type countClose struct {
	io.ReadCloser
	count *int
}

func (c *countClose) Close() error {
	*c.count++
	return c.ReadCloser.Close()
}

// A RoundTripper may finish reading a request after returning an error.
func TestDelayedRequestBody(t *testing.T) {
	for _, cancelReplay := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelReplay), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				replay := make(chan struct{})
				done := make(chan []byte, 2)
				var calls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls++
					go func() {
						<-replay
						data, err := io.ReadAll(req.Body)
						if err != nil {
							t.Error(err)
						}
						if err := req.Body.Close(); err != nil {
							t.Error(err)
						}
						done <- data
					}()
					if calls == 1 {
						return nil, io.ErrUnexpectedEOF
					}
					close(replay)
					if cancelReplay {
						cancel()
						return nil, ctx.Err()
					}
					return reply(200, "["+success(1)+"]")
				})
				err := store(ctx, tx, storeRequest(0, "key", `"Name":"value"`))
				if cancelReplay {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, 2, calls)
				first, second := <-done, <-done
				require.Equal(t, first, second)
				require.JSONEq(t, `{"allOrNone":false,"records":[{"attributes":{"type":"Account"},"External_Key__c":"key","Name":"value"}]}`, string(first))
			})
		})
	}
}

func TestRequestDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "after 3 attempts")
		require.Equal(t, 3, calls)
		require.ErrorContains(t, err, "60 second")
		require.ErrorContains(t, err, "Lower advanced.batch_size")
	})
}

func TestShortWriteDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			<-req.Context().Done()
			return nil, req.Context().Err()
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := store(ctx, tx, storeRequest(0, "a", `"Name":"ok"`))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NotContains(t, err.Error(), "advanced.batch_size")
	})
}

func TestQuotaPollRenewsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var grants, writes, polls int
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case tokenPath:
				grants++
				return reply(200, fmt.Sprintf(`{"access_token":"token-%d","instance_url":"https://app%d.my.salesforce.com"}`, grants, grants))
			case apiPath + "/limits":
				polls++
				if polls == 1 {
					return reply(401, expired)
				}
				return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":5000}}`)
			default:
				writes++
				if writes == 1 {
					res, err := reply(503, "[]")
					res.Header.Set("Sforce-Limit-Info", "api-usage=9000/10000")
					return res, err
				}
				require.Equal(t, "app2.my.salesforce.com", req.Host)
				require.Equal(t, "Bearer token-2", req.Header.Get("Authorization"))
				if writes < 5 {
					return reply(503, "[]")
				}
				return reply(200, "[]")
			}
		})
		c.cfg.Advanced.Endpoint = ""
		c.cfg.MyDomain = "example.my.salesforce.com"
		require.NoError(t, c.api(t.Context(), "PATCH", collectionsPath+"/Account/"+keyName, []byte("{}"), &[]result{}))
		require.Equal(t, 2, grants)
		require.Equal(t, 2, polls)
		require.Equal(t, 5, writes)
	})
}

func TestConflictingLimits(t *testing.T) {
	for _, startup := range []bool{true, false} {
		for _, lowHeader := range []bool{true, false} {
			t.Run(fmt.Sprintf("startup=%t/lowHeader=%t", startup, lowHeader), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					start := time.Now()
					var checks, writes int
					tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
						switch req.URL.Path {
						case "/services/data/":
							return reply(200, `[{"version":"62.0"}]`)
						case limitsPath:
							checks++
							header, body := 1001, 1001
							if checks == 1 {
								if lowHeader {
									header--
								} else {
									body--
								}
							}
							res, err := reply(200, fmt.Sprintf(`{"DailyApiRequests":{"Max":10000,"Remaining":%d}}`, body))
							res.Header.Set("Sforce-Limit-Info", fmt.Sprintf("api-usage=%d/10000", 10000-header))
							return res, err
						default:
							writes++
							if !startup && writes == 1 {
								return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
							}
							require.Equal(t, 2, checks)
							return reply(200, "["+success(1)+"]")
						}
					})
					wait := 45 * time.Minute
					if startup {
						require.NoError(t, tx.client.checkPrerequisites(t.Context()))
						wait = 15 * time.Minute
					}
					require.NoError(t, store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`)))
					require.WithinDuration(t, start.Add(wait), time.Now(), time.Second)
				})
			})
		}
	}
}

func TestSharedRetryBudget(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay string
		calls int
	}{
		{"row lock", "120", 3}, {"session", "120", 3}, {"backoff", "179", 2}, {"deadline", "150", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var calls int
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					calls++
					switch calls {
					case 1, 3:
						res, err := reply(429, "[]")
						res.Header.Set("Retry-After", tc.delay)
						return res, err
					case 2:
						switch tc.name {
						case "session":
							return reply(401, expired)
						case "deadline":
							<-req.Context().Done()
							return nil, req.Context().Err()
						case "backoff":
							return reply(503, "[]")
						default:
							return reply(200, "["+locked+"]")
						}
					default:
						return reply(200, "["+success(1)+"]")
					}
				})
				err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`))
				require.Error(t, err)
				require.Equal(t, tc.calls, calls)
				require.LessOrEqual(t, time.Since(start), 3*time.Minute+time.Millisecond)
				if tc.name == "deadline" {
					require.ErrorIs(t, err, context.DeadlineExceeded)
					require.NotContains(t, err.Error(), "advanced.batch_size")
				}
			})
		})
	}
}

func TestRenewalAcrossQuotaPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var grants, writes, polls int
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case tokenPath:
				grants++
				return reply(200, `{"access_token":"mock"}`)
			case limitsPath:
				polls++
				return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":5000}}`)
			default:
				writes++
				if writes == 2 {
					return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
				}
				return reply(401, expired)
			}
		})
		err := c.api(t.Context(), "PATCH", collectionsPath+"/Account/"+keyName, nil, &[]result{})
		require.ErrorContains(t, err, "401")
		require.Equal(t, 2, grants)
		require.Equal(t, 1, polls)
		require.Equal(t, 3, writes)
	})
}

func TestLongQuotaPause(t *testing.T) {
	for _, renewed := range []bool{false, true} {
		t.Run(fmt.Sprintf("already renewed=%t", renewed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var grants, writes, polls int
				c := testClient(t, func(req *http.Request) (*http.Response, error) {
					switch req.URL.Path {
					case tokenPath:
						grants++
						return reply(200, `{"access_token":"mock"}`)
					case limitsPath:
						polls++
						switch polls {
						case 1, 3:
							return reply(401, expired)
						case 2:
							return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":0}}`)
						default:
							return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":5000}}`)
						}
					}
					writes++
					if renewed && writes == 1 {
						return reply(401, expired)
					}
					if polls == 0 {
						return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
					}
					if writes <= 2 || renewed {
						return reply(401, expired)
					}
					return reply(200, "[]")
				})
				err := c.api(t.Context(), "PATCH", collectionsPath, nil, &[]result{})
				if renewed {
					require.ErrorContains(t, err, "401")
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, 4, polls)
				require.Equal(t, 4, grants)
				require.Equal(t, 3, writes)
			})
		})
	}
}

func TestQuotaPollRetryBudget(t *testing.T) {
	for _, status := range []int{401, 429} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var grants, writes, polls int
				c := testClient(t, func(req *http.Request) (*http.Response, error) {
					switch req.URL.Path {
					case tokenPath:
						grants++
						return reply(200, `{"access_token":"mock"}`)
					case limitsPath:
						polls++
						require.LessOrEqual(t, polls, 2)
					default:
						writes++
						require.LessOrEqual(t, writes, 2)
						if writes == 2 {
							return reply(403, `[{"errorCode":"REQUEST_LIMIT_EXCEEDED"}]`)
						}
					}
					// The first PATCH and the quota poll both need a retry.
					if status == 401 {
						return reply(401, expired)
					}
					res, err := reply(429, "[]")
					res.Header.Set("Retry-After", "120")
					return res, err
				})
				err := c.api(t.Context(), "PATCH", collectionsPath+"/Account/"+keyName, nil, &[]result{})
				require.ErrorContains(t, err, fmt.Sprintf("HTTP %d", status))
				require.Equal(t, 2, writes)
				if status == 401 {
					require.Equal(t, 2, polls)
					require.Equal(t, 3, grants)
				} else {
					require.Equal(t, 1, polls)
					require.Equal(t, 1, grants)
				}
			})
		})
	}
}

func TestRenewalDoesNotClearReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var writes, polls int
		c := testClient(t, func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case tokenPath:
				res, err := reply(200, `{"access_token":"mock"}`)
				res.Header.Set("Sforce-Limit-Info", "api-usage=8999/10000")
				return res, err
			case limitsPath:
				polls++
				return reply(200, `{"DailyApiRequests":{"Max":10000,"Remaining":1001}}`)
			default:
				writes++
				if writes == 1 {
					res, err := reply(401, expired)
					res.Header.Set("Sforce-Limit-Info", "api-usage=9000/10000")
					return res, err
				}
				require.Equal(t, 1, polls)
				return reply(200, "[]")
			}
		})
		require.NoError(t, c.api(t.Context(), "PATCH", collectionsPath+"/Account/"+keyName, nil, &[]result{}))
		require.Equal(t, 2, writes)
	})
}

func TestHTTPAdvice(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   []string
	}{
		{307, []string{"redirect", "my_domain", "advanced.endpoint"}},
		{413, []string{"advanced.batch_size", "advanced.max_batch_bytes"}},
		{400, []string{"STRING_TOO_LONG", "Shorten", "INVALID_FIELD", "write permissions"}},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				return reply(tc.status, `[{"errorCode":"STRING_TOO_LONG","message":"private"},{"errorCode":"PRIVATE_CODE"},{"errorCode":"INVALID_FIELD"}]`)
			})
			err := store(t.Context(), tx, storeRequest(0, "a", `"Name":"ok"`))
			for _, s := range tc.want {
				require.ErrorContains(t, err, s)
			}
			require.ErrorContains(t, err, "PRIVATE_CODE")
			require.NotContains(t, err.Error(), "private")
		})
	}
}

func TestStatusCodeFormat(t *testing.T) {
	longest := "A" + strings.Repeat("_9", 39) + "Z"
	for _, code := range []string{"A", longest, longest + "A", "", "_A", "2FA", "Aa", "A B", "A\n", "A-1", "Å"} {
		want := "UNKNOWN_STATUS_CODE"
		if code == "A" || code == longest {
			want = code
		}
		for _, status := range []int{200, 400} {
			tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
				if status == 200 {
					return reply(status, fmt.Sprintf(`[{"success":false,"errors":[{"statusCode":%q}]}]`, code))
				}
				return reply(status, fmt.Sprintf(`[{"errorCode":%q,"message":"private"}]`, code))
			})
			tx.bindings[0].resource.RejectedRecords = "skip"
			err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private")
			require.Regexp(t, " "+want+"[ .]", err.Error())
			if want != code && code != "" {
				require.NotContains(t, err.Error(), code)
			}
		}
	}
}

func TestRecordIDInStatusCode(t *testing.T) {
	for _, status := range []int{200, 400} {
		for _, id := range []string{"A01000000000001", "A01000000000001BAA", "A01000000000001AAA"} {
			t.Run(http.StatusText(status), func(t *testing.T) {
				logs := captureLogs(t)
				tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
					if status == 200 {
						return reply(status, `[{"success":false,"errors":[{"statusCode":"`+id+`"}]}]`)
					}
					return reply(status, `[{"errorCode":"`+id+`"}]`)
				})
				err := store(t.Context(), tx, storeRequest(0, "private", `"Name":"private"`))
				require.Error(t, err)
				require.False(t, strings.Contains(err.Error()+logs.String(), id), "record Id exposed as a status code")
				require.ErrorContains(t, err, "UNKNOWN_STATUS_CODE")
			})
		}
	}
}

func TestMixedRequestCodes(t *testing.T) {
	for status, code := range map[int]string{401: "INVALID_SESSION_ID", 403: "REQUEST_LIMIT_EXCEEDED"} {
		var calls int
		tx := testTransactor(t, func(req *http.Request) (*http.Response, error) {
			calls++
			require.Equal(t, 1, calls)
			return reply(status, `[{"errorCode":"`+code+`"},{"errorCode":"NEW_ERROR"}]`)
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		err := store(ctx, tx, storeRequest(0, "private", `"Name":"private"`))
		cancel()
		require.ErrorContains(t, err, code)
		require.ErrorContains(t, err, "NEW_ERROR")
	}
}
