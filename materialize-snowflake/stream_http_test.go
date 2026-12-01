package connector

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"resty.dev/v3"
)

func TestWaitForTokenPersisted(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		check   func(err error)
	}{
		{
			name: "success",
			handler: func() http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					_, err := io.ReadAll(r.Body)
					require.NoError(t, err)

					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					respBody, err := json.Marshal(map[string]any{
						"status_code": 0,
						"message":     "Success",
						"channels": []any{
							map[string]any{
								"status_code":                0,
								"persisted_offset_token":     nil,
								"persisted_client_sequencer": 0,
								"persisted_row_sequencer":    0,
							},
						},
					})
					require.NoError(t, err)
					w.Write(respBody)
				}
			}(),
			check: func(err error) {
				require.NoError(t, err)
			},
		},
		{
			name: "top status code",
			handler: func() http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					_, err := io.ReadAll(r.Body)
					require.NoError(t, err)

					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					respBody, err := json.Marshal(map[string]any{
						"status_code": 4,
						"message":     "the supplied table does not exist or is not authorized",
					})
					require.NoError(t, err)
					w.Write(respBody)
				}
			}(),
			check: func(err error) {
				require.ErrorContains(t, err, "request was not successful")
			},
		},
		{
			name: "retry top status code",
			handler: func() http.HandlerFunc {
				count := 0
				return func(w http.ResponseWriter, r *http.Request) {
					_, err := io.ReadAll(r.Body)
					require.NoError(t, err)

					if count == 0 {
						count++
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						respBody, err := json.Marshal(map[string]any{
							"status_code": 10,
							"message":     "Snowflake experienced a transient exception, please retry the request",
						})
						require.NoError(t, err)
						w.Write(respBody)
					} else {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						respBody, err := json.Marshal(map[string]any{
							"status_code": 0,
							"message":     "Success",
							"channels": []any{
								map[string]any{
									"status_code":                0,
									"persisted_offset_token":     nil,
									"persisted_client_sequencer": 0,
									"persisted_row_sequencer":    0,
								},
							},
						})
						require.NoError(t, err)
						w.Write(respBody)
					}
				}
			}(),
			check: func(err error) {
				require.NoError(t, err)
			},
		},
		{
			name: "channel error status code",
			handler: func() http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					_, err := io.ReadAll(r.Body)
					require.NoError(t, err)

					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					respBody, err := json.Marshal(map[string]any{
						"status_code": 0,
						"message":     "Success",
						"channels": []any{
							map[string]any{
								"status_code":                5,
								"persisted_offset_token":     nil,
								"persisted_client_sequencer": 0,
								"persisted_row_sequencer":    0,
							},
						},
					})
					require.NoError(t, err)
					w.Write(respBody)
				}
			}(),
			check: func(err error) {
				require.ErrorContains(t, err, "failed to get channel status")
			},
		},
		{
			name: "retry temporary channel status code",
			handler: func() http.HandlerFunc {
				count := 0
				return func(w http.ResponseWriter, r *http.Request) {
					_, err := io.ReadAll(r.Body)
					require.NoError(t, err)

					if count == 0 {
						count++
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						respBody, err := json.Marshal(map[string]any{
							"status_code": 0,
							"message":     "Success",
							"channels": []any{
								map[string]any{
									"status_code":                10,
									"persisted_offset_token":     nil,
									"persisted_client_sequencer": 0,
									"persisted_row_sequencer":    0,
								},
							},
						})
						require.NoError(t, err)
						w.Write(respBody)
					} else {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						respBody, err := json.Marshal(map[string]any{
							"status_code": 0,
							"message":     "Success",
							"channels": []any{
								map[string]any{
									"status_code":                0,
									"persisted_offset_token":     nil,
									"persisted_client_sequencer": 0,
									"persisted_row_sequencer":    0,
								},
							},
						})
						require.NoError(t, err)
						w.Write(respBody)
					}
				}
			}(),
			check: func(err error) {
				require.NoError(t, err)
			},
		},
	}

	pkey, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /v1/streaming/channels/status", tt.handler)

			ts := httptest.NewServer(mux)
			defer ts.Close()

			ctx := context.Background()

			role := "TEST_ROLE"
			streamClient := &streamClient{
				r:        resty.New().SetBaseURL(ts.URL + "/v1/streaming").SetDisableWarn(true),
				key:      pkey,
				user:     "TEST_USER",
				database: "TEST_DB",
				account:  "TEST_ACCOUNT",
				role:     &role,
			}
			err := streamClient.waitForTokenPersisted(ctx, "", 0, "TEST_SCHEMA", "TEST_TABLE", "TEST_CHANNEL")
			tt.check(err)
		})
	}
}

// testStreamClient returns a streamClient whose requests are answered by
// respond, which is called with the request's path and the number of times it
// was called before.
func testStreamClient(t *testing.T, key *rsa.PrivateKey, respond func(path string, n int) (*http.Response, error)) (*streamClient, map[string]int) {
	var calls = make(map[string]int)
	var r = resty.New().
		SetBaseURL("https://account/v1/streaming").
		SetDisableWarn(true).
		SetTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
			var path = req.URL.Path
			var n = calls[path]
			calls[path]++
			var res, err = respond(path, n)
			if res != nil {
				res.Request = req
			}
			return res, err
		}))
	t.Cleanup(func() { r.Close() })
	return &streamClient{r: r, key: key, user: "TEST_USER", database: "TEST_DB", account: "TEST_ACCOUNT"}, calls
}

func jsonResponse(status int, body string) *http.Response {
	var res = testResponse(status, body)
	res.Header.Set("Content-Type", "application/json")
	return res
}

func unavailable() *http.Response {
	var res = testResponse(http.StatusServiceUnavailable, "<html>Service Unavailable</html>")
	res.Status = "503 Service Unavailable"
	res.Header.Set("Content-Type", "text/html")
	return res
}

func TestStreamClientRetries(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)

	const (
		openPath   = "/v1/streaming/channels/open"
		writePath  = "/v1/streaming/channels/write/blobs"
		statusPath = "/v1/streaming/channels/status"
	)
	var opened = func(clientSeq int) *http.Response {
		return jsonResponse(http.StatusOK, fmt.Sprintf(`{"status_code":0,"message":"Success","channel":"TEST_CHANNEL","client_sequencer":%d}`, clientSeq))
	}
	var written = func() *http.Response {
		return jsonResponse(http.StatusOK, `{"status_code":0,"message":"Success","blobs":[]}`)
	}
	var blob = &blobMetadata{
		Path:   "blob.bdec",
		Chunks: []uploadChunkMetadata{{Channels: []uploadChunkChannelMetadata{{OffsetToken: "t:0"}}}},
	}

	t.Run("open retries 503", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(_ string, n int) (*http.Response, error) {
				if n < 2 {
					return unavailable(), nil
				}
				return opened(n), nil
			})
			ch, err := c.openChannel(t.Context(), "TEST_SCHEMA", "TEST_TABLE", "TEST_CHANNEL")
			require.NoError(t, err)
			require.Equal(t, 2, ch.ClientSequencer)
			require.Equal(t, 3, calls[openPath])
		})
	})

	t.Run("open gives up on a lasting 503", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(string, int) (*http.Response, error) {
				return unavailable(), nil
			})
			_, err := c.openChannel(t.Context(), "TEST_SCHEMA", "TEST_TABLE", "TEST_CHANNEL")
			require.ErrorContains(t, err, "after 6 attempts: error opening channel with a non-error status code: failed to POST https://account/v1/streaming/channels/open: 503 Service Unavailable")
			require.Equal(t, 6, calls[openPath])
		})
	})

	t.Run("open does not retry a rejected request", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(string, int) (*http.Response, error) {
				return jsonResponse(http.StatusOK, `{"status_code":4,"message":"m"}`), nil
			})
			_, err := c.openChannel(t.Context(), "TEST_SCHEMA", "TEST_TABLE", "TEST_CHANNEL")
			require.ErrorContains(t, err, "the supplied table does not exist or is not authorized")
			require.Equal(t, 1, calls[openPath])
		})
	})

	t.Run("token check retries 503", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(_ string, n int) (*http.Response, error) {
				if n < 2 {
					return unavailable(), nil
				}
				return jsonResponse(http.StatusOK, `{"status_code":0,"message":"Success","channels":[{"status_code":0,"persisted_offset_token":"t:0"}]}`), nil
			})
			require.NoError(t, c.waitForTokenPersisted(t.Context(), "t:0", 0, "TEST_SCHEMA", "TEST_TABLE", "TEST_CHANNEL"))
			require.Equal(t, 3, calls[statusPath])
		})
	})

	t.Run("write retries 429", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(_ string, n int) (*http.Response, error) {
				if n == 0 {
					return jsonResponse(http.StatusTooManyRequests, `{}`), nil
				}
				return written(), nil
			})
			require.NoError(t, c.write(t.Context(), blob))
			require.Equal(t, 2, calls[writePath])
		})
	})

	t.Run("write retries a refused connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(_ string, n int) (*http.Response, error) {
				if n == 0 {
					return nil, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
				}
				return written(), nil
			})
			require.NoError(t, c.write(t.Context(), blob))
			require.Equal(t, 2, calls[writePath])
		})
	})

	// Snowflake may have registered the blob before either of these failed.
	t.Run("write does not retry 503", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(string, int) (*http.Response, error) {
				return unavailable(), nil
			})
			require.ErrorContains(t, c.write(t.Context(), blob), "503 Service Unavailable")
			require.Equal(t, 1, calls[writePath])
		})
	})

	t.Run("write does not retry a reset connection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, calls := testStreamClient(t, key, func(string, int) (*http.Response, error) {
				return nil, &net.OpError{Op: "read", Err: syscall.ECONNRESET}
			})
			require.ErrorIs(t, c.write(t.Context(), blob), syscall.ECONNRESET)
			require.Equal(t, 1, calls[writePath])
		})
	})
}
