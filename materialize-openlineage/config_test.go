package main

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/bradleyjkemp/cupaloy"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func testConfig() config {
	sf := snowflakeConfigForTest()
	return config{
		ControlPlane: controlPlaneConfig{APIKey: "key"},
		Prefixes:     []prefixConfig{{Prefix: "acmeCo/prod/"}},
		Destination:  destinationConfig{Type: "snowflake", spec: &sf},
	}
}

// snowflakeOf reaches into a config's destination for mutation in tests.
func snowflakeOf(c *config) *snowflakeConfig { return c.Destination.spec.(*snowflakeConfig) }

func snowflakeConfigForTest() snowflakeConfig {
	return snowflakeConfig{
		Host:    "ab12345.snowflakecomputing.com",
		Account: "ab12345",
		Credentials: snowflakeCredentials{
			AuthType:   "jwt",
			User:       "LINEAGE_SVC",
			PrivateKey: testPrivateKey,
		},
	}
}

func TestConfigValidate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mutate  func(*config)
		wantErr string
	}{{
		name:   "valid key-pair config",
		mutate: func(c *config) {},
	}, {
		name:    "control-plane key is required",
		mutate:  func(c *config) { c.ControlPlane.APIKey = "" },
		wantErr: "missing api_key",
	}, {
		// Publishing nothing is how a task is retired: it removes what it
		// published.
		name:   "no prefixes is allowed",
		mutate: func(c *config) { c.Prefixes = nil },
	}, {
		// Without the trailing slash, "acmeCo/pro" would also match
		// "acmeCo/production/".
		name:    "a prefix ends in a slash",
		mutate:  func(c *config) { c.Prefixes[0].Prefix = "acmeCo/prod" },
		wantErr: `prefixes[0]: prefix "acmeCo/prod" must end in a trailing '/'`,
	}, {
		name:    "a prefix is not empty",
		mutate:  func(c *config) { c.Prefixes = append(c.Prefixes, prefixConfig{}) },
		wantErr: "prefixes[1]: missing prefix",
	}, {
		name:    "prefixes do not overlap",
		mutate:  func(c *config) { c.Prefixes = append(c.Prefixes, prefixConfig{Prefix: "acmeCo/"}) },
		wantErr: `prefixes: prefix "acmeCo/prod/" is already covered by "acmeCo/"`,
	}, {
		name:    "destination type is required",
		mutate:  func(c *config) { c.Destination = destinationConfig{} },
		wantErr: "missing destination type",
	}, {
		name:    "unknown destination type is rejected",
		mutate:  func(c *config) { c.Destination = destinationConfig{Type: "nonexistent"} },
		wantErr: `unknown destination type "nonexistent"`,
	}, {
		name:    "host is required",
		mutate:  func(c *config) { snowflakeOf(c).Host = "" },
		wantErr: "missing host",
	}, {
		name:    "host must not carry a protocol",
		mutate:  func(c *config) { snowflakeOf(c).Host = "https://ab12345.snowflakecomputing.com" },
		wantErr: "must not include a protocol",
	}, {
		name:    "host must be a Snowflake host",
		mutate:  func(c *config) { snowflakeOf(c).Host = "example.com" },
		wantErr: "snowflakecomputing.com",
	}, {
		name:    "account is required",
		mutate:  func(c *config) { snowflakeOf(c).Account = "" },
		wantErr: "missing account",
	}, {
		name: "non-JWT auth is refused",
		mutate: func(c *config) {
			snowflakeOf(c).Credentials = snowflakeCredentials{AuthType: "user_password", User: "u"}
		},
		wantErr: "requires key-pair (JWT) authentication",
	}, {
		name:    "user is required",
		mutate:  func(c *config) { snowflakeOf(c).Credentials.User = "" },
		wantErr: "missing user",
	}, {
		name:    "private key is required",
		mutate:  func(c *config) { snowflakeOf(c).Credentials.PrivateKey = "" },
		wantErr: "missing private_key",
	}, {
		name:    "private key must be PEM",
		mutate:  func(c *config) { snowflakeOf(c).Credentials.PrivateKey = "not-a-key" },
		wantErr: "PEM",
	}, {
		name:    "host must be a bare hostname",
		mutate:  func(c *config) { snowflakeOf(c).Host = "evil.example/x.snowflakecomputing.com" },
		wantErr: "bare hostname",
	}, {
		name:   "control-plane endpoint may be https",
		mutate: func(c *config) { c.ControlPlane.Endpoint = "https://api.example.com/api/graphql" },
	}, {
		name:   "control-plane endpoint may be http on localhost",
		mutate: func(c *config) { c.ControlPlane.Endpoint = "http://localhost:8675/api/graphql" },
	}, {
		name:   "control-plane endpoint may be http on a loopback address",
		mutate: func(c *config) { c.ControlPlane.Endpoint = "http://127.0.0.1:8675/api/graphql" },
	}, {
		// The API key would cross the network in cleartext.
		name:    "control-plane endpoint may not be http elsewhere",
		mutate:  func(c *config) { c.ControlPlane.Endpoint = "http://api.example.com/api/graphql" },
		wantErr: "must use https",
	}, {
		name:    "control-plane endpoint must be a URL",
		mutate:  func(c *config) { c.ControlPlane.Endpoint = "ftp://nope" },
		wantErr: "https URL",
	}, {
		name:    "poll interval has a floor",
		mutate:  func(c *config) { c.Advanced.PollInterval = "5s" },
		wantErr: "at least 1m",
	}, {
		name:   "poll interval accepts hours",
		mutate: func(c *config) { c.Advanced.PollInterval = "6h" },
	}, {
		name:    "poll interval must parse",
		mutate:  func(c *config) { c.Advanced.PollInterval = "soon" },
		wantErr: "poll_interval",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()

			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// The union decodes strictly into the registered config for its type.
func TestDestinationConfigDecodesByType(t *testing.T) {
	var d destinationConfig
	require.NoError(t, json.Unmarshal([]byte(`{
		"type": "snowflake",
		"host": "ab12345.snowflakecomputing.com",
		"account": "ab12345",
		"credentials": {"auth_type": "jwt", "user": "LINEAGE_SVC", "private_key": "k"}
	}`), &d))
	require.Equal(t, "snowflake", d.Type)
	sf, ok := d.spec.(*snowflakeConfig)
	require.True(t, ok, "decoded into %T", d.spec)
	require.Equal(t, "ab12345", sf.Account)
	require.Equal(t, "jwt", sf.Credentials.AuthType)
	require.Equal(t, "LINEAGE_SVC", sf.Credentials.User)

	err := json.Unmarshal([]byte(`{"type": "snowflake", "url": "https://example.com/lineage"}`), &d)
	require.ErrorContains(t, err, `unknown field "url"`)
}

func TestPrefixesMustNotOverlap(t *testing.T) {
	require.NoError(t, checkPrefixesDisjoint([]string{"acmeCo/prod/", "acmeCo/dev/", "otherCo/"}))
	require.NoError(t, checkPrefixesDisjoint(nil))

	require.ErrorContains(t, checkPrefixesDisjoint([]string{"acmeCo/prod/", "acmeCo/prod/"}), "listed twice")
	// A spec under acmeCo/prod/ would be rendered under both.
	require.ErrorContains(t, checkPrefixesDisjoint([]string{"acmeCo/prod/", "otherCo/", "acmeCo/"}),
		`"acmeCo/prod/" is already covered by "acmeCo/"`)
	// Sorting puts an unrelated prefix between the two that overlap.
	require.Error(t, checkPrefixesDisjoint([]string{"a/", "a/b/", "a/c/x/", "a/c/"}))
	// A shared leading string is not containment.
	require.NoError(t, checkPrefixesDisjoint([]string{"acmeCo/prod/", "acmeCo/prod-eu/"}))
}

func TestColumnLevelDefaultsOn(t *testing.T) {
	off := false
	cfg := config{Prefixes: []prefixConfig{{Prefix: "acmeCo/"}, {Prefix: "otherCo/", ColumnLevel: &off}}}
	require.Equal(t, []scope{{prefix: "acmeCo/", columnLevel: true}, {prefix: "otherCo/"}}, cfg.scopes())
}

// The endpoint config a task is published with, as it is written.
func TestConfigDecodes(t *testing.T) {
	var cfg config
	require.NoError(t, json.Unmarshal([]byte(`{
		"control_plane": {"api_key": "key"},
		"prefixes": [{"prefix": "acmeCo/prod/"}, {"prefix": "acmeCo/dev/", "column_level_lineage": false}],
		"destination": {
			"type": "snowflake",
			"host": "ab12345.snowflakecomputing.com",
			"account": "ab12345",
			"warehouse": "LINEAGE_WH",
			"credentials": {"user": "LINEAGE_SVC", "private_key": `+strconv.Quote(testPrivateKey)+`}
		},
		"advanced": {"poll_interval": "30m"}
	}`), &cfg))
	require.NoError(t, cfg.Validate())
	require.Equal(t, []scope{{prefix: "acmeCo/prod/", columnLevel: true}, {prefix: "acmeCo/dev/"}}, cfg.scopes())
	require.Equal(t, "LINEAGE_WH", snowflakeOf(&cfg).Warehouse)
	interval, err := cfg.pollInterval()
	require.NoError(t, err)
	require.Equal(t, 30*time.Minute, interval)
}

func TestPollIntervalDefault(t *testing.T) {
	got, err := testConfig().pollInterval()
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, got)
}

func TestControlPlaneEndpointDefaults(t *testing.T) {
	require.Equal(t, defaultControlPlaneURL, controlPlaneConfig{APIKey: "k"}.endpointURL())

	custom := controlPlaneConfig{APIKey: "k", Endpoint: "http://localhost:8675/api/graphql"}
	require.Equal(t, "http://localhost:8675/api/graphql", custom.endpointURL())
}

func TestSpec(t *testing.T) {
	t.Parallel()

	driver := driver{}
	response, err := driver.Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

// The control plane registers a materialization connector only if its resource
// schema has a location annotated x-collection-name, even one that is never
// used.
func TestResourceSchemaCanBeRegistered(t *testing.T) {
	response, err := driver{}.Spec(context.Background(), &pm.Request_Spec{})
	require.NoError(t, err)

	var schema struct {
		Description string `json:"description"`
		Properties  map[string]map[string]any
	}
	require.NoError(t, json.Unmarshal(response.ResourceConfigSchemaJson, &schema))
	require.Contains(t, schema.Description, "takes no bindings")
	require.Len(t, schema.Properties, 1)
	require.Equal(t, true, schema.Properties["collection"]["x-collection-name"])
}

// A `jsonschema:"description=..."` tag truncates at its first comma.
func TestFieldDescriptionsAreNotTruncated(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema any
		field  string
		want   string
	}{
		{"prefix keeps its trailing-slash rule", &prefixConfig{}, "prefix", "trailing"},
		{"column-level keeps its rationale", &prefixConfig{}, "column_level_lineage", "edge budget"},
		{"prefixes say what removing one does", &config{}, "prefixes", "is deleted from the destination"},
		{"the resource field says it is unused", &resource{}, "collection", "takes no bindings"},
		{"control plane group is described", &config{}, "control_plane", "never reads collection data"},
		{"destination union is described", &config{}, "destination", "lineage catalog"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := schemagen.GenerateSchema("test", tc.schema).MarshalJSON()
			require.NoError(t, err)

			var parsed struct {
				Properties map[string]struct {
					Description string `json:"description"`
				} `json:"properties"`
			}
			require.NoError(t, json.Unmarshal(raw, &parsed))
			require.Contains(t, parsed.Properties[tc.field].Description, tc.want)
		})
	}
}

// A 2048-bit RSA key generated for these tests only.
const testPrivateKey = `-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQC5mioaXECliNhn
XytpTjDYhpkzoUoFiZSKCzGOR3RRjIg0eXpydxFWCoDEg/eKXjEKJSY0hs2tNuf2
Z9S7Zbdobxa8hsn40FUGlrOS2luBRdIPHXjgjM5k6kXJpFv9w0MSkBMAXWzTxLrf
idOLA7g7sHLpTQ8TA3L2qWKyLfXj6NQg0D1Lgu6WWnJLhgdpga2biKnXYkYy/c4K
94XRLVJ11lCfd6m8R5SF67ixUwFxLT7mCjyGtk/xxg6PS3Yvi+s3ZC2YiKaKR5u+
0eR1/e+IWJAsybON4PGFbBZGxVuQFwrrRH50c6izYhCieX0Q0zXtmmfpjXWnFb0p
AJ999J3PAgMBAAECggEAFagOZ5sCFA6eqZkqOJReELXL5IFaYMEH6v+ZXa+qu+U4
816FUhvgkviQw91eIfARqsxg49oi36Y7dL3yzZb1yqLDtWXI5VZxxV4KQAVojfH2
q7rVouXrI01OrVOXREnnZqAXB4DfNOqMn462d08MzTIuhlhufNp3LJ7hHEdOnLQX
/dEw3KGIBNqbW0d8m3xnuG5lSBnu73DDLduoM/KQnIrSx09rwmelOB+ByNUUebTl
WzKSpn2IzvD6r+mH6vowmCcxEwYAo5aQSizxLeJ9uLQWcEOggPrlNEKUP7fVAgUv
obCWJdxxzQGFjCKbRiCGvTn4u6TJYrUguYtbhEfoIQKBgQDyKSnPkGcsmYSTZ6Gv
ITm9vikRVoMjYy+M7zjyI0DS8JolOS1G6QT7yw1RiSnPUlf+Amo+PJMMTRXbLfkA
dkVWWq5DUwgRtaxw3R8Q4lUmkaI0LWL4lp5JuK9PPbOIbwSg8g1gad5GMI25jbRx
N9CpihR751HmYK31vb2Hq5vJEQKBgQDENYsWqadV+jQI8PyenmrYxV3MLO/oJa9M
+NVOS1/xNJLugAcgx9S0Hz4VdhEdigO3uuK36x+SXZ+TMguHA7EextLdgm2ccYpV
I3kzSznJsZaeRUyozQhD3Xu22yLfsCWbqGTi1rUh6yIwhuNleZtPKtKNctUeVwa/
ZTvCbvj43wKBgGTZKbVsYNtdD65HoTkK8D4J3JaA3do1606ZLbEBZ3SxiLBp0GZQ
kqe9100Wf1f85fI91TsYBPFBhRGjYqiDmLquxxX4lUqyyx6xp8djSqzmR5PNNwNp
zn/LLw8kFgmCmn3gcBuv20aF3+/fiL8BzJ9ehstW+W+k4a2OmEjQ+e7RAoGAYNPj
nf1/XQiqoTb8E/Mt22gbD+WlRzVBu4SZD5hW8pv1XsnDusOjDnjUlJa9f4xapVMP
C6B25i5Zz7REyA5kXEHWUgZJvYiysa1d5JhdHlILeHPOjwcP6x3kLasbHLS6+oQx
tVgr718wci4/DhbjNEB3w+JFlkFwTQfSY/OL3pUCgYAgxMmPRUD+AiEpY67zh9r0
EEBbuN7CBSnZu7b+T/hYeaI6iYamM6j5oV1nmm2qIReCJaetenuSIBm52Xb1cU6V
LLSkrDRhifIUD4QxoKFHCgZAQt1G4Jc8m9FY1bnLe/szPny7SxHvEEej+Jcy19Ww
dQbv5dTLp9oOZ5bMJWv0mA==
-----END PRIVATE KEY-----`

// The image build sets CONNECTOR_VERSION; a local build has none.
func TestConnectorVersionComesFromTheBuild(t *testing.T) {
	t.Setenv("CONNECTOR_VERSION", "")
	require.Equal(t, "dev", connectorVersion())
	t.Setenv("CONNECTOR_VERSION", "v1-abc1234")
	require.Equal(t, "v1-abc1234", connectorVersion())
}
