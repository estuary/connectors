package connector

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"sync"
	"testing"

	snowflake_auth "github.com/estuary/connectors/go/auth/snowflake"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
)

// testJWTPrivateKey is a throwaway key pair in the PKCS#8 PEM form credentials
// carry, generated once for the whole package because the v2 write path is
// selected only with JWT credentials, and those only validate against a key
// which really parses.
var testJWTPrivateKey = sync.OnceValue(func() string {
	var key, err = rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		panic(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
})

func testStreamingConfig(t *testing.T, featureFlags string) config {
	t.Helper()

	return testStreamingConfigAuth(t, featureFlags, snowflake_auth.JWT)
}

// testStreamingConfigAuth builds a streaming endpoint configuration authenticating
// the given way, so that the v2 path's requirement of a key pair can be exercised
// from both sides.
func testStreamingConfigAuth(t *testing.T, featureFlags string, authType string) config {
	t.Helper()

	var credentials = &snowflake_auth.CredentialConfig{
		AuthType: authType,
		User:     "will",
	}
	switch authType {
	case snowflake_auth.JWT:
		credentials.PrivateKey = testJWTPrivateKey()
	default:
		credentials.Password = "some+complex/password"
	}

	return config{
		Host:        "orgname-accountname.snowflakecomputing.com",
		Database:    "mydb",
		Schema:      "myschema",
		Credentials: credentials,
		Advanced:    advancedConfig{FeatureFlags: featureFlags},
	}
}

// TestValidateStreamingFlags pins that no combination of the two streaming flags is
// rejected by configuration validation: naming both selects the v2 write path,
// since that path implies the v1 flag.
func TestValidateStreamingFlags(t *testing.T) {
	for _, tt := range []struct {
		name         string
		featureFlags string
	}{
		{
			name:         "no flags",
			featureFlags: "",
		},
		{
			name:         "v1 streaming alone",
			featureFlags: "snowpipe_streaming",
		},
		{
			// "snowpipe_streaming" is enabled by default, so opting into v2
			// without naming v1 is the ordinary way to select the v2 write path
			// and must remain valid.
			name:         "v2 streaming alone",
			featureFlags: "snowpipe_streaming_v2",
		},
		{
			name:         "v2 streaming with v1 explicitly disabled",
			featureFlags: "no_snowpipe_streaming,snowpipe_streaming_v2",
		},
		{
			name:         "v1 streaming with v2 explicitly disabled",
			featureFlags: "snowpipe_streaming,no_snowpipe_streaming_v2",
		},
		{
			name:         "both explicitly disabled",
			featureFlags: "no_snowpipe_streaming,no_snowpipe_streaming_v2",
		},
		{
			name:         "unrelated flags",
			featureFlags: "allow_existing_tables_for_new_bindings,snowpipe_streaming_v2",
		},
		{
			name:         "both explicitly enabled",
			featureFlags: "snowpipe_streaming,snowpipe_streaming_v2",
		},
		{
			name:         "both explicitly enabled in the opposite order",
			featureFlags: "snowpipe_streaming_v2,snowpipe_streaming",
		},
		{
			name:         "both explicitly enabled among unrelated flags",
			featureFlags: "snowpipe_streaming,allow_existing_tables_for_new_bindings,snowpipe_streaming_v2",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, testStreamingConfig(t, tt.featureFlags).Validate())
		})
	}
}

// TestValidateStreamingV2Auth pins that credentials never fail configuration
// validation on account of the v2 flag: the v2 write path is selected only with
// key-pair credentials, and a configuration naming the flag with any other
// credentials falls through to the write path those credentials support.
func TestValidateStreamingV2Auth(t *testing.T) {
	t.Run("the v2 write path with key-pair credentials is allowed", func(t *testing.T) {
		var cfg = testStreamingConfigAuth(t, "snowpipe_streaming_v2", snowflake_auth.JWT)
		require.NoError(t, cfg.Validate())
		flags, err := boilerplate.ResolveFlags(cfg, &pf.MaterializationSpec{})
		require.NoError(t, err)
		require.True(t, cfg.isStreamsV2(true, flags))
	})

	t.Run("the v2 flag without key-pair credentials is allowed and does not select the path", func(t *testing.T) {
		var cfg = testStreamingConfigAuth(t, "snowpipe_streaming_v2", snowflake_auth.UserPass)
		require.NoError(t, cfg.Validate())
		flags, err := boilerplate.ResolveFlags(cfg, &pf.MaterializationSpec{})
		require.NoError(t, err)
		require.False(t, cfg.isStreamsV2(true, flags))
	})

	t.Run("user-password credentials are allowed without the v2 write path", func(t *testing.T) {
		for _, flags := range []string{"", "snowpipe_streaming", "no_snowpipe_streaming_v2"} {
			require.NoError(t, testStreamingConfigAuth(t, flags, snowflake_auth.UserPass).Validate())
		}
	})
}
