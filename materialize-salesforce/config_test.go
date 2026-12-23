package connector

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMyDomain(t *testing.T) {
	cfg, err := parseConfig([]byte(testConfig), nil)
	require.NoError(t, err)
	cfg.Advanced.Endpoint = ""
	for _, host := range []string{
		"example.my.salesforce.com", "example--dev.sandbox.my.salesforce.com",
		"example.scratch.my.salesforce.com", "example.develop.my.salesforce.com", "example.eu.my.salesforce.com",
	} {
		cfg.MyDomain = host
		require.NoError(t, cfg.Validate(), host)
	}
	for _, host := range []string{
		"", "my.salesforce.com", "https://example.my.salesforce.com", "example.my.salesforce.com:443",
		"example.my.salesforce.com/", "example.my.salesforce.com#x", "example.my.salesforce.com?x",
		"user@example.my.salesforce.com", "example.my.salesforce.com.invalid", "examplemy.salesforce.com",
		"example..my.salesforce.com", "-example.my.salesforce.com", "example-.my.salesforce.com",
		"127.0.0.1", "example_.my.salesforce.com", strings.Repeat("x", 64) + ".my.salesforce.com",
	} {
		cfg.MyDomain = host
		require.ErrorContains(t, cfg.Validate(), "my_domain", host)
	}
	for _, endpoint := range []string{"ftp://test", "http://", "http://user@test", "https://test/path", "http://test?query", "https://test#fragment"} {
		cfg.Advanced.Endpoint = endpoint
		require.ErrorContains(t, cfg.Validate(), "advanced.endpoint", endpoint)
	}
}

func TestConfigValidation(t *testing.T) {
	var cfg map[string]any
	require.NoError(t, json.Unmarshal([]byte(testConfig), &cfg))
	for _, k := range []string{"auth_type", "client_id", "client_secret"} {
		creds := cfg["credentials"].(map[string]any)
		value := creds[k]
		delete(creds, k)
		raw, err := json.Marshal(cfg)
		require.NoError(t, err)
		_, err = parseConfig(raw, nil)
		require.ErrorContains(t, err, k)
		creds[k] = value
	}
	for _, tc := range []struct {
		field string
		value any
	}{
		{"batch_size", 0}, {"batch_size", 201}, {"max_batch_bytes", 0},
		{"requests_per_second", 0}, {"api_request_reserve", -1}, {"api_version", "63.0"},
		{"feature_flags", "always_drop_tables_on_backfill"}, {"feature_flags", "no_retain_existing_data_on_backfill"},
		{"feature_flags", "no_allow_existing_tables_for_new_bindings"}, {"unexpected", true},
	} {
		adv := cfg["advanced"].(map[string]any)
		adv[tc.field] = tc.value
		raw, err := json.Marshal(cfg)
		require.NoError(t, err)
		_, err = parseConfig(raw, nil)
		require.ErrorContains(t, err, tc.field)
		delete(adv, tc.field)
	}
	_, err := parseConfig([]byte(strings.Replace(testConfig, "client_credentials", "password", 1)), nil)
	require.ErrorContains(t, err, "auth_type")
}

func TestResourceValidation(t *testing.T) {
	for _, opt := range []string{
		`"delta_updates":false`, `"rejected_records":"ignore"`, `"delete_mode":"hard"`, `"delete_mode":"delete"`,
		`"delete_mode":"flag"`, `"delete_mode":"flag","deleted_field":"not a name"`, `"deleted_field":"Deleted__c"`, `"null_values":"erase"`, `"unknown":true`,
	} {
		_, err := parseResource([]byte(strings.TrimSuffix(itemConfig, "}") + "," + opt + "}"))
		require.Error(t, err, opt)
	}
	for _, raw := range []string{
		`{}`, `{"object":"Account"}`, `{"external_id_field":"Key__c"}`,
		`{"object":"Account/Other","external_id_field":"Key__c"}`,
		`{"object":"Account","external_id_field":"Key__c,Phone"}`,
	} {
		_, err := parseResource([]byte(raw))
		require.Error(t, err, raw)
	}
	_, err := parseResource([]byte(`{"object":"pkg__Item__c","external_id_field":"pkg__Key__c","delta_updates":true,"rejected_records":"skip"}`))
	require.NoError(t, err)
}

func TestSecretFormatting(t *testing.T) {
	cfg, err := parseConfig([]byte(testConfig), nil)
	require.NoError(t, err)
	raw, err := json.Marshal(cfg)
	require.NoError(t, err)
	for _, out := range []string{
		string(raw), fmt.Sprintf("%+v", cfg), fmt.Sprintf("%#v", cfg.Credentials),
		fmt.Sprint(cfg.Credentials.ClientID, cfg.Credentials.ClientSecret),
		fmt.Sprintf("%q %x", cfg.Credentials.ClientID, cfg.Credentials.ClientSecret),
	} {
		require.NotContains(t, out, "example")
		require.NotContains(t, out, "made-up")
		require.Contains(t, out, "***")
	}
}
