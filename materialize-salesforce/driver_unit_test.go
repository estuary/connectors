package connector

import (
	"encoding/json"
	"testing"

	"github.com/bradleyjkemp/cupaloy"
	pm "github.com/estuary/flow/go/protocols/materialize"
	"github.com/stretchr/testify/require"
)

func TestSpec(t *testing.T) {
	t.Parallel()
	response, err := (Driver{}).Spec(t.Context(), &pm.Request_Spec{})
	require.NoError(t, err)
	formatted, err := json.MarshalIndent(response, "", "  ")
	require.NoError(t, err)
	cupaloy.SnapshotT(t, string(formatted))
}

const (
	testConfig    = `{"credentials":{"auth_type":"client_credentials","client_id":"example","client_secret":"made-up+value&only"},"advanced":{"endpoint":"http://factory-salesforce:8000"}}`
	accountConfig = `{"object":"Account","external_id_field":"External_Key__c","null_values":"clear"}`
	itemConfig    = `{"object":"Factory_Item__c","external_id_field":"External_Key__c"}`
)

func TestCatalogConfig(t *testing.T) {
	cfg, err := parseConfig([]byte(testConfig), nil)
	require.NoError(t, err)
	require.Equal(t, advancedConfig{
		Endpoint: "http://factory-salesforce:8000", APIVersion: "62.0", BatchSize: 200,
		MaxBatchBytes: 1048576, RequestsPerSecond: 5, APIRequestReserve: 1000,
	}, cfg.Advanced)

	account, err := parseResource([]byte(accountConfig))
	require.NoError(t, err)
	require.Equal(t, resource{Object: "Account", ExternalIDField: "External_Key__c", DeleteMode: "ignore", NullValues: "clear", RejectedRecords: "fail", DeltaUpdates: true}, account)
	item, err := parseResource([]byte(itemConfig))
	require.NoError(t, err)
	require.Equal(t, resource{Object: "Factory_Item__c", ExternalIDField: "External_Key__c", DeleteMode: "ignore", NullValues: "keep", RejectedRecords: "fail", DeltaUpdates: true}, item)
}
