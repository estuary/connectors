package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func raw(t *testing.T, v any) map[string]json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	var out map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(b, &out))
	return out
}

func TestSchemaQualified(t *testing.T) {
	for _, tc := range []struct {
		name       string
		endpointSc string
		bindingSc  string
		path       []string
		want       []string
	}{{
		name:      "prepends binding schema when absent from path",
		bindingSc: "public", path: []string{"orders"},
		want: []string{"public", "orders"},
	}, {
		name:       "prepends endpoint schema when the binding has none",
		endpointSc: "dbo", path: []string{"Account"},
		want: []string{"dbo", "Account"},
	}, {
		name:       "binding schema wins over the endpoint's",
		endpointSc: "public", bindingSc: "staging", path: []string{"orders"},
		want: []string{"staging", "orders"},
	}, {
		name:      "leaves an already-qualified path alone",
		bindingSc: "public", path: []string{"public", "orders"},
		want: []string{"public", "orders"},
	}, {
		// Membership would misread a table that shares its schema's name.
		name:      "qualifies by position",
		bindingSc: "orders", path: []string{"orders"},
		want: []string{"orders", "orders"},
	}, {
		name: "no schema configured leaves the path untouched",
		path: []string{"orders"},
		want: []string{"orders"},
	}, {
		name: "drops empty path segments",
		path: []string{"", "orders"},
		want: []string{"orders"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &builtSpec{Config: &endpointConfig{
				Config: raw(t, map[string]string{"schema": tc.endpointSc}),
			}}
			b := specBinding{
				ResourcePath:   tc.path,
				ResourceConfig: raw(t, map[string]string{"schema": tc.bindingSc}),
			}
			require.Equal(t, tc.want, schemaQualified(spec, b))
		})
	}
}

func TestEndpointDataset(t *testing.T) {
	for _, tc := range []struct {
		name       string
		image      string
		cfg        map[string]string
		resource   map[string]string
		path       []string
		wantSystem string
		wantNS     string
		wantName   string
	}{{
		name: "postgres", image: "ghcr.io/estuary/materialize-postgres:v1",
		cfg:        map[string]string{"address": "db:5432", "database": "flow", "schema": "public"},
		path:       []string{"orders"},
		wantSystem: "postgres", wantNS: "postgres://db:5432", wantName: "flow.public.orders",
	}, {
		name: "missing address is explicit, not empty", image: "ghcr.io/estuary/source-postgres:v1",
		cfg:        map[string]string{},
		path:       []string{"orders"},
		wantSystem: "postgres", wantNS: "postgres://unknown", wantName: "postgres.orders",
	}, {
		// The real-world default: materialize-snowflake hides `account`.
		name: "snowflake names the account from its host", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"host": "myorg-myaccount.snowflakecomputing.com", "database": "analytics", "schema": "raw"},
		path:       []string{"orders"},
		wantSystem: "snowflake", wantNS: "snowflake://myorg-myaccount", wantName: "analytics.raw.orders",
	}, {
		name: "snowflake prefers the host over the account", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"host": "XY12345.us-east-2.aws.snowflakecomputing.com", "account": "myorg-myaccount", "database": "db", "schema": "s"},
		path:       []string{"orders"},
		wantSystem: "snowflake", wantNS: "snowflake://xy12345.us-east-2.aws", wantName: "db.s.orders",
	}, {
		name: "snowflake falls back to the account", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"account": "MYORG.MYACCOUNT", "database": "db", "schema": "s"},
		path:       []string{"orders"},
		wantSystem: "snowflake", wantNS: "snowflake://myorg-myaccount", wantName: "db.s.orders",
	}, {
		// materialize-snowflake builds a two-segment path only when the binding's
		// schema differs from the endpoint's.
		name: "snowflake reads two segments as schema and table", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"host": "a-b.snowflakecomputing.com", "database": "db", "schema": "raw"},
		path:       []string{"staging", "orders"},
		wantSystem: "snowflake", wantNS: "snowflake://a-b", wantName: "db.staging.orders",
	}, {
		// Membership would misread a table that shares its schema's name.
		name: "snowflake qualifies by position", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"host": "a-b.snowflakecomputing.com", "database": "db", "schema": "orders"},
		path:       []string{"orders"},
		wantSystem: "snowflake", wantNS: "snowflake://a-b", wantName: "db.orders.orders",
	}, {
		// A one-segment path is in the endpoint's schema whatever the binding says.
		name: "snowflake ignores a binding schema the path leaves out", image: "ghcr.io/estuary/materialize-snowflake:v1",
		cfg:        map[string]string{"host": "a-b.snowflakecomputing.com", "database": "db", "schema": "RAW"},
		resource:   map[string]string{"schema": "raw"},
		path:       []string{"orders"},
		wantSystem: "snowflake", wantNS: "snowflake://a-b", wantName: "db.RAW.orders",
	}, {
		name: "bigquery materialization path is already qualified", image: "ghcr.io/estuary/materialize-bigquery:v1",
		cfg:        map[string]string{"project_id": "my-proj", "dataset": "ds"},
		path:       []string{"my-proj", "other_ds", "orders"},
		wantSystem: "bigquery", wantNS: "bigquery", wantName: "my-proj.other_ds.orders",
	}, {
		name: "bigquery capture is qualified from its config", image: "ghcr.io/estuary/source-bigquery-batch:v1",
		cfg:        map[string]string{"project_id": "my-proj", "dataset": "ds"},
		path:       []string{"orders"},
		wantSystem: "bigquery", wantNS: "bigquery", wantName: "my-proj.ds.orders",
	}, {
		name: "mysql capture path carries the database", image: "ghcr.io/estuary/source-mysql:v3",
		cfg:        map[string]string{"address": "mysql:3306"},
		path:       []string{"shop", "orders"},
		wantSystem: "mysql", wantNS: "mysql://mysql:3306", wantName: "shop.orders",
	}, {
		name: "mysql materialization is qualified from its config", image: "ghcr.io/estuary/materialize-mysql:v1",
		cfg:        map[string]string{"address": "mysql:3306", "database": "shop"},
		path:       []string{"orders"},
		wantSystem: "mysql", wantNS: "mysql://mysql:3306", wantName: "shop.orders",
	}, {
		name: "sqlserver", image: "ghcr.io/estuary/source-sqlserver:v2",
		cfg:        map[string]string{"address": "sql:1433", "database": "OctopusDB"},
		path:       []string{"dbo", "Deployment"},
		wantSystem: "mssql", wantNS: "mssql://sql:1433", wantName: "OctopusDB.dbo.Deployment",
	}, {
		name: "unmapped connector falls through", image: "ghcr.io/estuary/source-salesforce-native:v3",
		cfg:    map[string]string{},
		path:   []string{"Account"},
		wantNS: "estuary-endpoint://source-salesforce-native", wantName: "Account",
	}, {
		// The naming spec has no entry for MongoDB or MotherDuck, so they are
		// not given a namespace that would look canonical.
		name: "mongodb has no OpenLineage naming", image: "ghcr.io/estuary/source-mongodb:v3",
		cfg:    map[string]string{"address": "mongodb://u:p@host:27017"},
		path:   []string{"shop", "orders"},
		wantNS: "estuary-endpoint://source-mongodb", wantName: "shop.orders",
	}, {
		name: "motherduck has no OpenLineage naming", image: "ghcr.io/estuary/materialize-motherduck:v4",
		cfg:    map[string]string{"database": "md"},
		path:   []string{"md", "main", "orders"},
		wantNS: "estuary-endpoint://materialize-motherduck", wantName: "md.main.orders",
	}, {
		name: "an empty path stays addressable", image: "ghcr.io/estuary/source-hubspot-native:v1",
		wantNS: "estuary-endpoint://source-hubspot-native", wantName: "unknown",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &builtSpec{Config: &endpointConfig{Image: tc.image, Config: raw(t, tc.cfg)}}
			ref := endpointDataset(spec, specBinding{ResourcePath: tc.path, ResourceConfig: raw(t, tc.resource)})
			require.Equal(t, tc.wantSystem, ref.system)
			require.Equal(t, tc.wantNS, ref.namespace)
			require.Equal(t, tc.wantName, ref.name())
		})
	}
}

func TestConfigStringToleratesEncryptedAndMissingFields(t *testing.T) {
	m := map[string]json.RawMessage{
		"address":  json.RawMessage(`"db:5432"`),
		"password": json.RawMessage(`{"sops":{"encrypted":true}}`), // sops-encrypted object
		"nulled":   json.RawMessage(`null`),
	}
	require.Equal(t, "db:5432", configString(m, "address"))
	require.Empty(t, configString(m, "password"), "sops-encrypted field leaked")
	require.Empty(t, configString(m, "nulled"))
	require.Empty(t, configString(m, "absent"))
}

func TestEndpointNamespace(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scheme string
		addr   string
		want   string
		why    string
	}{
		{"bare host:port", "postgres", "db:5432", "postgres://db:5432", ""},
		{"address already carries the scheme", "mysql", "mysql://host:3306", "mysql://host:3306",
			"a second scheme makes the namespace malformed"},
		{"query string is dropped", "mysql", "mysql://host:3306?tls=true", "mysql://host:3306",
			"a namespace identifies the server, not the connection options"},
		{"userinfo is dropped", "postgres", "postgres://user:secret@host:5432", "postgres://host:5432",
			"credentials must not leak into a dataset namespace"},
		{"userinfo and query together", "postgres", "postgres://u:p@host:5432/db?sslmode=require", "postgres://host:5432", ""},
		{"path is dropped", "postgres", "db:5432/postgres", "postgres://db:5432", ""},
		{"empty address stays explicit", "postgres", "", "postgres://unknown", ""},
		{"scheme with nothing after it", "mysql", "mysql://", "mysql://unknown", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, endpointNamespace(tc.scheme, tc.addr), tc.why)
		})
	}
}

// Dataset names and namespaces are stored in a third-party catalog, so no
// secret config field may reach them.
func TestNoSecretConfigFieldReachesADataset(t *testing.T) {
	secrets := map[string]string{
		"password":              "SUPERSECRET",
		"credentials":           "SUPERSECRET",
		"private_key":           "SUPERSECRET",
		"api_key":               "SUPERSECRET",
		"user":                  "SUPERSECRET",
		"aws_secret_access_key": "SUPERSECRET",
		"address":               "postgres://admin:SUPERSECRET@host:5432/db?password=SUPERSECRET",
	}

	for _, image := range []string{
		"ghcr.io/estuary/materialize-postgres:v1",
		"ghcr.io/estuary/materialize-snowflake:v1",
		"ghcr.io/estuary/materialize-mongodb:v1",
		"ghcr.io/estuary/materialize-mysql:v1",
		"ghcr.io/estuary/source-sqlserver:v2",
		"ghcr.io/estuary/materialize-bigquery:v1",
		"ghcr.io/estuary/materialize-motherduck:v4",
		"ghcr.io/estuary/source-salesforce-native:v3",
	} {
		spec := &builtSpec{Config: &endpointConfig{Image: image, Config: raw(t, secrets)}}
		ref := endpointDataset(spec, specBinding{
			ResourcePath:   []string{"tbl"},
			ResourceConfig: raw(t, secrets),
		})
		for _, shape := range []eventShape{plainShape(), testShape()} {
			id := shape.dataset(ref)
			require.NotContains(t, id.Namespace, "SUPERSECRET", "namespace leaked a secret for %s", image)
			require.NotContains(t, id.Name, "SUPERSECRET", "dataset name leaked a secret for %s", image)
		}
	}
}

func TestSnowflakeIdentifierQuoting(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
		why  string
	}{
		{"simple stays unquoted", "companies", "companies",
			"resolves to COMPANIES, which is how materialize-snowflake created it"},
		{"already-uppercase stays unquoted", "ANALYTICS", "ANALYTICS", ""},
		{"leading underscore is simple", "_meta", "_meta", ""},
		{"hyphen forces quoting", "hub-sync", `"hub-sync"`,
			"a hyphen cannot appear in an unquoted identifier"},
		{"space forces quoting", "first name", `"first name"`, ""},
		{"nested projection forces quoting", "address/city", `"address/city"`,
			"materialize-snowflake names the column after the field, slash included"},
		{"leading digit forces quoting", "1st_table", `"1st_table"`, ""},
		{"dollar sign forces quoting", "tbl$1", `"tbl$1"`,
			"materialize-snowflake's simple-identifier regexp excludes $, so it quoted it at create"},
		{"reserved word forces quoting", "order", `"order"`, ""},
		{"reserved word is case-insensitive", "ORDER", `"ORDER"`, ""},
		{"embedded quote is doubled", `we"ird`, `"we""ird"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, snowflakeIdentifier(tc.in), tc.why)
		})
	}
}

// Identifier spelling belongs to the Snowflake destination. A Snowflake
// dataset keeps its plain OpenLineage name everywhere else, and a dataset of
// another system is never quoted.
func TestSnowflakeShapeSpellsOnlySnowflakeObjects(t *testing.T) {
	table := endpointRef{system: systemSnowflake, namespace: "snowflake://a-b", parts: []string{"ANALYTICS", "hub-sync", "companies"}}
	postgres := endpointRef{system: systemPostgres, namespace: "postgres://db:5432", parts: []string{"shop", "public", "order"}}

	sf, plain := testShape(), plainShape()
	require.Equal(t, datasetID{"snowflake://a-b", `ANALYTICS."hub-sync".companies`}, sf.dataset(table))
	require.Equal(t, datasetID{"snowflake://a-b", "ANALYTICS.hub-sync.companies"}, plain.dataset(table))
	require.Equal(t, datasetID{"postgres://db:5432", "shop.public.order"}, sf.dataset(postgres))

	require.Equal(t, `"address/city"`, sf.column(table, "address/city"))
	require.Equal(t, "id", sf.column(table, "id"))
	require.Equal(t, "address/city", sf.column(postgres, "address/city"))
	require.Equal(t, "address/city", plain.column(table, "address/city"))
}

func TestSnowflakeAccountName(t *testing.T) {
	require.Equal(t, "myorg-myaccount", snowflakeAccountName("MyOrg-MyAccount.snowflakecomputing.com", ""))
	require.Equal(t, "xy12345.us-east-2.aws", snowflakeAccountName("xy12345.us-east-2.aws.snowflakecomputing.com", "ignored"))
	require.Equal(t, "myorg-myaccount", snowflakeAccountName("myorg-myaccount.privatelink.snowflakecomputing.com", ""))
	require.Equal(t, "myorg-myaccount", snowflakeAccountName("", "MYORG.MYACCOUNT"))
	require.Equal(t, "unknown", snowflakeAccountName("", ""))
}
