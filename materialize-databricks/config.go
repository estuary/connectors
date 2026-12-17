package connector

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/databricks/databricks-sdk-go"
	dbConfig "github.com/databricks/databricks-sdk-go/config"
	"github.com/estuary/connectors/go/common"
	"github.com/estuary/connectors/go/dbt"
	m "github.com/estuary/connectors/go/materialize"
	"github.com/invopop/jsonschema"
	orderedmap "github.com/wk8/go-ordered-map/v2"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"datetime_keys_as_string":          common.FlagEnabled,
	"retain_existing_data_on_backfill": common.FlagDisabled,
	"two_phase_loads":                  common.FlagDisabled,
	"inferred_deletes":                 common.FlagEnabled.WithAlias("truncate_after_backfill"),
}

// config represents the endpoint configuration for sql server.
type config struct {
	Address       string           `json:"address" jsonschema:"title=Address,description=Host and port of the SQL warehouse (in the form of host[:port]). Port 443 is used as the default if no specific port is provided." jsonschema_extras:"order=0"`
	HTTPPath      string           `json:"http_path" jsonschema:"title=HTTP path,description=HTTP path of your SQL warehouse" jsonschema_extras:"order=1"`
	CatalogName   string           `json:"catalog_name" jsonschema:"title=Catalog Name,description=Name of your Unity Catalog." jsonschema_extras:"order=2"`
	SchemaName    string           `json:"schema_name" jsonschema:"title=Schema Name,description=Default schema to materialize to,default=default" jsonschema_extras:"order=3"`
	HardDelete    bool             `json:"hardDelete,omitempty" jsonschema:"title=Hard Delete,description=If this option is enabled items deleted in the source will also be deleted from the destination. By default is disabled and _meta/op in the destination will signify whether rows have been deleted (soft-delete).,default=false" jsonschema_extras:"order=4,nonsensitive=true"`
	Credentials   credentialConfig `json:"credentials" jsonschema:"title=Authentication" jsonschema_extras:"order=5"`
	Schedule      m.ScheduleConfig `json:"syncSchedule,omitempty" jsonschema:"title=Sync Schedule,description=Configure schedule of transactions for the materialization."`
	DBTJobTrigger dbt.JobConfig    `json:"dbt_job_trigger,omitempty" jsonschema:"title=dbt Cloud Job Trigger,description=Trigger a dbt Job when new data is available"`

	Advanced advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Options for advanced users. You should not typically need to modify these." jsonschema_extras:"advanced=true"`
}

type advancedConfig struct {
	NoFlowDocument bool   `json:"no_flow_document,omitempty" jsonschema:"title=Exclude Flow Document,description=When enabled the root document will not be required for standard updates.,default=false" jsonschema_extras:"nonsensitive=true"`
	FeatureFlags   string `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=This property is intended for Estuary internal use. You should only modify this field as directed by Estuary support." jsonschema_extras:"nonsensitive=true"`
}

const (
	PAT_AUTH_TYPE       = "PAT"        // personal access token
	OAUTH_M2M_AUTH_TYPE = "OAuth2 M2M" // OAuth2 machine-to-machine
)

type credentialConfig struct {
	AuthType string `json:"auth_type"`

	// PAT fields
	PersonalAccessToken string `json:"personal_access_token,omitempty"`

	// OAuth2 M2M fields
	ClientID     string `json:"client_id,omitempty"`
	ClientSecret string `json:"client_secret,omitempty"`
}

func (c *credentialConfig) Validate() error {
	switch c.AuthType {
	case PAT_AUTH_TYPE:
		return c.validatePATCreds()
	case OAUTH_M2M_AUTH_TYPE:
		return c.validateOAuthM2MCreds()
	default:
		return fmt.Errorf("invalid credentials auth type %q", c.AuthType)
	}
}

func (c *credentialConfig) validatePATCreds() error {
	if c.PersonalAccessToken == "" {
		return fmt.Errorf("missing personal_access_token")
	}

	return nil
}

func (c *credentialConfig) validateOAuthM2MCreds() error {
	if c.ClientID == "" {
		return fmt.Errorf("missing client_id")
	}
	if c.ClientSecret == "" {
		return fmt.Errorf("missing client_secret")
	}

	return nil
}

// JSONSchema allows for the schema to be (semi-)manually specified when used with the
// github.com/invopop/jsonschema package in go-schema-gen, to fullfill the required schema shape for
// our oauth
func (credentialConfig) JSONSchema() *jsonschema.Schema {
	patProps := orderedmap.New[string, *jsonschema.Schema]()
	patProps.Set("auth_type", &jsonschema.Schema{
		Type:    "string",
		Default: PAT_AUTH_TYPE,
		Const:   PAT_AUTH_TYPE,
	})
	patProps.Set("personal_access_token", &jsonschema.Schema{
		Title:       "Personal Access Token",
		Description: "Personal Access Token,description=Your personal access token for accessing the SQL warehouse",
		Type:        "string",
		Extras: map[string]interface{}{
			"secret": true,
		},
	})

	oauthProps := orderedmap.New[string, *jsonschema.Schema]()
	oauthProps.Set("auth_type", &jsonschema.Schema{
		Type:    "string",
		Default: OAUTH_M2M_AUTH_TYPE,
		Const:   OAUTH_M2M_AUTH_TYPE,
	})
	oauthProps.Set("client_id", &jsonschema.Schema{
		Title:       "Client ID",
		Description: "The OAuth2 client ID for your Databricks service principal",
		Type:        "string",
		Extras: map[string]interface{}{
			"secret": true,
		},
	})
	oauthProps.Set("client_secret", &jsonschema.Schema{
		Title:       "Client Secret",
		Description: "The OAuth2 client secret for your Databricks service principal",
		Type:        "string",
		Extras: map[string]interface{}{
			"secret": true,
		},
	})

	return &jsonschema.Schema{
		Title:       "Authentication",
		Description: "Databricks Credentials",
		Default:     map[string]string{"auth_type": PAT_AUTH_TYPE},
		OneOf: []*jsonschema.Schema{
			{
				Title:      "Personal Access Token",
				Required:   []string{"auth_type", "personal_access_token"},
				Properties: patProps,
			},
			{
				Title:      "OAuth2 M2M",
				Required:   []string{"auth_type", "client_id", "client_secret"},
				Properties: oauthProps,
			},
		},
		Extras: map[string]interface{}{
			"discriminator": map[string]string{"propertyName": "auth_type"},
		},
		Type: "object",
	}
}

// Validate the configuration.
func (c config) Validate() error {
	var requiredProperties = [][]string{
		{"address", c.Address},
		{"http_path", c.HTTPPath},
		{"catalog_name", c.CatalogName},
		{"schema_name", c.SchemaName},
	}
	for _, req := range requiredProperties {
		if req[1] == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}

	if _, err := c.ToURI(""); err != nil {
		return err
	}

	if err := c.Schedule.Validate(); err != nil {
		return err
	}

	if err := c.DBTJobTrigger.Validate(); err != nil {
		return err
	}

	return c.Credentials.Validate()
}

func (c config) DefaultNamespace() string {
	return c.SchemaName
}

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

// warehouseID is the ID of the SQL warehouse at the end of HTTPPath, as in
// /sql/1.0/warehouses/<id>.
func (c config) warehouseID() string {
	var parts = strings.Split(c.HTTPPath, "/")
	return parts[len(parts)-1]
}

// ToURI puts together address and http_path to form the full workspace URL.
// It fails for an address the driver can't parse, because the driver's own
// parse error quotes the connection string, credentials included.
func (c config) ToURI(materializationName string) (string, error) {
	var address = c.Address
	if !strings.Contains(address, ":") {
		address = address + ":" + defaultPort
	}

	var params = make(url.Values)
	params.Add("catalog", c.CatalogName)
	params.Add("schema", c.SchemaName)
	// Connection attribute for Estuary application reporting.
	params.Add(productParameterDSN.key, productParameterDSN.value)
	params.Add("maxDownloadThreads", strconv.Itoa(maxDownloadThreads))
	if materializationName != "" {
		// Query tag for Estuary task reporting.
		// https://docs.databricks.com/aws/en/dev-tools/go-sql-driver#optional-parameters
		// Underscores are allowed in tag keys.
		// https://docs.databricks.com/aws/en/sql/user/queries/query-tags#limitations
		params.Add("query_tags", "materialization_name:"+materializationName)
	}

	var uri url.URL
	switch c.Credentials.AuthType {
	case OAUTH_M2M_AUTH_TYPE:
		// For OAuth2 M2M, add auth parameters to query string
		params.Add("authType", "OauthM2M")
		params.Add("clientID", c.Credentials.ClientID)
		params.Add("clientSecret", c.Credentials.ClientSecret)
		uri = url.URL{
			Host:     address,
			Path:     c.HTTPPath,
			RawQuery: params.Encode(),
		}
	default: // PAT_AUTH_TYPE
		// For PAT, use token in user credentials
		uri = url.URL{
			Host:     address,
			Path:     c.HTTPPath,
			User:     url.UserPassword("token", c.Credentials.PersonalAccessToken),
			RawQuery: params.Encode(),
		}
	}

	var dsn = strings.TrimLeft(uri.String(), "/")

	// Like the driver, add the scheme only to a string that doesn't start with one.
	var parsed = dsn
	if !strings.HasPrefix(dsn, "https://") && !strings.HasPrefix(dsn, "http://") {
		parsed = "https://" + dsn
	}
	if _, err := url.Parse(parsed); err != nil {
		return "", fmt.Errorf("invalid 'address' %q: expected host or host:port", c.Address)
	}

	return dsn, nil
}

// workspaceConfig is the Databricks SDK configuration for this endpoint,
// carrying the credentials selected by the configured auth type.
func (c config) workspaceConfig() *databricks.Config {
	host := fmt.Sprintf("%s/%s", c.Address, c.HTTPPath)
	switch c.Credentials.AuthType {
	case OAUTH_M2M_AUTH_TYPE:
		return &databricks.Config{
			Host:         host,
			ClientID:     c.Credentials.ClientID,
			ClientSecret: c.Credentials.ClientSecret,
		}
	default: // PAT_AUTH_TYPE
		return &databricks.Config{
			Host:  host,
			Token: c.Credentials.PersonalAccessToken,
			// Pin PAT so the SDK does not fall back to discovering credentials from the environment.
			Credentials: dbConfig.PatCredentials{},
		}
	}
}
