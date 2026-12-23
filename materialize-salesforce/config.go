package connector

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/estuary/connectors/go/common"
	schemagen "github.com/estuary/connectors/go/schema-gen"
	boilerplate "github.com/estuary/connectors/materialize-boilerplate"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/invopop/jsonschema"
	orderedmap "github.com/wk8/go-ordered-map/v2"
)

const (
	apiVersion        = "62.0"
	clientCredentials = "client_credentials"
)

var featureFlagDefaults = map[string]common.FlagDefault{
	"allow_existing_tables_for_new_bindings": common.FlagEnabled,
	"retain_existing_data_on_backfill":       common.FlagEnabled,
	"always_drop_tables_on_backfill":         common.FlagDisabled,
}

// Secret masks credentials in logs and JSON.
type Secret string

func (s Secret) Expose() string                    { return string(s) }
func (s Secret) String() string                    { return "***" }
func (s Secret) Format(state fmt.State, verb rune) { fmt.Fprint(state, s.String()) }
func (s Secret) MarshalJSON() ([]byte, error)      { return json.Marshal(s.String()) }

type credentials struct {
	AuthType     string `json:"auth_type"`
	ClientID     Secret `json:"client_id" jsonschema:"title=Client ID,description=The consumer key of your Salesforce app.,minLength=1" jsonschema_extras:"secret=true,order=1"`
	ClientSecret Secret `json:"client_secret" jsonschema:"title=Client Secret,description=The consumer secret of your Salesforce app.,minLength=1" jsonschema_extras:"secret=true,order=2"`
}

func (credentials) JSONSchema() *jsonschema.Schema {
	type grant credentials
	s := schemagen.OneOfSchema("Authentication", "", "auth_type", clientCredentials,
		schemagen.OneOfSubSchema("Client Credentials", grant{}, clientCredentials))
	auth, _ := s.OneOf[0].Properties.Get("auth_type")
	auth.Title = "Authentication Type"
	auth.Description = "How you authenticate with Salesforce."
	return s
}

type config struct {
	MyDomain    string         `json:"my_domain,omitempty" jsonschema:"title=My Domain,description=Enter your Salesforce hostname without a scheme or path (such as acme.my.salesforce.com).,minLength=1" jsonschema_extras:"order=0"`
	Credentials credentials    `json:"credentials" jsonschema:"description=Credentials for your Salesforce app." jsonschema_extras:"order=1"`
	Advanced    advancedConfig `json:"advanced,omitempty" jsonschema:"title=Advanced Options,description=Settings you can use to control the API connection and request limits." jsonschema_extras:"advanced=true,order=2"`
}

type advancedConfig struct {
	Endpoint          string  `json:"endpoint,omitempty" jsonschema:"title=Endpoint,description=Override My Domain and the instance URL with a trusted server that receives your credentials and data.,minLength=1"`
	APIVersion        string  `json:"api_version,omitempty" jsonschema:"title=API Version,description=The Salesforce REST API version used for your materialization." jsonschema_extras:"nonsensitive=true"`
	BatchSize         int     `json:"batch_size,omitempty" jsonschema:"title=Batch Size,description=The maximum number of records you send per request.,minimum=1,maximum=200,default=200" jsonschema_extras:"nonsensitive=true"`
	MaxBatchBytes     int     `json:"max_batch_bytes,omitempty" jsonschema:"title=Maximum Batch Bytes,description=The largest PATCH request you allow in bytes.,minimum=1,default=1048576" jsonschema_extras:"nonsensitive=true"`
	RequestsPerSecond float64 `json:"requests_per_second,omitempty" jsonschema:"title=Requests Per Second,description=The maximum request rate you allow across all bindings.,exclusiveMinimum=0,default=5" jsonschema_extras:"nonsensitive=true"`
	APIRequestReserve int     `json:"api_request_reserve,omitempty" jsonschema:"title=API Request Reserve,description=The number of daily API requests you reserve for other applications.,minimum=0,default=1000" jsonschema_extras:"nonsensitive=true"`
	FeatureFlags      string  `json:"feature_flags,omitempty" jsonschema:"title=Feature Flags,description=Only change these flags if Estuary support asks you to." jsonschema_extras:"nonsensitive=true"`
}

func (config) JSONSchemaExtend(s *jsonschema.Schema) {
	// The override supplies both origins, so My Domain is optional only with an endpoint.
	props := orderedmap.New[string, *jsonschema.Schema]()
	props.Set("advanced", &jsonschema.Schema{Type: "object", Required: []string{"endpoint"}})
	s.AnyOf = []*jsonschema.Schema{
		{Required: []string{"my_domain"}},
		{Required: []string{"advanced"}, Properties: props},
	}
}

func (advancedConfig) JSONSchemaExtend(s *jsonschema.Schema) {
	version, _ := s.Properties.Get("api_version")
	version.Const, version.Default, version.ReadOnly = apiVersion, apiVersion, true
}

func (c config) DefaultNamespace() string { return "" }

func (c config) FeatureFlags() (string, map[string]common.FlagDefault) {
	return c.Advanced.FeatureFlags, featureFlagDefaults
}

var domainLabel = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$`)

func salesforceHost(host string) bool {
	if len(host) > 253 || !strings.HasSuffix(strings.ToLower(host), ".my.salesforce.com") {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if !domainLabel.MatchString(label) {
			return false
		}
	}
	return true
}

func (c config) Validate() error {
	requiredProperties := [][2]string{
		{"credentials.auth_type", c.Credentials.AuthType},
		{"credentials.client_id", c.Credentials.ClientID.Expose()},
		{"credentials.client_secret", c.Credentials.ClientSecret.Expose()},
	}
	for _, req := range requiredProperties {
		if strings.TrimSpace(req[1]) == "" {
			return fmt.Errorf("missing '%s'", req[0])
		}
	}
	if c.Credentials.AuthType != clientCredentials {
		return errors.New("set 'credentials.auth_type' to 'client_credentials'")
	}
	a := c.Advanced
	if a.Endpoint == "" {
		if !salesforceHost(c.MyDomain) {
			return errors.New("set 'my_domain' to your hostname ending in .my.salesforce.com without a scheme, port or path")
		}
	} else {
		u, err := url.Parse(a.Endpoint)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" ||
			u.User != nil || u.Path != "" || strings.ContainsAny(a.Endpoint, "?#") {
			return errors.New("set 'advanced.endpoint' to an HTTP or HTTPS URL without user information, path, query or fragment")
		}
	}

	switch {
	case a.APIVersion != apiVersion:
		return errors.New("set 'advanced.api_version' to " + apiVersion)
	case a.BatchSize < 1 || a.BatchSize > 200:
		return errors.New("set 'advanced.batch_size' between 1 and 200")
	case a.MaxBatchBytes < 1:
		return errors.New("set 'advanced.max_batch_bytes' to a positive number of bytes")
	case a.RequestsPerSecond <= 0:
		return errors.New("set 'advanced.requests_per_second' to a positive number")
	case a.APIRequestReserve < 0:
		return errors.New("set 'advanced.api_request_reserve' to zero or more")
	}
	return nil
}

func parseConfig(raw json.RawMessage, spec *pf.MaterializationSpec) (config, error) {
	cfg := config{Advanced: advancedConfig{
		APIVersion:        apiVersion,
		BatchSize:         200,
		MaxBatchBytes:     1 << 20,
		RequestsPerSecond: 5,
		APIRequestReserve: 1000,
	}}
	if err := boilerplate.UnmarshalStrict(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("parsing endpoint config: %w", err)
	}
	flags, err := boilerplate.ResolveFlags(cfg, spec)
	if err != nil {
		return cfg, err
	}
	if !flags["retain_existing_data_on_backfill"] || flags["always_drop_tables_on_backfill"] {
		return cfg, errors.New("Salesforce backfills must retain existing records. Remove 'no_retain_existing_data_on_backfill' and 'always_drop_tables_on_backfill' from feature_flags")
	}
	if !flags["allow_existing_tables_for_new_bindings"] {
		return cfg, errors.New("Salesforce requires existing objects. Remove 'no_allow_existing_tables_for_new_bindings' from feature_flags")
	}
	return cfg, nil
}

type resource struct {
	Object          string `json:"object" jsonschema:"title=Object,description=The API name of the existing Salesforce object you want to write to.,minLength=1" jsonschema_extras:"x-collection-name=true,order=0"`
	ExternalIDField string `json:"external_id_field" jsonschema:"title=External ID Field,description=Enter the API name of your unique Text\\, Email or Number External ID. Number fields must have zero decimal places. You can use Id with Update Only.,minLength=1" jsonschema_extras:"order=1"`
	NullValues      string `json:"null_values,omitempty" jsonschema:"title=Null Values,description=Choose whether explicit nulls keep or clear your existing field values.,enum=keep,enum=clear,default=keep" jsonschema_extras:"nonsensitive=true,order=2"`
	DeleteMode      string `json:"delete_mode,omitempty" jsonschema:"title=Deletes,description=Choose whether to ignore deletions or mark the record as deleted in your Deleted Field. The connector never removes records from Salesforce.,enum=ignore,enum=flag,default=ignore" jsonschema_extras:"nonsensitive=true,order=3"`
	DeletedField    string `json:"deleted_field,omitempty" jsonschema:"title=Deleted Field,description=The API name of a Salesforce checkbox. The connector checks it when a document is deleted and clears it on every other write. Required when Deletes is flag." jsonschema_extras:"nonsensitive=true,order=4"`
	RejectedRecords string `json:"rejected_records,omitempty" jsonschema:"title=Rejected Records,description=Choose whether to stop your task or skip permanently rejected records with a warning.,enum=fail,enum=skip,default=fail" jsonschema_extras:"nonsensitive=true,order=5"`
	UpdateOnly      bool   `json:"update_only,omitempty" jsonschema:"title=Update Only,description=Update existing records and skip keys that do not match a record in your Salesforce object.,default=false" jsonschema_extras:"nonsensitive=true,order=6"`
	DeltaUpdates    bool   `json:"delta_updates,omitempty" jsonschema:"title=Delta Updates,description=Your documents always apply partial updates to Salesforce records.,default=true" jsonschema_extras:"x-delta-updates=true,nonsensitive=true,order=7"`
}

func (resource) JSONSchemaExtend(s *jsonschema.Schema) {
	delta, _ := s.Properties.Get("delta_updates")
	delta.Const, delta.ReadOnly = true, true
}

var apiName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)

const matchFieldAdvice = "a writable Text, Email or Number (zero decimal places) field with External ID and Unique enabled in Salesforce"

func (r resource) invalidMatchField() error {
	return fmt.Errorf("%s.%s cannot be used for matching. Select %s", r.Object, r.ExternalIDField, matchFieldAdvice)
}

func (r resource) Validate() error {
	switch {
	case !apiName.MatchString(r.Object):
		return errors.New("set 'object' to a Salesforce object API name")
	case !apiName.MatchString(r.ExternalIDField):
		return errors.New("set 'external_id_field' to the API name of " + matchFieldAdvice)
	case strings.EqualFold(r.ExternalIDField, "Id") && (r.ExternalIDField != "Id" || !r.UpdateOnly):
		return fmt.Errorf("%w or use 'Id' with 'update_only' set to true", r.invalidMatchField())
	case r.NullValues != "keep" && r.NullValues != "clear":
		return errors.New("set 'null_values' to 'keep' or 'clear'")
	case r.DeleteMode != "ignore" && r.DeleteMode != "flag":
		return errors.New("set 'delete_mode' to 'ignore' or 'flag'")
	case r.DeleteMode == "flag" && !apiName.MatchString(r.DeletedField):
		return errors.New("set 'deleted_field' to the API name of a Salesforce checkbox to use 'delete_mode' 'flag'")
	case r.DeleteMode != "flag" && r.DeletedField != "":
		return errors.New("'deleted_field' applies only when 'delete_mode' is 'flag'")
	case r.RejectedRecords != "fail" && r.RejectedRecords != "skip":
		return errors.New("set 'rejected_records' to 'fail' or 'skip'")
	case !r.DeltaUpdates:
		return errors.New("Salesforce requires 'delta_updates' to be true")
	}
	return nil
}

func parseResource(raw json.RawMessage) (resource, error) {
	r := resource{NullValues: "keep", DeleteMode: "ignore", RejectedRecords: "fail", DeltaUpdates: true}
	if err := boilerplate.UnmarshalStrict(raw, &r); err != nil {
		return r, fmt.Errorf("parsing resource config: %w", err)
	}
	return r, nil
}
