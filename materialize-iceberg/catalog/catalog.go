package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	log "github.com/sirupsen/logrus"
	"golang.org/x/oauth2/clientcredentials"
	"resty.dev/v3"
)

var (
	// ErrTableNotFound is returned when attempting to get metadata for a
	// table the catalog doesn't have, or for a non-Iceberg table present in a
	// Glue catalog.
	ErrTableNotFound = fmt.Errorf("table not found")

	// ErrAlreadyExists is returned when a POST to create a table or namespace
	// returns 409 Conflict. Callers typically treat this as idempotent success
	// because retries after a partial server success (e.g. a 5xx that
	// actually created the resource) produce this response.
	ErrAlreadyExists = fmt.Errorf("already exists")
)

// TODO(whb): This is a specific form a credential vending for REST catalogs. It
// seems to be the most common for S3-backed catalogs, but is also a legacy form
// of the response. This will need to be expanded/modified to support credential
// vending from non-S3 catalogs, and probably even some S3 catalogs. Right now
// we only use credential vending in the iceberg helper script so it's not a big
// deal.
type tableConfig struct {
	ExpirationTime     time.Time `json:"expiration-time"`
	S3_AccessKeyId     string    `json:"s3.access-key-id"`
	S3_SecretAccessKey string    `json:"s3.secret-access-key"`
	S3_SessionToken    string    `json:"s3.session-token"`
}

// UnmarshalJSON for tableConfig casts the unix milliseconds for the expiration
// time as a native time.Time, which is a lot easier to work with.
func (t *tableConfig) UnmarshalJSON(data []byte) error {
	type Alias tableConfig
	aux := &struct {
		ExpirationTime string `json:"expiration-time"`
		*Alias
	}{
		Alias: (*Alias)(t),
	}

	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	if aux.ExpirationTime != "" {
		millis, err := strconv.Atoi(aux.ExpirationTime)
		if err != nil {
			return err
		}
		t.ExpirationTime = time.UnixMilli(int64(millis)).UTC()
	}

	return nil
}

type Table struct {
	Config           tableConfig    `json:"config"`
	MetadataLocation string         `json:"metadata-location"`
	Metadata         table.Metadata `json:"metadata"`
}

// TableRequirement is a condition that must hold when submitting a request to a
// catalog. Right now there's only assertCurrentSchemaID but it is structured to
// allow for adding more in the future, which may be particularly useful for
// performing atomic table appends of data files if we ever implement that.
type TableRequirement interface {
	isTableRequirement()
}

type baseRequirement struct {
	Type string `json:"type"`
}

type assertCurrentSchemaIdReq struct {
	baseRequirement
	CurrentSchemaID int `json:"current-schema-id"`
}

func (assertCurrentSchemaIdReq) isTableRequirement() {}

func AssertCurrentSchemaID(id int) TableRequirement {
	return &assertCurrentSchemaIdReq{
		baseRequirement: baseRequirement{Type: "assert-current-schema-id"},
		CurrentSchemaID: id,
	}
}

// TableUpdate is an update to a table. As above, this is currently fairly
// limited to adding a new schema to a table and setting the current schema ID -
// both of which should typically be done to accomplish a DDL change.
type TableUpdate interface {
	isTableUpdate()
}

type baseUpdate struct {
	Action string `json:"action"`
}

type addSchemaUpdateReq struct {
	baseUpdate
	Schema *iceberg.Schema `json:"schema"`
}

func (addSchemaUpdateReq) isTableUpdate() {}

func AddSchemaUpdate(schema *iceberg.Schema) TableUpdate {
	return &addSchemaUpdateReq{
		baseUpdate: baseUpdate{Action: "add-schema"},
		Schema:     schema,
	}
}

type setCurrentSchemaUpdateReq struct {
	baseUpdate
	SchemaID int `json:"schema-id"`
}

func (setCurrentSchemaUpdateReq) isTableUpdate() {}

func SetCurrentSchemaUpdate(id int) TableUpdate {
	return &setCurrentSchemaUpdateReq{
		baseUpdate: baseUpdate{Action: "set-current-schema"},
		SchemaID:   id,
	}
}

type upgradeFormatVersionUpdateReq struct {
	baseUpdate
	FormatVersion int `json:"format-version"`
}

func (upgradeFormatVersionUpdateReq) isTableUpdate() {}

// UpgradeFormatVersionUpdate raises the table's Iceberg format version.
func UpgradeFormatVersionUpdate(version int) TableUpdate {
	return &upgradeFormatVersionUpdateReq{
		baseUpdate:    baseUpdate{Action: "upgrade-format-version"},
		FormatVersion: version,
	}
}

type assertDefaultSpecIDReq struct {
	baseRequirement
	DefaultSpecID int `json:"default-spec-id"`
}

func (assertDefaultSpecIDReq) isTableRequirement() {}

// AssertDefaultSpecID requires the table's default partition spec to be id.
func AssertDefaultSpecID(id int) TableRequirement {
	return &assertDefaultSpecIDReq{
		baseRequirement: baseRequirement{Type: "assert-default-spec-id"},
		DefaultSpecID:   id,
	}
}

type assertLastAssignedPartitionIDReq struct {
	baseRequirement
	LastAssignedPartitionID int `json:"last-assigned-partition-id"`
}

func (assertLastAssignedPartitionIDReq) isTableRequirement() {}

// AssertLastAssignedPartitionID requires the highest partition field ID the
// table has assigned to be id.
func AssertLastAssignedPartitionID(id int) TableRequirement {
	return &assertLastAssignedPartitionIDReq{
		baseRequirement:         baseRequirement{Type: "assert-last-assigned-partition-id"},
		LastAssignedPartitionID: id,
	}
}

type addSpecUpdateReq struct {
	baseUpdate
	Spec struct {
		SpecID int              `json:"spec-id"`
		Fields []PartitionField `json:"fields"`
	} `json:"spec"`
}

func (addSpecUpdateReq) isTableUpdate() {}

// AddSpecUpdate adds a partition spec of the fields to the table.
func AddSpecUpdate(specID int, fields []PartitionField) TableUpdate {
	u := &addSpecUpdateReq{baseUpdate: baseUpdate{Action: "add-spec"}}
	u.Spec.SpecID = specID
	u.Spec.Fields = append([]PartitionField{}, fields...)
	return u
}

type setDefaultSpecUpdateReq struct {
	baseUpdate
	SpecID int `json:"spec-id"`
}

func (setDefaultSpecUpdateReq) isTableUpdate() {}

// SetDefaultSpecUpdate makes spec id the table's default partition spec. An
// id of -1 names the spec added last in the same request.
func SetDefaultSpecUpdate(id int) TableUpdate {
	return &setDefaultSpecUpdateReq{
		baseUpdate: baseUpdate{Action: "set-default-spec"},
		SpecID:     id,
	}
}

type setPropertiesUpdateReq struct {
	baseUpdate
	Updates map[string]string `json:"updates"`
}

func (setPropertiesUpdateReq) isTableUpdate() {}

// SetPropertiesUpdate sets table properties.
func SetPropertiesUpdate(props map[string]string) TableUpdate {
	return &setPropertiesUpdateReq{
		baseUpdate: baseUpdate{Action: "set-properties"},
		Updates:    props,
	}
}

type removePropertiesUpdateReq struct {
	baseUpdate
	Removals []string `json:"removals"`
}

func (removePropertiesUpdateReq) isTableUpdate() {}

// RemovePropertiesUpdate removes table properties.
func RemovePropertiesUpdate(keys ...string) TableUpdate {
	return &removePropertiesUpdateReq{
		baseUpdate: baseUpdate{Action: "remove-properties"},
		Removals:   keys,
	}
}

type catalogOpts struct {
	useClientCredential bool
	oauth2ServerUri     string
	credential          string
	scope               string

	useSigV4           bool
	awsAccessKeyID     string
	awsSecretAccessKey string
	awsRegion          string
	awsSessionToken    string
	signingName        string
}

type CatalogOption = func(*catalogOpts)

func WithClientCredential(credential string, oath2ServerUri string, scope *string) CatalogOption {
	return func(c *catalogOpts) {
		c.oauth2ServerUri = oath2ServerUri
		c.useClientCredential = true
		c.credential = credential
		if scope != nil {
			c.scope = *scope
		}
	}
}

func WithSigV4(signingName, awsAccessKeyID, awsSecretAccessKey, awsRegion, sessionToken string) CatalogOption {
	return func(c *catalogOpts) {
		c.useSigV4 = true
		c.awsAccessKeyID = awsAccessKeyID
		c.awsSecretAccessKey = awsSecretAccessKey
		c.awsRegion = awsRegion
		c.awsSessionToken = sessionToken
		c.signingName = signingName
	}
}

type Catalog struct {
	rHttp      *resty.Client
	isS3tables bool
	tokenURL   string
}

func New(ctx context.Context, catalogUrl string, warehouse string, opts ...CatalogOption) (*Catalog, error) {
	cfg := &catalogOpts{}
	for _, opt := range opts {
		opt(cfg)
	}

	parsedCatalogUrl, err := url.Parse(catalogUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to parse catalog url: %w", err)
	}

	var tokenURL string

	var rHttp *resty.Client
	if cfg.useClientCredential {
		var scopes []string
		if cfg.scope != "" {
			scopes = []string{cfg.scope}
		}

		if clientID, clientSecret, ok := strings.Cut(cfg.credential, ":"); ok {
			// The token endpoint may be on a different host than the catalog,
			// as with Dremio Cloud (catalog.dremio.cloud vs.
			// login.dremio.cloud). An absolute oauth2ServerUri is used as-is;
			// otherwise it is treated as a path relative to the catalog URL.
			resolvedTokenURL := parsedCatalogUrl.JoinPath(cfg.oauth2ServerUri).String()
			if u, err := url.Parse(cfg.oauth2ServerUri); err == nil && u.IsAbs() && u.Host != "" {
				resolvedTokenURL = cfg.oauth2ServerUri
			}

			clientCredCfg := &clientcredentials.Config{
				ClientID:     clientID,
				ClientSecret: clientSecret,
				TokenURL:     resolvedTokenURL,
				Scopes:       scopes,
			}

			tokenURL = clientCredCfg.TokenURL
			rHttp = resty.NewWithClient(clientCredCfg.Client(ctx))
		} else {
			rHttp = resty.New().SetAuthToken(cfg.credential)
		}
	} else if cfg.useSigV4 {
		rHttp = resty.New()
		rHttp = rHttp.SetTransport(&sigv4Transport{
			delegate: rHttp.Transport(),
			signer:   v4.NewSigner(),
			region:   cfg.awsRegion,
			creds: aws.Credentials{
				AccessKeyID:     cfg.awsAccessKeyID,
				SecretAccessKey: cfg.awsSecretAccessKey,
				SessionToken:    cfg.awsSessionToken,
			},
			signingName: cfg.signingName,
		})
	} else {
		return nil, errors.New("must provide an authentication option")
	}

	baseURL := parsedCatalogUrl.JoinPath("v1")
	rc := &Catalog{
		// Retries use resty's default conditions (429 and 5xx except 501).
		// SetAllowNonIdempotentRetry covers POST requests, which we need
		// because Snowflake Polaris has been observed returning transient
		// 500s and 408s on table creation; an "already exists" response on
		// retry is handled in CreateTable.
		rHttp: rHttp.
			SetBaseURL(baseURL.String()).
			SetRetryCount(5).
			SetRetryWaitTime(1 * time.Second).
			SetRetryMaxWaitTime(30 * time.Second).
			SetAllowNonIdempotentRetry(true).
			// Default conditions cover 429 and 5xx except 501. Polaris has
			// been observed returning 408 on createTable when its internal
			// timeout elapses; that's also transient.
			AddRetryConditions(func(r *resty.Response, _ error) bool {
				return r != nil && r.StatusCode() == http.StatusRequestTimeout
			}),
		isS3tables: cfg.signingName == "s3tables",
		tokenURL:   tokenURL,
	}

	type configResponse struct {
		Defaults  map[string]string `json:"defaults"`
		Overrides map[string]string `json:"overrides"`
	}

	catalogCfg, err := doGet[configResponse](ctx, rc, "/config", [][]string{{"warehouse", warehouse}})
	if err != nil {
		return nil, err
	}

	// Get the extra URL prefix from the configuration defaults if it is there
	// or overrides, preferring the value from overrides if both are present.
	var prefix string
	if catalogCfg.Defaults != nil {
		if p, ok := catalogCfg.Defaults["prefix"]; ok {
			prefix = p
		}
		if u, ok := catalogCfg.Defaults["uri"]; ok {
			uri, err := url.Parse(u)
			if err != nil {
				return nil, fmt.Errorf("unable to parse defaults.uri %q: %w", uri, err)
			}
			baseURL = uri.JoinPath("v1")
		}
	}
	if catalogCfg.Overrides != nil {
		if p, ok := catalogCfg.Overrides["prefix"]; ok {
			prefix = p
		}
		if u, ok := catalogCfg.Overrides["uri"]; ok {
			uri, err := url.Parse(u)
			if err != nil {
				return nil, fmt.Errorf("unable to parse overrides.uri %q: %w", uri, err)
			}
			baseURL = uri.JoinPath("v1")
		}
	}

	// Update the baseURL based on the CatalogConfig.
	rc.rHttp = rc.rHttp.SetBaseURL(baseURL.JoinPath(prefix).String())

	return rc, nil
}

// TokenURL is the OAuth2 token endpoint URI, when OAuth2 Client Credentials are being used.
func (c *Catalog) TokenURL() string {
	return c.tokenURL
}

func (c *Catalog) ListNamespaces(ctx context.Context) ([]string, error) {
	type resp struct {
		Namespaces    [][]string `json:"namespaces"`
		NextPageToken string     `json:"next-page-token"`
	}

	pageSize := "100"
	pageToken := ""

	var names []string
	for {
		params := [][]string{{"pageSize", pageSize}}
		if pageToken != "" {
			params = append(params, []string{"pageToken", pageToken})
		}

		res, err := doGet[resp](ctx, c, "/namespaces", params)
		if err != nil {
			return nil, err
		}

		for _, ns := range res.Namespaces {
			names = append(names, ns[0])
		}

		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}

	return names, nil
}

func (c *Catalog) CreateNamespace(ctx context.Context, ns string) error {
	if err := doPost(ctx, c, "/namespaces", map[string][]string{
		"namespace": {ns},
	}); err != nil {
		if errors.Is(err, ErrAlreadyExists) {
			return nil
		}
		return err
	}

	return nil
}

func (c *Catalog) ListTables(ctx context.Context, ns string) ([]string, error) {
	type resp struct {
		Identifiers []struct {
			Name string `json:"name"`
		} `json:"identifiers"`
		NextPageToken string `json:"next-page-token"`
	}

	pageSize := "100"
	pageToken := ""

	var names []string
	for {
		params := [][]string{{"pageSize", pageSize}}
		if pageToken != "" {
			params = append(params, []string{"pageToken", pageToken})
		}

		res, err := doGet[resp](ctx, c, fmt.Sprintf("/namespaces/%s/tables", ns), params)
		if err != nil {
			return nil, err
		}
		for _, table := range res.Identifiers {
			names = append(names, table.Name)
		}

		if res.NextPageToken == "" {
			break
		}
		pageToken = res.NextPageToken
	}

	return names, nil
}

// versionScopedMetadataFields are table metadata fields mapped to the format
// version that introduced them. Some catalog services include fields from
// newer format versions in metadata for older-version tables, most notably
// the v3 row-lineage field 'next-row-id' appearing in v2 metadata. iceberg-go
// v0.6.0+ rejects such metadata outright, where v0.5.0 ignored the extra
// fields; dropping them before parsing retains the lenient reading behavior.
var versionScopedMetadataFields = map[string]int{
	"last-sequence-number": 2,
	"next-row-id":          3,
	"encryption-keys":      3,
}

// dropFieldsBeyondFormatVersion removes metadata fields that are only valid
// in format versions newer than the metadata's declared format-version,
// reporting the dropped field names and the declared version so callers can
// log which catalog provider is writing out-of-spec metadata. Metadata
// without a format-version field is returned unchanged: iceberg-go's parsing
// produces the canonical error for that case, and full validation of the
// metadata is left to it in general.
func dropFieldsBeyondFormatVersion(raw json.RawMessage) (json.RawMessage, []string, int, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, nil, 0, fmt.Errorf("parsing table metadata: %w", err)
	}

	versionRaw, ok := fields["format-version"]
	if !ok {
		return raw, nil, 0, nil
	}
	var version int
	if err := json.Unmarshal(versionRaw, &version); err != nil {
		return nil, nil, 0, fmt.Errorf("parsing format-version: %w", err)
	}
	if version < 1 {
		return nil, nil, 0, fmt.Errorf("invalid format-version %d", version)
	}

	var dropped []string
	for f, introduced := range versionScopedMetadataFields {
		if _, present := fields[f]; present && version < introduced {
			delete(fields, f)
			dropped = append(dropped, f)
		}
	}
	if len(dropped) == 0 {
		return raw, nil, version, nil
	}
	slices.Sort(dropped)

	sanitized, err := json.Marshal(fields)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("re-encoding sanitized table metadata: %w", err)
	}
	return sanitized, dropped, version, nil
}

func (c *Catalog) GetTable(ctx context.Context, ns string, name string) (*Table, error) {
	type resp struct {
		Config           tableConfig     `json:"config"`
		MetadataLocation string          `json:"metadata-location"`
		RawMeta          json.RawMessage `json:"metadata"`
	}

	res, err := doGet[resp](ctx, c, fmt.Sprintf("/namespaces/%s/tables/%s", ns, name))
	if re, ok := errors.AsType[*RequestError](err); ok && re.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %w", ErrTableNotFound, err)
	} else if err != nil {
		return nil, err
	}

	sanitized, dropped, version, err := dropFieldsBeyondFormatVersion(res.RawMeta)
	if err != nil {
		return nil, fmt.Errorf("sanitizing table metadata: %w", err)
	}
	if len(dropped) > 0 {
		// Identify catalog providers that write out-of-spec metadata so they
		// can be notified upstream.
		log.WithFields(log.Fields{
			"catalog":       c.rHttp.BaseURL(),
			"namespace":     ns,
			"table":         name,
			"formatVersion": version,
			"fields":        dropped,
		}).Warn("dropped metadata fields not valid for the table's format version")
	}

	meta, err := table.ParseMetadataBytes(sanitized)
	if err != nil {
		return nil, err
	}

	return &Table{
		Config:           res.Config,
		MetadataLocation: res.MetadataLocation,
		Metadata:         meta,
	}, nil
}

// PartitionField is a field of a partition spec in the form the REST
// create-table request takes it.
type PartitionField struct {
	Name      string `json:"name"`
	Transform string `json:"transform"`
	SourceID  int    `json:"source-id"`
	FieldID   int    `json:"field-id"`
}

func (c *Catalog) CreateTable(ctx context.Context, ns string, name string, sch *iceberg.Schema, sortFieldIDs []int, partitionFields []PartitionField, location *string, properties map[string]string) error {
	type sortField struct {
		SourceID  int    `json:"source-id"`
		Transform string `json:"transform"`  // always "identity"
		Direction string `json:"direction"`  // always "asc"
		NullOrder string `json:"null-order"` // always "nulls-first"
	}

	type sortOrder struct {
		OrderID int         `json:"order-id"` // always 1
		Fields  []sortField `json:"fields"`
	}

	type partitionSpec struct {
		SpecID int              `json:"spec-id"` // always 0, because a new table has no existing spec ID to reference
		Fields []PartitionField `json:"fields"`
	}

	type createTableRequest struct {
		Name          string            `json:"name"`
		Schema        *iceberg.Schema   `json:"schema"`
		Location      *string           `json:"location,omitempty"`
		PartitionSpec *partitionSpec    `json:"partition-spec,omitempty"`
		WriteOrder    *sortOrder        `json:"write-order,omitempty"`
		Properties    map[string]string `json:"properties,omitempty"`
		StageCreate   bool              `json:"stage-create"` // always false, required to exist & be false for s3tables catalogs
	}

	req := createTableRequest{
		Name:        name,
		Schema:      sch,
		Location:    location,
		Properties:  properties,
		StageCreate: false,
	}

	if len(partitionFields) > 0 {
		req.PartitionSpec = &partitionSpec{Fields: partitionFields}
	}

	if len(sortFieldIDs) > 0 {
		var fields []sortField
		for _, id := range sortFieldIDs {
			fields = append(fields, sortField{
				SourceID:  id,
				Transform: "identity",
				Direction: "asc",
				NullOrder: "nulls-first",
			})
		}

		req.WriteOrder = &sortOrder{
			OrderID: 1,
			Fields:  fields,
		}
	}

	if err := doPost(ctx, c, fmt.Sprintf("/namespaces/%s/tables", ns), req); err != nil {
		// A 409 on create can mean the request actually succeeded server-side
		// but we retried after a transient 5xx and got "already exists" on
		// the second attempt. Treat as idempotent success; the boilerplate
		// has already confirmed the resource didn't exist before CreateTable
		// was called, and any genuine schema mismatch will surface on the
		// next info-schema read.
		if errors.Is(err, ErrAlreadyExists) {
			return nil
		}
		return err
	}

	return nil
}

func (c *Catalog) DeleteTable(ctx context.Context, ns string, name string) error {
	req := c.baseReq(ctx)
	if c.isS3tables {
		// This must be set if using s3tables. For glue, it must _not_ be set.
		// For other REST catalogs (Snowflake open catalog, for example) it
		// seems to generally cause permissions errors.
		req = req.SetQueryParam("purgeRequested", "true")
	}
	if got, err := req.Delete(fmt.Sprintf("/namespaces/%s/tables/%s", ns, name)); err != nil {
		return fmt.Errorf("failed to delete table %s.%s: %w", ns, name, err)
	} else if !got.IsSuccess() {
		return fmt.Errorf("failed to delete table %s.%s: %s: %s", ns, name, got.Status(), got.String())
	}

	return nil
}

func (c *Catalog) UpdateTable(ctx context.Context, ns string, name string, reqs []TableRequirement, upds []TableUpdate) error {
	type tableUpdateRequest struct {
		Identifier struct {
			Namespace []string `json:"namespace"`
			Name      string   `json:"name"`
		} `json:"identifier"`
		Requirements []TableRequirement `json:"requirements"`
		Updates      []TableUpdate      `json:"updates"`
	}

	req := tableUpdateRequest{
		Requirements: reqs,
		Updates:      upds,
	}
	req.Identifier.Namespace = []string{ns}
	req.Identifier.Name = name

	if err := doPost(ctx, c, fmt.Sprintf("/namespaces/%s/tables/%s", ns, name), req); err != nil {
		return err
	}

	return nil
}

type errorResponse struct {
	Error struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Type    string `json:"type"`
	} `json:"error"`
}

func (err *errorResponse) String() string {
	return fmt.Sprintf("(Code: %d, Message: %s, Type: %s)", err.Error.Code, err.Error.Message, err.Error.Type)
}

func (c *Catalog) baseReq(ctx context.Context) *resty.Request {
	return c.
		rHttp.
		NewRequest().
		WithContext(ctx).
		SetContentType("application/json").
		SetHeader("X-Iceberg-Access-Delegation", "vended-credentials").
		SetError(&errorResponse{})
}

func doGet[T any](ctx context.Context, client *Catalog, path string, params ...[][]string) (*T, error) {
	var res T

	req := client.baseReq(ctx)
	if len(params) > 0 {
		for _, param := range params[0] {
			req.SetQueryParam(param[0], param[1])
		}
	}

	if got, err := req.SetResult(&res).Get(path); err != nil {
		return nil, fmt.Errorf("failed to get %s: %w", path, err)
	} else if !got.IsSuccess() {
		e := got.Error().(*errorResponse)
		if e.Error.Type == "IcebergTableNotFoundException" {
			return nil, ErrTableNotFound
		}
		return nil, &RequestError{StatusCode: got.StatusCode(), msg: fmt.Sprintf("failed to GET %s: %s %s", got.Request.URL, got.Status(), e)}
	}

	return &res, nil
}

func doPost(ctx context.Context, client *Catalog, path string, body any) error {
	if got, err := client.baseReq(ctx).SetBody(body).Post(path); err != nil {
		return fmt.Errorf("failed to post %s: %w", path, err)
	} else if !got.IsSuccess() {
		if got.StatusCode() == http.StatusConflict {
			return ErrAlreadyExists
		}
		return &RequestError{
			StatusCode: got.StatusCode(),
			msg:        fmt.Sprintf("failed to POST %s: %s %s", got.Request.URL, got.Status(), got.Error().(*errorResponse)),
		}
	}

	return nil
}

// RequestError is a catalog's failure of a request, with the HTTP status the
// catalog answered with.
type RequestError struct {
	StatusCode int
	msg        string
}

func (e *RequestError) Error() string { return e.msg }

// Refused reports whether err is a catalog's refusal of the request itself,
// as opposed to a transient failure or a conflict with a concurrent writer.
func Refused(err error) bool {
	re, ok := errors.AsType[*RequestError](err)
	return ok && re.StatusCode >= 400 && re.StatusCode < 500 && re.StatusCode != http.StatusRequestTimeout && re.StatusCode != http.StatusTooManyRequests
}

// from https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/aws/signer/v4#Signer.SignHTTP
const emptyStringHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

type sigv4Transport struct {
	delegate    http.RoundTripper
	signer      *v4.Signer
	region      string
	creds       aws.Credentials
	signingName string
}

func (t *sigv4Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	h := sha256.New()

	var hsh string
	if req.Body != nil {
		if rdr, err := req.GetBody(); err != nil {
			return nil, err
		} else if _, err = io.Copy(h, rdr); err != nil {
			return nil, err
		} else {
			hsh = hex.EncodeToString(h.Sum(nil))
		}
	} else {
		hsh = emptyStringHash
	}

	if err := t.signer.SignHTTP(req.Context(), t.creds, req, hsh, t.signingName, t.region, time.Now()); err != nil {
		return nil, err
	}

	return t.delegate.RoundTrip(req)
}
