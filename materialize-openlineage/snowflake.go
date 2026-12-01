package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	sfauth "github.com/estuary/connectors/go/auth/snowflake"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

// snowflakeConfig locates the account whose external-lineage endpoint receives
// the events.
type snowflakeConfig struct {
	Host        string               `json:"host" jsonschema:"title=Host (Account URL)" jsonschema_extras:"order=1"`
	Account     string               `json:"account" jsonschema:"title=Account" jsonschema_extras:"order=2"`
	Warehouse   string               `json:"warehouse,omitempty" jsonschema:"title=Warehouse" jsonschema_extras:"order=3"`
	Credentials snowflakeCredentials `json:"credentials" jsonschema:"title=Authentication" jsonschema_extras:"order=4"`
}

func (snowflakeConfig) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "Host":
		return "Snowflake account hostname, for example 'orgname-accountname.snowflakecomputing.com'. Use the same host as the Snowflake materializations whose lineage you are publishing."
	case "Account":
		return "Snowflake account identifier, for example 'myorg-myaccount'. If you use a legacy account locator, exclude any region or cloud information from it."
	case "Warehouse":
		return "Warehouse used to read back the lineage this task has published. Leave blank to use your Snowflake user's default warehouse. The default role of your user needs USAGE on it."
	case "Credentials":
		return "Key-pair authentication for your Snowflake user. Its default role needs INGEST LINEAGE and DELETE LINEAGE on the account."
	default:
		return ""
	}
}

// snowflakeCredentials is key-pair only: the external-lineage REST endpoint
// requires a JWT, which a password cannot produce. Field names match
// go/auth/snowflake so that ParsePrivateKey can be reused.
type snowflakeCredentials struct {
	AuthType   string `json:"auth_type" jsonschema:"title=Authentication Type,default=jwt,enum=jwt"`
	User       string `json:"user" jsonschema:"title=User" jsonschema_extras:"order=1"`
	PrivateKey string `json:"private_key" jsonschema:"title=Private Key" jsonschema_extras:"secret=true,multiline=true,order=2"`
}

func (snowflakeCredentials) GetFieldDocString(fieldName string) string {
	switch fieldName {
	case "AuthType":
		return "Key-pair (JWT) authentication, the only method the lineage endpoint accepts."
	case "User":
		return "The Snowflake user login name."
	case "PrivateKey":
		return "Private key used to sign the JWT token, in PEM format."
	default:
		return ""
	}
}

func (c snowflakeCredentials) parsePrivateKey() (*rsa.PrivateKey, error) {
	shared := &sfauth.CredentialConfig{
		AuthType:   sfauth.JWT,
		User:       c.User,
		PrivateKey: c.PrivateKey,
	}
	return shared.ParsePrivateKey()
}

func (c snowflakeCredentials) Validate() error {
	if c.AuthType != "" && c.AuthType != sfauth.JWT {
		return fmt.Errorf("snowflake lineage ingestion requires key-pair (JWT) authentication, got %q", c.AuthType)
	}
	if c.User == "" {
		return fmt.Errorf("missing user")
	}
	if c.PrivateKey == "" {
		return fmt.Errorf("missing private_key")
	}
	if _, err := c.parsePrivateKey(); err != nil {
		return fmt.Errorf("private_key: %w", err)
	}
	return nil
}

func (c *snowflakeConfig) open(owner string) (destination, error) {
	return newSnowflakeSink(*c, owner)
}

func (c snowflakeConfig) Validate() error {
	if c.Host == "" {
		return fmt.Errorf("missing host")
	} else if strings.Contains(c.Host, "://") {
		return fmt.Errorf("host %q must not include a protocol", c.Host)
	} else if strings.ContainsAny(c.Host, "/?#@ ") {
		return fmt.Errorf("host %q must be a bare hostname", c.Host)
	} else if !strings.HasSuffix(strings.ToLower(c.Host), ".snowflakecomputing.com") {
		return fmt.Errorf("host %q must end in snowflakecomputing.com", c.Host)
	}
	if c.Account == "" {
		return fmt.Errorf("missing account")
	}
	return c.Credentials.Validate()
}

// snowflakeBaseURL is where an account's REST API lives. A variable so tests
// can stand in a local server.
var snowflakeBaseURL = func(host string) string { return "https://" + host }

// snowflakeSink publishes to Snowflake's external lineage, and reads back what
// it has published there.
// https://docs.snowflake.com/en/user-guide/external-lineage
//
// Snowflake keeps one edge per source and target, and the only thing it keeps
// about who published an edge is the run ID of the event that last asserted
// it. So a task marks its lineage in two ways:
//
//   - Every event it sends has a run ID whose first half is a hash of the
//     task's name. An edge is this task's when its run ID starts that way.
//   - Every event it sends has one extra input, a node named after the task.
//     Snowflake cannot list the edges under a namespace, but it can list what
//     one node feeds, so that node is how the task finds every table it has
//     published into.
//
// The second half of the run ID is a hash of what the event asserts. The edge
// from the task's node into a table belongs to no one else, so its run ID is
// that of the last event of this task's that Snowflake accepted for the
// table.
type snowflakeSink struct {
	// endpoint is the external-lineage endpoint, and statements the SQL API,
	// which is the only way to read lineage back.
	endpoint, statements string
	host, account        string
	// namespace is the namespace this sink gives the account's own tables.
	namespace string
	// accounts are the names the configured account's datasets go by: its host
	// and its account identifier.
	accounts  map[string]bool
	warehouse string
	user      string
	signer    *rsa.PrivateKey
	client    *http.Client

	// owner is the node every event of this task's is given as an input, and
	// ownerRun the start of every run ID it sends.
	owner    datasetID
	ownerRun string

	mu     sync.Mutex
	token  string
	expiry time.Time
}

// snowflakeOwnerNamespace is the namespace of the node a task's events are
// listed by. A node's name is the task's catalog name.
const snowflakeOwnerNamespace = "estuary/published-by"

func newSnowflakeSink(cfg snowflakeConfig, owner string) (*snowflakeSink, error) {
	key, err := cfg.Credentials.parsePrivateKey()
	if err != nil {
		return nil, fmt.Errorf("parsing private_key: %w", err)
	} else if owner == "" {
		return nil, fmt.Errorf("the task has no name to publish lineage under")
	}
	return &snowflakeSink{
		endpoint:   snowflakeBaseURL(cfg.Host) + "/api/v2/lineage/external-lineage",
		statements: snowflakeBaseURL(cfg.Host) + "/api/v2/statements",
		host:       cfg.Host,
		account:    cfg.Account,
		namespace:  snowflakeNamespacePrefix + snowflakeAccountName(cfg.Host, ""),
		accounts: map[string]bool{
			snowflakeAccountName(cfg.Host, ""):    true,
			snowflakeAccountName("", cfg.Account): true,
		},
		warehouse: cfg.Warehouse,
		user:      cfg.Credentials.User,
		signer:    key,
		// A statement that reads several tables' lineage takes a second or so
		// for each, after however long the warehouse takes to resume.
		client:   &http.Client{Timeout: 90 * time.Second},
		owner:    datasetID{Namespace: snowflakeOwnerNamespace, Name: owner},
		ownerRun: snowflakeRunID(owner, [sha256.Size]byte{})[:snowflakeOwnerRunLength],
	}, nil
}

func (s *snowflakeSink) describe() string { return "Snowflake (" + s.host + ")" }

// snowflakeOwnerRunLength is how much of a run ID's text is the task's half:
// sixteen hex digits and two hyphens.
const snowflakeOwnerRunLength = 18

// snowflakeRunID is the run ID of an event of the task named owner that
// asserts what digest covers. It is a version 8 UUID, the version whose
// contents are the sender's to define, so it cannot be mistaken for the
// random or time-based ID another producer would send. Its first eight bytes
// are a hash of the owner and its last eight are the start of the digest.
func snowflakeRunID(owner string, digest [sha256.Size]byte) string {
	task := sha256.Sum256([]byte("estuary lineage task " + owner))
	var id uuid.UUID
	copy(id[:8], task[:8])
	copy(id[8:], digest[:8])
	id[6] = id[6]&0x0f | 0x80 // version 8
	id[8] = id[8]&0x3f | 0x80 // RFC 9562 variant
	return id.String()
}

// owns reports whether an edge's run ID is one this task sent.
func (s *snowflakeSink) owns(runID string) bool {
	return len(runID) == 36 && strings.EqualFold(runID[:snowflakeOwnerRunLength], s.ownerRun)
}

// render expresses the catalog as one flattened event per materialized table,
// because Snowsight shows one external hop out from a Snowflake object and
// does not traverse through an external node: `source -> collection` would
// never render.
//
// Events that Snowflake would store but never display are left out. That is
// any event naming no object in the configured account, since Snowflake counts
// external-to-external lineage against the account's edge cap without
// Snowsight ever rendering it. And it is any event writing to another
// Snowflake account, since Snowflake resolves a dataset by name alone,
// ignoring the account in its namespace, so another account's table would
// attach to a same-named one here.
//
// Each event kept is given the task's node as its last input, and its run IDs.
// An input that is a table of another Snowflake account is moved out of the
// `snowflake://` scheme first; see external.
//
// The note is about tables materialized to a Snowflake account this one does
// not answer to. A materialization to Postgres is not something anyone expects
// to see in Snowflake. One to "another" Snowflake account often is: the same
// account under another of its host names. See keep, below.
func (s *snowflakeSink) render(g *catalogGraph) rendering {
	all := flattenedEvents(g, snowflakeShape(s.key))
	out := rendering{events: make([]lineageEvent, 0, len(all))}

	// elsewhere maps each table materialized to another Snowflake account, by
	// the key it would have in this one, to that account, and hosts each such
	// account to the host its materialization is configured with.
	elsewhere, hosts := map[string]string{}, map[string]string{}
	for _, b := range g.materialized {
		if b.output.system == systemSnowflake && b.output.host != "" {
			hosts[strings.TrimPrefix(b.output.namespace, snowflakeNamespacePrefix)] = b.output.host
		}
	}
	for _, ev := range all {
		if !s.displays(ev) {
			if snowflake, here := s.locate(ev.target); snowflake && !here {
				elsewhere[snowflakeTableKey(ev.target.Name)] = strings.TrimPrefix(ev.target.Namespace, snowflakeNamespacePrefix)
			}
			out.withheld++
			continue
		}
		for i := range ev.Inputs {
			ev.Inputs[i].Namespace = s.external(ev.Inputs[i].id()).Namespace
		}
		for i := range ev.edges {
			ev.edges[i].Source = s.external(ev.edges[i].Source)
		}
		ev.Inputs = append(ev.Inputs, newDataset(s.owner, nil))
		ev.edges = append(ev.edges, edge{Source: s.owner, Target: ev.target})
		digest := ev.digest()
		ev.stamp = snowflakeRunID(s.owner.Name, digest)
		ev.trial = snowflakeRunID(s.owner.Name, sha256.Sum256(append(digest[:], "trial"...)))
		out.events = append(out.events, ev)
	}
	if len(elsewhere) == 0 {
		return out
	}

	accounts := slices.Sorted(maps.Values(elsewhere))
	accounts = slices.Compact(accounts)
	are, their := "are", "their"
	if len(elsewhere) == 1 {
		are, their = "is", "its"
	}
	out.note = fmt.Sprintf("%s %s materialized to Snowflake account %s, and this task's destination is %s, so %s lineage is not published. "+
		"If that is the same account under another name, set the destination's host to %s.",
		tables(len(elsewhere)), are, listed(accounts), s.self(), their, theirHost(hosts, accounts...))

	// One account goes by several names: a locator with its region, an
	// organization and account name, a private-link host. When no Snowflake
	// materialization matches the destination at all, the likeliest reason is
	// that the destination's host names the account differently, and reading
	// that as the catalog having dropped every table would delete all the
	// task has published. So those tables are kept.
	//
	// When some materializations do match, one that does not is taken at its
	// word: it writes to another account, and what this task once published
	// for a table of that name here goes like any other stale lineage.
	if len(out.events) == 0 {
		out.keep = make(map[string]string, len(elsewhere))
		for key, account := range elsewhere {
			out.keep[key] = fmt.Sprintf("your catalog still materializes a table of that name, to Snowflake account `%s`, and this task's destination is %s. "+
				"If that is the same account under another name, set the destination's host to %s. "+
				"If the table has moved to another account, remove its old lineage by hand.", account, s.self(), theirHost(hosts, account))
		}
	}
	return out
}

// theirHost names the host to set the destination's to, for it to match the
// materializations of some accounts: the host itself when there is one to
// give.
func theirHost(hosts map[string]string, accounts ...string) string {
	if len(accounts) == 1 && hosts[accounts[0]] != "" {
		return fmt.Sprintf("`%s`, the host those Snowflake materializations use", hosts[accounts[0]])
	}
	return "the host those Snowflake materializations use"
}

// self names the configured account the way a materialization's account is
// named, with the host it was configured by.
func (s *snowflakeSink) self() string {
	return fmt.Sprintf("account `%s` (host `%s`)", strings.TrimPrefix(s.namespace, snowflakeNamespacePrefix), s.host)
}

func (s *snowflakeSink) displays(ev lineageEvent) bool {
	for _, d := range ev.Outputs {
		if snowflake, here := s.locate(d.id()); snowflake && !here {
			return false
		}
	}
	for _, sets := range [][]dataset{ev.Inputs, ev.Outputs} {
		for _, d := range sets {
			if _, here := s.locate(d.id()); here {
				return true
			}
		}
	}
	return false
}

// locate reports whether a dataset is a Snowflake object, and whether it is in
// the configured account. Accounts are matched by their full name: a locator
// is only unique within its region, so `xy12345.us-east-2.aws` and
// `xy12345.eu-west-1.aws` are different accounts.
func (s *snowflakeSink) locate(d datasetID) (snowflake, here bool) {
	name, ok := strings.CutPrefix(d.Namespace, snowflakeNamespacePrefix)
	if !ok {
		return false, false
	}
	return true, s.accounts[name]
}

// snowflakeElsewhere is the scheme a table of another Snowflake account is
// named under when it is an input.
const snowflakeElsewhere = "snowflake-account://"

// external renames a table of another Snowflake account so that Snowflake
// stores it as an external node. Snowflake reads every `snowflake://` dataset
// as an object of its own, whatever account the namespace names: it attaches
// the edge to a table of the same name here if there is one, and rejects the
// whole event if there is not.
func (s *snowflakeSink) external(d datasetID) datasetID {
	if snowflake, here := s.locate(d); snowflake && !here {
		d.Namespace = snowflakeElsewhere + strings.TrimPrefix(d.Namespace, snowflakeNamespacePrefix)
	}
	return d
}

// key identifies one of the account's own tables by the names Snowflake
// stores for its database, schema and table, whichever way the dataset's
// name quotes or cases them. Anything else is identified as it is named.
func (s *snowflakeSink) key(d datasetID) string {
	if _, here := s.locate(d); here {
		return snowflakeTableKey(d.Name)
	}
	return d.Namespace + "\x00" + d.Name
}

// show spells one of the account's own tables the way Snowflake lists it:
// each part as it is stored, quoted only where it has to be.
func (s *snowflakeSink) show(d datasetID) string {
	if _, here := s.locate(d); here {
		return snowflakeStoredFQN(snowflakeStoredNames(d.Name)...)
	}
	return d.Name
}

func snowflakeTableKey(name string) string {
	return "table\x00" + strings.Join(snowflakeStoredNames(name), "\x00")
}

// bearer returns a cached JWT, re-signing it when it is within five minutes of
// expiring. Snowflake JWTs may live up to an hour.
// See https://docs.snowflake.com/en/developer-guide/sql-api/authenticating
func (s *snowflakeSink) bearer() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.token != "" && time.Until(s.expiry) > 5*time.Minute {
		return s.token, nil
	}

	der, err := x509.MarshalPKIXPublicKey(s.signer.Public().(*rsa.PublicKey))
	if err != nil {
		return "", fmt.Errorf("marshalling public key: %w", err)
	}
	hash := sha256.Sum256(der)
	fingerprint := "SHA256:" + base64.StdEncoding.EncodeToString(hash[:])

	// Periods in the account identifier must become hyphens, or Snowflake rejects
	// the JWT with a bare 401. This affects the `myorg.myaccount` form.
	// https://docs.snowflake.com/en/developer-guide/sql-api/authenticating
	account := strings.ToUpper(strings.ReplaceAll(s.account, ".", "-"))
	qualifiedUser := account + "." + strings.ToUpper(s.user)
	expiry := time.Now().Add(59 * time.Minute)

	tok, err := jwt.NewWithClaims(jwt.SigningMethodRS256, &jwt.RegisteredClaims{
		IssuedAt:  jwt.NewNumericDate(time.Now()),
		ExpiresAt: jwt.NewNumericDate(expiry),
		Issuer:    qualifiedUser + "." + fingerprint,
		Subject:   qualifiedUser,
	}).SignedString(s.signer)
	if err != nil {
		return "", fmt.Errorf("signing JWT: %w", err)
	}

	s.token, s.expiry = tok, expiry
	return tok, nil
}

// request builds a signed request to one of the account's endpoints.
func (s *snowflakeSink) request(ctx context.Context, method, url string, body io.Reader) (*http.Request, error) {
	tok, err := s.bearer()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, fmt.Errorf("building request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT")
	req.Header.Set("User-Agent", "EstuaryTechnologiesFlow/1.0 materialize-openlineage")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// snowflakeResponse is what the endpoint answered, reduced to what the
// classification below reads.
type snowflakeResponse struct {
	status int
	// code is Snowflake's own error code, which says more than the status: most
	// refusals are a 400.
	code       string
	sqlState   string
	message    string
	retryAfter time.Duration
}

func (r snowflakeResponse) ok() bool { return r.status >= 200 && r.status < 300 }

func (r snowflakeResponse) Error() string {
	if r.message == "" {
		return fmt.Sprintf("HTTP %d with an empty response", r.status)
	} else if r.code != "" {
		return fmt.Sprintf("HTTP %d, Snowflake error %s: %s", r.status, r.code, r.message)
	}
	return fmt.Sprintf("HTTP %d: %s", r.status, r.message)
}

// Snowflake error codes seen from the external-lineage endpoint.
const (
	// A Snowflake object named by the request does not exist or is not visible
	// to the role, or (for a DELETE) no edge matches.
	snowflakeUnresolved = "394919"
	// The request body failed validation. An empty object gets this, after
	// authentication has passed.
	snowflakeInvalidBody = "390400"
)

// Snowflake error codes seen from the SQL API.
const (
	// The statement needs a warehouse and the session has none: none is
	// configured, the user has no default, or the one named does not exist or
	// is not the role's to use.
	snowflakeNoWarehouse = "391920"
	// A table named by the statement does not exist or is not visible to the
	// role. An external node that does not exist has no code of its own, and
	// is told by its message.
	snowflakeNoSuchObject = "002003"
)

// do calls one of the account's endpoints. into, if given, is decoded from a
// successful answer.
func (s *snowflakeSink) do(ctx context.Context, method, url string, body []byte, into any) (snowflakeResponse, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := s.request(ctx, method, url, reader)
	if err != nil {
		return snowflakeResponse{}, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return snowflakeResponse{}, fmt.Errorf("calling %s: %w", req.URL.Host, withoutURL(err))
	}
	defer res.Body.Close()

	out := snowflakeResponse{status: res.StatusCode}
	if secs, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && secs > 0 {
		out.retryAfter = time.Duration(secs) * time.Second
	}
	if out.ok() {
		if into == nil {
			_, _ = io.Copy(io.Discard, res.Body)
			return out, nil
		} else if err := json.NewDecoder(io.LimitReader(res.Body, snowflakeMaxResult)).Decode(into); err != nil {
			return out, fmt.Errorf("reading the answer from %s: %w", req.URL.Host, err)
		}
		return out, nil
	}

	// Bounded so a verbose error page cannot end up in the task's logs wholesale.
	snippet, _ := io.ReadAll(io.LimitReader(res.Body, 2048))
	var parsed struct {
		Code     string `json:"code"`
		SQLState string `json:"sqlState"`
		Message  string `json:"message"`
	}
	if json.Unmarshal(snippet, &parsed) == nil && parsed.Message != "" {
		out.code, out.sqlState, out.message = parsed.Code, parsed.SQLState, strings.Join(strings.Fields(parsed.Message), " ")
	} else {
		out.message = plainSnippet(string(snippet))
	}
	return out, nil
}

// refusal classifies a response that is not a success and is not specific to
// the call that was made. It returns nil when the caller should decide.
func (s *snowflakeSink) refusal(res snowflakeResponse, privilege string) error {
	message := strings.ToLower(res.message)
	switch {
	case res.status == http.StatusUnauthorized:
		return accountError{fmt.Errorf("Snowflake refused the credentials: check the account identifier and user, and that the user's public key is registered: %w", res)}
	case res.status == http.StatusForbidden,
		strings.Contains(message, "insufficient privileges"),
		strings.Contains(message, strings.ToLower(privilege)):
		return accountError{fmt.Errorf("Snowflake refused the request: check that the user's default role holds %s on the account, and that no network policy blocks the connector: %w", privilege, res)}
	case res.status == http.StatusNotFound, res.status == http.StatusMethodNotAllowed,
		strings.Contains(message, "unsupported feature"):
		return accountError{fmt.Errorf("Snowflake host %s does not serve the external lineage API: check the destination's host, and that the account is Enterprise Edition or higher: %w", s.host, res)}
	case res.status == http.StatusTooManyRequests,
		res.status == http.StatusServiceUnavailable && res.retryAfter > 0:
		return throttledError{err: res, after: res.retryAfter}
	case res.status == http.StatusRequestTimeout, res.status >= 500:
		return res
	}
	return nil
}

func (s *snowflakeSink) send(ctx context.Context, ev *lineageEvent, now time.Time) error {
	body, err := ev.body(now)
	if err != nil {
		return rejectedError{err: fmt.Errorf("marshalling event: %w", err)}
	}
	res, err := s.do(ctx, http.MethodPost, s.endpoint, body, nil)
	if err != nil {
		return err
	} else if res.ok() {
		return nil
	} else if err := s.refusal(res, "INGEST LINEAGE"); err != nil {
		return err
	}
	// Snowflake rejects the whole event when it cannot resolve one object the
	// event names, and says the same thing whether the object is missing or the
	// role cannot see it.
	if res.code == snowflakeUnresolved {
		return rejectedError{err: fmt.Errorf("Snowflake cannot find a table this lineage names, or the user's default role has no privilege on it: %w", res), unresolved: true}
	}
	return rejectedError{err: fmt.Errorf("Snowflake would not accept the table's lineage: %w", res)}
}

// remove deletes the edge between one source and one target, along with the
// column edges between them.
//
// Both ends and both dataset types are always sent. Snowflake ignores a source
// that comes without its type, and then removes every edge into the target,
// including those other tools published.
func (s *snowflakeSink) remove(ctx context.Context, e edge) error {
	if e.Source.Namespace == "" || e.Source.Name == "" || e.Target.Namespace == "" || e.Target.Name == "" {
		return rejectedError{err: fmt.Errorf("refusing to delete lineage without both a source and a target")}
	}
	q := url.Values{
		"sourceNamespace":   {e.Source.Namespace},
		"sourceName":        {e.Source.Name},
		"sourceDatasetType": {s.datasetType(e.Source)},
		"targetNamespace":   {e.Target.Namespace},
		"targetName":        {e.Target.Name},
		"targetDatasetType": {s.datasetType(e.Target)},
	}
	res, err := s.do(ctx, http.MethodDelete, s.endpoint+"?"+q.Encode(), nil, nil)
	if err != nil {
		return err
	} else if res.ok() {
		return nil
	} else if err := s.refusal(res, "DELETE LINEAGE"); err != nil {
		return err
	} else if res.code == snowflakeUnresolved {
		return fmt.Errorf("%w: %w", errNothingToRemove, res)
	}
	return rejectedError{err: res}
}

// datasetType is how a DELETE must describe one end of an edge: Snowflake's
// own objects are tables, and everything else is an external node.
func (s *snowflakeSink) datasetType(d datasetID) string {
	if _, here := s.locate(d); here {
		return "TABLE"
	}
	return "External Node"
}

// check authenticates without storing anything, then tries the read path.
//
// An empty event is refused as invalid, but only after the credentials have
// been accepted. Then two statements run: one asking which warehouse the
// session has, which needs no warehouse to answer, and the read of what this
// task has published, which does. Nothing is deleted to test the DELETE
// LINEAGE privilege, since no DELETE is sure to be harmless; a role without it
// fails the task when the first stale edge comes up for deletion.
//
// It returns an accountError only for a definite refusal.
func (s *snowflakeSink) check(ctx context.Context) error {
	res, err := s.do(ctx, http.MethodPost, s.endpoint, []byte(`{}`), nil)
	if err != nil {
		return err
	} else if res.status == http.StatusNotFound || res.status == http.StatusMethodNotAllowed {
		// Most likely a wrong host, but nothing here was refused, so it is not
		// for this check to say so.
		return fmt.Errorf("Snowflake host %s did not answer as the external lineage API, which a wrong host in the destination config would explain: %w", s.host, res)
	} else if err := s.refusal(res, "INGEST LINEAGE"); err != nil {
		return err
	} else if res.code != snowflakeInvalidBody {
		return fmt.Errorf("unexpected answer to an empty event: %w", res)
	}

	// The read below only reaches for the warehouse once this task has
	// published something, so a task being set up is asked directly.
	rows, err := s.query(ctx, "SELECT CURRENT_WAREHOUSE()", nil)
	var privilege privilegeError
	if errors.As(err, &privilege) {
		// The statement names no object, so it is the role that is refused.
		return accountError{err}
	} else if err != nil {
		return err
	} else if len(rows) != 1 || len(rows[0]) != 1 {
		return fmt.Errorf("unexpected answer when asking Snowflake for the session's warehouse: %d row(s)", len(rows))
	} else if rows[0][0] == nil {
		return accountError{s.noWarehouse(nil)}
	}
	_, err = s.published(ctx)
	return err
}
