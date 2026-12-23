package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cerrors "github.com/estuary/connectors/go/connector-errors"
	"github.com/estuary/connectors/go/retry"
	log "github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
)

const (
	apiPath          = "/services/data/v" + apiVersion
	tokenPath        = "/services/oauth2/token"
	limitsPath       = apiPath + "/limits"
	maxResponseBytes = 16 << 20
)

type session struct {
	instance string
	token    string
}

type client struct {
	cfg     config
	http    *http.Client
	limiter *rate.Limiter
	running bool // Only a running transaction can wait for quota.
	objects map[string]*object

	mu       sync.Mutex
	current  *session
	paused   atomic.Bool
	warned   atomic.Bool
	refresh  atomic.Bool
	badUsage sync.Once
}

func newClient(cfg config, transport http.RoundTripper) *client {
	if base, ok := http.DefaultTransport.(*http.Transport); ok && transport == nil {
		// HTTP/2 can retry refused streams inside Do, bypassing pacing and attempt limits.
		tr := base.Clone()
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetHTTP1(true)
		if tr.TLSClientConfig != nil {
			tr.TLSClientConfig.NextProtos = []string{"http/1.1"}
		}
		transport = tr
	}
	return &client{
		cfg: cfg,
		http: &http.Client{
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		limiter: rate.NewLimiter(rate.Limit(cfg.Advanced.RequestsPerSecond), 1),
		objects: make(map[string]*object),
	}
}

// A concurrent caller may already have replaced the rejected session.
// Publish the new token and its instance together.
func (c *client) login(ctx context.Context, budget *retryBudget, rejected *session) (*session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.current != rejected {
		return c.current, nil
	}

	origin := "https://" + c.cfg.MyDomain
	if c.cfg.Advanced.Endpoint != "" {
		origin = c.cfg.Advanced.Endpoint
	}
	form := url.Values{
		"grant_type":    {clientCredentials},
		"client_id":     {c.cfg.Credentials.ClientID.Expose()},
		"client_secret": {c.cfg.Credentials.ClientSecret.Expose()},
	}
	var grant struct {
		AccessToken string `json:"access_token"`
		InstanceURL string `json:"instance_url"`
		TokenType   string `json:"token_type"`
	}
	body := []byte(form.Encode())
	err := budget.retry(ctx, requestRetry, "Salesforce POST", func(ctx context.Context) error {
		return c.request(ctx, budget, http.MethodPost, origin+tokenPath, "", nil, body, &grant)
	})
	if err != nil {
		if e, ok := errors.AsType[*requestError](err); ok {
			switch e.status {
			case 400, 401:
				return nil, cerrors.NewUserError(nil, "Salesforce refused the client credentials grant. Check your client ID, client secret and app's integration user")
			case 404:
				return nil, cerrors.NewUserError(nil, "Salesforce sign-in returned HTTP 404. Check my_domain or advanced.endpoint")
			}
		}
		return nil, fmt.Errorf("authenticating with Salesforce: %w", err)
	}
	if strings.TrimSpace(grant.AccessToken) == "" || (grant.TokenType != "" && !strings.EqualFold(grant.TokenType, "Bearer")) {
		return nil, cerrors.NewUserError(nil, "Salesforce did not return a usable bearer token. Check your app's client credentials setup, my_domain and advanced.endpoint")
	}
	if c.cfg.Advanced.Endpoint == "" {
		host, ok := strings.CutPrefix(grant.InstanceURL, "https://")
		if !ok || !salesforceHost(host) {
			return nil, errors.New("Salesforce returned an invalid instance_url. Expected an HTTPS origin ending in .my.salesforce.com")
		}
		origin = grant.InstanceURL
	}
	c.current = &session{instance: origin, token: grant.AccessToken}
	return c.current, nil
}

func (c *client) api(ctx context.Context, method, path string, body []byte, out any) error {
	return c.authenticated(ctx, newRetryBudget(), method, path, nil, body, out)
}

func (c *client) authenticated(ctx context.Context, budget *retryBudget, method, path string, header map[string]string, body []byte, out any) error {
	var s *session
	send := func(ctx context.Context) error {
		if path != limitsPath {
			if err := c.waitForQuota(ctx, budget); err != nil {
				s = nil
				return retry.Permanent(err)
			}
		}
		// Polling limits can renew the session and change the instance URL.
		var err error
		s, err = c.login(ctx, budget, nil)
		if err != nil {
			return retry.Permanent(err)
		}
		if !budget.polling {
			budget.attempts++
		}
		return c.request(ctx, budget, method, s.instance+path, s.token, header, body, out)
	}
	for {
		err := budget.retry(ctx, requestRetry, "Salesforce "+method, send)
		// The last attempt may have less than a minute left.
		if budget.writeTimedOut && errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("a Salesforce write exceeded the 60 second request limit. Lower advanced.batch_size and retry: %w", err)
		}
		refused := path != limitsPath && c.running && quotaExceeded(err)
		if refused && c.cfg.Advanced.APIRequestReserve == 0 {
			budget.attempts-- // the count can't say when to resume, so keep trying after each pause
		}
		if _, setupErr := errors.AsType[*cerrors.UserError](err); setupErr || budget.exhausted() {
			return err
		}
		if refused {
			c.paused.Store(true)
			continue
		}
		e, ok := errors.AsType[*requestError](err)
		if !ok || s == nil || budget.renewed || e.status != 401 || !e.onlyCode("INVALID_SESSION_ID") {
			return err
		}
		budget.renewed = true
		if _, err := c.login(ctx, budget, s); err != nil {
			return err
		}
	}
}

func (c *client) request(ctx context.Context, budget *retryBudget, method, target, token string, header map[string]string, body []byte, out any) error {
	start := time.Now()
	if err := c.limiter.Wait(ctx); err != nil {
		return err
	}
	budget.excludeWait(start)
	remaining := time.Until(budget.deadline)
	if remaining <= 0 {
		return context.DeadlineExceeded
	}
	start = time.Now()
	ctx, cancel := context.WithTimeout(ctx, min(time.Minute, remaining))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return errors.New("invalid Salesforce request URL")
	}
	if token == "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req.Header.Set("Authorization", "Bearer "+token)
		if len(body) > 0 {
			req.Header.Set("Content-Type", "application/json")
		}
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}

	res, err := c.http.Do(req)
	if err == nil {
		defer res.Body.Close()
		err = c.readResponse(ctx, res, out)
	} else if ctx.Err() != nil {
		err = ctx.Err()
	} else {
		return &requestError{network: retry.Network(errors.Unwrap(err))}
	}
	if method == http.MethodPatch && errors.Is(err, context.DeadlineExceeded) && time.Since(start) >= time.Minute {
		budget.writeTimedOut = true
	}
	return err
}

func (c *client) readResponse(ctx context.Context, res *http.Response, out any) error {
	maximum, remaining := c.parseUsage(res.Header.Get("Sforce-Limit-Info"))
	limits, isLimits := out.(*limitsResponse)
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
	var quotaErr error
	if maximum > 0 && (!isLimits || res.StatusCode != http.StatusOK || err != nil) {
		quotaErr = c.observeLimits(maximum, remaining, false)
	}
	// A truncated body doesn't change an HTTP rejection or its Retry-After.
	if res.StatusCode != http.StatusOK {
		apiErr := &requestError{status: res.StatusCode}
		if err == nil && len(data) <= maxResponseBytes {
			apiErr.codes = responseCodes(data)
		}
		if quotaErr != nil {
			return retry.Permanent(fmt.Errorf("%w. %w", apiErr, quotaErr))
		}
		if _, describe := out.(*object); describe && err == nil && len(data) <= maxResponseBytes && apiErr.objectUnavailable() {
			return retry.Permanent(&objectAccessError{apiErr})
		}
		if classify(apiErr) == retry.Fatal {
			if len(data) > maxResponseBytes {
				return retry.Permanent(fmt.Errorf("%w: response exceeds the 16 MiB limit", apiErr))
			}
			return retry.Permanent(apiErr)
		}
		if delay, ok := retry.ParseRetryAfter(res.Header.Get("Retry-After"), time.Now()); ok {
			return retry.WithDelay(apiErr, delay)
		}
		return apiErr
	}
	if quotaErr != nil {
		return quotaErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &requestError{network: retry.Network(err)}
	}
	if len(data) > maxResponseBytes {
		return errors.New("Salesforce response exceeds the 16 MiB limit")
	}
	if err := json.Unmarshal(data, out); err != nil {
		return errors.New("Salesforce returned an invalid JSON response")
	}
	if isLimits && maximum > 0 {
		limits.headerRemaining = &remaining
	}
	return nil
}

func (c *client) checkPrerequisites(ctx context.Context) error {
	var versions []struct {
		Version string `json:"version"`
	}
	if err := c.api(ctx, http.MethodGet, "/services/data/", nil, &versions); err != nil {
		return fmt.Errorf("checking Salesforce API versions: %w", err)
	}
	for _, v := range versions {
		if v.Version == apiVersion {
			return c.checkLimits(ctx, newRetryBudget())
		}
	}
	return cerrors.NewUserError(nil, "Your Salesforce org must support REST API version "+apiVersion)
}

type limitsResponse struct {
	DailyAPIRequests struct {
		Max       int
		Remaining *int
	} `json:"DailyApiRequests"`
	headerRemaining *int
}

func (c *client) checkLimits(ctx context.Context, budget *retryBudget) error {
	var limits limitsResponse
	if err := c.authenticated(ctx, budget, http.MethodGet, limitsPath, nil, nil, &limits); c.running && quotaExceeded(err) {
		c.paused.Store(true)
		return nil
	} else if err != nil {
		return fmt.Errorf("reading Salesforce API limits (requires View Setup and Configuration): %w", err)
	}
	daily := limits.DailyAPIRequests
	if daily.Max <= 0 || daily.Remaining == nil || *daily.Remaining > daily.Max {
		return errors.New("Salesforce did not return valid DailyApiRequests limits")
	}
	c.refresh.Store(false)
	remaining := max(0, *daily.Remaining)
	if limits.headerRemaining != nil {
		remaining = min(remaining, *limits.headerRemaining)
	}
	return c.observeLimits(daily.Max, remaining, true)
}

func quotaExceeded(err error) bool {
	e, ok := errors.AsType[*requestError](err)
	return ok && e.status == http.StatusForbidden && e.onlyCode("REQUEST_LIMIT_EXCEEDED")
}

func (c *client) parseUsage(header string) (int, int) {
	for part := range strings.SplitSeq(header, ";") {
		usage, ok := strings.CutPrefix(strings.TrimSpace(part), "api-usage=")
		if !ok {
			continue
		}
		used, limit, _ := strings.Cut(usage, "/")
		n, err := strconv.Atoi(used)
		maximum, limitErr := strconv.Atoi(limit)
		if err == nil && limitErr == nil && n >= 0 && maximum > 0 {
			return maximum, max(0, maximum-n)
		}
		c.badUsage.Do(func() {
			log.Warn("Invalid Salesforce Sforce-Limit-Info usage. Checking API limits before the next request.")
		})
		c.refresh.Store(true)
		break
	}
	return 0, 0
}

func (c *client) observeLimits(maximum, remaining int, confirmed bool) error {
	if (confirmed || !c.running) && c.cfg.Advanced.APIRequestReserve >= maximum {
		return cerrors.NewUserError(nil, fmt.Sprintf("Lower advanced.api_request_reserve below %d, your Salesforce org's daily API request limit", maximum))
	}
	// Without a reserve, only a refused request pauses the task. Salesforce can still
	// accept requests from an org that is over its daily allocation.
	reserve := c.cfg.Advanced.APIRequestReserve
	// A usage header can pause writes, but only /limits can resume them.
	if reserve > 0 && remaining <= reserve {
		if !c.running {
			return cerrors.NewUserError(nil, fmt.Sprintf("Salesforce API quota is at or below your reserve (%d requests remaining). Wait for quota to recover or lower advanced.api_request_reserve", remaining))
		}
		c.paused.Store(true)
	} else if confirmed {
		c.paused.Store(false)
	}
	low := remaining <= maximum/5
	if !c.warned.Swap(low) && low {
		log.WithField("remaining", remaining).Warn("Salesforce has used at least 80% of its daily API allocation")
	}
	return nil
}

// Each poll can renew once. Only its elapsed time counts against the waiting request.
func (c *client) pollLimits(ctx context.Context, budget *retryBudget) error {
	poll := &retryBudget{deadline: budget.deadline, polling: true}
	err := c.checkLimits(ctx, poll)
	budget.deadline = poll.deadline
	return err
}

func (c *client) waitForQuota(ctx context.Context, budget *retryBudget) error {
	if !c.refresh.Load() && !c.paused.Load() {
		return nil
	}
	if !c.paused.Load() {
		if err := c.pollLimits(ctx, budget); err != nil {
			return err
		}
	}
	for delay := 15 * time.Minute; c.paused.Load(); delay = min(delay*2, time.Hour) {
		log.WithField("delay", delay).Warn("Salesforce refused a request for exceeding an API limit or quota is at or below the reserve. Waiting to check again")
		start := time.Now()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		budget.excludeWait(start)
		if err := c.pollLimits(ctx, budget); err != nil {
			return err
		}
	}
	return nil
}
