package slackconn

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ProductionBaseURL is the Slack Web API's base URL: a method's URL is
// ProductionBaseURL + method. A caller passes another base URL only for
// a test (serve's loopback-only override).
const ProductionBaseURL = "https://slack.com/api/"

// BotTokenPrefix is the prefix of a Slack bot token, the only token
// kind the connector accepts.
const BotTokenPrefix = "xoxb-"

// DefaultRequestTimeout bounds one HTTP request when ClientConfig sets
// no Transport timeout of its own.
const DefaultRequestTimeout = 60 * time.Second

// DefaultRetryAfter is the hold applied after a rate-limit answer that carries
// no usable Retry-After header.
const DefaultRetryAfter = time.Minute

// maxResponseBytes bounds one decoded answer; a longer one is
// malformed_source.
const maxResponseBytes = 64 << 20

// Clock is the client's time source: Now, and a Sleep that returns
// early when ctx ends. core.Clock and testkit.TestClock satisfy it.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration)
}

// TokenProvider returns the Reader's current token, read from the
// secrets file at call time: found is false when the file or the key is
// absent, and err is non-nil when the file exists but was not loaded
// (its load checks failed). Its errors must name no secret value.
type TokenProvider func() (token string, found bool, err error)

// CheckBotToken reports whether v has the structure of a Slack bot
// token: the BotTokenPrefix followed by at least one character, every
// character visible ASCII (no space, no control character). It checks
// shape only; Slack decides validity.
func CheckBotToken(v string) bool {
	rest, ok := strings.CutPrefix(v, BotTokenPrefix)
	if !ok || rest == "" {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] <= ' ' || rest[i] > '~' {
			return false
		}
	}
	return true
}

// ClientConfig configures NewClient.
type ClientConfig struct {
	// BaseURL is the Web API base URL; empty means ProductionBaseURL. A
	// method's URL is BaseURL + method (a missing trailing '/' is
	// added).
	BaseURL string

	// TokenKey is the secrets-file key holding the token, never its value.
	// It names the Credential in error text and request accounting. Required.
	TokenKey string

	// Token reads the token. Required.
	Token TokenProvider

	// Clock paces requests and times Retry-After. Required.
	Clock Clock

	// StartWait can shorten the creation wait for tests. A positive duration
	// below RateWindow is used; every other value keeps RateWindow. It does
	// not change handoff waits, method caps, holds or the shared auth window.
	StartWait time.Duration

	// AuthWindow adds a shared auth.test cap to this client's pacing. Serve
	// supplies its scheduler-owned window on Clock, reused across rebuilds.
	// Nil keeps only per-client pacing for a standalone client.
	AuthWindow *AuthWindow

	// Transport carries the HTTP requests; nil means
	// http.DefaultTransport. Every request through it is counted.
	Transport http.RoundTripper

	// RequestTimeout bounds one HTTP request; zero means
	// DefaultRequestTimeout.
	RequestTimeout time.Duration

	// OnRequest, when set, is called once per HTTP request sent, with
	// the method and the clock's reading: the hook request accounting
	// (requests per minute and per hour) builds on.
	OnRequest func(method string, at time.Time)

	// OnRateLimited, when set, is called on every HTTP 429 or ratelimited with a
	// rate_limited *ingest.Error carrying the method and the retry hint,
	// before the client returns the hold to its caller.
	OnRateLimited func(err *ingest.Error)
}

// Client is the one path from the connector to Slack: it checks the
// token, counts and paces every request, honours Retry-After and maps
// every failure to the connector error classes (see the package comment). Safe for
// concurrent use. Construct with NewClient.
type Client struct {
	base          string
	tokenKey      string
	provider      TokenProvider
	clock         Clock
	http          *http.Client
	pacer         *pacer
	onRateLimited func(*ingest.Error)

	mu     sync.Mutex
	counts map[string]int
	// pending holds the requests sent since the last
	// TakeRequestCounts, by method and by the unix second of the UTC
	// minute they were sent in.
	pending  map[string]map[int64]int
	token    string
	identity string
	teamID   string
}

// NewClient builds a client. By default it sends nothing until one RateWindow
// after construction on cfg.Clock, including the first authentication request.
// StartWait can shorten only that creation wait.
func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.TokenKey == "" {
		return nil, errors.New("slackconn.NewClient: token key is required")
	}
	if cfg.Token == nil {
		return nil, errors.New("slackconn.NewClient: token provider is required")
	}
	if cfg.Clock == nil {
		return nil, errors.New("slackconn.NewClient: clock is required")
	}
	base := cfg.BaseURL
	if base == "" {
		base = ProductionBaseURL
	}
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("slackconn.NewClient: base URL must be an absolute http or https URL without query or fragment")
	}
	if !strings.HasSuffix(base, "/") {
		base += "/"
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}
	startWait := cfg.StartWait
	if startWait <= 0 || startWait > RateWindow {
		startWait = RateWindow
	}
	inner := cfg.Transport
	if inner == nil {
		inner = http.DefaultTransport
	}
	c := &Client{
		base:          base,
		tokenKey:      cfg.TokenKey,
		provider:      cfg.Token,
		clock:         cfg.Clock,
		pacer:         newPacer(cfg.Clock, cfg.AuthWindow, startWait),
		onRateLimited: cfg.OnRateLimited,
		counts:        map[string]int{},
		pending:       map[string]map[int64]int{},
	}
	c.http = &http.Client{
		Transport: &countingTransport{client: c, inner: inner, onRequest: cfg.OnRequest},
		Timeout:   timeout,
		// Slack answers its API without redirects; following one could
		// send the token elsewhere.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return c, nil
}

// countingTransport counts every request it carries by Web API method:
// the transport-level count, so a retry, a 429, a 5xx and a
// failed request each count once.
type countingTransport struct {
	client    *Client
	inner     http.RoundTripper
	onRequest func(method string, at time.Time)
}

// methodHeader carries the method name from call to the transport, so
// counting never parses a URL.
const methodHeader = "X-Recall-Slack-Method"

func (t *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	method := req.Header.Get(methodHeader)
	out := req.Clone(req.Context())
	out.Header.Del(methodHeader)
	// Commit the reservation at transport entry, rather than aging it
	// from the earlier admission. Local/shared pacing and accounting share
	// this reading; observation releases every lock before callbacks or I/O.
	at, err := req.Context().Value(pacerAdmissionKey{}).(*pacerAdmission).observe(req.Context())
	if err != nil {
		return nil, err
	}
	minute := at.UTC().Truncate(time.Minute).Unix()
	t.client.mu.Lock()
	t.client.counts[method]++
	byMinute := t.client.pending[method]
	if byMinute == nil {
		byMinute = map[int64]int{}
		t.client.pending[method] = byMinute
	}
	byMinute[minute]++
	t.client.mu.Unlock()
	if t.onRequest != nil {
		t.onRequest(method, at)
	}
	return t.inner.RoundTrip(out)
}

// Counts returns a copy of the per-method request counts since the
// client was built: every HTTP request sent, whatever its answer.
func (c *Client) Counts() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

// TakeRequestCounts returns the requests sent since the previous call
// (or since the client was built), by method and by the UTC minute they
// were sent in on the client's clock, ordered by method then minute,
// and forgets them. Every count names this client's token key, never its
// value. Every HTTP request counts, whatever its answer, as in Counts.
// It is the connector's ingest.RequestCounter.
func (c *Client) TakeRequestCounts() []ingest.RequestCount {
	c.mu.Lock()
	pending := c.pending
	c.pending = map[string]map[int64]int{}
	c.mu.Unlock()
	out := make([]ingest.RequestCount, 0, len(pending))
	for method, byMinute := range pending {
		for minute, n := range byMinute {
			out = append(out, ingest.RequestCount{Credential: c.tokenKey, Method: method, Minute: time.Unix(minute, 0).UTC(), Count: n})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Method != out[j].Method {
			return out[i].Method < out[j].Method
		}
		return out[i].Minute.Before(out[j].Minute)
	})
	return out
}

// Identity returns the Reader user ID from the last successful
// Authenticate, or "" before one.
func (c *Client) Identity() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.identity
}

// TeamID returns the workspace ID from the last successful
// Authenticate, or "" before one.
func (c *Client) TeamID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.teamID
}

// Authenticated reports whether a token has passed Authenticate and no
// call has since been refused for an auth reason.
func (c *Client) Authenticated() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.token != ""
}

// authError is an auth failure raised before any request, naming the
// key.
func (c *Client) authError(reason string, cause error) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassAuth, Detail: fmt.Sprintf("secrets-file key %q: %s", c.tokenKey, reason), Err: cause}
}

// Fixed reasons of the auth failures raised before any request.
const (
	reasonTokenMissing     = "no token (the secrets file or the key is missing)"
	reasonSecretsNotLoaded = "the secrets file was not loaded"
	reasonTokenShape       = "the value is not a Slack bot token (" + BotTokenPrefix + ")"
	reasonNotAuthenticated = "not authenticated"
)

// Authenticate reads the token from the provider, checks its shape and
// calls auth.test. On success the token is kept for later calls and the
// Reader Identity is recorded. A missing key, a secrets file
// that was not loaded or a value without the bot-token structure fails
// as auth naming the key, before any request is sent. A refused token
// fails as auth too, and the client then holds no token.
func (c *Client) Authenticate(ctx context.Context) (identity string, err error) {
	c.dropToken()
	tok, found, perr := c.provider()
	switch {
	case perr != nil:
		c.dropToken()
		return "", c.authError(reasonSecretsNotLoaded, nil)
	case !found:
		c.dropToken()
		return "", c.authError(reasonTokenMissing, nil)
	case !CheckBotToken(tok):
		c.dropToken()
		return "", c.authError(reasonTokenShape, nil)
	}
	var out struct {
		UserID string `json:"user_id"`
		TeamID string `json:"team_id"`
	}
	if err := c.send(ctx, tok, MethodAuthTest, nil, &out); err != nil {
		if ingest.ClassOf(err) == ingest.ClassAuth {
			c.dropToken()
		}
		return "", err
	}
	if out.UserID == "" || out.TeamID == "" {
		return "", &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodAuthTest + ": missing user_id or team_id"}
	}
	c.mu.Lock()
	c.token, c.identity, c.teamID = tok, out.UserID, out.TeamID
	c.mu.Unlock()
	return out.UserID, nil
}

func (c *Client) dropToken() {
	c.mu.Lock()
	c.token = ""
	c.mu.Unlock()
}

// Call calls method with params and decodes the ok answer into out
// (nil discards it). It needs a successful Authenticate first; without
// one it fails as auth before sending anything. An auth-class answer
// drops the token, so later calls fail the same way until Authenticate
// succeeds again.
func (c *Client) Call(ctx context.Context, method string, params url.Values, out any) error {
	c.mu.Lock()
	tok := c.token
	c.mu.Unlock()
	if tok == "" {
		return c.authError(reasonNotAuthenticated, nil)
	}
	err := c.send(ctx, tok, method, params, out)
	if ingest.ClassOf(err) == ingest.ClassAuth {
		c.dropToken()
	}
	return err
}

// HoldUntil returns the method's hold deadline, or zero when it is not held.
// It does not include ordinary pacing waits or change the hold.
func (c *Client) HoldUntil(method string) time.Time {
	c.pacer.mu.Lock()
	defer c.pacer.mu.Unlock()
	until := c.pacer.holdUntil[method]
	if !until.After(c.clock.Now()) {
		return time.Time{}
	}
	return until
}

func (c *Client) held() bool {
	c.pacer.mu.Lock()
	defer c.pacer.mu.Unlock()
	now := c.clock.Now()
	for _, until := range c.pacer.holdUntil {
		if until.After(now) {
			return true
		}
	}
	return false
}

// send performs one paced, counted attempt. Slack-imposed holds return
// immediately; the connector decides whether to fail over or wait.
func (c *Client) send(ctx context.Context, tok, method string, params url.Values, out any) error {
	tier, ok := TierOf(method)
	if !ok {
		return &ingest.Error{Class: ingest.ClassInternal, Detail: "method not in the tier table"}
	}
	body := ""
	if params != nil {
		body = params.Encode()
	}
	admission, err := c.pacer.wait(ctx, method, tier.Cap())
	if err != nil {
		if ingest.ClassOf(err) == ingest.ClassRateLimited {
			return err
		}
		return c.contextError(method, err)
	}
	defer admission.cancel()
	attemptCtx := context.WithValue(ctx, pacerAdmissionKey{}, admission)
	retryAfter, limited, err := c.attempt(attemptCtx, tok, method, body, out)
	if !limited {
		return err
	}
	c.pacer.hold(method, retryAfter)
	report := rateLimitedError(method, retryAfter)
	if c.onRateLimited != nil {
		c.onRateLimited(report)
	}
	return report
}

// rateLimitedError reports an observed rate limit or a method held by one.
func rateLimitedError(method string, retryAfter time.Duration) *ingest.Error {
	return &ingest.Error{
		Class:      ingest.ClassRateLimited,
		RetryAfter: retryAfter,
		Detail:     method,
		Err:        &APIError{Method: method, Status: http.StatusTooManyRequests, Code: "ratelimited"},
	}
}

// contextError reports cancellation without confusing it with a Slack answer.
func (c *Client) contextError(method string, err error) error {
	return &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: method + ": cancelled", Err: err}
}

// attempt sends one HTTP request. limited reports HTTP 429 or ratelimited,
// with the hold to apply.
func (c *Client) attempt(ctx context.Context, tok, method, body string, out any) (retryAfter time.Duration, limited bool, err error) {
	req, rerr := http.NewRequestWithContext(ctx, http.MethodPost, c.base+method, strings.NewReader(body))
	if rerr != nil {
		return 0, false, &ingest.Error{Class: ingest.ClassInternal, Detail: method + ": build request"}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set(methodHeader, method)
	resp, derr := c.http.Do(req)
	if derr != nil {
		// The transport error is dropped: its text can quote the URL,
		// never the token, but nothing in it helps an operator more than
		// the class does.
		if ctx.Err() != nil {
			return 0, false, c.contextError(method, ctx.Err())
		}
		var held *ingest.Error
		if errors.As(derr, &held) && held.Class == ingest.ClassRateLimited {
			return 0, false, held
		}
		return 0, false, &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: method + ": request failed", Err: &APIError{Method: method}}
	}
	defer func() { _ = resp.Body.Close() }() // read-only body: a close error loses nothing

	if resp.StatusCode == http.StatusTooManyRequests {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes)) // drain for connection reuse
		return parseRetryAfter(resp.Header.Get("Retry-After")), true, nil
	}
	if resp.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBytes))
		return 0, false, &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: fmt.Sprintf("%s: HTTP %d", method, resp.StatusCode),
			Err: &APIError{Method: method, Status: resp.StatusCode}}
	}

	data, rerr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if rerr != nil {
		return 0, false, &ingest.Error{Class: ingest.ClassSourceUnavailable, Detail: method + ": reading the answer failed", Err: &APIError{Method: method, Status: resp.StatusCode}}
	}
	malformed := &ingest.Error{Class: ingest.ClassMalformedSource, Detail: method + ": answer not decodable", Err: &APIError{Method: method, Status: resp.StatusCode}}
	if len(data) > maxResponseBytes {
		return 0, false, malformed
	}
	var env struct {
		OK     *bool           `json:"ok"`
		Error  string          `json:"error"`
		Needed json.RawMessage `json:"needed"`
	}
	if json.Unmarshal(data, &env) != nil || env.OK == nil {
		return 0, false, malformed
	}
	if !*env.OK {
		if env.Error == "ratelimited" {
			return parseRetryAfter(resp.Header.Get("Retry-After")), true, nil
		}
		return 0, false, c.codeError(method, resp.StatusCode, env.Error, env.Needed)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, false, malformed
	}
	if out != nil && json.Unmarshal(data, out) != nil {
		return 0, false, malformed
	}
	return 0, false, nil
}

// parseRetryAfter reads a Retry-After header in seconds (Slack's form).
// A missing, malformed, negative or unrepresentable value is DefaultRetryAfter.
func parseRetryAfter(v string) time.Duration {
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 || n > int64((1<<63-1)/time.Second) {
		return DefaultRetryAfter
	}
	return time.Duration(n) * time.Second
}

// Format keeps accepted credentials out of diagnostic formatting.
func (c *Client) Format(s fmt.State, _ rune) { _, _ = io.WriteString(s, "[Slack client]") }
