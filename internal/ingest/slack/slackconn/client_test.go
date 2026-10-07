package slackconn_test

// Scope: the Web API client against the fake Slack Web API on the test
// clock (SR-5.2 pacing, Retry-After and request counting; SR-4.3 error
// classes). Each test drives a slackconn.Client directly:
//
//   - the production URL: a client built with no BaseURL sends each
//     method to slackconn.ProductionBaseURL + method (a recording
//     transport answers; nothing reaches the network);
//   - the method set: the tier table holds exactly the fake's eight
//     served methods, and any other method is refused before a request
//     is sent;
//   - pacing: a burst on each method, larger than its floor, never puts
//     more than the floor (read from the exported tier table) into any
//     rolling minute of the fake's request log, and every call is sent;
//   - Retry-After: after a 429 no request to that method reaches the fake
//     before the hold has elapsed on the test clock (the header's value,
//     or DefaultRetryAfter when the header is missing), the call is
//     retried and succeeds, and another method is not held;
//   - error mapping: every Slack error code of the documented mapping, an
//     unlisted code, a 5xx, an undecodable answer and a failed request
//     map to their class; an auth-class answer names the token key and
//     drops the token, so the next call sends nothing;
//   - counting: the client's per-method counts equal the fake's,
//     including 429, 5xx and error answers.
//
// Not here: the token's shape and source, the owner and the legacy
// variables (access_test.go); conversation listing and the connector's
// cycle reports (conversations_test.go); the runner's rate_limited health
// and persisted accounting (later Tasks).

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// clientRig is one client pointed at its own fake, on its own clock.
type clientRig struct {
	clock  *testkit.TestClock
	fake   *fakeslack.Server
	token  testkit.TestSecret
	client *slackconn.Client
}

// newClientRig starts a fake accepting a fresh user token and builds a
// client over it reading that token; adjust changes the client's
// configuration before it is built.
func newClientRig(t *testing.T, adjust func(*slackconn.ClientConfig)) *clientRig {
	t.Helper()
	clock := testkit.NewTestClock(time.Time{})
	token := testkit.NewSlackUserToken(t)
	fake := fakeslack.Start(t, fakeslack.Options{Token: token.Reveal(), Now: clock.Now})
	cfg := slackconn.ClientConfig{
		BaseURL:  fake.URL(),
		TokenKey: testkit.SecretsTokenKey,
		Token:    func() (string, bool, error) { return token.Reveal(), true, nil },
		Clock:    clock,
	}
	if adjust != nil {
		adjust(&cfg)
	}
	c, err := slackconn.NewClient(cfg)
	if err != nil {
		t.Fatalf("slackconn.NewClient: %v", err)
	}
	return &clientRig{clock: clock, fake: fake, token: token, client: c}
}

// authenticate runs Authenticate and fails t on an error.
func (r *clientRig) authenticate(t *testing.T) {
	t.Helper()
	if _, err := r.client.Authenticate(context.Background()); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
}

// methodRequests returns the fake's log entries for method, in order.
func methodRequests(fake *fakeslack.Server, method string) []fakeslack.Request {
	var out []fakeslack.Request
	for _, r := range fake.Requests() {
		if r.Method == method {
			out = append(out, r)
		}
	}
	return out
}

// methodParams are request parameters for method in the default
// scenario (replies, with no ts, answers thread_not_found, which is
// enough for pacing).
func methodParams(method string) url.Values {
	switch method {
	case slackconn.MethodConversationsHistory, slackconn.MethodConversationsReplies,
		slackconn.MethodConversationsMembers, slackconn.MethodConversationsInfo:
		return url.Values{fakeslack.ParamChannel: {fakeslack.ChannelPublic}}
	case slackconn.MethodUsersInfo:
		return url.Values{fakeslack.ParamUser: {fakeslack.UserDisplay}}
	case slackconn.MethodBotsInfo:
		return url.Values{fakeslack.ParamBot: {fakeslack.BotWithUser}}
	}
	return nil
}

// recordingTransport answers every request itself, never touching the
// network, and records each request's URL.
type recordingTransport struct {
	mu   sync.Mutex
	urls []string
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
	rt.mu.Lock()
	rt.urls = append(rt.urls, req.URL.String())
	rt.mu.Unlock()
	body, err := json.Marshal(map[string]any{"ok": true, "user_id": fakeslack.UserOwner, "team_id": fakeslack.TeamID})
	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(string(body))),
		Request:    req,
	}, nil
}

func (rt *recordingTransport) recorded() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return append([]string(nil), rt.urls...)
}

func TestClient_EmptyBaseURLTargetsTheProductionURL(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	token := testkit.NewSlackUserToken(t)
	rt := &recordingTransport{}
	c, err := slackconn.NewClient(slackconn.ClientConfig{
		TokenKey:  testkit.SecretsTokenKey,
		Token:     func() (string, bool, error) { return token.Reveal(), true, nil },
		Clock:     testkit.NewTestClock(time.Time{}),
		Transport: rt,
	})
	if err != nil {
		t.Fatalf("slackconn.NewClient with no BaseURL: %v", err)
	}
	if _, err := c.Authenticate(ctx); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if err := c.Call(ctx, slackconn.MethodConversationsInfo, methodParams(slackconn.MethodConversationsInfo), nil); err != nil {
		t.Fatalf("Call %s: %v", slackconn.MethodConversationsInfo, err)
	}
	want := []string{
		slackconn.ProductionBaseURL + slackconn.MethodAuthTest,
		slackconn.ProductionBaseURL + slackconn.MethodConversationsInfo,
	}
	if got := rt.recorded(); !reflect.DeepEqual(got, want) {
		t.Errorf("request URLs = %v, want %v", got, want)
	}
}

func TestClient_MethodsAreExactlyTheServedEight(t *testing.T) {
	t.Parallel()
	want := append([]string(nil), fakeslack.Methods...)
	sort.Strings(want)
	if got := slackconn.Methods(); !reflect.DeepEqual(got, want) {
		t.Errorf("slackconn.Methods() = %v, want the fake's served methods %v", got, want)
	}
	for _, m := range want {
		tier, ok := slackconn.TierOf(m)
		if !ok || tier.Floor <= 0 || tier.SteadyTarget() != tier.Floor/2 {
			t.Errorf("TierOf(%q) = %+v, %v; want a positive floor and half of it as the steady target", m, tier, ok)
		}
	}

	r := newClientRig(t, nil)
	r.authenticate(t)
	before := r.fake.Total()
	const unserved = "chat.postMessage"
	err := r.client.Call(context.Background(), unserved, nil, nil)
	if got := ingest.ClassOf(err); got != ingest.ClassInternal {
		t.Errorf("Call(%q) class = %q (err %v), want %q", unserved, got, err, ingest.ClassInternal)
	}
	if r.fake.Total() != before || len(r.fake.UnknownMethods()) != 0 {
		t.Errorf("Call(%q) reached the fake (%d requests, unknown methods %v); want nothing sent", unserved, r.fake.Total()-before, r.fake.UnknownMethods())
	}
	if n := r.client.Counts()[unserved]; n != 0 {
		t.Errorf("client counted %d requests for %q; want 0", n, unserved)
	}
}

// maxInRollingWindow returns the largest number of times in any
// half-open window [t, t+w). times must be sorted.
func maxInRollingWindow(times []time.Time, w time.Duration) int {
	best, j := 0, 0
	for i := range times {
		for j < len(times) && times[j].Before(times[i].Add(w)) {
			j++
		}
		if j-i > best {
			best = j - i
		}
	}
	return best
}

func TestClient_PacingNeverExceedsTheTierFloorInAnyRollingMinute(t *testing.T) {
	t.Parallel()
	for _, method := range slackconn.Methods() {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			tier, _ := slackconn.TierOf(method)
			r := newClientRig(t, nil)
			r.authenticate(t)
			start := r.clock.Now()
			// auth.test already sent one request on its own method.
			burst := tier.Floor + tier.Floor/2 + 1
			if method == slackconn.MethodAuthTest {
				burst--
			}
			for i := 0; i < burst; i++ {
				err := r.client.Call(context.Background(), method, methodParams(method), nil)
				if c := ingest.ClassOf(err); c == ingest.ClassAuth || c == ingest.ClassRateLimited || c == ingest.ClassSourceUnavailable {
					t.Fatalf("call %d: %v", i, err)
				}
			}
			reqs := methodRequests(r.fake, method)
			wantSent := burst
			if method == slackconn.MethodAuthTest {
				wantSent++
			}
			if len(reqs) != wantSent {
				t.Fatalf("fake received %d %s requests, want %d (every call sent once)", len(reqs), method, wantSent)
			}
			times := make([]time.Time, len(reqs))
			for i, q := range reqs {
				times[i] = q.At
			}
			sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
			if got := maxInRollingWindow(times, slackconn.RateWindow); got > tier.Floor {
				t.Errorf("%d %s requests in one rolling %s; floor %d", got, method, slackconn.RateWindow, tier.Floor)
			}
			if spent := r.clock.Now().Sub(start); spent < slackconn.RateWindow {
				t.Errorf("a burst of %d over a floor of %d took %s on the clock; want at least %s (the burst must wait)", burst, tier.Floor, spent, slackconn.RateWindow)
			}
		})
	}
}

// stripRetryAfter is a transport that removes the Retry-After header
// from the fake's answers.
type stripRetryAfter struct{}

func (stripRetryAfter) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if resp != nil {
		resp.Header.Del(fakeslack.HeaderRetryAfter)
	}
	return resp, err
}

func TestClient_RetryAfterHoldsOnlyTheLimitedMethodThenRetries(t *testing.T) {
	t.Parallel()
	if slackconn.DefaultRetryAfter != 60*time.Second {
		t.Errorf("DefaultRetryAfter = %s, want 60s (a 429 without a usable Retry-After)", slackconn.DefaultRetryAfter)
	}
	const headerSeconds = 30
	cases := []struct {
		name     string
		strip    bool
		wantHold time.Duration
	}{
		{"Retry-After header honoured", false, headerSeconds * time.Second},
		{"missing Retry-After header holds the default", true, slackconn.DefaultRetryAfter},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			var (
				r        *clientRig
				once     sync.Once
				reported []*ingest.Error
				hookErrs []error
			)
			r = newClientRig(t, func(cfg *slackconn.ClientConfig) {
				if tc.strip {
					cfg.Transport = stripRetryAfter{}
				}
				// While the limited call waits: another method goes at
				// once, and the same method waits out the hold.
				cfg.OnRateLimited = func(e *ingest.Error) {
					reported = append(reported, e)
					once.Do(func() {
						hookErrs = append(hookErrs,
							r.client.Call(ctx, slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil))
						_, err := r.client.ConversationInfo(ctx, fakeslack.ChannelPrivate)
						hookErrs = append(hookErrs, err)
					})
				}
			})
			r.authenticate(t)
			r.fake.RateLimitNext(t, slackconn.MethodConversationsInfo, 1, headerSeconds)

			info, err := r.client.ConversationInfo(ctx, fakeslack.ChannelPublic)
			if err != nil || info.ID != fakeslack.ChannelPublic {
				t.Fatalf("ConversationInfo after a 429 = %+v, %v; want it retried and answered", info, err)
			}
			for i, err := range hookErrs {
				if err != nil {
					t.Errorf("call %d made while the hold was in force: %v", i, err)
				}
			}
			if len(reported) != 1 || reported[0].Class != ingest.ClassRateLimited || reported[0].RetryAfter != tc.wantHold {
				t.Fatalf("OnRateLimited reports = %+v; want one rate_limited with RetryAfter %s", reported, tc.wantHold)
			}

			infos := methodRequests(r.fake, slackconn.MethodConversationsInfo)
			if len(infos) != 3 || infos[0].Status != http.StatusTooManyRequests {
				t.Fatalf("conversations.info requests = %+v; want the 429, the held call and the retry", infos)
			}
			limitedAt := infos[0].At
			for _, q := range infos[1:] {
				if q.At.Before(limitedAt.Add(tc.wantHold)) {
					t.Errorf("conversations.info (channel %s) reached the fake %s after the 429; want no request before %s", q.Channel, q.At.Sub(limitedAt), tc.wantHold)
				}
				if q.Status != http.StatusOK || q.Error != "" {
					t.Errorf("conversations.info after the hold answered %d %q; want ok", q.Status, q.Error)
				}
			}
			if last := infos[len(infos)-1]; last.Channel != fakeslack.ChannelPublic {
				t.Errorf("last conversations.info named %s; want the limited call's retry (%s)", last.Channel, fakeslack.ChannelPublic)
			}
			users := methodRequests(r.fake, slackconn.MethodUsersInfo)
			if len(users) != 1 || !users[0].At.Before(limitedAt.Add(tc.wantHold)) {
				t.Errorf("users.info requests = %+v; want one sent during the conversations.info hold (before %s)", users, limitedAt.Add(tc.wantHold))
			}
		})
	}
}

// faultTransport answers requests to one method itself, never reaching
// the fake: an undecodable body, or a failed request.
type faultTransport struct {
	method string
	fail   bool
}

func (f faultTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(req.URL.Path, "/"+f.method) {
		return http.DefaultTransport.RoundTrip(req)
	}
	if req.Body != nil {
		_ = req.Body.Close()
	}
	if f.fail {
		return nil, errors.New("connection refused")
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader("<html>not json</html>")),
		Request:    req,
	}, nil
}

func TestClient_ErrorsMapToTheirClass(t *testing.T) {
	t.Parallel()
	// The documented mapping (SR-4.3), written out independently of
	// slackconn.ErrorCodeClasses; the test fails when the two differ.
	codes := map[string]ingest.ErrorClass{
		fakeslack.ErrNotAuthed:      ingest.ClassAuth,
		fakeslack.ErrInvalidAuth:    ingest.ClassAuth,
		fakeslack.ErrTokenRevoked:   ingest.ClassAuth,
		"token_expired":             ingest.ClassAuth,
		"account_inactive":          ingest.ClassAuth,
		"missing_scope":             ingest.ClassAuth,
		"not_allowed_token_type":    ingest.ClassAuth,
		"no_permission":             ingest.ClassAuth,
		"org_login_required":        ingest.ClassAuth,
		"team_access_not_granted":   ingest.ClassAuth,
		"two_factor_setup_required": ingest.ClassAuth,
		"ekm_access_denied":         ingest.ClassAuth,

		fakeslack.ErrChannelNotFound:            ingest.ClassConversationUnavailable,
		fakeslack.ErrNotInChannel:               ingest.ClassConversationUnavailable,
		"access_denied":                         ingest.ClassConversationUnavailable,
		"channel_is_limited_access":             ingest.ClassConversationUnavailable,
		"method_not_supported_for_channel_type": ingest.ClassConversationUnavailable,
		fakeslack.ErrThreadNotFound:             ingest.ClassConversationUnavailable,

		fakeslack.ErrRateLimited: ingest.ClassRateLimited,

		fakeslack.ErrInternal: ingest.ClassSourceUnavailable,
		"fatal_error":         ingest.ClassSourceUnavailable,
		"service_unavailable": ingest.ClassSourceUnavailable,
		"request_timeout":     ingest.ClassSourceUnavailable,
	}
	if got := slackconn.ErrorCodeClasses(); !reflect.DeepEqual(got, codes) {
		t.Errorf("slackconn.ErrorCodeClasses() = %v\nwant the documented mapping %v", got, codes)
	}

	type errCase struct {
		name   string
		inject func(t *testing.T, r *clientRig)
		adjust func(*slackconn.ClientConfig)
		want   ingest.ErrorClass
	}
	const method = slackconn.MethodConversationsInfo
	var cases []errCase
	for code, class := range codes {
		code := code
		cases = append(cases, errCase{name: "code " + code, want: class, inject: func(t *testing.T, r *clientRig) {
			r.fake.SetConversationError(t, method, fakeslack.ChannelPublic, code)
		}})
	}
	sort.Slice(cases, func(i, j int) bool { return cases[i].name < cases[j].name })
	cases = append(cases,
		errCase{name: "unlisted code", want: ingest.ClassInternal, inject: func(t *testing.T, r *clientRig) {
			r.fake.SetConversationError(t, method, fakeslack.ChannelPublic, fakeslack.ErrInvalidArguments)
		}},
		errCase{name: "HTTP 500", want: ingest.ClassSourceUnavailable, inject: func(t *testing.T, r *clientRig) {
			r.fake.FailNext(t, method, 1, http.StatusInternalServerError)
		}},
		errCase{name: "HTTP 503", want: ingest.ClassSourceUnavailable, inject: func(t *testing.T, r *clientRig) {
			r.fake.FailNext(t, method, 1, http.StatusServiceUnavailable)
		}},
		errCase{name: "undecodable answer", want: ingest.ClassMalformedSource,
			adjust: func(cfg *slackconn.ClientConfig) { cfg.Transport = faultTransport{method: method} }},
		errCase{name: "failed request", want: ingest.ClassSourceUnavailable,
			adjust: func(cfg *slackconn.ClientConfig) { cfg.Transport = faultTransport{method: method, fail: true} }},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newClientRig(t, tc.adjust)
			r.authenticate(t)
			if tc.inject != nil {
				tc.inject(t, r)
			}
			_, err := r.client.ConversationInfo(context.Background(), fakeslack.ChannelPublic)
			var ie *ingest.Error
			if !errors.As(err, &ie) || ie.Class != tc.want {
				t.Fatalf("ConversationInfo error = %v; want an *ingest.Error of class %q", err, tc.want)
			}
			testkit.AssertNoSecrets(t, "the error text", []byte(err.Error()), r.token)
			if tc.want != ingest.ClassAuth {
				if !r.client.Authenticated() {
					t.Errorf("a %s answer dropped the token; want it kept", tc.want)
				}
				return
			}
			if !strings.Contains(ie.Detail, testkit.SecretsTokenKey) {
				t.Errorf("auth detail %q does not name the token key %q", ie.Detail, testkit.SecretsTokenKey)
			}
			if r.client.Authenticated() {
				t.Errorf("an auth answer kept the token; want it dropped")
			}
			before := r.fake.Total()
			err = r.client.Call(context.Background(), slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil)
			if ingest.ClassOf(err) != ingest.ClassAuth || r.fake.Total() != before {
				t.Errorf("call after the auth answer: err %v, %d requests sent; want auth and nothing sent", err, r.fake.Total()-before)
			}
		})
	}
}

func TestClient_CountsEqualTheFakesIncludingFaultedRequests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var (
		mu     sync.Mutex
		hooked = map[string]int{}
	)
	r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
		cfg.OnRequest = func(method string, _ time.Time) {
			mu.Lock()
			hooked[method]++
			mu.Unlock()
		}
	})
	r.authenticate(t)
	r.fake.RateLimitNext(t, slackconn.MethodConversationsInfo, 2, 1)
	r.fake.FailNext(t, slackconn.MethodUsersInfo, 1, http.StatusBadGateway)
	r.fake.SetConversationError(t, slackconn.MethodConversationsMembers, fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)

	if _, err := r.client.ConversationInfo(ctx, fakeslack.ChannelPublic); err != nil {
		t.Fatalf("ConversationInfo through two 429s: %v", err)
	}
	userParams := methodParams(slackconn.MethodUsersInfo)
	if err := r.client.Call(ctx, slackconn.MethodUsersInfo, userParams, nil); ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
		t.Fatalf("users.info on a 502 = %v; want source_unavailable", err)
	}
	if err := r.client.Call(ctx, slackconn.MethodUsersInfo, userParams, nil); err != nil {
		t.Fatalf("users.info: %v", err)
	}
	membersParams := methodParams(slackconn.MethodConversationsMembers)
	if err := r.client.Call(ctx, slackconn.MethodConversationsMembers, membersParams, nil); ingest.ClassOf(err) != ingest.ClassConversationUnavailable {
		t.Fatalf("conversations.members on not_in_channel = %v; want conversation_unavailable", err)
	}
	if err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
		t.Fatalf("conversations.history: %v", err)
	}

	want := map[string]int{
		slackconn.MethodAuthTest:             1,
		slackconn.MethodConversationsInfo:    3,
		slackconn.MethodUsersInfo:            2,
		slackconn.MethodConversationsMembers: 1,
		slackconn.MethodConversationsHistory: 1,
	}
	if got := r.fake.Counts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("fake counts = %v, want %v", got, want)
	}
	if got := r.client.Counts(); !reflect.DeepEqual(got, r.fake.Counts()) {
		t.Errorf("client counts = %v, want the fake's %v", got, r.fake.Counts())
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(hooked, want) {
		t.Errorf("OnRequest counts = %v, want %v", hooked, want)
	}
}
