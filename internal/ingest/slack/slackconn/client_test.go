package slackconn_test

// Scope: the Web API client against the fake Slack Web API on the test
// clock (pacing, Retry-After and request counting; error
// classes). Tests drive a slackconn.Client directly; the promotion case
// uses the existing connector harness to establish its start deadline:
//
//   - the production URL: a client built with no BaseURL sends each
//     method to slackconn.ProductionBaseURL + method (a recording
//     transport answers; nothing reaches the network);
//   - the method set: the tier table holds exactly the specified seven
//     methods, and any other method is refused before a request
//     is sent;
//   - pacing: binding bursts on every method stay within the derived
//     half-floor cap in rolling half-open windows, including concurrent
//     dispatch delayed across a window, failures and retries;
//   - shared authentication: combined sends, cancelled joint admission and
//     live peers across held sleeps, callbacks and HTTP dispatch;
//   - creation: no request or count before the validated creation wait
//     (RateWindow by default); elapsed time counts, reauthentication does not restart it,
//     and cancelled waits send nothing;
//   - rate policy: executable package sources derive rates only from
//     the tier table, without duplicate rate declarations or pacing limits;
//   - Retry-After: HTTP 429 and decoded ratelimited return immediately,
//     holding only that Reader/method until the parsed or default deadline;
//     held calls send/count/notify nothing, admission rechecks live holds,
//     and explicit retries retain the rolling caps;
//   - error mapping: every Slack error code of the documented mapping, an
//     unlisted code, a 5xx, an undecodable answer and a failed request
//     map to their class; an auth-class answer names the token key and
//     drops the token, so the next call sends nothing;
//   - counting: the client's per-method counts equal the fake's,
//     including 429, 5xx and error answers.
//
// Not here: the token's shape and source, Reader identity and the legacy
// variables (access_test.go); conversation listing and the connector's
// cycle reports (conversations_test.go); the runner's rate_limited health
// and persisted accounting (later).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	tokens []testkit.TestSecret // Includes peer tokens for diagnostic scans.
	client *slackconn.Client
	window *slackconn.AuthWindow
}

// newClientRig starts a fake accepting a fresh bot token and builds a
// client over it reading that token; adjust changes the client's
// configuration before it is built.
func newClientRig(t *testing.T, adjust func(*slackconn.ClientConfig)) *clientRig {
	t.Helper()
	clock := testkit.NewTestClock(time.Time{})
	token := testkit.NewSlackBotToken(t)
	fake := fakeslack.Start(t, fakeslack.Options{Tokens: []fakeslack.Token{{Value: token.Reveal(), Name: testkit.SecretsTokenKey, TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot}}, Now: clock.Now})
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
		requireClientErrorSafe(t, err, token)
		t.Fatalf("slackconn.NewClient: %v", err)
	}
	return &clientRig{clock: clock, fake: fake, token: token, tokens: []testkit.TestSecret{token}, client: c}
}

// requireClientErrorSafe stops before a diagnostic can expose a generated token.
// Concurrent callers deliver errors to the test goroutine for this check.
func requireClientErrorSafe(t *testing.T, err error, tokens ...testkit.TestSecret) {
	t.Helper()
	var ie *ingest.Error
	var api *slackconn.APIError
	errors.As(err, &ie)
	errors.As(err, &api)
	testkit.AssertNoSecrets(t, "client error and cause", []byte(fmt.Sprintf("%v %+v %#v %#v", err, err, ie, api)), tokens...)
	if t.Failed() {
		t.FailNow()
	}
}

// authenticate runs Authenticate and fails t on an error.
func (r *clientRig) authenticate(t *testing.T) {
	t.Helper()
	if _, err := r.client.Authenticate(context.Background()); err != nil {
		requireClientErrorSafe(t, err, r.tokens...)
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
		slackconn.MethodConversationsMembers:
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
	mu      sync.Mutex
	urls    []string
	respond func(*http.Request) *http.Response
}

func (rt *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil {
		defer req.Body.Close()
	}
	rt.mu.Lock()
	rt.urls = append(rt.urls, req.URL.String())
	rt.mu.Unlock()
	if rt.respond != nil {
		if response := rt.respond(req); response != nil {
			return response, nil
		}
	}
	body, err := json.Marshal(map[string]any{"ok": true, "user_id": fakeslack.UserBot, "team_id": fakeslack.TeamID})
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
	token := testkit.NewSlackBotToken(t)
	rt := &recordingTransport{}
	c, err := slackconn.NewClient(slackconn.ClientConfig{
		TokenKey:  testkit.SecretsTokenKey,
		Token:     func() (string, bool, error) { return token.Reveal(), true, nil },
		Clock:     testkit.NewTestClock(time.Time{}),
		Transport: rt,
	})
	if err != nil {
		requireClientErrorSafe(t, err, token)
		t.Fatalf("slackconn.NewClient with no BaseURL: %v", err)
	}
	if _, err := c.Authenticate(ctx); err != nil {
		requireClientErrorSafe(t, err, token)
		t.Fatalf("Authenticate: %v", err)
	}
	if err := c.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
		requireClientErrorSafe(t, err, token)
		t.Fatalf("Call %s: %v", slackconn.MethodConversationsHistory, err)
	}
	want := []string{
		slackconn.ProductionBaseURL + slackconn.MethodAuthTest,
		slackconn.ProductionBaseURL + slackconn.MethodConversationsHistory,
	}
	if got := rt.recorded(); !reflect.DeepEqual(got, want) {
		t.Errorf("request URLs = %v, want %v", got, want)
	}
}

func TestClient_RefusesRedirectBeforeASecondTransportRequest(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), testkit.ProbeBackstopTimeout)
	defer cancel()
	var r *clientRig
	calls := 0
	rt := &recordingTransport{respond: func(req *http.Request) *http.Response {
		calls++
		if calls != 1 {
			return nil // Answer any followed redirect once; never make a loop.
		}
		if values := req.Header.Values("Authorization"); len(values) != 1 || values[0] != "Bearer "+r.token.Reveal() {
			t.Fatal("initial request must carry the generated token in Authorization")
		}
		headers := req.Header.Clone()
		headers.Del("Authorization")
		var body []byte
		if req.Body != nil {
			var err error
			body, err = io.ReadAll(req.Body)
			if err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal("read initial request body")
			}
		}
		testkit.AssertNoSecrets(t, "request outside Authorization", []byte(fmt.Sprint(req.Method, req.URL, req.Host, headers, string(body))), r.token)
		if t.Failed() {
			t.FailNow()
		}
		// The transport owns both endpoints. A same-origin redirect would
		// normally retain Authorization, but must never make a second send.
		target := req.URL.ResolveReference(&url.URL{Path: "/redirect-target"})
		return &http.Response{
			StatusCode: http.StatusFound,
			Header:     http.Header{"Location": {target.String()}},
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    req,
		}
	}}
	r = newClientRig(t, func(c *slackconn.ClientConfig) { c.Transport = rt })
	_, err := r.client.Authenticate(ctx)
	testkit.AssertNoSecrets(t, "redirect refusal", []byte(fmt.Sprint(err)), r.token)
	if t.Failed() {
		t.FailNow()
	}
	if calls != 1 || len(rt.recorded()) != 1 {
		t.Fatalf("transport received %d requests; redirect target must receive none", calls)
	}
	if err == nil || r.client.Authenticated() {
		t.Fatal("redirect must not authenticate the client")
	}
}

func TestClient_MethodsAreExactlyTheRequiredSeven(t *testing.T) {
	t.Parallel()
	want := []string{fakeslack.MethodAuthTest, fakeslack.MethodConversationsHistory,
		fakeslack.MethodConversationsReplies, fakeslack.MethodConversationsMembers,
		fakeslack.MethodUsersInfo, fakeslack.MethodBotsInfo, fakeslack.MethodUsersConversations}
	sort.Strings(want)
	if got := slackconn.Methods(); !reflect.DeepEqual(got, want) {
		t.Errorf("slackconn.Methods() = %v, want the required methods %v", got, want)
	}
	for _, m := range want {
		tier, ok := slackconn.TierOf(m)
		if !ok || tier.Floor <= 0 || tier.Cap() != tier.Floor/2 {
			t.Errorf("TierOf(%q) = %+v, %v; want a positive floor and half of it as the cap", m, tier, ok)
		}
	}

	if got := slackconn.Tiers(); len(got) != len(want) {
		t.Fatalf("tier table has %d methods, want %d", len(got), len(want))
	}
	r := newClientRig(t, nil)
	r.authenticate(t)
	before := r.fake.Total()
	// Include the removed method and malformed spellings: none may reach HTTP.
	for _, unserved := range []string{fakeslack.MethodConversationsInfo, "chat.postMessage", "", "AUTH.TEST", "auth.test/", "conversations.list"} {
		err := r.client.Call(t.Context(), unserved, nil, nil)
		testkit.AssertNoSecrets(t, "unsupported method error", []byte(fmt.Sprint(err)), r.token)
		if t.Failed() {
			t.FailNow()
		}
		if got := ingest.ClassOf(err); got != ingest.ClassInternal {
			t.Errorf("Call(%q) class = %q, want %q", unserved, got, ingest.ClassInternal)
		}
		if r.fake.Total() != before || len(r.fake.UnknownMethods()) != 0 {
			t.Errorf("Call(%q) reached the fake; want nothing sent", unserved)
		}
		if n := r.client.Counts()[unserved]; n != 0 {
			t.Errorf("client counted %d requests for %q; want 0", n, unserved)
		}
	}
}

func TestClient_PacingNeverExceedsTheTierCapInAnyRollingMinute(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, method string
		wait         time.Duration
	}{}
	for _, method := range slackconn.Methods() {
		cases = append(cases, struct {
			name, method string
			wait         time.Duration
		}{method, method, 0})
	}
	cases = append(cases, struct {
		name, method string
		wait         time.Duration
	}{"short creation", slackconn.MethodUsersConversations, time.Millisecond})
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			method := tc.method
			tier, _ := slackconn.TierOf(method)
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) { cfg.StartWait = tc.wait })
			r.authenticate(t)
			// Straddle a UTC minute; bucket counts cannot enforce this window.
			r.clock.Advance(slackconn.RateWindow / 3)
			start := r.clock.Now()
			burst := 2*tier.Cap() + 1
			if method == slackconn.MethodAuthTest {
				burst--
			}
			for i := 0; i < burst; i++ {
				err := r.client.Call(context.Background(), method, methodParams(method), nil)
				requireClientErrorSafe(t, err, r.tokens...)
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
			if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() {
				t.Errorf("%d %s requests in the busiest rolling %s; want binding cap %d", got, method, slackconn.RateWindow, tier.Cap())
			}
			// The oldest send leaves [t, t+window) exactly at its boundary.
			if got, want := times[tier.Cap()], times[0].Add(slackconn.RateWindow); !got.Equal(want) {
				t.Errorf("first send after a full window = %v, want %v", got, want)
			}
			if spent := r.clock.Now().Sub(start); spent < slackconn.RateWindow {
				t.Errorf("binding burst took %s on the clock; want at least %s", spent, slackconn.RateWindow)
			}
			if got := r.client.Counts()[method]; got != wantSent {
				t.Errorf("client counted %d %s requests, want %d", got, method, wantSent)
			}
		})
	}
}

// clientSleepClock reuses TestClock but lets a case stop or partially
// advance a requested wait, without scheduling sleeps.
type clientSleepClock struct {
	*testkit.TestClock
	onSleep func(context.Context, time.Duration)
}

func (c *clientSleepClock) Sleep(ctx context.Context, d time.Duration) {
	if c.onSleep != nil {
		c.onSleep(ctx, d)
		return
	}
	c.TestClock.Sleep(ctx, d)
}

// sharedClientRig adds clients to the existing fake/clock rig, keeping one
// window even when their accepted tokens differ.
func sharedClientRig(t *testing.T, n int, distinctTokens bool, startWait time.Duration) (*clientRig, []*slackconn.Client, *clientSleepClock) {
	t.Helper()
	var cfg slackconn.ClientConfig
	var clock *clientSleepClock
	r := newClientRig(t, func(c *slackconn.ClientConfig) {
		clock = &clientSleepClock{TestClock: c.Clock.(*testkit.TestClock)}
		clock.Advance(17*time.Second + time.Millisecond)
		c.Clock = clock
		c.StartWait = startWait
		var err error
		c.AuthWindow, err = slackconn.NewAuthWindow(clock)
		if err != nil {
			t.Fatal(err)
		}
		cfg = *c
	})
	r.window = cfg.AuthWindow
	clients := []*slackconn.Client{r.client}
	for i := 1; i < n; i++ {
		if distinctTokens {
			token := testkit.NewSlackBotToken(t)
			r.tokens = append(r.tokens, token)
			r.fake.AcceptBotToken(t, fakeslack.Token{Value: token.Reveal(), Name: fmt.Sprintf("reader-%d", i), TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot})
			cfg.Token = func() (string, bool, error) { return token.Reveal(), true, nil }
		}
		cfg.TokenKey = fmt.Sprintf("reader-%d", i)
		c, err := slackconn.NewClient(cfg)
		if err != nil {
			requireClientErrorSafe(t, err, r.tokens...)
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	return r, clients, clock
}

func TestClient_SharedAuthCountsEveryEntryPointAndOutcome(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		distinct bool
		wait     time.Duration
	}{
		{"same token", false, 0},
		{"distinct tokens", true, 0},
		{"short creation", true, time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r, clients, clock := sharedClientRig(t, 3, tc.distinct, tc.wait)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			wantCounts := make([]int, len(clients))
			for i, c := range clients {
				if _, err := c.Authenticate(ctx); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
				wantCounts[i]++
			}
			first := clock.Now()
			clock.Advance(slackconn.RateWindow / 3)
			tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
			for i := range tier.Cap() + 1 {
				c := clients[i%len(clients)]
				if i == 0 {
					r.fake.FailNext(t, slackconn.MethodAuthTest, 1, http.StatusServiceUnavailable)
				}
				if i == 1 {
					r.fake.RateLimitNext(t, slackconn.MethodAuthTest, 1, 1)
				}
				var err error
				if i%2 == 0 || !c.Authenticated() {
					_, err = c.Authenticate(ctx)
				} else {
					err = c.Call(ctx, slackconn.MethodAuthTest, nil, nil)
				}
				requireClientErrorSafe(t, err, r.tokens...)
				if i == 0 {
					if ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
						t.Fatalf("failed authentication = %v; want source_unavailable", err)
					}
				} else if i == 1 {
					requireClientRateLimit(t, r, err, slackconn.MethodAuthTest, time.Second)
					clock.Advance(time.Second)
					if _, err := c.Authenticate(ctx); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatalf("explicit authentication retry: %v", err)
					}
					wantCounts[i%len(clients)]++
				} else if err != nil {
					t.Fatalf("auth operation %d: %v", i, err)
				}
				wantCounts[i%len(clients)]++
			}
			reqs := methodRequests(r.fake, slackconn.MethodAuthTest)
			wantTotal := tier.Cap() + 1 + len(clients) + 1
			if len(reqs) != wantTotal {
				t.Fatalf("auth attempts = %d, want %d", len(reqs), wantTotal)
			}
			times := make([]time.Time, len(reqs))
			for i, req := range reqs {
				times[i] = req.At
				wantStatus := http.StatusOK
				wantError := ""
				if i == len(clients) {
					wantStatus = http.StatusServiceUnavailable
					wantError = fakeslack.ErrInternal
				} else if i == len(clients)+1 {
					wantStatus = http.StatusTooManyRequests
					wantError = fakeslack.ErrRateLimited
				}
				if req.Status != wantStatus || req.Error != wantError {
					t.Errorf("attempt %d: status %d, error %q; want %d, %q", i, req.Status, req.Error, wantStatus, wantError)
				}
			}
			if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() {
				t.Errorf("combined rolling maximum = %d, want binding cap %d", got, tier.Cap())
			}
			if !times[tier.Cap()].Equal(first.Add(slackconn.RateWindow)) {
				t.Errorf("first post-cap send = %v, want exact expiry %v", times[tier.Cap()], first.Add(slackconn.RateWindow))
			}
			for i, c := range clients {
				if got := c.Counts()[slackconn.MethodAuthTest]; got != wantCounts[i] || got >= tier.Cap() {
					t.Errorf("client %d counted %d; want %d below local cap %d", i, got, wantCounts[i], tier.Cap())
				}
			}
		})
	}
}

func TestClient_SharedAuthWaitsDoNotTakePeerCapacity(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"creation", "full window", "cancel at reopening"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			r, clients, clock := sharedClientRig(t, 2, false, 0)
			blocked, peer := clients[0], clients[1]
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			// The peer is eligible; a later client's creation gate is closed.
			clock.Advance(slackconn.RateWindow)
			if phase == "creation" {
				var err error
				blocked, err = slackconn.NewClient(slackconn.ClientConfig{
					BaseURL: r.fake.URL(), TokenKey: testkit.SecretsTokenKey,
					Token: func() (string, bool, error) { return r.token.Reveal(), true, nil },
					Clock: clock, AuthWindow: r.window,
				})
				if err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
			}
			tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
			full := phase == "full window" || phase == "cancel at reopening"
			if full {
				for range tier.Cap() {
					if _, err := peer.Authenticate(ctx); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
				}
			}
			at := clock.Now()
			waitCtx, stop := context.WithCancel(ctx)
			defer stop()
			waits := 0
			clock.onSleep = func(context.Context, time.Duration) {
				waits++
				if waits != 1 {
					t.Fatal("eligible peer blocked by another client's authentication wait")
				}
				room := 0
				if !full {
					room = tier.Cap()
					if _, err := peer.Authenticate(ctx); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
					room--
				}
				if err := peer.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatalf("non-auth while auth waits: %v", err)
				}
				// The non-auth send must leave all remaining auth room intact.
				for range room {
					if _, err := peer.Authenticate(ctx); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
				}
				if phase == "cancel at reopening" {
					clock.Advance(slackconn.RateWindow)
				}
				stop()
			}
			_, err := blocked.Authenticate(waitCtx)
			requireClientErrorSafe(t, err, r.tokens...)
			if !errors.Is(err, context.Canceled) || waits != 1 {
				t.Fatalf("cancelled auth = %v, sleeps %d; want cancellation after one wait", err, waits)
			}
			if r.fake.Count(slackconn.MethodAuthTest) != tier.Cap() || blocked.Counts()[slackconn.MethodAuthTest] != 0 {
				t.Fatalf("sent %d auth attempts, blocked client %d; want %d and 0", r.fake.Count(slackconn.MethodAuthTest), blocked.Counts()[slackconn.MethodAuthTest], tier.Cap())
			}
			clock.onSleep = nil
			clock.Advance(at.Add(slackconn.RateWindow).Sub(clock.Now()))
			// A cancelled wait leaves no reservation in either window.
			next := clock.Now()
			clock.onSleep = func(context.Context, time.Duration) { t.Fatal("cancelled wait consumed capacity") }
			for range tier.Cap() {
				if _, err := blocked.Authenticate(ctx); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
			}
			if !clock.Now().Equal(next) || r.fake.Count(slackconn.MethodAuthTest) != 2*tier.Cap() || blocked.Counts()[slackconn.MethodAuthTest] != tier.Cap() {
				t.Fatal("cancelled admission changed subsequent capacity or accounting")
			}
		})
	}
}

func TestClient_CreationDeadlineIncludesElapsedTime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                           string
		configured, effective, elapsed time.Duration
	}{
		{"default", 0, slackconn.RateWindow, 0},
		{"default partly elapsed", 0, slackconn.RateWindow, slackconn.RateWindow / 3},
		{"default at deadline", 0, slackconn.RateWindow, slackconn.RateWindow},
		{"default past deadline", 0, slackconn.RateWindow, 2 * slackconn.RateWindow},
		{"negative", -time.Nanosecond, slackconn.RateWindow, 0},
		{"above default", slackconn.RateWindow + time.Nanosecond, slackconn.RateWindow, 0},
		{"equal default", slackconn.RateWindow, slackconn.RateWindow, 0},
		{"short", time.Millisecond, time.Millisecond, 0},
		{"short partly elapsed", time.Millisecond, time.Millisecond, time.Millisecond / 2},
		{"short at deadline", time.Millisecond, time.Millisecond, time.Millisecond},
		{"short past deadline", time.Millisecond, time.Millisecond, 2 * time.Millisecond},
		{"smallest duration", time.Nanosecond, time.Nanosecond, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var clock *clientSleepClock
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: cfg.Clock.(*testkit.TestClock)}
				clock.Advance(17*time.Second + time.Millisecond)
				cfg.Clock = clock
				cfg.StartWait = tc.configured
			})
			created := clock.Now()
			deadline := created.Add(tc.effective)
			if r.fake.Total() != 0 || len(r.client.Counts()) != 0 {
				t.Fatal("construction sent or counted a request")
			}
			clock.Advance(tc.elapsed)
			clock.onSleep = func(ctx context.Context, d time.Duration) {
				if !clock.Now().Before(deadline) {
					t.Fatal("an eligible client waited again")
				}
				if r.fake.Total() != 0 || len(r.client.Counts()) != 0 {
					t.Fatal("request sent or counted before the creation deadline")
				}
				// Return just before eligibility first; the pacer must recheck.
				if d > time.Nanosecond {
					d -= time.Nanosecond
				}
				clock.TestClock.Sleep(ctx, d)
			}
			r.authenticate(t)
			wantAt := created.Add(max(tc.elapsed, tc.effective))
			if got := methodRequests(r.fake, slackconn.MethodAuthTest); len(got) != 1 || !got[0].At.Equal(wantAt) {
				t.Fatalf("first authentication = %+v; want one send at %v", got, wantAt)
			}
			if err := r.client.Call(t.Context(), slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatalf("ordinary call at eligibility: %v", err)
			}
			if got := methodRequests(r.fake, slackconn.MethodConversationsHistory); len(got) != 1 || !got[0].At.Equal(wantAt) {
				t.Errorf("ordinary call = %+v; want one send at %v", got, wantAt)
			}
			clock.Advance(slackconn.RateWindow / 7)
			reauthAt := clock.Now()
			r.authenticate(t)
			if got := methodRequests(r.fake, slackconn.MethodAuthTest); len(got) != 2 || !got[1].At.Equal(reauthAt) {
				t.Errorf("reauthentication = %+v; want second send at %v", got, reauthAt)
			}
			wantCounts := map[string]int{slackconn.MethodAuthTest: 2, slackconn.MethodConversationsHistory: 1}
			if got := r.client.Counts(); !reflect.DeepEqual(got, wantCounts) || !reflect.DeepEqual(got, r.fake.Counts()) {
				t.Errorf("counts = %v, fake %v; want %v", got, r.fake.Counts(), wantCounts)
			}
		})
	}
}

func TestClient_CancelledWaitsSendAndCountNothing(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"creation", "short creation at deadline", "full window", "held method"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			creation := phase == "creation" || phase == "short creation at deadline"
			var clock *clientSleepClock
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: cfg.Clock.(*testkit.TestClock)}
				cfg.Clock = clock
				if phase == "short creation at deadline" {
					cfg.StartWait = time.Millisecond
				}
			})
			const method = slackconn.MethodConversationsHistory
			if !creation {
				r.authenticate(t)
			}
			if phase == "full window" {
				tier, _ := slackconn.TierOf(method)
				for range tier.Cap() {
					if err := r.client.Call(ctx, method, methodParams(method), nil); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
				}
			}
			if phase == "held method" {
				r.fake.RateLimitNext(t, method, 1, 30)
				requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, 30*time.Second)
				cancel()
			}
			before := r.client.Counts()
			fakeBefore := r.fake.Total()
			at := clock.Now()
			clock.onSleep = func(_ context.Context, d time.Duration) {
				if phase == "short creation at deadline" {
					if d != time.Millisecond {
						t.Fatalf("creation wait = %s, want 1ms", d)
					}
					clock.Advance(d)
					at = clock.Now()
				}
				cancel()
			}
			var err error
			if creation {
				_, err = r.client.Authenticate(ctx)
			} else {
				err = r.client.Call(ctx, method, methodParams(method), nil)
			}
			wantClass := ingest.ClassSourceUnavailable
			requireClientErrorSafe(t, err, r.tokens...)
			if !errors.Is(err, context.Canceled) || ingest.ClassOf(err) != wantClass {
				t.Errorf("cancelled %s = %v; want context.Canceled and %s", phase, err, wantClass)
			}
			if got := r.client.Counts(); !reflect.DeepEqual(got, before) || r.fake.Total() != fakeBefore || !clock.Now().Equal(at) {
				t.Errorf("cancelled %s: counts %v, fake total %d, at %v; want %v, %d, %v", phase, got, r.fake.Total(), clock.Now(), before, fakeBefore, at)
			}
		})
	}
}

// dispatchContext pauses http.Client after admission, before transport
// entry. Its channels are durable synctest waits; the clock can move while
// every reserved request is still unsent.
type dispatchContext struct {
	context.Context
	once    sync.Once
	arrived chan<- struct{}
	release <-chan struct{}
}

func (c *dispatchContext) Deadline() (time.Time, bool) {
	c.once.Do(func() {
		c.arrived <- struct{}{}
		select {
		case <-c.release:
		case <-c.Done():
		}
	})
	return c.Context.Deadline()
}

func TestClient_ConcurrentAdmissionsDoNotAgeBeforeTransport(t *testing.T) {
	t.Parallel()
	const method = slackconn.MethodConversationsHistory
	var mu sync.Mutex
	var observed []time.Time
	rt := &recordingTransport{}
	clock := testkit.NewTestClock(time.Time{})
	token := testkit.NewSlackBotToken(t)
	var client *slackconn.Client
	tier, _ := slackconn.TierOf(method)
	n := tier.Cap() + 1
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		// Build inside the bubble so the pacer's notification channels are
		// durable waits. The recording transport needs no network server.
		var err error
		client, err = slackconn.NewClient(slackconn.ClientConfig{
			TokenKey:  testkit.SecretsTokenKey,
			Token:     func() (string, bool, error) { return token.Reveal(), true, nil },
			Clock:     clock,
			Transport: rt,
			OnRequest: func(m string, at time.Time) {
				if m == method {
					mu.Lock()
					observed = append(observed, at)
					mu.Unlock()
				}
			},
		})
		if err != nil {
			requireClientErrorSafe(t, err, token)
			t.Fatal(err)
		}
		if _, err := client.Authenticate(ctx); err != nil {
			requireClientErrorSafe(t, err, token)
			t.Fatal(err)
		}
		clock.Advance(slackconn.RateWindow / 3)
		arrived := make(chan struct{}, n)
		release := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(release) })
		errs := make(chan error, n)
		call := func() {
			gated := &dispatchContext{Context: ctx, arrived: arrived, release: release}
			errs <- client.Call(gated, method, nil, nil)
		}
		for range tier.Cap() {
			go call()
		}
		synctest.Wait()
		if got := len(arrived); got != tier.Cap() {
			t.Fatalf("%d admitted calls reached dispatch, want %d", got, tier.Cap())
		}
		clock.Advance(slackconn.RateWindow)
		go call()
		synctest.Wait()
		if got := len(arrived); got != tier.Cap() || client.Counts()[method] != 0 {
			t.Fatalf("delayed dispatch admitted %d, counted %d; want %d still-unsent reservations", got, client.Counts()[method], tier.Cap())
		}
		releaseOnce.Do(func() { close(release) })
		synctest.Wait()
		if len(errs) != n {
			t.Fatalf("completed %d calls, want %d", len(errs), n)
		}
		for range n {
			if err := <-errs; err != nil {
				requireClientErrorSafe(t, err, token)
				t.Fatal(err)
			}
		}
	})
	mu.Lock()
	defer mu.Unlock()
	sort.Slice(observed, func(i, j int) bool { return observed[i].Before(observed[j]) })
	if len(observed) != n || len(rt.recorded()) != n+1 || client.Counts()[method] != n {
		t.Fatalf("observed %d, transported %d, counts %v; want %d method calls plus authentication", len(observed), len(rt.recorded()), client.Counts(), n)
	}
	if got := testkit.MaxInRollingWindow(observed, slackconn.RateWindow); got > tier.Cap() {
		t.Errorf("%d transport observations in one window after delayed concurrent dispatch; cap %d", got, tier.Cap())
	}
}

// Hold admitted calls before transport to make reservation contention
// deterministic. The extra client has local room throughout the shared wait.
func TestClient_SharedAuthConcurrentDispatchAndCancellation(t *testing.T) {
	t.Parallel()
	token := testkit.NewSlackBotToken(t)
	tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		clock := testkit.NewTestClock(time.Time{})
		clock.Advance(17*time.Second + time.Millisecond)
		window, err := slackconn.NewAuthWindow(clock)
		if err != nil {
			t.Fatal(err)
		}
		rt := &recordingTransport{}
		var mu sync.Mutex
		var times []time.Time
		clients := make([]*slackconn.Client, 3)
		for i := range clients {
			clients[i], err = slackconn.NewClient(slackconn.ClientConfig{
				TokenKey: testkit.SecretsTokenKey,
				Token:    func() (string, bool, error) { return token.Reveal(), true, nil },
				Clock:    clock, AuthWindow: window, Transport: rt,
				OnRequest: func(m string, at time.Time) {
					if m == slackconn.MethodAuthTest {
						mu.Lock()
						times = append(times, at)
						mu.Unlock()
					}
				},
			})
			if err != nil {
				requireClientErrorSafe(t, err, token)
				t.Fatal(err)
			}
		}
		clock.Advance(slackconn.RateWindow)
		arrived := make(chan struct{}, tier.Cap()+1)
		release := make(chan struct{})
		var once sync.Once
		defer once.Do(func() { close(release) })
		errs := make(chan error, tier.Cap()+1)
		for i := range tier.Cap() {
			go func() {
				_, err := clients[i%2].Authenticate(&dispatchContext{Context: ctx, arrived: arrived, release: release})
				errs <- err
			}()
		}
		synctest.Wait()
		if len(arrived) != tier.Cap() || len(rt.recorded()) != 0 {
			t.Fatalf("admitted %d, sent %d; want %d unsent reservations", len(arrived), len(rt.recorded()), tier.Cap())
		}
		clock.Advance(2 * slackconn.RateWindow)
		waitCtx, stop := context.WithCancel(ctx)
		defer stop()
		cancelled := make(chan error, 1)
		go func() { _, err := clients[2].Authenticate(waitCtx); cancelled <- err }()
		synctest.Wait()
		if len(cancelled) != 0 || clients[2].Counts()[slackconn.MethodAuthTest] != 0 {
			t.Fatal("shared reservations expired before transport")
		}
		// Cancellation and reopening happen before the waiter runs again.
		stop()
		once.Do(func() { close(release) })
		synctest.Wait()
		err = <-cancelled
		requireClientErrorSafe(t, err, token)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shared waiter = %v, want cancellation", err)
		}
		if len(errs) != tier.Cap() || clients[2].Counts()[slackconn.MethodAuthTest] != 0 {
			t.Fatal("cancelled waiter sent, or admitted calls did not finish")
		}
		for range tier.Cap() {
			if err := <-errs; err != nil {
				requireClientErrorSafe(t, err, token)
				t.Fatal(err)
			}
		}
		if _, err := clients[2].Authenticate(ctx); err != nil {
			requireClientErrorSafe(t, err, token)
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
		if len(times) != tier.Cap()+1 || len(rt.recorded()) != len(times) || clients[2].Counts()[slackconn.MethodAuthTest] != 1 {
			t.Fatalf("observed %d, transported %d, resumed client %v", len(times), len(rt.recorded()), clients[2].Counts())
		}
		if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() || !times[tier.Cap()].Equal(times[0].Add(slackconn.RateWindow)) {
			t.Fatalf("combined rolling maximum %d, final send %v; want cap %d and exact expiry %v", got, times[tier.Cap()], tier.Cap(), times[0].Add(slackconn.RateWindow))
		}
	})
}

func TestClient_SharedAuthReleasesLocksBeforeCallbacksAndHTTP(t *testing.T) {
	t.Parallel()
	for _, boundary := range []string{"request callback", "HTTP"} {
		t.Run(boundary, func(t *testing.T) {
			t.Parallel()
			token := testkit.NewSlackBotToken(t)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				clock := testkit.NewTestClock(time.Time{})
				window, err := slackconn.NewAuthWindow(clock)
				if err != nil {
					t.Fatal(err)
				}
				release := make(chan struct{})
				arrived := make(chan struct{}, 1)
				hold := func() {
					arrived <- struct{}{}
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
				rt := &recordingTransport{}
				cfg := slackconn.ClientConfig{TokenKey: testkit.SecretsTokenKey,
					Token: func() (string, bool, error) { return token.Reveal(), true, nil },
					Clock: clock, AuthWindow: window, Transport: rt}
				peer, err := slackconn.NewClient(cfg)
				if err != nil {
					requireClientErrorSafe(t, err, token)
					t.Fatal(err)
				}
				if boundary == "request callback" {
					cfg.OnRequest = func(string, time.Time) { hold() }
				} else {
					cfg.Transport = &hookTransport{next: rt, hook: func(string, url.Values) *http.Response { hold(); return nil }}
				}
				blocked, err := slackconn.NewClient(cfg)
				if err != nil {
					requireClientErrorSafe(t, err, token)
					t.Fatal(err)
				}
				clock.Advance(slackconn.RateWindow)
				done := make(chan error, 1)
				go func() { _, err := blocked.Authenticate(ctx); done <- err }()
				synctest.Wait()
				if len(arrived) != 1 {
					t.Fatal("auth caller never reached the held boundary")
				}
				progress := make(chan error, 1)
				go func() {
					_, err := peer.Authenticate(ctx)
					if err == nil {
						err = peer.Call(ctx, slackconn.MethodConversationsHistory, nil, nil)
					}
					progress <- err
				}()
				synctest.Wait()
				if len(progress) != 1 {
					cancel()
					close(release)
					t.Fatal("held authentication prevented eligible peer progress")
				}
				if err := <-progress; err != nil {
					requireClientErrorSafe(t, err, token)
					t.Fatal(err)
				}
				close(release)
				synctest.Wait()
				if err := <-done; err != nil {
					requireClientErrorSafe(t, err, token)
					t.Fatal(err)
				}
				if len(rt.recorded()) != 3 || blocked.Counts()[slackconn.MethodAuthTest] != 1 || !reflect.DeepEqual(peer.Counts(), map[string]int{slackconn.MethodAuthTest: 1, slackconn.MethodConversationsHistory: 1}) {
					t.Fatalf("transported %d; held counts %v, peer %v", len(rt.recorded()), blocked.Counts(), peer.Counts())
				}
			})
		})
	}
}

// requireClientRateLimit checks the public hold error, including its safe cause,
// before any diagnostic can render source-controlled values.
func requireClientRateLimit(t *testing.T, r *clientRig, err error, method string, wait time.Duration) {
	t.Helper()
	var ie *ingest.Error
	var api *slackconn.APIError
	errors.As(err, &ie)
	errors.As(err, &api)
	testkit.AssertNoSecrets(t, "rate-limit error and cause", []byte(fmt.Sprintf("%v %#v %#v", err, ie, api)), r.tokens...)
	if t.Failed() {
		t.FailNow()
	}
	if ie == nil || ie.Class != ingest.ClassRateLimited || ie.RetryAfter != wait || ie.Detail != method {
		t.Fatalf("rate-limit error = %#v; want %s, method %s, retry after %s", ie, ingest.ClassRateLimited, method, wait)
	}
	if api == nil || api.Method != method || api.Code != fakeslack.ErrRateLimited || api.NeededScope != "" {
		t.Fatalf("rate-limit cause = %#v; want only safe method and ratelimited metadata", api)
	}
}

func TestClient_RetryAfterReturnsAnIsolatedMethodHold(t *testing.T) {
	t.Parallel()
	const method = slackconn.MethodConversationsHistory
	if slackconn.DefaultRetryAfter != time.Minute {
		t.Fatal("unusable Retry-After must default to 60 seconds")
	}
	cases := []struct {
		name, header string
		missing      bool
		want         time.Duration
		startWait    time.Duration
	}{
		{name: "seconds", header: "30", want: 30 * time.Second},
		{name: "short creation", header: "30", want: 30 * time.Second, startWait: time.Millisecond},
		{name: "zero", header: "0"},
		{name: "trimmed seconds", header: " 2 ", want: 2 * time.Second},
		{name: "largest usable seconds", header: "9223372036", want: 9223372036 * time.Second},
		{name: "missing", missing: true, want: time.Minute},
		{name: "empty", want: time.Minute},
		{name: "malformed", header: "private-header-marker", want: time.Minute},
		{name: "negative", header: "-1", want: time.Minute},
		{name: "fractional", header: "0.5", want: time.Minute},
		{name: "duration overflow", header: "9223372037", want: time.Minute},
		{name: "integer overflow", header: "9223372036854775808", want: time.Minute},
	}
	for _, status := range []int{http.StatusTooManyRequests, http.StatusOK} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("HTTP %d/%s", status, tc.name), func(t *testing.T) {
				t.Parallel()
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				var cfg slackconn.ClientConfig
				var clock *clientSleepClock
				var reports []*ingest.Error
				hooked := map[string]int{}
				r := newClientRig(t, func(c *slackconn.ClientConfig) {
					clock = &clientSleepClock{TestClock: c.Clock.(*testkit.TestClock)}
					c.Clock = clock
					c.StartWait = tc.startWait
					c.OnRequest = func(m string, _ time.Time) { hooked[m]++ }
					c.OnRateLimited = func(e *ingest.Error) { reports = append(reports, e) }
					cfg = *c
				})
				cfg.TokenKey, cfg.OnRequest, cfg.OnRateLimited = "peer", nil, nil
				// Aliasing the same accepted token must not share a Reader's hold.
				peer, err := slackconn.NewClient(cfg)
				if err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
				r.authenticate(t)
				if _, err := peer.Authenticate(ctx); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
				r.client.TakeRequestCounts()
				clock.onSleep = func(context.Context, time.Duration) { t.Fatal("method hold slept instead of returning") }
				if !r.client.HoldUntil(method).IsZero() {
					t.Fatal("fresh method has a hold")
				}
				fault := fakeslack.TokenFault{Status: status, Error: fakeslack.ErrRateLimited, Needed: "private-body-marker"}
				if status == http.StatusTooManyRequests {
					fault.Error = "private-body-marker"
				}
				if !tc.missing {
					fault.RetryAfter = &tc.header
				}
				r.fake.TokenFaultNext(t, testkit.SecretsTokenKey, method, "", 1, fault)
				at := clock.Now()
				err = r.client.Call(ctx, method, methodParams(method), nil)
				requireClientRateLimit(t, r, err, method, tc.want)
				if len(reports) != 1 {
					t.Fatalf("notifications before return = %d, want 1", len(reports))
				}
				requireClientRateLimit(t, r, reports[0], method, tc.want)
				requests := methodRequests(r.fake, method)
				if !clock.Now().Equal(at) || len(requests) != 1 || requests[0].Status != status || requests[0].Error != fault.Error {
					t.Fatal("limit must return after exactly one fake response without advancing time")
				}
				wantBatch := []ingest.RequestCount{{Credential: testkit.SecretsTokenKey, Method: method, Minute: at.Truncate(time.Minute), Count: 1}}
				if got := r.client.TakeRequestCounts(); !reflect.DeepEqual(got, wantBatch) {
					t.Fatalf("limit accounting = %v, want %v", got, wantBatch)
				}
				if tc.want > 0 {
					clock.Advance(tc.want / 2)
					for _, channel := range []string{fakeslack.ChannelPublic, fakeslack.ChannelPrivate} {
						params := url.Values{fakeslack.ParamChannel: {channel}}
						requireClientRateLimit(t, r, r.client.Call(ctx, method, params, nil), method, tc.want-tc.want/2)
					}
					if got := r.client.HoldUntil(method); !got.Equal(at.Add(tc.want)) {
						t.Fatalf("hold deadline = %v, want %v", got, at.Add(tc.want))
					}
				}
				if r.fake.Count(method) != 1 || r.client.Counts()[method] != 1 || hooked[method] != 1 || len(r.client.TakeRequestCounts()) != 0 || len(reports) != 1 {
					t.Fatal("held calls sent, counted or notified")
				}
				if !peer.HoldUntil(method).IsZero() || !r.client.HoldUntil(slackconn.MethodUsersInfo).IsZero() {
					t.Fatal("hold escaped its Reader/method")
				}
				peerAt := clock.Now()
				if err := peer.Call(ctx, method, methodParams(method), nil); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatalf("eligible peer: %v", err)
				}
				if err := r.client.Call(ctx, slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatalf("other method: %v", err)
				}
				if !clock.Now().Equal(peerAt) || peer.Counts()[method] != 1 || r.fake.Count(slackconn.MethodUsersInfo) != 1 {
					t.Fatal("eligible traffic did not make immediate progress")
				}
				if tc.want > 0 {
					clock.Advance(tc.want - tc.want/2 - time.Nanosecond)
					requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, time.Nanosecond)
					clock.Advance(time.Nanosecond)
				}
				if !r.client.HoldUntil(method).IsZero() || len(reports) != 1 {
					t.Fatal("exact expiry must clear eligibility without a notification")
				}
				if err := r.client.Call(ctx, method, methodParams(method), nil); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatalf("explicit retry at expiry: %v", err)
				}
				requests = methodRequests(r.fake, method)
				wantCounts := map[string]int{slackconn.MethodAuthTest: 1, method: 2, slackconn.MethodUsersInfo: 1}
				testkit.AssertNoSecrets(t, "hold callbacks and accounting", []byte(fmt.Sprintf("%+v %v %v", reports, r.client.Counts(), hooked)), r.token)
				if t.Failed() {
					t.FailNow()
				}
				if len(requests) != 3 || !requests[1].At.Equal(peerAt) || !requests[2].At.Equal(at.Add(tc.want)) || requests[2].Error != "" ||
					!reflect.DeepEqual(r.client.Counts(), wantCounts) || !reflect.DeepEqual(hooked, wantCounts) || len(reports) != 1 {
					t.Fatalf("explicit retry/peer counts = %v, hooks %v, reports %d, requests %+v", r.client.Counts(), hooked, len(reports), requests)
				}
			})
		}
	}
}

// clientResponseGate pauses one real fake response after transport observation.
// Cancellation closes its body and releases the caller; it never fabricates an answer.
type clientResponseGate struct {
	method  string
	armed   atomic.Bool
	arrived chan struct{}
	release chan struct{}
}

func (g *clientResponseGate) RoundTrip(req *http.Request) (*http.Response, error) {
	hold := strings.HasSuffix(req.URL.Path, "/"+g.method) && g.armed.Swap(false)
	resp, err := http.DefaultTransport.RoundTrip(req)
	if !hold || err != nil {
		return resp, err
	}
	g.arrived <- struct{}{}
	select {
	case <-g.release:
		return resp, nil
	case <-req.Context().Done():
		_ = resp.Body.Close()
		return nil, req.Context().Err()
	}
}

func TestClient_RetryAfterConcurrentResponsesKeepTheLaterDeadline(t *testing.T) {
	t.Parallel()
	const method = slackconn.MethodConversationsHistory
	for _, lateSeconds := range []int{1, 60} {
		t.Run(fmt.Sprintf("late interval %ds", lateSeconds), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			gate := &clientResponseGate{method: method, arrived: make(chan struct{}, 1), release: make(chan struct{})}
			reports := make(chan *ingest.Error, 2)
			r := newClientRig(t, func(c *slackconn.ClientConfig) {
				c.Transport = gate
				c.OnRateLimited = func(e *ingest.Error) {
					select {
					case reports <- e:
					default:
						t.Error("unexpected extra rate-limit notification")
					}
				}
			})
			r.authenticate(t)
			at := r.clock.Now()
			r.fake.RateLimitNext(t, method, 1, lateSeconds)
			gate.armed.Store(true)
			done := make(chan error, 1)
			workers.Go(func() { done <- r.client.Call(ctx, method, methodParams(method), nil) })
			select {
			case <-gate.arrived:
			case <-ctx.Done():
				t.Fatal("pending rate-limit response did not reach its gate")
			}
			r.fake.RateLimitNext(t, method, 1, 30)
			requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, 30*time.Second)
			r.clock.Advance(5 * time.Second)
			close(gate.release)
			requireClientRateLimit(t, r, <-done, method, time.Duration(lateSeconds)*time.Second)
			workers.Wait()
			wantUntil := at.Add(max(30*time.Second, (5+time.Duration(lateSeconds))*time.Second))
			if !r.client.HoldUntil(method).Equal(wantUntil) || len(reports) != 2 {
				t.Fatalf("hold after late response = %v, reports %d; want %v and 2", r.client.HoldUntil(method), len(reports), wantUntil)
			}
			for _, wait := range []time.Duration{30 * time.Second, time.Duration(lateSeconds) * time.Second} {
				requireClientRateLimit(t, r, <-reports, method, wait)
			}
			requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, wantUntil.Sub(r.clock.Now()))
			if r.fake.Count(method) != 2 || r.client.Counts()[method] != 2 || len(reports) != 0 {
				t.Fatal("held retry changed sends, counts or observations")
			}
			r.clock.Advance(wantUntil.Sub(r.clock.Now()))
			if !r.client.HoldUntil(method).IsZero() || len(reports) != 0 {
				t.Fatal("expiry did not release the hold silently")
			}
			if err := r.client.Call(ctx, method, methodParams(method), nil); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal(err)
			}
			reqs := methodRequests(r.fake, method)
			if len(reqs) != 3 || !reqs[2].At.Equal(wantUntil) || r.client.Counts()[method] != 3 {
				t.Fatalf("retry after late response = %+v; want third send at %v", reqs, wantUntil)
			}
		})
	}
}

func TestClient_HoldDuringAdmissionIsRechecked(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"creation", "local cap", "shared cap"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			method := slackconn.MethodAuthTest
			if phase == "local cap" {
				method = slackconn.MethodConversationsHistory
			}
			gate := &clientResponseGate{method: method, arrived: make(chan struct{}, 1), release: make(chan struct{})}
			var cfg slackconn.ClientConfig
			var clock *clientSleepClock
			reports := make(chan *ingest.Error, 2)
			r := newClientRig(t, func(c *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: c.Clock.(*testkit.TestClock)}
				c.Clock, c.Transport = clock, gate
				var err error
				c.AuthWindow, err = slackconn.NewAuthWindow(clock)
				if err != nil {
					t.Fatal(err)
				}
				c.OnRateLimited = func(e *ingest.Error) {
					select {
					case reports <- e:
					default:
						t.Error("unexpected extra rate-limit notification")
					}
				}
				cfg = *c
			})
			cfg.TokenKey, cfg.Transport, cfg.OnRateLimited = "peer", nil, nil
			peer, err := slackconn.NewClient(cfg)
			if err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal(err)
			}
			tier, _ := slackconn.TierOf(method)
			done := make(chan error, 1)
			if phase != "creation" {
				r.authenticate(t)
				for i := 0; i < tier.Cap()-1; i++ {
					if phase == "shared cap" {
						// Initial auth already occupies one shared slot.
						if i == 0 {
							continue
						}
						_, err = peer.Authenticate(ctx)
					} else {
						err = r.client.Call(ctx, method, methodParams(method), nil)
					}
					if err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
				}
				r.fake.RateLimitNext(t, method, 1, int(2*slackconn.RateWindow/time.Second))
				gate.armed.Store(true)
				workers.Go(func() { done <- r.client.Call(ctx, method, methodParams(method), nil) })
				select {
				case <-gate.arrived:
				case <-ctx.Done():
					t.Fatal("last cap slot never reached the fake")
				}
			}
			before := r.client.Counts()[method]
			fakeBefore := r.fake.Count(method)
			waits := 0
			clock.onSleep = func(_ context.Context, d time.Duration) {
				waits++
				if waits != 1 || d != slackconn.RateWindow {
					t.Fatalf("admission waits %d, interval %s; want one original window wait", waits, d)
				}
				if phase == "creation" {
					if r.fake.Total() != 0 {
						t.Fatal("request escaped the creation gate")
					}
					clock.Advance(d)
					r.fake.RateLimitNext(t, method, 1, int(2*slackconn.RateWindow/time.Second))
					_, err := r.client.Authenticate(ctx)
					requireClientRateLimit(t, r, err, method, 2*slackconn.RateWindow)
					before++
					fakeBefore++
				} else {
					// The in-flight response establishes a hold while admission waits.
					close(gate.release)
					requireClientRateLimit(t, r, <-done, method, 2*slackconn.RateWindow)
					workers.Wait()
				}
			}
			if phase == "creation" {
				_, err = r.client.Authenticate(ctx)
			} else {
				err = r.client.Call(ctx, method, methodParams(method), nil)
			}
			requireClientRateLimit(t, r, err, method, 2*slackconn.RateWindow)
			if waits != 1 || len(reports) != 1 || r.client.Counts()[method] != before || r.fake.Count(method) != fakeBefore {
				t.Fatal("admission did not recheck the new hold before dispatch")
			}
			clock.onSleep = func(context.Context, time.Duration) { t.Fatal("held or eligible call unexpectedly slept") }
			clock.Advance(slackconn.RateWindow)
			// History expiry must not erase a longer hold.
			if phase == "creation" {
				_, err = r.client.Authenticate(ctx)
			} else {
				err = r.client.Call(ctx, method, methodParams(method), nil)
			}
			requireClientRateLimit(t, r, err, method, slackconn.RateWindow)
			if _, err := peer.Authenticate(ctx); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatalf("peer after shared history expiry: %v", err)
			}
			clock.Advance(slackconn.RateWindow)
			if phase == "creation" {
				_, err = r.client.Authenticate(ctx)
			} else {
				err = r.client.Call(ctx, method, methodParams(method), nil)
			}
			requireClientErrorSafe(t, err, r.tokens...)
			if err != nil || !r.client.HoldUntil(method).IsZero() || len(reports) != 1 || r.client.Counts()[method] != before+1 {
				t.Fatalf("explicit retry at expiry: %v, counts %v, reports %d", err, r.client.Counts(), len(reports))
			}
			requireClientRateLimit(t, r, <-reports, method, 2*slackconn.RateWindow)
		})
	}
}

func TestClient_HoldBeforeDispatchReleasesReservations(t *testing.T) {
	t.Parallel()
	for _, method := range []string{slackconn.MethodConversationsHistory, slackconn.MethodAuthTest} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			var cfg slackconn.ClientConfig
			var clock *clientSleepClock
			var observed atomic.Int64
			reports := make(chan *ingest.Error, 2)
			r := newClientRig(t, func(c *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: c.Clock.(*testkit.TestClock)}
				c.Clock = clock
				var err error
				c.AuthWindow, err = slackconn.NewAuthWindow(clock)
				if err != nil {
					t.Fatal(err)
				}
				c.OnRequest = func(string, time.Time) { observed.Add(1) }
				c.OnRateLimited = func(e *ingest.Error) {
					select {
					case reports <- e:
					default:
						t.Error("unexpected extra rate-limit notification")
					}
				}
				cfg = *c
			})
			cfg.TokenKey, cfg.OnRequest, cfg.OnRateLimited = "peer", nil, nil
			peer, err := slackconn.NewClient(cfg)
			if err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal(err)
			}
			r.authenticate(t)
			if _, err := peer.Authenticate(ctx); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal(err)
			}
			arrived := make(chan struct{}, 2)
			release := make(chan struct{})
			cancelCtx, stop := context.WithCancel(ctx)
			defer stop()
			held, cancelled := make(chan error, 1), make(chan error, 1)
			workers.Go(func() {
				held <- r.client.Call(&dispatchContext{Context: ctx, arrived: arrived, release: release}, method, methodParams(method), nil)
			})
			workers.Go(func() {
				cancelled <- r.client.Call(&dispatchContext{Context: cancelCtx, arrived: arrived, release: release}, method, methodParams(method), nil)
			})
			for range 2 {
				select {
				case <-arrived:
				case <-ctx.Done():
					t.Fatal("reserved request never reached dispatch")
				}
			}
			at := clock.Now()
			r.fake.RateLimitNext(t, method, 1, 1)
			requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, time.Second)
			before, fakeBefore := r.client.Counts(), r.fake.Total()
			observedBefore := observed.Load()
			r.client.TakeRequestCounts()
			stop()
			close(release)
			requireClientRateLimit(t, r, <-held, method, time.Second)
			err = <-cancelled
			workers.Wait()
			testkit.AssertNoSecrets(t, "cancelled reservation", []byte(fmt.Sprint(err)), r.token)
			if t.Failed() {
				t.FailNow()
			}
			if !errors.Is(err, context.Canceled) || ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
				t.Fatalf("cancelled reservation = %v, want source_unavailable cancellation", err)
			}
			// A fresh held refusal must also leave every capacity slot available.
			for range 2 {
				requireClientRateLimit(t, r, r.client.Call(ctx, method, methodParams(method), nil), method, time.Second)
			}
			if !reflect.DeepEqual(r.client.Counts(), before) || r.fake.Total() != fakeBefore || len(r.client.TakeRequestCounts()) != 0 || observed.Load() != observedBefore || len(reports) != 1 {
				t.Fatal("unsent held/cancelled reservations sent, counted or notified")
			}
			requireClientRateLimit(t, r, <-reports, method, time.Second)
			clock.onSleep = func(context.Context, time.Duration) { t.Fatal("unsent reservation leaked capacity") }
			tier, _ := slackconn.TierOf(method)
			room := tier.Cap() - 1 // The actual 429 consumed one local slot.
			if method == slackconn.MethodAuthTest {
				// Spend every remaining shared slot on a healthy peer while held.
				for n := tier.Cap() - r.fake.Count(method); n > 0; n-- {
					if _, err := peer.Authenticate(ctx); err != nil {
						requireClientErrorSafe(t, err, r.tokens...)
						t.Fatal(err)
					}
				}
				if !clock.Now().Equal(at) || r.fake.Count(method) != tier.Cap() {
					t.Fatal("held client's reservations reduced peer capacity")
				}
				clock.Advance(slackconn.RateWindow)
				room = tier.Cap()
			} else {
				clock.Advance(time.Second)
			}
			for range room {
				if err := r.client.Call(ctx, method, methodParams(method), nil); err != nil {
					requireClientErrorSafe(t, err, r.tokens...)
					t.Fatal(err)
				}
			}
			if r.client.Counts()[method] != before[method]+room {
				t.Fatal("released reservations changed subsequent local capacity")
			}
			var times []time.Time
			for _, req := range methodRequests(r.fake, method) {
				times = append(times, req.At)
			}
			if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got != tier.Cap() {
				t.Fatalf("rolling maximum = %d, want binding cap %d", got, tier.Cap())
			}
		})
	}
}

func TestClient_HoldExpiryPreservesThePromotionDeadline(t *testing.T) {
	t.Parallel()
	for _, wait := range []time.Duration{0, time.Millisecond} {
		t.Run(wait.String(), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			const first, promoted = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther
			const method = slackconn.MethodConversationsHistory
			s := loadSlack(t, testkit.SlackOptions{Readers: []testkit.SlackReaderOptions{{Key: first}, {Key: promoted}},
				Client: func(cfg *slackconn.ClientConfig) { cfg.StartWait = wait },
			})
			tokens := []testkit.TestSecret{s.ReaderTokens[first], s.ReaderTokens[promoted]}
			if err := s.Connector.StartCycle(ctx); err != nil {
				requireClientErrorSafe(t, err, tokens...)
				t.Fatal("initial authentication failed")
			}
			client := s.Connector.ReaderClient(promoted)
			r := &clientRig{clock: s.Clock, fake: s.Fake, token: s.ReaderTokens[promoted], tokens: tokens, client: client}
			// Call the accepted duplicate's client directly to establish a method
			// hold; promotion itself still goes through the real lifecycle boundary.
			header := "1"
			s.Fake.TokenFaultNext(t, promoted, method, "", 1, fakeslack.TokenFault{Status: http.StatusTooManyRequests, Error: fakeslack.ErrRateLimited, RetryAfter: &header})
			at := s.Clock.Now()
			requireClientRateLimit(t, r, client.Call(ctx, method, methodParams(method), nil), method, time.Second)
			s.Fake.RevokeNamedToken(t, first)
			_, err := s.Connector.Conversations(ctx)
			requireClientErrorSafe(t, err, r.tokens...)
			if ingest.ClassOf(err) != ingest.ClassAuth {
				t.Fatal("first Reader did not fail before promotion")
			}
			if err := s.Connector.Reauthenticate(ctx); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal("duplicate promotion failed")
			}
			if client != s.Connector.ReaderClient(promoted) || !s.Clock.Now().Equal(at) {
				t.Fatal("promotion replaced the client or advanced time")
			}
			if !client.HoldUntil(method).Equal(at.Add(time.Second)) {
				t.Fatal("promotion erased the existing method hold")
			}
			before := s.Fake.Total()
			requireClientRateLimit(t, r, client.Call(ctx, method, methodParams(method), nil), method, time.Second)
			if s.Fake.Total() != before || !s.Clock.Now().Equal(at) || client.Counts()[method] != 1 {
				t.Fatal("held promoted client sent, counted or waited")
			}
			s.Clock.Advance(time.Second)
			if !client.HoldUntil(method).IsZero() {
				t.Fatal("method hold did not expire")
			}
			if err := client.Call(ctx, method, methodParams(method), nil); err != nil {
				requireClientErrorSafe(t, err, r.tokens...)
				t.Fatal("explicit retry after promotion failed")
			}
			requests := s.Fake.Requests()[before:]
			if len(requests) != 1 || requests[0].TokenName != promoted || requests[0].Method != method ||
				!requests[0].At.Equal(at.Add(slackconn.RateWindow)) || client.Counts()[method] != 2 {
				t.Fatal("hold expiry bypassed the full promotion window or reset request counts")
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

func TestClient_FailedAttemptsConsumeTheCap(t *testing.T) {
	t.Parallel()
	const method = slackconn.MethodConversationsHistory
	for _, outcome := range []string{"transport failure", "undecodable answer", "HTTP 503", "Slack error"} {
		t.Run(outcome, func(t *testing.T) {
			t.Parallel()
			var observed []time.Time
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
				switch outcome {
				case "transport failure", "undecodable answer":
					cfg.Transport = faultTransport{method: method, fail: outcome == "transport failure"}
				}
				cfg.OnRequest = func(m string, at time.Time) {
					if m == method {
						observed = append(observed, at)
					}
				}
			})
			r.authenticate(t)
			r.clock.Advance(slackconn.RateWindow / 3)
			start := r.clock.Now()
			tier, _ := slackconn.TierOf(method)
			wantClass := ingest.ClassSourceUnavailable
			switch outcome {
			case "HTTP 503":
				r.fake.FailNext(t, method, tier.Cap()+1, http.StatusServiceUnavailable)
			case "Slack error":
				r.fake.SetConversationError(t, method, fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)
				wantClass = ingest.ClassConversationUnavailable
			case "undecodable answer":
				wantClass = ingest.ClassMalformedSource
			}
			for range tier.Cap() + 1 {
				err := r.client.Call(t.Context(), method, methodParams(method), nil)
				requireClientErrorSafe(t, err, r.tokens...)
				if ingest.ClassOf(err) != wantClass {
					t.Fatalf("faulted call = %v; want %s", err, wantClass)
				}
			}
			if len(observed) != tier.Cap()+1 || r.client.Counts()[method] != len(observed) {
				t.Fatalf("observed %d, counted %d; want %d failed attempts", len(observed), r.client.Counts()[method], tier.Cap()+1)
			}
			for i, at := range observed {
				wantAt := start.Add(time.Duration(i/tier.Cap()) * slackconn.RateWindow)
				if !at.Equal(wantAt) {
					t.Errorf("failed attempt %d at %v; want %v", i, at, wantAt)
				}
			}
		})
	}
}

func TestClient_RetryAfterKeepsHistoryAndRetriesConsumeTheCap(t *testing.T) {
	t.Parallel()
	const method = slackconn.MethodConversationsHistory
	var r *clientRig
	var reports []*ingest.Error
	var otherErr error
	r = newClientRig(t, func(cfg *slackconn.ClientConfig) {
		cfg.OnRateLimited = func(e *ingest.Error) {
			reports = append(reports, e)
			if len(reports) == 1 {
				otherErr = r.client.Call(t.Context(), slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil)
			}
		}
	})
	r.authenticate(t)
	r.clock.Advance(slackconn.RateWindow / 3)
	start := r.clock.Now()
	tier, _ := slackconn.TierOf(method)
	for range tier.Cap() - 1 {
		if err := r.client.Call(t.Context(), method, methodParams(method), nil); err != nil {
			requireClientErrorSafe(t, err, r.tokens...)
			t.Fatal(err)
		}
	}
	r.fake.RateLimitNext(t, method, 2, 1)
	for range 2 {
		requireClientRateLimit(t, r, r.client.Call(t.Context(), method, methodParams(method), nil), method, time.Second)
		r.clock.Advance(time.Second)
	}
	if err := r.client.Call(t.Context(), method, methodParams(method), nil); err != nil {
		requireClientErrorSafe(t, err, r.tokens...)
		t.Fatalf("explicit retry after two 429s: %v", err)
	}
	requireClientErrorSafe(t, otherErr, r.tokens...)
	if otherErr != nil {
		t.Fatalf("unrelated method during hold: %v", otherErr)
	}
	if len(reports) != 2 {
		t.Fatalf("rate-limit reports = %d, want 2", len(reports))
	}
	for _, report := range reports {
		requireClientErrorSafe(t, report, r.tokens...)
		if report.Class != ingest.ClassRateLimited || report.RetryAfter != time.Second {
			t.Errorf("rate-limit report = %+v; want rate_limited with 1s hold", report)
		}
	}
	reqs := methodRequests(r.fake, method)
	if len(reqs) != tier.Cap()+2 || r.client.Counts()[method] != len(reqs) {
		t.Fatalf("received %d, counted %d; want %d including both 429s", len(reqs), r.client.Counts()[method], tier.Cap()+2)
	}
	var times []time.Time
	for _, req := range reqs {
		times = append(times, req.At)
	}
	if got := testkit.MaxInRollingWindow(times, slackconn.RateWindow); got > tier.Cap() {
		t.Errorf("%d attempts in one window including retries; cap %d", got, tier.Cap())
	}
	if reqs[tier.Cap()-1].Status != http.StatusTooManyRequests || reqs[tier.Cap()].Status != http.StatusTooManyRequests ||
		!reqs[tier.Cap()].At.Equal(start.Add(slackconn.RateWindow)) ||
		!reqs[tier.Cap()+1].At.Equal(start.Add(slackconn.RateWindow+time.Second)) || reqs[tier.Cap()+1].Error != "" {
		t.Errorf("429s/retry = %+v; want the full cap to survive the first hold, then the second hold honored", reqs[tier.Cap()-1:])
	}
	if users := methodRequests(r.fake, slackconn.MethodUsersInfo); len(users) != 1 || !users[0].At.Equal(start) {
		t.Errorf("unrelated method = %+v; want one request immediately during the hold", users)
	}
}

func TestClient_ErrorsMapToTheirClass(t *testing.T) {
	t.Parallel()
	// The documented mapping, written out independently of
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
		method string
		inject func(t *testing.T, r *clientRig)
		adjust func(*slackconn.ClientConfig)
		want   ingest.ErrorClass
	}
	const method = slackconn.MethodConversationsHistory
	var cases []errCase
	for code, class := range codes {
		methods := []string{method}
		if code == "ekm_access_denied" || code == "team_access_not_granted" {
			methods = []string{slackconn.MethodAuthTest, slackconn.MethodUsersConversations, method,
				slackconn.MethodConversationsReplies, slackconn.MethodConversationsMembers, slackconn.MethodUsersInfo, slackconn.MethodBotsInfo}
		}
		for _, m := range methods {
			want := class
			if (code == "ekm_access_denied" || code == "team_access_not_granted") && m != slackconn.MethodAuthTest && m != slackconn.MethodUsersConversations {
				want = ingest.ClassConversationUnavailable
			}
			cases = append(cases, errCase{name: "code " + code + "/" + m, method: m, want: want, inject: func(t *testing.T, r *clientRig) {
				r.fake.TokenFaultNext(t, testkit.SecretsTokenKey, m, "", 1, fakeslack.TokenFault{Error: code})
			}})
		}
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
			m := tc.method
			if m == "" {
				m = method
			}
			err := r.client.Call(t.Context(), m, methodParams(m), nil)
			testkit.AssertNoSecrets(t, "the error text", []byte(fmt.Sprint(err)), r.token)
			if t.Failed() {
				t.FailNow()
			}
			var ie *ingest.Error
			if !errors.As(err, &ie) || ie.Class != tc.want {
				t.Fatalf("%s error = %v; want an *ingest.Error of class %q", m, err, tc.want)
			}
			if tc.want != ingest.ClassAuth {
				if !r.client.Authenticated() {
					t.Errorf("a %s answer dropped the token; want it kept", tc.want)
				}
				if tc.want == ingest.ClassConversationUnavailable {
					// Prove the accepted token still authorizes a subsequent lookup.
					before := r.fake.Count(slackconn.MethodUsersInfo)
					err := r.client.Call(t.Context(), slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil)
					requireClientErrorSafe(t, err, r.tokens...)
					if err != nil || r.fake.Count(slackconn.MethodUsersInfo) != before+1 {
						t.Fatalf("subject-level refusal prevented a later lookup: %v", err)
					}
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
			testkit.AssertNoSecrets(t, "the unauthenticated call error", []byte(fmt.Sprint(err)), r.token)
			if t.Failed() {
				t.FailNow()
			}
			if ingest.ClassOf(err) != ingest.ClassAuth || r.fake.Total() != before {
				t.Errorf("call after the auth answer: err %v, %d requests sent; want auth and nothing sent", err, r.fake.Total()-before)
			}
		})
	}
}

func TestClient_UntrustedErrorFieldsAreRedacted(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"provider error", "Slack error", "needed scope"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			malicious := testkit.NewSlackBotToken(t)
			r := newClientRig(t, func(c *slackconn.ClientConfig) {
				if field == "provider error" {
					c.Token = func() (string, bool, error) { return "", false, errors.New(malicious.Reveal()) }
				}
			})
			var err error
			wantClass := ingest.ClassAuth
			if field == "provider error" {
				_, err = r.client.Authenticate(t.Context())
				if r.fake.Total() != 0 || len(r.client.Counts()) != 0 {
					t.Fatal("failed provider sent or counted a request")
				}
			} else {
				r.authenticate(t)
				fault := fakeslack.TokenFault{Error: "missing_scope", Needed: malicious.Reveal()}
				if field == "Slack error" {
					fault = fakeslack.TokenFault{Error: malicious.Reveal()}
					wantClass = ingest.ClassInternal
				}
				r.fake.SetTokenFault(t, testkit.SecretsTokenKey, slackconn.MethodUsersInfo, "", fault)
				err = r.client.Call(t.Context(), slackconn.MethodUsersInfo, methodParams(slackconn.MethodUsersInfo), nil)
			}
			for _, value := range []any{err, r.client, r.client.Counts(), r.client.TakeRequestCounts()} {
				testkit.AssertNoSecrets(t, "client error and accounting", []byte(fmt.Sprintf("%+v", value)), r.token, malicious)
				if t.Failed() {
					t.FailNow()
				}
			}
			if ingest.ClassOf(err) != wantClass {
				t.Fatalf("error class %s, want %s", ingest.ClassOf(err), wantClass)
			}
			var api *slackconn.APIError
			if field == "needed scope" && (!errors.As(err, &api) || api.NeededScope != "unrecognized") {
				t.Fatal("unsafe needed scope was not replaced")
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
	r.fake.RateLimitNext(t, slackconn.MethodConversationsHistory, 2, 1)
	r.fake.FailNext(t, slackconn.MethodUsersInfo, 1, http.StatusBadGateway)
	r.fake.SetConversationError(t, slackconn.MethodConversationsMembers, fakeslack.ChannelPublic, fakeslack.ErrNotInChannel)

	for range 2 {
		requireClientRateLimit(t, r, r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil), slackconn.MethodConversationsHistory, time.Second)
		r.clock.Advance(time.Second)
	}
	if err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
		requireClientErrorSafe(t, err, r.tokens...)
		t.Fatalf("history after explicit retries: %v", err)
	}
	userParams := methodParams(slackconn.MethodUsersInfo)
	err := r.client.Call(ctx, slackconn.MethodUsersInfo, userParams, nil)
	requireClientErrorSafe(t, err, r.tokens...)
	if ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
		t.Fatalf("users.info on a 502 = %v; want source_unavailable", err)
	}
	if err := r.client.Call(ctx, slackconn.MethodUsersInfo, userParams, nil); err != nil {
		requireClientErrorSafe(t, err, r.tokens...)
		t.Fatalf("users.info: %v", err)
	}
	membersParams := methodParams(slackconn.MethodConversationsMembers)
	err = r.client.Call(ctx, slackconn.MethodConversationsMembers, membersParams, nil)
	requireClientErrorSafe(t, err, r.tokens...)
	if ingest.ClassOf(err) != ingest.ClassConversationUnavailable {
		t.Fatalf("conversations.members on not_in_channel = %v; want conversation_unavailable", err)
	}
	if err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
		requireClientErrorSafe(t, err, r.tokens...)
		t.Fatalf("conversations.history: %v", err)
	}

	want := map[string]int{
		slackconn.MethodAuthTest:             1,
		slackconn.MethodConversationsHistory: 4,
		slackconn.MethodUsersInfo:            2,
		slackconn.MethodConversationsMembers: 1,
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

// This is a source-policy guard: rates belong in the tier table, not in a
// second rate declaration/table or a pacing argument. Other numbers (page
// sizes, response sizes, HTTP statuses and timeouts) are deliberately legal.
func TestClient_RatesComeOnlyFromTheTierTable(t *testing.T) {
	t.Parallel()
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(info os.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	methodKey := func(expr ast.Expr) bool {
		switch expr := expr.(type) {
		case *ast.Ident:
			return strings.HasPrefix(expr.Name, "Method")
		case *ast.BasicLit:
			if expr.Kind == token.STRING {
				value, err := strconv.Unquote(expr.Value)
				for _, method := range slackconn.Methods() {
					if err == nil && value == method {
						return true
					}
				}
			}
		}
		return false
	}
	rateName := func(name string) bool {
		for _, word := range strings.Split(name, "_") {
			switch strings.ToLower(word) {
			case "floor", "floors", "cap", "caps", "rate", "rates", "perminute":
				return true
			}
		}
		return strings.Contains(name, "Floor") || strings.Contains(name, "Rate") ||
			strings.HasPrefix(name, "rate") || strings.HasSuffix(name, "Cap") ||
			strings.HasSuffix(name, "Caps") || strings.Contains(name, "PerMinute")
	}
	hasNumber := func(node ast.Node) bool {
		found := false
		ast.Inspect(node, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && (lit.Kind == token.INT || lit.Kind == token.FLOAT) {
				found = true
			}
			return !found
		})
		return found
	}
	for name, file := range pkgs["slackconn"].Files {
		ast.Inspect(file, func(node ast.Node) bool {
			bad := false
			switch n := node.(type) {
			case *ast.ValueSpec:
				if name == "tiers.go" && len(n.Names) == 1 && n.Names[0].Name == "tiers" {
					return false // The single rate table.
				}
				for _, id := range n.Names {
					for _, value := range n.Values {
						bad = bad || rateName(id.Name) && hasNumber(value)
					}
				}
			case *ast.AssignStmt:
				for _, left := range n.Lhs {
					id, ok := left.(*ast.Ident)
					if ok && rateName(id.Name) {
						for _, right := range n.Rhs {
							bad = bad || hasNumber(right)
						}
					}
				}
			case *ast.FuncDecl:
				if name == "tiers.go" && n.Name.Name == "Cap" && n.Recv != nil {
					return false // The sole floor-to-cap derivation.
				}
				bad = rateName(n.Name.Name) && n.Body != nil && hasNumber(n.Body)
			case *ast.SelectorExpr:
				bad = n.Sel.Name == "Floor" && name != "tiers.go"
			case *ast.KeyValueExpr:
				id, _ := n.Key.(*ast.Ident)
				bad = (methodKey(n.Key) || id != nil && id.Name == "Floor") && hasNumber(n.Value)
			case *ast.CompositeLit:
				id, _ := n.Type.(*ast.Ident)
				bad = id != nil && id.Name == "Tier" && hasNumber(n)
			case *ast.CallExpr:
				if sel, ok := n.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "wait" {
					// A replacement constant/table or literal cannot substitute
					// for the accessor at the send boundary.
					bad = true
					if len(n.Args) == 3 {
						if call, ok := n.Args[2].(*ast.CallExpr); ok && len(call.Args) == 0 {
							if accessor, ok := call.Fun.(*ast.SelectorExpr); ok && accessor.Sel.Name == "Cap" {
								bad = false
							}
						}
					}
				}
			}
			if bad {
				t.Errorf("%s: independent rate or pacing limit; derive from tiers and Tier.Cap()", fset.Position(node.Pos()))
				return false
			}
			return true
		})
	}
}
