package slackconn_test

// Scope: the Web API client against the fake Slack Web API on the test
// clock (pacing, Retry-After and request counting; error
// classes). Each test drives a slackconn.Client directly:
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
//   - creation: no request or count before creation plus RateWindow,
//     elapsed time counts, reauthentication does not restart the wait,
//     and cancelled waits send nothing;
//   - rate policy: executable package sources derive rates only from
//     the tier table, without duplicate rate declarations or pacing limits;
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
		t.Fatalf("slackconn.NewClient with no BaseURL: %v", err)
	}
	if _, err := c.Authenticate(ctx); err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if err := c.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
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
	for _, method := range slackconn.Methods() {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			tier, _ := slackconn.TierOf(method)
			r := newClientRig(t, nil)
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
func sharedClientRig(t *testing.T, n int, distinctTokens bool) (*clientRig, []*slackconn.Client, *clientSleepClock) {
	t.Helper()
	var cfg slackconn.ClientConfig
	var clock *clientSleepClock
	r := newClientRig(t, func(c *slackconn.ClientConfig) {
		clock = &clientSleepClock{TestClock: c.Clock.(*testkit.TestClock)}
		clock.Advance(17*time.Second + time.Millisecond)
		c.Clock = clock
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
			r.fake.AcceptBotToken(t, fakeslack.Token{Value: token.Reveal(), Name: fmt.Sprintf("reader-%d", i), TeamID: fakeslack.TeamID, UserID: fakeslack.UserBot})
			cfg.Token = func() (string, bool, error) { return token.Reveal(), true, nil }
		}
		cfg.TokenKey = fmt.Sprintf("reader-%d", i)
		c, err := slackconn.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
	}
	return r, clients, clock
}

func TestClient_SharedAuthCountsEveryEntryPointAndOutcome(t *testing.T) {
	t.Parallel()
	for _, distinct := range []bool{false, true} {
		t.Run(fmt.Sprintf("distinct tokens=%t", distinct), func(t *testing.T) {
			t.Parallel()
			r, clients, clock := sharedClientRig(t, 3, distinct)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			wantCounts := make([]int, len(clients))
			for i, c := range clients {
				if _, err := c.Authenticate(ctx); err != nil {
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
					wantCounts[i%len(clients)]++ // The retry is another attempt.
				}
				var err error
				if i%2 == 0 || !c.Authenticated() {
					_, err = c.Authenticate(ctx)
				} else {
					err = c.Call(ctx, slackconn.MethodAuthTest, nil, nil)
				}
				if i == 0 {
					if ingest.ClassOf(err) != ingest.ClassSourceUnavailable {
						t.Fatalf("failed authentication = %v; want source_unavailable", err)
					}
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
	for _, phase := range []string{"creation", "Retry-After", "full window", "cancel at reopening"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			r, clients, clock := sharedClientRig(t, 2, false)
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
					t.Fatal(err)
				}
			}
			tier, _ := slackconn.TierOf(slackconn.MethodAuthTest)
			full := phase == "full window" || phase == "cancel at reopening"
			if full {
				for range tier.Cap() {
					if _, err := peer.Authenticate(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			if phase == "Retry-After" {
				r.fake.RateLimitNext(t, slackconn.MethodAuthTest, 1, int((2*slackconn.RateWindow)/time.Second))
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
					// The sent 429 takes one slot; the waiting retry takes none.
					room = tier.Cap()
					if phase == "Retry-After" {
						room--
					}
					if _, err := peer.Authenticate(ctx); err != nil {
						t.Fatal(err)
					}
					room--
				}
				if err := peer.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
					t.Fatalf("non-auth while auth waits: %v", err)
				}
				// The non-auth send must leave all remaining auth room intact.
				for range room {
					if _, err := peer.Authenticate(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if phase == "cancel at reopening" {
					clock.Advance(slackconn.RateWindow)
				}
				stop()
			}
			_, err := blocked.Authenticate(waitCtx)
			if !errors.Is(err, context.Canceled) || waits != 1 {
				t.Fatalf("cancelled auth = %v, sleeps %d; want cancellation after one wait", err, waits)
			}
			wantBlocked := 0
			if phase == "Retry-After" {
				wantBlocked = 1
			}
			if r.fake.Count(slackconn.MethodAuthTest) != tier.Cap() || blocked.Counts()[slackconn.MethodAuthTest] != wantBlocked {
				t.Fatalf("sent %d auth attempts, blocked client %d; want %d and %d", r.fake.Count(slackconn.MethodAuthTest), blocked.Counts()[slackconn.MethodAuthTest], tier.Cap(), wantBlocked)
			}
			clock.onSleep = nil
			clock.Advance(at.Add(slackconn.RateWindow).Sub(clock.Now()))
			if phase == "Retry-After" {
				// Expiring shared history must not erase the client's longer hold.
				retryCtx, stopRetry := context.WithCancel(ctx)
				defer stopRetry()
				clock.onSleep = func(_ context.Context, d time.Duration) {
					if d != slackconn.RateWindow {
						t.Errorf("remaining hold = %s, want %s", d, slackconn.RateWindow)
					}
					stopRetry()
				}
				_, err = blocked.Authenticate(retryCtx)
				if !errors.Is(err, context.Canceled) || blocked.Counts()[slackconn.MethodAuthTest] != 1 {
					t.Fatalf("reauthentication lost its hold: %v, counts %v", err, blocked.Counts())
				}
				clock.onSleep = nil
				clock.Advance(slackconn.RateWindow)
			}
			// Neither a cancelled wait nor a held retry leaves a reservation in
			// either window: this client can use the entire next window.
			next := clock.Now()
			clock.onSleep = func(context.Context, time.Duration) { t.Fatal("cancelled wait consumed capacity") }
			for range tier.Cap() {
				if _, err := blocked.Authenticate(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if !clock.Now().Equal(next) || r.fake.Count(slackconn.MethodAuthTest) != 2*tier.Cap() || blocked.Counts()[slackconn.MethodAuthTest] != wantBlocked+tier.Cap() {
				t.Fatal("cancelled admission changed subsequent capacity or accounting")
			}
		})
	}
}

func TestClient_CreationDeadlineIncludesElapsedTime(t *testing.T) {
	t.Parallel()
	for _, elapsed := range []time.Duration{0, slackconn.RateWindow / 3, slackconn.RateWindow, 2 * slackconn.RateWindow} {
		t.Run(elapsed.String(), func(t *testing.T) {
			t.Parallel()
			var clock *clientSleepClock
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: cfg.Clock.(*testkit.TestClock)}
				clock.Advance(17*time.Second + time.Millisecond)
				cfg.Clock = clock
			})
			created := clock.Now()
			deadline := created.Add(slackconn.RateWindow)
			if r.fake.Total() != 0 || len(r.client.Counts()) != 0 {
				t.Fatal("construction sent or counted a request")
			}
			clock.Advance(elapsed)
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
			wantAt := created.Add(max(elapsed, slackconn.RateWindow))
			if got := methodRequests(r.fake, slackconn.MethodAuthTest); len(got) != 1 || !got[0].At.Equal(wantAt) {
				t.Fatalf("first authentication = %+v; want one send at %v", got, wantAt)
			}
			if err := r.client.Call(t.Context(), slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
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
	for _, phase := range []string{"creation", "full window", "Retry-After"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var clock *clientSleepClock
			r := newClientRig(t, func(cfg *slackconn.ClientConfig) {
				clock = &clientSleepClock{TestClock: cfg.Clock.(*testkit.TestClock)}
				cfg.Clock = clock
			})
			const method = slackconn.MethodConversationsHistory
			if phase != "creation" {
				r.authenticate(t)
			}
			if phase == "full window" {
				tier, _ := slackconn.TierOf(method)
				for range tier.Cap() {
					if err := r.client.Call(ctx, method, methodParams(method), nil); err != nil {
						t.Fatal(err)
					}
				}
			}
			before := r.client.Counts()
			fakeBefore := r.fake.Total()
			at := clock.Now()
			clock.onSleep = func(context.Context, time.Duration) { cancel() }
			if phase == "Retry-After" {
				r.fake.RateLimitNext(t, method, 1, 30)
				before[method]++ // The 429 reaches transport; its cancelled retry does not.
				fakeBefore++
			}
			var err error
			if phase == "creation" {
				_, err = r.client.Authenticate(ctx)
			} else {
				err = r.client.Call(ctx, method, methodParams(method), nil)
			}
			wantClass := ingest.ClassSourceUnavailable
			if phase == "Retry-After" {
				wantClass = ingest.ClassRateLimited
				var limited *ingest.Error
				if !errors.As(err, &limited) || limited.RetryAfter != 30*time.Second {
					t.Errorf("cancelled hold = %v; want remaining RetryAfter 30s", err)
				}
			}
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
			t.Fatal(err)
		}
		if _, err := client.Authenticate(ctx); err != nil {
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
		if err := <-cancelled; !errors.Is(err, context.Canceled) {
			t.Fatalf("shared waiter = %v, want cancellation", err)
		}
		if len(errs) != tier.Cap() || clients[2].Counts()[slackconn.MethodAuthTest] != 0 {
			t.Fatal("cancelled waiter sent, or admitted calls did not finish")
		}
		for range tier.Cap() {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		if _, err := clients[2].Authenticate(ctx); err != nil {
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
					t.Fatal(err)
				}
				if boundary == "request callback" {
					cfg.OnRequest = func(string, time.Time) { hold() }
				} else {
					cfg.Transport = &hookTransport{next: rt, hook: func(string, url.Values) *http.Response { hold(); return nil }}
				}
				blocked, err := slackconn.NewClient(cfg)
				if err != nil {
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
					t.Fatal(err)
				}
				close(release)
				synctest.Wait()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if len(rt.recorded()) != 3 || blocked.Counts()[slackconn.MethodAuthTest] != 1 || !reflect.DeepEqual(peer.Counts(), map[string]int{slackconn.MethodAuthTest: 1, slackconn.MethodConversationsHistory: 1}) {
					t.Fatalf("transported %d; held counts %v, peer %v", len(rt.recorded()), blocked.Counts(), peer.Counts())
				}
			})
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
						err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil)
						hookErrs = append(hookErrs, err)
					})
				}
			})
			r.authenticate(t)
			r.fake.RateLimitNext(t, slackconn.MethodConversationsHistory, 1, headerSeconds)

			err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil)
			if err != nil {
				t.Fatalf("history after a 429 = %v; want it retried and answered", err)
			}
			for i, err := range hookErrs {
				if err != nil {
					t.Errorf("call %d made while the hold was in force: %v", i, err)
				}
			}
			if len(reported) != 1 || reported[0].Class != ingest.ClassRateLimited || reported[0].RetryAfter != tc.wantHold {
				t.Fatalf("OnRateLimited reports = %+v; want one rate_limited with RetryAfter %s", reported, tc.wantHold)
			}

			requests := methodRequests(r.fake, slackconn.MethodConversationsHistory)
			if len(requests) != 3 || requests[0].Status != http.StatusTooManyRequests {
				t.Fatalf("conversations.history requests = %+v; want the 429, the held call and the retry", requests)
			}
			limitedAt := requests[0].At
			for _, q := range requests[1:] {
				if q.At.Before(limitedAt.Add(tc.wantHold)) {
					t.Errorf("conversations.history (channel %s) reached the fake %s after the 429; want no request before %s", q.Channel, q.At.Sub(limitedAt), tc.wantHold)
				}
				if q.Status != http.StatusOK || q.Error != "" {
					t.Errorf("conversations.history after the hold answered %d %q; want ok", q.Status, q.Error)
				}
			}
			if last := requests[len(requests)-1]; last.Channel != fakeslack.ChannelPublic {
				t.Errorf("last conversations.history named %s; want the limited call's retry (%s)", last.Channel, fakeslack.ChannelPublic)
			}
			users := methodRequests(r.fake, slackconn.MethodUsersInfo)
			if len(users) != 1 || !users[0].At.Before(limitedAt.Add(tc.wantHold)) {
				t.Errorf("users.info requests = %+v; want one sent during the conversations.history hold (before %s)", users, limitedAt.Add(tc.wantHold))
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
				if err := r.client.Call(t.Context(), method, methodParams(method), nil); ingest.ClassOf(err) != wantClass {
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
			t.Fatal(err)
		}
	}
	r.fake.RateLimitNext(t, method, 2, 1)
	if err := r.client.Call(t.Context(), method, methodParams(method), nil); err != nil {
		t.Fatalf("call through two 429s: %v", err)
	}
	if otherErr != nil {
		t.Fatalf("unrelated method during hold: %v", otherErr)
	}
	if len(reports) != 2 {
		t.Fatalf("rate-limit reports = %d, want 2", len(reports))
	}
	for _, report := range reports {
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
		inject func(t *testing.T, r *clientRig)
		adjust func(*slackconn.ClientConfig)
		want   ingest.ErrorClass
	}
	const method = slackconn.MethodConversationsHistory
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
			err := r.client.Call(t.Context(), method, methodParams(method), nil)
			testkit.AssertNoSecrets(t, "the error text", []byte(fmt.Sprint(err)), r.token)
			if t.Failed() {
				t.FailNow()
			}
			var ie *ingest.Error
			if !errors.As(err, &ie) || ie.Class != tc.want {
				t.Fatalf("history error = %v; want an *ingest.Error of class %q", err, tc.want)
			}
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

	if err := r.client.Call(ctx, slackconn.MethodConversationsHistory, methodParams(slackconn.MethodConversationsHistory), nil); err != nil {
		t.Fatalf("history through two 429s: %v", err)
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
