package slackconn_test

// Scope: access (SR-5.1) and polling only (SR-5.2), through the testkit
// Slack harness (Options.Slack): the connector runs in-process cycles
// against the fake Slack Web API, reading its token from a test-owned
// secrets file under the instance's token_key.
//
//   - a run-time `xoxp-` token is accepted: auth.test is the first
//     request and the recorded owner is the fake's;
//   - a wrong-shape value (`xoxb-`, `xapp-`, empty, whitespace-only) and
//     a missing key fail the cycle as auth before any request reaches
//     the fake, naming the token key and never the value;
//   - switching the fake's token owner and restarting changes the
//     recorded owner with no configuration change;
//   - the removed legacy Slack path's variables (b.u26,
//     testkit.LegacySlackEnvVars, its RECALL_SLACK_* tokens among them),
//     which an upgraded host's environment may still hold, play no part:
//     alone they do not stand in for the secrets-file key, and beside it
//     only the secrets-file token reaches the fake;
//   - polling only: over several cycles the fake sees no method outside
//     the eight it serves, and every request the client sends goes to
//     the fake's host (a recording Transport), none elsewhere.
//
// Not here: the client's pacing, Retry-After, error classes and counts
// (client_test.go); conversation listing (conversations_test.go); auth
// failure and recovery mid-run and the absence of token values across
// every output (later Tasks).

import (
	"errors"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// loadSlack loads the Slack harness.
func loadSlack(t *testing.T, o testkit.SlackOptions) *testkit.SlackHarness {
	t.Helper()
	return testkit.Load(t, testkit.Options{Slack: &o}).Slack
}

// wantAuthBeforeAnyRequest asserts the last cycle failed as auth naming
// the token key, in its report and in health, that the fake received
// nothing, and that no text holds the token value.
func wantAuthBeforeAnyRequest(t *testing.T, s *testkit.SlackHarness, key string, tokens ...testkit.TestSecret) {
	t.Helper()
	rep := s.Reports[len(s.Reports)-1]
	var ie *ingest.Error
	if !errors.As(rep.InstanceError, &ie) || ie.Class != ingest.ClassAuth {
		t.Fatalf("cycle error = %v; want an auth *ingest.Error", rep.InstanceError)
	}
	h, ok := s.Health(t)
	if !ok || h.State != string(ingest.ClassAuth) {
		t.Errorf("health = %+v (recorded %v); want state auth", h, ok)
	}
	for where, text := range map[string]string{"cycle error detail": ie.Detail, "health detail": h.ErrorDetail} {
		if !strings.Contains(text, strconv.Quote(key)) {
			t.Errorf("%s %q does not name the token key %q", where, text, key)
		}
		testkit.AssertNoSecrets(t, where, []byte(text), tokens...)
	}
	testkit.AssertNoSecrets(t, "the cycle error", []byte(rep.InstanceError.Error()), tokens...)
	if n := s.Fake.Total(); n != 0 {
		t.Errorf("the fake received %d requests (%v); want none before the token passes", n, s.Fake.Counts())
	}
	if s.Connector.Owner() != "" {
		t.Errorf("owner recorded without authentication")
	}
}

func TestAccess_UserTokenAuthenticatesAndRecordsTheOwnerFirst(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
	if err := s.Reports[0].InstanceError; err != nil {
		t.Fatalf("first cycle failed: %v", err)
	}
	reqs := s.Fake.Requests()
	if len(reqs) == 0 || reqs[0].Method != slackconn.MethodAuthTest {
		t.Fatalf("first request = %+v; want auth.test", reqs)
	}
	if n := s.Fake.Count(slackconn.MethodAuthTest); n != 1 {
		t.Errorf("auth.test sent %d times in one cycle; want once", n)
	}
	if got := s.Connector.Owner(); got != fakeslack.UserOwner {
		t.Errorf("owner = %q, want the fake's token owner %q", got, fakeslack.UserOwner)
	}
}

func TestAccess_WrongShapeOrMissingTokenFailsAsAuthBeforeAnyRequest(t *testing.T) {
	t.Parallel()
	// A non-default key, so the detail must name the configured one.
	const key = testkit.SecretsTokenKeyOther
	for _, shape := range testkit.SlackWrongShapes {
		t.Run(shape.String(), func(t *testing.T) {
			t.Parallel()
			token := testkit.NewSlackWrongShapeToken(t, shape)
			s := loadSlack(t, testkit.SlackOptions{TokenKey: key, Token: token, Cycles: 1})
			wantAuthBeforeAnyRequest(t, s, key, token)
		})
	}
	t.Run("key missing from the secrets file", func(t *testing.T) {
		t.Parallel()
		s := loadSlack(t, testkit.SlackOptions{TokenKey: key, NoToken: true, Cycles: 1})
		wantAuthBeforeAnyRequest(t, s, key, s.FakeToken)
	})
}

func TestAccess_OwnerFollowsTheFakeAcrossARestart(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{Cycles: 1})
	if got := s.Connector.Owner(); got != fakeslack.UserOwner {
		t.Fatalf("owner = %q, want %q", got, fakeslack.UserOwner)
	}
	s.Fake.SetOwner(t, fakeslack.UserDisplay)
	s.Restart(t)
	s.Cycle(t)
	if got := s.Connector.Owner(); got != fakeslack.UserDisplay {
		t.Errorf("owner after the switch and a restart = %q, want %q", got, fakeslack.UserDisplay)
	}
	if n := s.Fake.Count(slackconn.MethodAuthTest); n != 2 {
		t.Errorf("auth.test sent %d times over two starts; want 2", n)
	}
}

// TestAccess_LegacyTokenVariablesPlayNoPart sets every variable of the
// removed legacy Slack path (testkit.LegacySlackEnvVars: the Socket Mode
// tail's and the slackdump backfill's tokens among them) to a fresh user
// token, the kind the connector takes. It sets them with t.Setenv, so it
// does not run in parallel.
func TestAccess_LegacyTokenVariablesPlayNoPart(t *testing.T) {
	var values []testkit.TestSecret
	for _, name := range testkit.LegacySlackEnvVars {
		v := testkit.NewSlackUserToken(t)
		values = append(values, v)
		t.Setenv(name, v.Reveal())
	}

	t.Run("without the secrets-file key", func(t *testing.T) {
		s := loadSlack(t, testkit.SlackOptions{NoToken: true, Cycles: 1})
		wantAuthBeforeAnyRequest(t, s, testkit.SecretsTokenKey, append(values, s.FakeToken)...)
	})
	t.Run("beside the secrets-file key", func(t *testing.T) {
		s := loadSlack(t, testkit.SlackOptions{Cycles: 2})
		for i, rep := range s.Reports {
			if rep.InstanceError != nil {
				t.Errorf("cycle %d failed: %v", i+1, rep.InstanceError)
			}
		}
		// The fake accepts only the secrets-file token: any other token
		// would have been answered with an auth error.
		for _, q := range s.Fake.Requests() {
			if q.Error == fakeslack.ErrInvalidAuth || q.Error == fakeslack.ErrNotAuthed {
				t.Errorf("%s answered %s: a token other than the secrets file's reached the fake", q.Method, q.Error)
			}
		}
		if s.Fake.Total() == 0 {
			t.Errorf("the fake received nothing; want the cycles' requests")
		}
	})
}

// hostRecorder is a Transport that records the host of every request
// the client sends, then carries it to the network as usual.
type hostRecorder struct {
	mu    sync.Mutex
	hosts []string
}

func (r *hostRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.hosts = append(r.hosts, req.URL.Scheme+"://"+req.URL.Host)
	r.mu.Unlock()
	return http.DefaultTransport.RoundTrip(req)
}

func TestAccess_PollingOnlyCallsTheServedMethods(t *testing.T) {
	t.Parallel()
	rec := &hostRecorder{}
	s := loadSlack(t, testkit.SlackOptions{Cycles: 3, Client: func(cfg *slackconn.ClientConfig) { cfg.Transport = rec }})
	fakeURL, err := url.Parse(s.Fake.URL())
	if err != nil {
		t.Fatalf("parse the fake's URL: %v", err)
	}
	fakeHost := fakeURL.Scheme + "://" + fakeURL.Host
	rec.mu.Lock()
	hosts := slices.Clone(rec.hosts)
	rec.mu.Unlock()
	if len(hosts) != s.Fake.Total() {
		t.Errorf("the client sent %d requests, the fake received %d; want every request to reach the fake", len(hosts), s.Fake.Total())
	}
	for _, h := range hosts {
		if h != fakeHost {
			t.Errorf("request sent to %q; want only the fake's %q", h, fakeHost)
		}
	}
	if got := s.Fake.UnknownMethods(); len(got) != 0 {
		t.Errorf("unknown methods called: %v", got)
	}
	for _, q := range s.Fake.Requests() {
		if !slices.Contains(fakeslack.Methods, q.Method) {
			t.Errorf("request to %q, outside the served methods %v", q.Method, fakeslack.Methods)
		}
	}
	if got, want := s.Connector.Client().Counts(), s.Fake.Counts(); len(got) == 0 || !maps.Equal(got, want) {
		t.Errorf("client counts %v, fake counts %v; want equal and non-empty", got, want)
	}
}
