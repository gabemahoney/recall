package slackconn_test

// Scope: Reader startup, local credentials, safe ordered reports, Tenant
// binding and polling boundaries through the real-file Slack harness.
// Recovery and duplicate promotion are in recovery_test.go; client-level
// pacing and method classification are in client_test.go.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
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
func wantAuthBeforeAnyRequest(t *testing.T, s *testkit.SlackHarness, key, cause string, tokens ...testkit.TestSecret) {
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
		testkit.AssertNoSecrets(t, where, []byte(text), tokens...)
		if want := fmt.Sprintf("secrets-file key %q: %s", key, cause); text != want {
			t.Errorf("%s does not match the fixed key/cause detail", where)
		}
	}
	testkit.AssertNoSecrets(t, "the cycle error", []byte(rep.InstanceError.Error()), tokens...)
	if n := s.Fake.Total(); n != 0 {
		t.Errorf("the fake received %d requests (%v); want none before the token passes", n, s.Fake.Counts())
	}
	wantReaderReports(t, s, []ingest.CredentialReport{{Credential: key, State: ingest.CredentialStateAuth}}, tokens...)
}

func TestAccess_BotTokenAuthenticatesAndRecordsTheReaderFirst(t *testing.T) {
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
	if got := s.Connector.ReaderClient(testkit.SecretsTokenKey).Identity(); got != fakeslack.UserBot {
		t.Errorf("identity = %q, want %q", got, fakeslack.UserBot)
	}
	wantReaderReports(t, s, []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserBot}})
}

func TestAccess_BotTokenGrammar(t *testing.T) {
	t.Parallel()
	value := testkit.NewSlackBotToken(t).Reveal()
	// Every visible ASCII byte is accepted, independently of Slack's decision
	// whether the generated credential itself is valid.
	for b := byte('!'); b <= '~'; b++ {
		if !slackconn.CheckBotToken(value + string(b)) {
			t.Fatalf("visible ASCII suffix %d was rejected", b)
		}
	}
	for _, suffix := range []string{" ", "\t", "\n", "\x00", "\x7f", "é"} {
		if slackconn.CheckBotToken(value + suffix) {
			t.Error("non-visible ASCII suffix was accepted")
		}
	}
	if slackconn.CheckBotToken(slackconn.BotTokenPrefix) || !slackconn.CheckBotToken(value[:len(slackconn.BotTokenPrefix)+1]) {
		t.Error("bot token suffix must contain at least one visible byte")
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
			wantAuthBeforeAnyRequest(t, s, key, "the value is not a Slack bot token ("+slackconn.BotTokenPrefix+")", token)
		})
	}
	t.Run("key missing from the secrets file", func(t *testing.T) {
		t.Parallel()
		s := loadSlack(t, testkit.SlackOptions{TokenKey: key, NoToken: true, Cycles: 1})
		wantAuthBeforeAnyRequest(t, s, key, "no token (the secrets file or the key is missing)")
	})
}

func TestAccess_MissingOrRefusedSecretsFileSendsNothing(t *testing.T) {
	t.Parallel()
	for _, absent := range []bool{true, false} {
		t.Run(fmt.Sprintf("absent=%v", absent), func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{})
			cause := "the secrets file was not loaded"
			var err error
			if absent {
				err = os.Remove(s.Secrets.Path)
				cause = "no token (the secrets file or the key is missing)"
			} else {
				err = os.Chmod(s.Secrets.Path, testkit.SecretsGroupBitsMode)
			}
			if err != nil {
				t.Fatal(err)
			}
			s.Cycle(t)
			wantAuthBeforeAnyRequest(t, s, testkit.SecretsTokenKey, cause)
		})
	}
}

// TestAccess_LegacyTokenVariablesPlayNoPart sets every variable of the
// removed legacy Slack path (testkit.LegacySlackEnvVars: the Socket Mode
// tail's and the slackdump backfill's tokens among them) to a fresh bot
// token. It sets them with t.Setenv, so it
// does not run in parallel.
func TestAccess_LegacyTokenVariablesPlayNoPart(t *testing.T) {
	var values []testkit.TestSecret
	for _, name := range testkit.LegacySlackEnvVars {
		v := testkit.NewSlackBotToken(t)
		values = append(values, v)
		t.Setenv(name, v.Reveal())
	}

	t.Run("without the secrets-file key", func(t *testing.T) {
		s := loadSlack(t, testkit.SlackOptions{NoToken: true, Cycles: 1})
		wantAuthBeforeAnyRequest(t, s, testkit.SecretsTokenKey, "no token (the secrets file or the key is missing)", values...)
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
	if got, want := s.Connector.ReaderClient(testkit.SecretsTokenKey).Counts(), s.Fake.TokenCounts(testkit.SecretsTokenKey); len(got) == 0 || !maps.Equal(got, want) {
		t.Errorf("client counts %v, fake counts %v; want equal and non-empty", got, want)
	}
}

// Compare complete reports, including cleared optional fields, after scanning
// every diagnostic-bearing observation without exposing generated credentials.
func wantReaderReports(t *testing.T, s *testkit.SlackHarness, want []ingest.CredentialReport, extra ...testkit.TestSecret) {
	t.Helper()
	secrets := append(slices.Collect(maps.Values(s.ReaderTokens)), extra...)
	secrets = append(secrets, s.Secrets.AdminSecret)
	secrets = append(secrets, slices.Collect(maps.Values(s.Secrets.Tokens))...)
	got := s.Connector.CredentialReports()
	health, _ := s.Health(t)
	for name, value := range map[string]any{
		"credential reports": got, "cycle reports": s.Reports,
		"health": health, "counts": s.RequestCounts(t),
	} {
		b, err := json.Marshal(value)
		if err != nil {
			t.Fatalf("marshal %s: %v", name, err)
		}
		testkit.AssertNoSecrets(t, name, b, secrets...)
		testkit.AssertNoSecrets(t, name+" diagnostic", []byte(fmt.Sprintf("%+v", value)), secrets...)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Reader reports differ from the complete expected reports")
	}
	for _, r := range got {
		if !r.State.Valid() {
			t.Errorf("Reader %q has a state outside the closed set", r.Credential)
		}
	}
	if len(got) > 0 {
		got[0].Credential = "changed-copy"
		if s.Connector.CredentialReports()[0].Credential == got[0].Credential {
			t.Error("CredentialReports returned mutable connector state")
		}
	}
}

func TestAccess_OrderedAuthenticationAndForeignTenantAfterReconstruction(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			t.Parallel()
			scenario := fakeslack.BotScenario()
			const first, second, foreign = testkit.SecretsTokenKey, testkit.SecretsTokenKeyOther, "reader_foreign"
			s := loadSlack(t, testkit.SlackOptions{Fake: fakeslack.Options{Scenario: &scenario}, Readers: []testkit.SlackReaderOptions{
				{Key: first, UserID: fakeslack.UserDMBotPublic},
				{Key: second, UserID: fakeslack.UserDMBotPrivate},
				{Key: foreign, TeamID: fakeslack.BotTeamID, UserID: fakeslack.BotWorkspaceUser},
			}})
			s.Fake.RevokeNamedToken(t, first)
			want := []ingest.CredentialReport{
				{Credential: first, State: ingest.CredentialStateAuth},
				{Credential: second, State: ingest.CredentialStateOK, NativePosterID: fakeslack.UserDMBotPrivate},
				{Credential: foreign, State: ingest.CredentialStateTenantMismatch},
			}
			for pass := 0; pass < 2; pass++ {
				before := len(s.Fake.Requests())
				if rep := s.Cycle(t); rep.InstanceError != nil {
					t.Fatalf("usable peer did not keep the cycle operational: %v", rep.InstanceError)
				}
				reqs := s.Fake.Requests()[before:]
				var order []string
				for _, q := range reqs {
					if q.Method == fakeslack.MethodAuthTest {
						order = append(order, q.TokenName)
					} else if len(order) != 3 || q.TokenName != second {
						t.Errorf("non-auth request before all Readers authenticated or from a failed Reader: %+v", q)
					}
				}
				if !slices.Equal(order, []string{first, second, foreign}) {
					t.Errorf("authentication order %v; want all Readers in configuration order", order)
				}
				wantReaderReports(t, s, want)
				if pass == 0 {
					if restart {
						s.Restart(t)
					} else {
						s.Rebuild(t)
					}
				}
			}
		})
	}
}

func TestAccess_BindingFailureBlocksNonAuthUntilNextCycle(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	secret := testkit.NewSlackBotToken(t)
	bound := false
	var calls int
	s.Connector.UseTenantBinder(func(_ context.Context, candidate string) (string, error) {
		calls++
		if candidate != fakeslack.TeamID || s.Fake.Total() != 1 {
			t.Error("Tenant binding did not follow auth and precede all other requests")
		}
		if !bound {
			return "", errors.New(secret.Reveal())
		}
		return candidate, nil
	})
	failure := s.Connector.StartCycle(t.Context())
	if ingest.ClassOf(failure) != ingest.ClassInternal {
		t.Fatalf("binding failure class = %v; want internal", ingest.ClassOf(failure))
	}
	testkit.AssertNoSecrets(t, "binding error", []byte(failure.Error()), secret)
	wantReaderReports(t, s, []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateInternal}}, secret)
	bound = true
	if err := s.Connector.Reauthenticate(t.Context()); ingest.ClassOf(err) != ingest.ClassInternal || calls != 1 {
		t.Error("Reauthenticate retried a transient binding failure within its cycle")
	}
	if err := s.Connector.StartCycle(t.Context()); err != nil {
		t.Fatal("binding did not recover on the next cycle")
	}
	if _, err := s.Connector.Conversations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || s.Fake.Count(fakeslack.MethodAuthTest) != 1 || s.Fake.Count(fakeslack.MethodUsersConversations) == 0 {
		t.Error("binding recovery did not reuse its accepted token before listing")
	}
}

// authReplyTransport mutates a real fake response to inject a malformed
// upstream answer; authentication, request counting and pacing stay real.
type authReplyTransport struct{ omit string }

func (r authReplyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil || !strings.HasSuffix(req.URL.Path, fakeslack.MethodAuthTest) {
		return resp, err
	}
	defer resp.Body.Close()
	var fields map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&fields); err != nil {
		return nil, err
	}
	delete(fields, r.omit)
	b, err := json.Marshal(fields)
	if err != nil {
		return nil, err
	}
	resp.Body = io.NopCloser(strings.NewReader(string(b)))
	resp.ContentLength = int64(len(b))
	return resp, nil
}

func TestAccess_AuthReplyRequiresBothIdentityFields(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"user_id", "team_id"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			s := loadSlack(t, testkit.SlackOptions{Cycles: 1, Client: func(c *slackconn.ClientConfig) {
				c.Transport = authReplyTransport{omit: field}
			}})
			if ingest.ClassOf(s.Reports[0].InstanceError) != ingest.ClassMalformedSource || s.Fake.Total() != 1 {
				t.Error("incomplete auth identity did not fail before non-auth requests")
			}
			wantReaderReports(t, s, []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMalformedSource}})
		})
	}
}

func TestAccess_MissingScopeReportsOnlyValidatedMetadata(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"valid", "empty", "list", "empty-element", "token"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			secret := testkit.NewSlackBotToken(t)
			var needed any
			want := "unrecognized"
			switch kind {
			case "valid":
				needed, want = "channels:history,groups:read", "channels:history,groups:read"
			case "empty":
				needed = ""
			case "list":
				needed = []string{"channels:history"}
			case "empty-element":
				needed = "channels:history,,groups:read"
			case "token":
				needed = secret.Reveal()
			}
			s := loadSlack(t, testkit.SlackOptions{})
			s.Fake.SetTokenFault(t, testkit.SecretsTokenKey, fakeslack.MethodAuthTest, "", fakeslack.TokenFault{Error: "missing_scope", Needed: needed})
			if rep := s.Cycle(t); ingest.ClassOf(rep.InstanceError) != ingest.ClassAuth {
				t.Error("missing_scope did not fail authentication")
			}
			wantReaderReports(t, s, []ingest.CredentialReport{{Credential: testkit.SecretsTokenKey, State: ingest.CredentialStateMissingScope, NeededScope: want}}, secret)
		})
	}
}

func TestAccess_ProviderErrorUsesFixedCause(t *testing.T) {
	t.Parallel()
	s := loadSlack(t, testkit.SlackOptions{})
	secret := testkit.NewSlackBotToken(t)
	client, err := slackconn.NewClient(slackconn.ClientConfig{
		BaseURL: s.Fake.URL(), Clock: s.Clock, TokenKey: testkit.SecretsTokenKey,
		Token: func() (string, bool, error) { return "", false, errors.New(secret.Reveal()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Authenticate(t.Context())
	if err == nil {
		t.Fatal("provider refusal was accepted")
	}
	testkit.AssertNoSecrets(t, "provider error", []byte(err.Error()), secret)
	var ie *ingest.Error
	if !errors.As(err, &ie) || ie.Class != ingest.ClassAuth || ie.Detail != fmt.Sprintf("secrets-file key %q: the secrets file was not loaded", testkit.SecretsTokenKey) || ie.Err != nil {
		t.Error("provider error escaped the fixed local auth cause")
	}
	if s.Fake.Total() != 0 {
		t.Error("provider refusal sent a request")
	}
}
