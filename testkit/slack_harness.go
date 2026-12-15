package testkit

// The Slack connector harness: one setup for every
// Slack connector test, in-process and served, against the fake Slack
// Web API (testkit/fakeslack).
//
// # In-process: Load with Options.Slack
//
// Load(tb, Options{Slack: &SlackOptions{...}}) builds one slack instance
// and runs its cycles in-process, through the cycle runner and the real
// core sink, with no serve process:
//
//   - the instance is ConnectorsSlack with the harness's token key and
//     SlackOptions.Instance applied, parsed by config (so the connector
//     runs on validated settings with every default filled in);
//   - the fake is started with a run-time user token (FakeToken) and the
//     harness clock's Now, so its timestamps and request log are on the
//     test clock;
//   - the token is written to a test-owned 0600 secrets file
//     (WriteSecretsFile) under the token key, and the connector reads it
//     from that file at every authentication, with every load check, as
//     serve's secret store does; SlackOptions.Token and NoToken write a
//     wrong value or none;
//   - the connector's Web API client points at the fake and paces and
//     times Retry-After on the harness clock; SlackOptions.Client adjusts
//     its configuration (a Transport, OnRequest, OnRateLimited) before it
//     is built.
//
// Handle.Slack (a *SlackHarness) then drives further cycles, restarts
// (testkit.Restart, and a fresh connector that authenticates again),
// token rotation in the secrets file and queue draining, and reads the
// stored outcome: health, conversations, ingest states, stored counts,
// items and a lexical lookup under testkit's explicit open-visibility
// decision (OpenVisibility), the recorded per-method request counts
// (RequestCounts), and status (Status for any caller, AdminStatus for
// the run-time admin secret in the harness's secrets file): core's
// scoping over serve's own availability probes, as both status surfaces
// build it, so the connector block shows the instance's health, thread
// windows and (admin only) request counts.
//
// The harness clock moves when the test moves it and when the client
// sleeps on it: its creation wait, cap waits and Retry-After holds
// advance it without wall-clock waiting. SlackOptions.RequestClockStep
// adds a per-request step: each Web API request then advances the clock
// by that step as it is sent, so a cycle's requests take clock time and
// the runner's backfill budget can end it early (a multi-cycle backfill).
//
// # Served: StartSlackServe
//
// StartSlackServe starts the fake on the wall clock and a real recall
// serve over the same instance (SlackServe.Restart starts it again over
// the same state, fake and secrets file): it writes connectors.yaml and
// visibility.yaml into the state directory and the token into a secrets
// file (ServeOptions.Secrets, which also holds a fresh admin secret for
// admin status), and points serve at the fake through the connector
// base-URL override (ServeOptions.ConnectorBaseURL, the fake's loopback
// URL). Nothing else ever sets that variable for a test-spawned serve:
// sanitisedServeEnv strips it from the inherited environment.
//
// # DMs
//
// A DM test runs the fake's DM family (SlackDMListFake as Fake) with the
// DM keys as SlackInstanceOption values (SlackDMInclude, SlackDMBotsAdd,
// SlackDMBotsOnly) and, for a short membership_max_age, a visibility.yaml
// that sets it (Options.Visibility in-process, which also sets the
// runner's MembershipMaxAge; Serve.Visibility served; SlackDMVisibility
// is the DM caller roster's). RestartWithInstance, on either harness,
// restarts with changed DM keys. SlackConversationRequests counts the
// fake's requests per conversation; the fake's own UsersInfoIDs is the
// users.info record. LexicalAs reads in-process as a caller.
//
// Stale membership is prepared in-process on the harness clock, never by
// waiting: start the clock with SlackPrepareClock(span), run cycles and
// advance it (at most span in total), then ServeState starts a real serve
// over the prepared state directory and the same fake. Serve judges
// every snapshot on the wall clock, so each keeps the age it reached on
// the harness clock.
//
// # Trailing rescan
//
// The instance's rescan_window and rescan_period (defaults 7 days and
// 15 minutes) reach the connector in-process and served alike; set them
// with SlackRescan (or SlackRescanWindow, SlackRescanPeriod) in
// Instance. The first rescan follows the first steady-state pass after
// Load or Restart; later ones are due once per rescan_period on the
// harness Clock, so a test advances Clock between cycles to make one
// due. With thread_reread_window (D) shorter than the horizon
// (SlackThreadRereadWindow), the older band re-read runs on the same
// schedule, before each rescan. SlackOptions.NoRescan builds the
// in-process connector without either, for tests of the per-cycle path
// alone.
//
// # Extending
//
// Options are additive. New scenarios add a field to SlackOptions or
// SlackServeOptions, or a SlackInstanceOption (its connectors.yaml keys:
// DM lists, rescan settings), or a variant scenario passed through
// Fake.Scenario, never a second harness. Clock-driven work (a rescan)
// moves the harness Clock between cycles.

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest/slack/slackconn"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// SlackDefaultSettings are the cycle settings of the in-process Slack
// harness unless SlackOptions.Settings is set: as JSONLDefaultSettings,
// a backfill budget and the production default poster refresh period.
var SlackDefaultSettings = connector.Settings{
	BackfillBudget:      time.Minute,
	PosterRefreshPeriod: 30 * time.Minute,
}

// SlackOptions selects the Slack path of Load (Options.Slack). The zero
// value is ConnectorsSlack's instance (the fake's public and private
// channels, token key SecretsTokenKey) holding a token the fake
// accepts, run for no cycles (Cycles).
type SlackOptions struct {
	// Instance are SlackInstanceOption values applied after the
	// harness's token key (SlackTokenKey(TokenKey)).
	Instance []SlackInstanceOption

	// TokenKey is the instance's token_key and the secrets-file key the
	// token is written under. Empty means SecretsTokenKey.
	TokenKey string

	// Token is the value written under TokenKey. Zero means FakeToken,
	// the token the fake accepts.
	Token TestSecret

	// NoToken writes the secrets file without TokenKey (Token is then
	// ignored).
	NoToken bool

	// Fake configures the fake (PageSize, Scenario). Token and Now are
	// the harness's: FakeToken and Clock.Now.
	Fake fakeslack.Options

	// Cycles is the number of cycles Load runs. Zero runs none, so a
	// test can start from a connector that has sent nothing.
	Cycles int

	// Clock is the harness clock. Nil means a new TestClock at
	// ContractEpoch.
	Clock *TestClock

	// Settings are the runner's cycle settings. Nil means
	// SlackDefaultSettings. A zero MembershipMaxAge takes the effective
	// membership_max_age of Options.Visibility, as serve does: its value,
	// or config.DefaultMembershipMaxAge when unset or absent.
	Settings *connector.Settings

	// Client, when set, adjusts the Web API client's configuration
	// after the harness has filled it in (BaseURL, TokenKey, Token,
	// Clock) and before the connector is built, at Load and at every
	// Restart.
	Client func(*slackconn.ClientConfig)

	// RequestClockStep, when positive, advances Clock by this step as
	// each Web API request is sent (wrapping the client's Transport,
	// after Client has run), so a cycle's requests take clock time and
	// Settings.BackfillBudget can end a backfill cycle early. Zero adds
	// no per-request step; the client's own waits still advance the
	// clock. Must not be negative.
	RequestClockStep time.Duration

	// NoRescan builds the connector with no trailing rescan (its
	// slackconn.Config rescan settings zero), and so with no older band
	// re-read either (it rides the rescan's schedule), at Load and at
	// every Restart, for a test that pins the per-cycle path alone (an
	// already-fetched message is never re-delivered). The
	// instance's rescan_window and rescan_period are still parsed and
	// shown in status. False, the default, runs the rescan (and, with D
	// shorter than the horizon, the band) as serve does.
	NoRescan bool
}

// SlackHarness drives the Slack connector of a Handle loaded with
// Options.Slack. Its methods fail tb on any error.
type SlackHarness struct {
	h *Handle

	// InstanceName is the connector instance (ConnectorsInstanceWork).
	InstanceName string
	// Config is the instance's parsed connectors.yaml entry, defaults
	// applied.
	Config config.ConnectorInstanceConfig
	// Clock is the harness clock: the connector core's, the client's
	// and the fake's.
	Clock *TestClock
	// Fake is the fake Slack Web API.
	Fake *fakeslack.Server
	// FakeToken is the token the fake accepted at start.
	FakeToken TestSecret
	// Secrets is the secrets file the connector reads its token from.
	Secrets *WrittenSecrets
	// Gate is the sink's ingest gate, open unless a test closes it.
	Gate *FakeIngestGate
	// Settings are the runner's cycle settings.
	Settings connector.Settings
	// Core, Connector and Runner are rebuilt by Restart.
	Core      *core.ConnectorCore
	Connector *slackconn.Connector
	Runner    *connector.Runner
	// Reports are every cycle's report since the Handle was loaded, in
	// order, across restarts.
	Reports []connector.CycleReport

	client      func(*slackconn.ClientConfig)
	requestStep time.Duration
	noRescan    bool
	// connectors is the instance's connectors.yaml, written into the
	// state directory by AdminStatus.
	connectors ConnectorsFixture
}

// loadSlack is Load's Slack path.
func loadSlack(tb testing.TB, opt Options) *Handle {
	tb.Helper()
	if opt.JSONL != nil || len(opt.Channels) > 0 || len(opt.IncludeOptionalChannels) > 0 {
		tb.Fatalf("testkit.Load: Options.Slack loads no corpus and no JSONL fixture; JSONL, Channels and IncludeOptionalChannels must be unset")
	}
	so := *opt.Slack
	if so.Cycles < 0 {
		tb.Fatalf("testkit.Load: SlackOptions.Cycles must not be negative")
	}
	if so.RequestClockStep < 0 {
		tb.Fatalf("testkit.Load: SlackOptions.RequestClockStep must not be negative")
	}
	if so.TokenKey == "" {
		so.TokenKey = SecretsTokenKey
	}
	if so.Clock == nil {
		so.Clock = NewTestClock(time.Time{})
	}
	settings := SlackDefaultSettings
	if so.Settings != nil {
		settings = *so.Settings
	}

	stateDir := opt.StateDir
	if stateDir == "" {
		stateDir = tb.TempDir()
	}
	instance, connectors := slackInstanceConfig(tb, so.TokenKey, so.Instance)
	fake, fakeToken := startSlackFake(tb, so.Fake, so.Clock.Now)
	secrets := WriteSecretsFile(tb, SecretsFixture{Tokens: slackSecretsTokens(so.TokenKey, so.Token, fakeToken, so.NoToken)})

	writeLoadVisibility(tb, stateDir, opt.Visibility)
	settings = withMembershipMaxAge(settings, stateDir)
	ensureDefaultFakeModelConfig(tb, stateDir)
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.Load: open store at %q: %v", stateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	h := &Handle{Store: s, Sink: core.NewIngestSink(s), StateDir: stateDir}
	sh := &SlackHarness{
		h:            h,
		InstanceName: instance.Name,
		Config:       instance,
		Clock:        so.Clock,
		Fake:         fake,
		FakeToken:    fakeToken,
		Secrets:      secrets,
		Gate:         &FakeIngestGate{},
		Settings:     settings,
		client:       so.Client,
		requestStep:  so.RequestClockStep,
		noRescan:     so.NoRescan,
		connectors:   connectors,
	}
	h.Slack = sh
	sh.build(tb)
	sh.Cycles(tb, so.Cycles)
	addAdminOnlyPopulations(tb, h, opt.AdminOnly)

	ctx, cancel := context.WithTimeout(context.Background(), loadIngestTimeout)
	defer cancel()
	h.Items = sh.items(tb, ctx)
	if opt.Embedder == nil {
		table, err := NewFakeConceptTable()
		if err != nil {
			tb.Fatalf("testkit.Load: build fake concept table: %v", err)
		}
		opt.Embedder = &EmbedderOptions{ConceptTable: table}
	}
	b := buildLoadBackends(tb, ctx, s, opt)
	h.Embedder, h.Worker, h.DrainStats = b.embedder, b.worker, b.stats
	h.LLMClient, h.Resolver = b.llmClient, b.resolver
	return h
}

// SlackDMListFake is the fake's options running its DM family
// (fakeslack.DMListScenario), for SlackOptions.Fake or
// SlackServeOptions.Fake. Its allowlisted channels are ConnectorsSlack's
// (ChannelPublic and ChannelPrivate).
func SlackDMListFake() fakeslack.Options {
	sc := fakeslack.DMListScenario()
	return fakeslack.Options{Scenario: &sc}
}

// SlackConversationRequests returns the requests the fake has received
// naming conversation (fakeslack.Request.Channel), counted per method,
// from its request log. Compare two reads to see whether a conversation
// is still polled.
func SlackConversationRequests(f *fakeslack.Server, conversation string) map[string]int {
	out := map[string]int{}
	for _, r := range f.Requests() {
		if r.Channel == conversation {
			out[r.Method]++
		}
	}
	return out
}

// SameTokenInstance returns another validated instance using this harness's
// fake and secrets-file token key. It starts no connector; scheduler tests
// pass it through the production runner factory with the harness BaseURL.
func (s *SlackHarness) SameTokenInstance(tb testing.TB, name string, opts ...SlackInstanceOption) config.ConnectorInstanceConfig {
	tb.Helper()
	opts = append(opts, func(b *connectorsSlackBuild) { b.spec.Name = name })
	in, _ := slackInstanceConfig(tb, s.Config.Slack.TokenKey, opts)
	return in
}

// slackInstanceConfig renders ConnectorsSlack with tokenKey and opts
// and returns its one instance as config parses it, and the fixture.
func slackInstanceConfig(tb testing.TB, tokenKey string, opts []SlackInstanceOption) (config.ConnectorInstanceConfig, ConnectorsFixture) {
	tb.Helper()
	fixture := ConnectorsSlack(append([]SlackInstanceOption{SlackTokenKey(tokenKey)}, opts...)...)
	cfg, err := config.ParseConnectorsConfig(config.ConnectorsConfigFileName, fixture.Data)
	if err != nil {
		tb.Fatalf("testkit: Slack instance: %v", err)
	}
	if len(cfg.Instances) != 1 || cfg.Instances[0].Slack == nil {
		tb.Fatalf("testkit: Slack instance: the fixture holds %d instances, want one slack instance", len(cfg.Instances))
	}
	return cfg.Instances[0], fixture
}

// startSlackFake starts the fake with a fresh run-time user token and
// the given clock.
func startSlackFake(tb testing.TB, o fakeslack.Options, now func() time.Time) (*fakeslack.Server, TestSecret) {
	tb.Helper()
	token := NewSlackUserToken(tb)
	o.Token = token.Reveal()
	o.Now = now
	return fakeslack.Start(tb, o), token
}

// slackSecretsTokens is the secrets file's token entry: value under
// key (fakeToken when value is zero), or none.
func slackSecretsTokens(key string, value, fakeToken TestSecret, none bool) []SecretsToken {
	if none {
		return nil
	}
	if value.IsZero() {
		value = fakeToken
	}
	return []SecretsToken{{Key: key, Value: value}}
}

// build wires the sink's gate, the connector core over the clock, the
// connector over the fake and the runner. Called at load and by
// Restart.
func (s *SlackHarness) build(tb testing.TB) {
	tb.Helper()
	s.h.Sink.SetIngestAvailability(s.Gate)
	cc, err := core.NewConnectorCore(s.h.Sink, core.WithConnectorClock(s.Clock))
	if err != nil {
		tb.Fatalf("testkit.SlackHarness: connector core: %v", err)
	}
	sc := s.Config.Slack
	cfg := slackconn.Config{
		Channels:           sc.Channels,
		ThreadHorizon:      sc.ThreadHorizon,
		ThreadRereadWindow: sc.ThreadRereadWindow,
		RescanWindow:       sc.RescanWindow,
		RescanPeriod:       sc.RescanPeriod,
		DMInclude:          sc.DMInclude,
		DMBotsAdd:          sc.DMBotsAdd,
		DMBotsOnly:         sc.DMBotsOnly,
		Client: slackconn.ClientConfig{
			BaseURL:  s.Fake.URL(),
			TokenKey: sc.TokenKey,
			Token:    slackSecretsFileToken(s.Secrets.Path, s.h.StateDir, sc.TokenKey),
			Clock:    s.Clock,
		},
	}
	if s.noRescan {
		cfg.RescanWindow, cfg.RescanPeriod = 0, 0
	}
	if s.client != nil {
		s.client(&cfg.Client)
	}
	if s.requestStep > 0 {
		cfg.Client.Transport = clockStepTransport{clock: s.Clock, step: s.requestStep, next: cfg.Client.Transport}
	}
	conn, err := slackconn.New(cfg)
	if err != nil {
		tb.Fatalf("testkit.SlackHarness: connector: %v", err)
	}
	r, err := connector.NewRunner(cc, s.InstanceName, conn, s.Settings)
	if err != nil {
		tb.Fatalf("testkit.SlackHarness: runner: %v", err)
	}
	s.Core, s.Connector, s.Runner = cc, conn, r
}

// clockStepTransport advances the clock by step as each request is
// sent, then hands it to next (nil: http.DefaultTransport).
type clockStepTransport struct {
	clock *TestClock
	step  time.Duration
	next  http.RoundTripper
}

func (t clockStepTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.clock.Advance(t.step)
	next := t.next
	if next == nil {
		next = http.DefaultTransport
	}
	return next.RoundTrip(r)
}

// slackSecretsFileToken reads key from the secrets file at path at each
// call, with every load check, as serve's secret store does.
func slackSecretsFileToken(path, stateDir, key string) slackconn.TokenProvider {
	return func() (string, bool, error) {
		loaded, err := config.LoadSecretsFile(path, config.SecretsLoadOptions{StateDir: stateDir})
		if err != nil {
			return "", false, err
		}
		if loaded == nil {
			return "", false, nil
		}
		sec, ok := loaded.Lookup(key)
		return sec.Reveal(), ok, nil
	}
}

// Instance returns the core handle of the connector instance.
func (s *SlackHarness) Instance() *core.ConnectorInstance { return s.Runner.Instance() }

// Cycle runs one cycle and returns its report. Failures are recorded in
// health, not returned (connector.Runner.Cycle).
func (s *SlackHarness) Cycle(tb testing.TB) connector.CycleReport {
	tb.Helper()
	rep := s.Runner.Cycle(context.Background())
	s.Reports = append(s.Reports, rep)
	return rep
}

// Cycles runs n cycles and returns their reports.
func (s *SlackHarness) Cycles(tb testing.TB, n int) []connector.CycleReport {
	tb.Helper()
	out := make([]connector.CycleReport, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, s.Cycle(tb))
	}
	return out
}

// Restart models a process restart: the store is closed and reopened
// (testkit.Restart) and the connector core, connector and runner are
// rebuilt, so the next cycle authenticates again (auth.test, reading
// the secrets file as it is now). The clock, gate, fake and secrets
// file are kept.
func (s *SlackHarness) Restart(tb testing.TB) {
	tb.Helper()
	Restart(tb, s.h)
	s.build(tb)
}

// RestartWithInstance is Restart with a changed connectors.yaml (the DM
// lists, say): the instance is ConnectorsSlack with the harness's token
// key and opts, which replace the options it was loaded with (pass every
// option the restarted instance keeps). Config and the connectors.yaml
// Status writes follow it.
func (s *SlackHarness) RestartWithInstance(tb testing.TB, opts ...SlackInstanceOption) {
	tb.Helper()
	s.Config, s.connectors = slackInstanceConfig(tb, s.Config.Slack.TokenKey, opts)
	s.Restart(tb)
}

// SlackPrepareClock returns a harness clock (SlackOptions.Clock) that
// starts span before the wall clock, whole seconds. A state prepared on
// it, advancing it by at most span in total, can be handed to ServeState:
// serve, on the wall clock, then sees each membership snapshot at the age
// it reached on the harness clock (fresh ones fresh, stale ones stale).
func SlackPrepareClock(span time.Duration) *TestClock {
	return NewTestClock(time.Now().Add(-span).Truncate(time.Second))
}

// ServeState starts a real recall serve over the harness's prepared
// state directory (see the file comment) and the same fake, and returns
// it as a SlackServe. Serve gets the harness's current connectors.yaml
// (RestartWithInstance's included) and a fresh secrets file holding the
// harness's admin secret and token entries as they are now, so admin and
// the fake's accepted token carry over. o's Env, timeouts, MCPPort and
// Visibility apply (Visibility nil keeps the state directory's
// visibility.yaml, or writes VisibilityEmpty() when there is none);
// StateDir, Connectors, Secrets and ConnectorBaseURL must be unset.
//
// The harness clock must not be past the wall clock (start it with
// SlackPrepareClock). The fake keeps the harness clock as its Now. Do not
// run in-process cycles while serve runs; in-process reads (Status,
// Items, Conversations) stay usable. Errors are returned, as
// StartServe's are.
func (s *SlackHarness) ServeState(tb testing.TB, o ServeOptions) (*SlackServe, error) {
	tb.Helper()
	if o.StateDir != "" || o.Connectors != nil || o.Secrets != nil || o.ConnectorBaseURL != "" {
		tb.Fatalf("testkit.SlackHarness.ServeState: StateDir, Connectors, Secrets and ConnectorBaseURL are the harness's; leave them unset")
	}
	if now, wall := s.Clock.Now(), time.Now(); now.After(wall) {
		tb.Fatalf("testkit.SlackHarness.ServeState: the harness clock (%s) is past the wall clock (%s); start it earlier with SlackPrepareClock", now, wall)
	}
	o.StateDir = s.h.StateDir
	if o.Visibility == nil {
		if _, err := os.Stat(config.VisibilityConfigPath(o.StateDir)); errors.Is(err, fs.ErrNotExist) {
			v := VisibilityEmpty()
			o.Visibility = &v
		} else if err != nil {
			tb.Fatalf("testkit.SlackHarness.ServeState: visibility.yaml: %v", err)
		}
	}
	connectors := s.connectors
	o.Connectors = &connectors
	o.Secrets = &SecretsFixture{AdminSecret: s.Secrets.AdminSecret, Tokens: sortedSecretsTokens(s.Secrets.Tokens)}
	o.ConnectorBaseURL = s.Fake.URL()
	srv, err := StartServe(tb, o)
	if err != nil {
		return nil, err
	}
	return &SlackServe{ServeHarness: srv, Fake: s.Fake, FakeToken: s.FakeToken, Connectors: connectors, tokenKey: s.Config.Slack.TokenKey}, nil
}

// sortedSecretsTokens is a secrets file's token entries, by key.
func sortedSecretsTokens(tokens map[string]TestSecret) []SecretsToken {
	keys := slices.Sorted(maps.Keys(tokens))
	out := make([]SecretsToken, 0, len(keys))
	for _, k := range keys {
		out = append(out, SecretsToken{Key: k, Value: tokens[k]})
	}
	return out
}

// RotateToken rewrites the secrets file with the token key's entry set
// to value (WrittenSecrets.RotateToken). The fake's accepted tokens are
// the test's to change (fakeslack.Server.AcceptToken, RevokeToken).
func (s *SlackHarness) RotateToken(tb testing.TB, value TestSecret) {
	tb.Helper()
	s.Secrets.RotateToken(tb, s.Config.Slack.TokenKey, value)
}

// Health returns the instance's stored health; ok is false before the
// first cycle recorded one.
func (s *SlackHarness) Health(tb testing.TB) (h core.ConnectorHealth, ok bool) {
	tb.Helper()
	h, ok, err := s.Instance().Health(context.Background())
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.Health: %v", err)
	}
	return h, ok
}

// Conversations returns every conversation record of the instance,
// included or not.
func (s *SlackHarness) Conversations(tb testing.TB) []core.ConnectorConversation {
	tb.Helper()
	convs, err := s.Instance().Conversations(context.Background())
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.Conversations: %v", err)
	}
	return convs
}

// IngestState returns a conversation's ingest state; ok is false when
// it has none yet.
func (s *SlackHarness) IngestState(tb testing.TB, conversationID string) (st core.ConnectorIngestState, ok bool) {
	tb.Helper()
	st, err := s.Instance().IngestState(context.Background(), conversationID)
	if errors.Is(err, store.ErrNotFound) {
		return core.ConnectorIngestState{}, false
	}
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.IngestState: %v", err)
	}
	return st, true
}

// StoredCount returns the number of items stored for a conversation of
// the instance: its items' source is the instance and their scope the
// conversation's native ID.
func (s *SlackHarness) StoredCount(tb testing.TB, conversationID string) int64 {
	tb.Helper()
	if _, err := s.Instance().ConversationRef(conversationID); err != nil {
		tb.Fatalf("testkit.SlackHarness.StoredCount: %v", err)
	}
	n, err := s.h.Store.CountItems(context.Background(), store.ListFilter{Source: s.InstanceName, Scope: conversationID})
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.StoredCount: %v", err)
	}
	return n
}

// AdminStatus returns status as the admin sees it: Status for
// the caller declaring the run-time admin secret of the harness's
// secrets file.
func (s *SlackHarness) AdminStatus(tb testing.TB) availability.Status {
	tb.Helper()
	return s.Status(tb, core.DeclareCaller(s.Secrets.AdminSecret.Reveal()))
}

// Status returns status as caller sees it: core's
// status scoping (core.Status, which both status surfaces call) over
// serve's own availability probes (serve.Runtime.BuildAvailabilityProbes
// on the harness's store and the instance's deployment), so the
// connector block is built as serve and `recall status` build it: the
// instance's state, rate-limited flag, thread windows and (admin only)
// per-method request counts from the durable state. It writes the
// instance's connectors.yaml into the state directory, and an empty
// visibility.yaml when there is none, so the deployment resolves as
// `recall status` resolves it there; the deployment's admin secret is
// the harness's secrets file's.
//
// Nothing is dialled: the embedder and chunker probes are healthy
// stand-ins, so the query path is operational and the ingest path's
// state and reason are the connector rules' alone. Row ages, the
// connector rules and the request-count window are judged on the
// harness clock. Each probe runs under ProbeBackstopTimeout, not
// serve's deadline, so what status says never depends on host speed.
func (s *SlackHarness) Status(tb testing.TB, caller core.CallerDeclaration) availability.Status {
	tb.Helper()
	ctx := context.Background()
	d := s.deployment(tb, ctx, "Status")
	return core.Status(ctx, s.statusProbes(d), d.StatusAudience(ctx, s.h.Store, caller))
}

// statusProbes returns Status's availability probes over the harness's
// store and deployment d: serve's own (BuildAvailabilityProbes) with
// healthy embedder and chunker stand-ins, no supervisor block, the
// harness clock and ProbeBackstopTimeout as the per-probe deadline.
//
// Serve's own deadline (availability.DefaultProbeTimeout, 500ms) is
// product behaviour for a live process; on a test host under full-suite
// load an in-process store read can miss it, and a missed
// connector-health read drops the connector block, so a test would fail
// on host speed rather than on what status says. No test of this
// harness exercises a probe timeout; internal/availability's tests pin
// that behaviour.
func (s *SlackHarness) statusProbes(d core.Deployment) *availability.Probes {
	probes := (&serve.Runtime{Store: s.h.Store, Deployment: d}).BuildAvailabilityProbes(io.Discard)
	healthy := availability.HealthCheckFunc(func(context.Context) error { return nil })
	probes.Embedder, probes.Chunker, probes.Supervisor = healthy, healthy, nil
	probes.Now = s.Clock.Now
	probes.Timeout = ProbeBackstopTimeout
	return probes
}

// deployment writes the instance's connectors.yaml into the state
// directory, and an empty visibility.yaml when there is none, and
// resolves the deployment there as `recall status` does, with the
// harness's secrets file's admin secret and the harness clock. what
// names the calling method in failures.
func (s *SlackHarness) deployment(tb testing.TB, ctx context.Context, what string) core.Deployment {
	tb.Helper()
	dir := s.h.StateDir
	s.connectors.Write(tb, dir)
	if _, err := os.Stat(config.VisibilityConfigPath(dir)); errors.Is(err, fs.ErrNotExist) {
		if err := VisibilityEmpty().WriteTo(dir); err != nil {
			tb.Fatalf("testkit.SlackHarness.%s: visibility.yaml: %v", what, err)
		}
	} else if err != nil {
		tb.Fatalf("testkit.SlackHarness.%s: visibility.yaml: %v", what, err)
	}
	d, err := core.ResolveDeploymentStateDirReadOnly(ctx, dir)
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.%s: deployment: %v", what, err)
	}
	loaded, err := config.LoadSecretsFile(s.Secrets.Path, config.SecretsLoadOptions{StateDir: dir})
	if err != nil || loaded == nil {
		tb.Fatalf("testkit.SlackHarness.%s: secrets file: loaded %v, err %v", what, loaded != nil, err)
	}
	d.AdminSecret = loaded.AdminSecret()
	d.Clock = s.Clock
	return d
}

// RequestCounts returns the instance's recorded request figures per Credential
// and method over the 60 minutes up to the harness clock's time, ordered by
// Credential then method (core.ConnectorInstance.RequestCounts): the durable
// counts the runner flushed, as admin status reads them.
func (s *SlackHarness) RequestCounts(tb testing.TB) []core.RequestCountSummary {
	tb.Helper()
	counts, err := s.Instance().RequestCounts(context.Background())
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.RequestCounts: %v", err)
	}
	return counts
}

// Items returns every stored item of the instance, by external ID.
func (s *SlackHarness) Items(tb testing.TB) map[string]coretype.Item {
	tb.Helper()
	return s.items(tb, context.Background())
}

func (s *SlackHarness) items(tb testing.TB, ctx context.Context) map[string]coretype.Item {
	tb.Helper()
	return instanceItems(tb, ctx, s.h.Store, s.InstanceName)
}

// Lexical runs a lexical query for text over the instance's items with
// the open visibility decision (OpenVisibility) and returns at most k
// envelopes.
func (s *SlackHarness) Lexical(tb testing.TB, text string, k int) []coretype.Envelope {
	tb.Helper()
	f, err := core.NewFilter(core.FilterSpec{Source: s.InstanceName})
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.Lexical: filter: %v", err)
	}
	envs, err := core.Query(context.Background(), s.h.Store,
		core.QueryRequest{Filter: f, K: k, Text: text, Mode: coretype.RetrievalModeLexical}, OpenVisibility)
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.Lexical: %v", err)
	}
	return envs
}

// LexicalAs runs a lexical query for text over the instance's items as
// caller, through the caller gate of the deployment Status resolves
// (core.GatedVisibility: membership freshness judged on the harness
// clock against the state directory's visibility.yaml), and returns at
// most k envelopes, or the gate's refusal (a *core.AccessRefusalError)
// or any other query error.
func (s *SlackHarness) LexicalAs(tb testing.TB, caller core.CallerDeclaration, text string, k int) ([]coretype.Envelope, error) {
	tb.Helper()
	ctx := context.Background()
	d := s.deployment(tb, ctx, "LexicalAs")
	f, err := core.NewFilter(core.FilterSpec{Source: s.InstanceName})
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.LexicalAs: filter: %v", err)
	}
	return core.Query(ctx, s.h.Store,
		core.QueryRequest{Filter: f, K: k, Text: text, Mode: coretype.RetrievalModeLexical, Caller: caller}, core.GatedVisibility(d))
}

// DrainQueues drains the pending work the cycles enqueued with the
// existing in-process workers and fakes, as JSONLHarness.DrainQueues
// does.
func (s *SlackHarness) DrainQueues(tb testing.TB) {
	tb.Helper()
	drainConnectorQueues(tb, s.h)
}

// SlackServeOptions configures StartSlackServe. The zero value serves
// ConnectorsSlack's instance with a token the fake accepts, an empty
// visibility.yaml (enforced mode) and a fresh admin secret.
type SlackServeOptions struct {
	// Serve is passed to StartServe. StateDir empty means a fresh
	// tb.TempDir(); Connectors, Secrets and ConnectorBaseURL are the
	// harness's; Visibility nil means VisibilityEmpty().
	Serve ServeOptions

	// Instance, TokenKey, Token and NoToken are as in SlackOptions.
	Instance []SlackInstanceOption
	TokenKey string
	Token    TestSecret
	NoToken  bool

	// Fake configures the fake (PageSize, Scenario). Token is the
	// harness's FakeToken; Now nil means time.Now, since serve runs on
	// the wall clock.
	Fake fakeslack.Options
}

// SlackServe is a recall serve over one slack instance pointed at the
// fake.
type SlackServe struct {
	*ServeHarness
	// Fake is the fake Slack Web API serve calls.
	Fake *fakeslack.Server
	// FakeToken is the token the fake accepted at start.
	FakeToken TestSecret
	// Connectors is the connectors.yaml written (RestartWithInstance
	// replaces it).
	Connectors ConnectorsFixture

	tokenKey string // the instance's token_key
}

// StartSlackServe starts the fake and a recall serve over one slack
// instance whose Web API calls go to it (see the file comment). Errors
// are returned, as StartServe's are.
func StartSlackServe(tb testing.TB, o SlackServeOptions) (*SlackServe, error) {
	tb.Helper()
	if o.TokenKey == "" {
		o.TokenKey = SecretsTokenKey
	}
	now := o.Fake.Now
	if now == nil {
		now = time.Now
	}
	fake, fakeToken := startSlackFake(tb, o.Fake, now)
	connectors := ConnectorsSlack(append([]SlackInstanceOption{SlackTokenKey(o.TokenKey)}, o.Instance...)...)

	so := o.Serve
	if so.StateDir == "" {
		so.StateDir = tb.TempDir()
	}
	if so.Visibility == nil {
		v := VisibilityEmpty()
		so.Visibility = &v
	}
	so.Connectors = &connectors
	so.Secrets = &SecretsFixture{Tokens: slackSecretsTokens(o.TokenKey, o.Token, fakeToken, o.NoToken)}
	so.ConnectorBaseURL = fake.URL()
	srv, err := StartServe(tb, so)
	if err != nil {
		return nil, err
	}
	return &SlackServe{ServeHarness: srv, Fake: fake, FakeToken: fakeToken, Connectors: connectors, tokenKey: o.TokenKey}, nil
}

// Restart models a serve restart (a fresh serve authenticates
// at its first cycle): it stops serve and starts a new one over the same
// state directory, environment and fake, reading the same secrets file as
// it is now (a rotated token, a changed admin secret kept). The
// embedded ServeHarness is replaced, so its Output starts empty: read
// the stopped serve's output before calling Restart. Errors are
// returned, as StartServe's are.
func (s *SlackServe) Restart(tb testing.TB) error {
	tb.Helper()
	return s.restart(tb, nil)
}

// RestartWithInstance is Restart with a changed connectors.yaml (a bot
// dropped from dm_bots_only, say): serve is stopped, the state
// directory's connectors.yaml is replaced by ConnectorsSlack with the
// instance's token key and opts, which replace the options it was
// started with (pass every option the restarted instance keeps), and a
// new serve starts over it. Connectors follows it. Errors are returned,
// as StartServe's are (an invalid instance makes serve refuse to start).
func (s *SlackServe) RestartWithInstance(tb testing.TB, opts ...SlackInstanceOption) error {
	tb.Helper()
	connectors := ConnectorsSlack(append([]SlackInstanceOption{SlackTokenKey(s.tokenKey)}, opts...)...)
	if err := s.restart(tb, &connectors); err != nil {
		return err
	}
	s.Connectors = connectors
	return nil
}

// restart stops serve and starts a new one over the same state
// directory, environment and fake, writing connectors first when it is
// not nil.
func (s *SlackServe) restart(tb testing.TB, connectors *ConnectorsFixture) error {
	tb.Helper()
	if err := s.ServeHarness.Close(); err != nil {
		return err
	}
	// Env already ends with the secrets file's pins.
	srv, err := StartServe(tb, ServeOptions{
		StateDir:         s.StateDir,
		Env:              s.Env,
		Connectors:       connectors,
		ConnectorBaseURL: s.Fake.URL(),
	})
	if err != nil {
		return err
	}
	srv.Secrets = s.Secrets
	s.ServeHarness = srv
	return nil
}
