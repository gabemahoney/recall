package testkit

// The Slack harness shares one fake, test-owned secrets file and clock across
// ordered Readers and instances. Load drives real runners in process;
// StartSlackServe exercises the production scheduler. ForInstance selects an
// instance's health, counts and stored results without flattening attribution.
//
// Restart models a new process. Rebuild retains the shared auth window.
// RestartWithInstance replaces the selected instance's Reader configuration;
// RotateReaderToken changes only one secrets-file entry. ServeState carries
// all instances and current secrets into serve over prepared timestamps.
//
// In-process client waits use TestClock.Sleep with production deadlines. Served
// children default to a 1 ms creation wait; explicit Env entries can override
// it or restore the production wait. Handoff waits and rate caps stay intact.
// In-process time otherwise moves only by explicit Advance or opt-in
// RequestClockStep. For stale membership, start at SlackPrepareClock(span)
// and keep total advances
// (including client waits) within span, with an extra cycle margin for serve.
// SlackDMListFake and SlackDMRosterReaders supply the shared DM family.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// SecretsForScan returns the admin, accepted Reader and current file values,
// covering both sides of token rotation. Use it for per-sample retry scans.
func (s *SlackHarness) SecretsForScan() []TestSecret {
	secrets := []TestSecret{s.Secrets.AdminSecret}
	secrets = append(secrets, slices.Collect(maps.Values(s.ReaderTokens))...)
	return append(secrets, slices.Collect(maps.Values(s.Secrets.Tokens))...)
}

// RequireSlackNoSecrets scans diagnostic and JSON forms before a later assertion
// can expose values. Extra secrets cover injected or previously rotated values.
// Values without a JSON form (such as errors or request maps) still get scanned.
func RequireSlackNoSecrets(tb testing.TB, s *SlackHarness, location string, value any, extra ...TestSecret) {
	tb.Helper()
	secrets := append(s.SecretsForScan(), extra...)
	data := []byte(fmt.Sprintf("%+v", value))
	if encoded, err := json.Marshal(value); err == nil {
		data = append(data, encoded...)
	}
	AssertNoSecrets(tb, location, data, secrets...)
	if CountSecretMatches(data, secrets...) != 0 {
		tb.FailNow()
	}
}

// SlackDefaultSettings are the cycle settings of the in-process Slack
// harness unless SlackOptions.Settings is set: as JSONLDefaultSettings,
// a backfill budget and the production default poster refresh period.
var SlackDefaultSettings = connector.Settings{
	BackfillBudget:      time.Minute,
	PosterRefreshPeriod: 30 * time.Minute,
}

// SlackReaderOptions defines a Reader and its fake identity. Token overrides
// the written value for negative cases; AcceptedToken supplies an existing
// generated token for alias/duplicate tests. Both default to a fresh bot token.
// Name defaults to Key and labels only fake observations, never credentials.
type SlackReaderOptions struct {
	Key, Name, TeamID, UserID string
	Token, AcceptedToken      TestSecret
	NoToken                   bool
}

// SlackInstanceOptions adds one instance on the shared fake and state directory.
// Instance supplies timing/disabled options; Readers supplies ordered keys.
type SlackInstanceOptions struct {
	Name     string
	Readers  []SlackReaderOptions
	Instance []SlackInstanceOption
}

type slackHarnessGroup struct {
	instances []*SlackHarness
	window    *slackconn.AuthWindow
	fixture   ConnectorsFixture
}

type slackSetup struct {
	config   config.ConnectorsConfig
	fixture  ConnectorsFixture
	fake     *fakeslack.Server
	accepted map[string]TestSecret
	secrets  []SecretsToken
}

// prepareSlack is the shared in-process/served setup. All tokens are generated
// here or supplied as TestSecret; fake labels are independent of token bytes.
func prepareSlack(tb testing.TB, instances []SlackInstanceOptions, readers []SlackReaderOptions, opts []SlackInstanceOption, key string, token TestSecret, noToken bool, fake fakeslack.Options, now func() time.Time) slackSetup {
	tb.Helper()
	if len(instances) == 0 {
		if readers == nil {
			readers = []SlackReaderOptions{{Key: key, Token: token, NoToken: noToken}}
		}
		instances = []SlackInstanceOptions{{Name: ConnectorsInstanceWork, Readers: readers, Instance: opts}}
	} else if readers != nil || len(opts) != 0 || !token.IsZero() || noToken {
		tb.Fatalf("testkit: Instances replaces the single-instance Reader options")
	}
	setup := slackSetup{accepted: map[string]TestSecret{}}
	var spec ConnectorsSpec
	registered := map[string]fakeslack.Token{}
	fake.Tokens, fake.Now = nil, now
	for _, instance := range instances {
		if instance.Name == "" {
			tb.Fatalf("testkit: a Slack instance needs a name")
		}
		var keys []string
		for _, r := range instance.Readers {
			if r.Key == "" {
				r.Key = SecretsTokenKey
			}
			if r.Name == "" {
				r.Name = r.Key
			}
			if r.TeamID == "" {
				r.TeamID = fakeslack.TeamID
			}
			if r.UserID == "" {
				r.UserID = fakeslack.UserBot
			}
			accepted := r.AcceptedToken
			if accepted.IsZero() {
				accepted = NewSlackBotToken(tb)
			}
			entry := fakeslack.Token{Value: accepted.Reveal(), Name: r.Name, TeamID: r.TeamID, UserID: r.UserID}
			if prior, exists := registered[entry.Value]; exists {
				if prior.TeamID != entry.TeamID || prior.UserID != entry.UserID {
					tb.Fatalf("testkit: aliased token has inconsistent fake identity")
				}
			} else {
				registered[entry.Value] = entry
				fake.Tokens = append(fake.Tokens, entry)
			}
			setup.accepted[r.Key] = accepted
			if !r.NoToken {
				value := r.Token
				if value.IsZero() {
					value = accepted
				}
				setup.secrets = append(setup.secrets, SecretsToken{Key: r.Key, Value: value})
			}
			keys = append(keys, r.Key)
		}
		b := connectorsSlackBuild{spec: SlackInstanceSpec{Name: instance.Name, Readers: keys}}
		for _, o := range instance.Instance {
			o(&b)
		}
		spec.Instances = append(spec.Instances, b.spec.Entry())
		if b.cycleInterval > 0 {
			if spec.CycleInterval != "" && spec.CycleInterval != b.cycleInterval.String() {
				tb.Fatalf("testkit: instances must share cycle_interval")
			}
			spec.CycleInterval = b.cycleInterval.String()
		}
	}
	setup.fixture = connectorsValid("slack-readers", spec)
	var err error
	setup.config, err = config.ParseConnectorsConfig(config.ConnectorsConfigFileName, setup.fixture.Data)
	if err != nil {
		tb.Fatalf("testkit: Slack configuration: %v", err)
	}
	setup.fake = fakeslack.Start(tb, fake)
	return setup
}

func (g *slackHarnessGroup) configs() []config.ConnectorInstanceConfig {
	out := make([]config.ConnectorInstanceConfig, 0, len(g.instances))
	for _, s := range g.instances {
		out = append(out, s.Config)
	}
	return out
}

// slackConfigFixture preserves global settings while replacing entries. An
// explicit cycle override also updates the default budget, as SlackCycleInterval
// does when creating a fixture.
func slackConfigFixture(tb testing.TB, instances []config.ConnectorInstanceConfig, previous ConnectorsFixture, cycle time.Duration) ConnectorsFixture {
	tb.Helper()
	cfg, err := config.ParseConnectorsConfig(config.ConnectorsConfigFileName, previous.Data)
	if err != nil {
		tb.Fatalf("testkit: prior Slack configuration: %v", err)
	}
	spec := ConnectorsSpec{CycleInterval: cfg.CycleInterval.String(), BackfillBudget: cfg.BackfillBudget.String(), PosterRefreshPeriod: cfg.PosterRefreshPeriod.String()}
	if cycle > 0 {
		spec.CycleInterval = cycle.String()
		spec.BackfillBudget = config.DefaultBackfillBudget(cycle).String()
	}
	for _, in := range instances {
		sc := in.Slack
		spec.Instances = append(spec.Instances, (SlackInstanceSpec{Name: in.Name, Disabled: !in.Enabled, Readers: append([]string{}, sc.Readers...), ThreadHorizon: sc.ThreadHorizon.String(), ThreadRereadWindow: sc.ThreadRereadWindow.String(), RescanWindow: sc.RescanWindow.String(), RescanPeriod: sc.RescanPeriod.String()}).Entry())
	}
	fixture := connectorsValid("slack-readers", spec)
	if _, err := config.ParseConnectorsConfig(config.ConnectorsConfigFileName, fixture.Data); err != nil {
		tb.Fatalf("testkit: changed Slack configuration: %v", err)
	}
	return fixture
}

func (g *slackHarnessGroup) refreshFixture(tb testing.TB, cycle time.Duration) {
	g.fixture = slackConfigFixture(tb, g.configs(), g.fixture, cycle)
}

// ForInstance selects a runner and observations on the same shared state.
func (s *SlackHarness) ForInstance(tb testing.TB, name string) *SlackHarness {
	tb.Helper()
	for _, in := range s.group.instances {
		if in.InstanceName == name {
			return in
		}
	}
	tb.Fatalf("testkit.SlackHarness.ForInstance: unknown instance")
	return nil
}

// CycleAll runs every enabled instance once, in configuration order.
func (s *SlackHarness) CycleAll(tb testing.TB) map[string]connector.CycleReport {
	tb.Helper()
	out := map[string]connector.CycleReport{}
	for _, in := range s.group.instances {
		if in.Config.Enabled {
			out[in.InstanceName] = in.Cycle(tb)
		}
	}
	return out
}

// Rebuild simulates a same-process connector rebuild, retaining the group's
// auth window. Other instances and their live clients are unchanged.
func (s *SlackHarness) Rebuild(tb testing.TB) { tb.Helper(); s.build(tb) }

// RotateReaderToken rewrites only the named key; fake acceptance is controlled
// independently through AcceptBotToken, RotateToken and RevokeNamedToken.
func (s *SlackHarness) RotateReaderToken(tb testing.TB, key string, value TestSecret) {
	tb.Helper()
	if !slices.Contains(s.Config.Slack.Readers, key) {
		tb.Fatalf("testkit: Reader key is not configured on this instance")
	}
	s.Secrets.RotateToken(tb, key, value)
}

// RemoveReaderToken removes a file entry without changing configuration.
func (s *SlackHarness) RemoveReaderToken(tb testing.TB, key string) {
	tb.Helper()
	s.Secrets.RemoveToken(tb, key)
}

// RotateReaderToken rewrites a configured Reader's entry in a served harness.
func (s *SlackServe) RotateReaderToken(tb testing.TB, key string, value TestSecret) {
	tb.Helper()
	for _, in := range s.instances {
		if slices.Contains(in.Slack.Readers, key) {
			s.Secrets.RotateToken(tb, key, value)
			return
		}
	}
	tb.Fatalf("testkit: Reader key is not configured")
}

// SlackChannelReaders configures the distinct bots joined to both channels by
// fakeslack.WithChannelReaders. Use it in Readers on either harness, with the
// decorated scenario in Fake.Scenario. Omitting Readers keeps the concise
// UserBot Reader, which can also read both channels in that scenario.
func SlackChannelReaders() []SlackReaderOptions {
	return []SlackReaderOptions{
		{Key: SecretsTokenKey, UserID: fakeslack.UserBot},
		{Key: SecretsTokenKeyOther, UserID: fakeslack.UserDMBotPrivate},
	}
}

// SlackTwoWorkspaceInstances is a pair of independently bound instances for
// fakeslack.BotScenario, shared by in-process and served options.
func SlackTwoWorkspaceInstances() []SlackInstanceOptions {
	return []SlackInstanceOptions{
		{Name: ConnectorsInstanceWork, Readers: []SlackReaderOptions{{Key: SecretsTokenKey, UserID: fakeslack.UserDMBotPublic}}},
		{Name: ConnectorsInstanceHome, Readers: []SlackReaderOptions{{Key: SecretsTokenKeyOther, UserID: fakeslack.BotWorkspaceUser, TeamID: fakeslack.BotTeamID}}},
	}
}

// SlackOptions selects the Slack path of Load (Options.Slack). The zero
// value is one bot Reader under SecretsTokenKey, run for no cycles.
type SlackOptions struct {
	// Readers replaces the concise single-Reader settings below.
	Readers []SlackReaderOptions
	// Instances selects several named instances, replacing Readers/Instance.
	Instances []SlackInstanceOptions
	// Instance are SlackInstanceOption values applied after the
	// harness's ordered Reader keys.
	Instance []SlackInstanceOption

	// TokenKey is the concise single Reader's secrets-file key.
	// Empty means SecretsTokenKey.
	TokenKey string

	// Token is the value written under TokenKey. Zero means FakeToken,
	// the token the fake accepts.
	Token TestSecret

	// NoToken writes the secrets file without TokenKey (Token is then
	// ignored).
	NoToken bool

	// Fake configures the fake (PageSize, Scenario). Tokens and Now
	// are supplied by the harness's Readers and Clock.Now.
	Fake fakeslack.Options

	// Cycles is the number of cycles Load runs. Zero runs none, so a
	// test can start from a connector that has sent nothing.
	Cycles int

	// Clock is the harness clock. Nil means a new TestClock at
	// ContractEpoch.
	Clock *TestClock

	// Settings are the runner's cycle settings. Nil means
	// SlackDefaultSettings.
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
	group *slackHarnessGroup
	// ReaderTokens contains generated accepted values, indexed by safe Reader key.
	ReaderTokens map[string]TestSecret
	h            *Handle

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
	// FakeToken is this instance's first Reader token accepted at start.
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
	setup := prepareSlack(tb, so.Instances, so.Readers, so.Instance, so.TokenKey, so.Token, so.NoToken, so.Fake, so.Clock.Now)
	secrets := WriteSecretsFile(tb, SecretsFixture{Tokens: setup.secrets})
	window, err := slackconn.NewAuthWindow(so.Clock)
	if err != nil {
		tb.Fatalf("testkit.Load: auth window: %v", err)
	}
	group := &slackHarnessGroup{window: window, fixture: setup.fixture}

	writeLoadVisibility(tb, stateDir, opt.Visibility)
	ensureDefaultFakeModelConfig(tb, stateDir)
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.Load: open store at %q: %v", stateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	h := &Handle{Store: s, Sink: core.NewIngestSink(s), StateDir: stateDir}
	gate := &FakeIngestGate{}
	for _, instance := range setup.config.Instances {
		sh := &SlackHarness{
			h: h, group: group, InstanceName: instance.Name, Config: instance,
			Clock: so.Clock, Fake: setup.fake, FakeToken: setup.accepted[instance.Slack.Readers[0]],
			ReaderTokens: setup.accepted, Secrets: secrets, Gate: gate, Settings: settings,
			client: so.Client, requestStep: so.RequestClockStep, noRescan: so.NoRescan,
		}
		group.instances = append(group.instances, sh)
		sh.build(tb)
	}
	sh := group.instances[0]
	h.Slack = sh
	for range so.Cycles {
		sh.CycleAll(tb)
	}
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
// SlackServeOptions.Fake, with SlackDMRosterReaders in Readers.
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

// slackInstanceConfig renders ConnectorsSlack with the Reader keys and opts,
// returning its parsed instance and any explicit global cycle override.
func slackInstanceConfig(tb testing.TB, keys []string, opts []SlackInstanceOption) (config.ConnectorInstanceConfig, time.Duration) {
	tb.Helper()
	var cycle time.Duration
	fixture := ConnectorsSlack(SlackReaders(keys...), func(b *connectorsSlackBuild) {
		for _, o := range opts {
			o(b)
		}
		cycle = b.cycleInterval
	})
	cfg, err := config.ParseConnectorsConfig(config.ConnectorsConfigFileName, fixture.Data)
	if err != nil {
		tb.Fatalf("testkit: Slack instance: %v", err)
	}
	if len(cfg.Instances) != 1 || cfg.Instances[0].Slack == nil {
		tb.Fatalf("testkit: Slack instance: the fixture holds %d instances, want one slack instance", len(cfg.Instances))
	}
	return cfg.Instances[0], cycle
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
		ThreadHorizon:      sc.ThreadHorizon,
		ThreadRereadWindow: sc.ThreadRereadWindow,
		RescanWindow:       sc.RescanWindow,
		RescanPeriod:       sc.RescanPeriod,
		Client: slackconn.ClientConfig{
			BaseURL:    s.Fake.URL(),
			Clock:      s.Clock,
			AuthWindow: s.group.window,
		},
	}
	if s.noRescan {
		cfg.RescanWindow, cfg.RescanPeriod = 0, 0
	}
	for _, key := range sc.Readers {
		cfg.Readers = append(cfg.Readers, slackconn.ReaderConfig{
			Key: key, Token: slackSecretsFileToken(s.Secrets.Path, s.h.StateDir, key),
			ConfigureClient: func(cc *slackconn.ClientConfig) {
				if s.client != nil {
					s.client(cc)
				}
				if s.requestStep > 0 {
					cc.Transport = clockStepTransport{clock: s.Clock, step: s.requestStep, next: cc.Transport}
				}
			},
		})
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
	if !s.Config.Enabled {
		return connector.CycleReport{}
	}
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
	window, err := slackconn.NewAuthWindow(s.Clock)
	if err != nil {
		tb.Fatalf("testkit.SlackHarness.Restart: auth window: %v", err)
	}
	s.group.window = window
	for _, instance := range s.group.instances {
		instance.build(tb)
	}
}

// RestartWithInstance replaces this instance using its current Reader keys
// as defaults. SlackReaders can remove, reorder or replace keys; no removed
// key or secret is restored. Other instances retain their configuration.
func (s *SlackHarness) RestartWithInstance(tb testing.TB, opts ...SlackInstanceOption) {
	tb.Helper()
	var cycle time.Duration
	s.Config, cycle = slackInstanceConfig(tb, s.Config.Slack.Readers, append([]SlackInstanceOption{SlackInstanceName(s.InstanceName)}, opts...))
	s.InstanceName = s.Config.Name
	s.group.refreshFixture(tb, cycle)
	s.Restart(tb)
}

// SlackPrepareClock returns a harness clock (SlackOptions.Clock) starting
// span before the wall clock, in whole seconds. Budget span for all explicit
// advances and client sleeps, including startup and duplicate-promotion waits.
// Before ServeState, advance explicitly to the intended age boundary without
// exceeding span. If the served follow-up waits for another cycle, reserve
// one extra cycle step in span so second-resolution snapshot times can differ.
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
// The served client's creation wait defaults to 1 ms; o.Env can override it,
// including an empty SlackStartWaitEnvVar entry to restore production waiting.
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
	connectors := s.group.fixture
	o.Connectors = &connectors
	o.Secrets = &SecretsFixture{AdminSecret: s.Secrets.AdminSecret, Tokens: sortedSecretsTokens(s.Secrets.Tokens)}
	o.ConnectorBaseURL = s.Fake.URL()
	o.Env = slackServeEnv(o.Env)
	srv, err := StartServe(tb, o)
	if err != nil {
		return nil, err
	}
	return &SlackServe{ServeHarness: srv, Fake: s.Fake, FakeToken: s.FakeToken, Connectors: connectors, instances: s.group.configs(), ReaderTokens: s.ReaderTokens}, nil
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
	s.group.fixture.Write(tb, dir)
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
	Readers   []SlackReaderOptions
	Instances []SlackInstanceOptions
	// Serve is passed to StartServe. StateDir empty means a fresh
	// tb.TempDir(); Connectors, Secrets and ConnectorBaseURL are the
	// harness's; Visibility nil means VisibilityEmpty().
	Serve ServeOptions

	// Instance applies options to the single instance, as in SlackOptions.
	Instance []SlackInstanceOption

	// Fake configures the fake (PageSize, Scenario). Tokens come
	// from Readers; Now nil means time.Now, since serve uses the wall clock.
	Fake fakeslack.Options
}

// SlackServe is a recall serve over Slack instances pointed at one fake.
type SlackServe struct {
	*ServeHarness
	// Fake is the fake Slack Web API serve calls.
	Fake *fakeslack.Server
	// FakeToken is the initial Reader token used by concise single-Reader tests.
	FakeToken TestSecret
	// Connectors is the connectors.yaml written (RestartWithInstance
	// replaces it).
	Connectors ConnectorsFixture

	instances    []config.ConnectorInstanceConfig
	ReaderTokens map[string]TestSecret
}

// StartSlackServe starts the fake and a recall serve whose Slack instance
// calls go to it (see the file comment). The client's creation wait defaults
// to 1 ms; Serve.Env can override it, including an empty SlackStartWaitEnvVar
// entry to restore production waiting. Errors are returned, as StartServe's are.
func StartSlackServe(tb testing.TB, o SlackServeOptions) (*SlackServe, error) {
	tb.Helper()
	now := o.Fake.Now
	if now == nil {
		now = time.Now
	}
	setup := prepareSlack(tb, o.Instances, o.Readers, o.Instance, SecretsTokenKey, TestSecret{}, false, o.Fake, now)
	connectors := setup.fixture

	so := o.Serve
	if so.StateDir == "" {
		so.StateDir = tb.TempDir()
	}
	if so.Visibility == nil {
		v := VisibilityEmpty()
		so.Visibility = &v
	}
	so.Connectors = &connectors
	so.Secrets = &SecretsFixture{Tokens: setup.secrets}
	so.ConnectorBaseURL = setup.fake.URL()
	so.Env = slackServeEnv(so.Env)
	srv, err := StartServe(tb, so)
	if err != nil {
		return nil, err
	}
	return &SlackServe{ServeHarness: srv, Fake: setup.fake, FakeToken: setup.accepted[setup.config.Instances[0].Slack.Readers[0]], Connectors: connectors, instances: setup.config.Instances, ReaderTokens: setup.accepted}, nil
}

// slackServeEnv copies caller entries after the harness default so explicit
// overrides (including empty opt-outs) win and survive served restarts.
func slackServeEnv(env []string) []string {
	return append([]string{serve.SlackStartWaitEnvVar + "=1"}, env...)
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

// RestartWithInstance replaces the first instance's Reader configuration.
// Use RestartInstance to select a named instance.
func (s *SlackServe) RestartWithInstance(tb testing.TB, opts ...SlackInstanceOption) error {
	tb.Helper()
	return s.RestartInstance(tb, s.instances[0].Name, opts...)
}

// RestartInstance replaces one instance's configuration and restarts serve.
func (s *SlackServe) RestartInstance(tb testing.TB, name string, opts ...SlackInstanceOption) error {
	tb.Helper()
	next := append([]config.ConnectorInstanceConfig(nil), s.instances...)
	found := false
	var cycle time.Duration
	for i, in := range next {
		if in.Name == name {
			next[i], cycle = slackInstanceConfig(tb, in.Slack.Readers, append([]SlackInstanceOption{SlackInstanceName(name)}, opts...))
			found = true
		}
	}
	if !found {
		tb.Fatalf("testkit.SlackServe.RestartInstance: unknown instance")
	}
	connectors := slackConfigFixture(tb, next, s.Connectors, cycle)
	s.instances = next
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
