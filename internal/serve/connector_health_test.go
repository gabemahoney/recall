package serve_test

// Connector health and the ingest source as serve wires them into
// status.
//
// Scope: what the store-backed health source hands the aggregator (one
// record per enabled instance, sorted by name; a disabled instance's
// row ignored, even in auth error; an enabled instance with no row
// unrecorded; per-instance Tenants even before health or without
// Credentials; the line of a malformed_source state parsed from the
// stored detail, its free text never passed on; the rate-limited flag
// and the per-method request counts over the window on the probes'
// clock), when there is no
// source (open mode, a config error), and when the deployment has an
// ingest source (at least one instance configured, enabled or not).
// Each case runs against both providers, the resident
// process's (Runtime.BuildAvailabilityProbes) and the one-shot CLI's
// (OpenOneshotAvailability with WithOneshotDeployment), so both status
// surfaces read the same durable rows the same way. Only the connector
// seam and the ingest-source signal are read: the other probes would
// dial sidecars.
// The connector read runs under testkit.ProbeBackstopTimeout, not serve's
// per-probe deadline, so a read slower than serve's deadline on a loaded
// host still hands over its records.
//
// The D-1 Credential fixture also follows durable reports and Tenant through this source,
// aggregation and core scoping; renderer packages reuse its expected values.
// Not here: the aggregation matrix itself
// (internal/availability/aggregator_test.go), the per-probe deadline
// itself (internal/availability/probes_test.go), the slow source the
// slow-read case wraps around a provider's
// (testkit/slow_connector_health_test.go), the status wire shape and
// rendering (internal/availability/status_serialization_test.go,
// cmd/recall/status_test.go), and the scheduler.

import (
	"context"
	"encoding/json"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
	"github.com/gabemahoney/recall/testkit/fakeslack"
)

// healthLastOK is the last successful cycle the recorded rows carry. It
// is whole seconds in UTC, as the store keeps it.
var healthLastOK = time.Date(2026, 3, 4, 12, 0, 0, 0, time.UTC)

// healthProvider builds a status provider over the state directory dir
// (whose store is s) for the resolved deployment dep.
type healthProvider func(t *testing.T, s *store.Store, dir string, dep core.Deployment) *availability.Probes

// healthProviders are the two status providers, by surface.
var healthProviders = map[string]healthProvider{
	"resident": func(t *testing.T, s *store.Store, _ string, dep core.Deployment) *availability.Probes {
		rt := &serve.Runtime{Store: s, Deployment: dep}
		return rt.BuildAvailabilityProbes(io.Discard)
	},
	"oneshot": func(t *testing.T, _ *store.Store, dir string, dep core.Deployment) *availability.Probes {
		t.Helper()
		o, err := serve.OpenOneshotAvailability(dir, io.Discard, serve.WithOneshotDeployment(dep))
		if err != nil {
			t.Fatalf("OpenOneshotAvailability: %v", err)
		}
		t.Cleanup(func() { _ = o.Close() })
		p, ok := o.Provider.(*availability.Probes)
		if !ok {
			t.Fatalf("one-shot Provider is %T, want *availability.Probes", o.Provider)
		}
		return p
	},
}

// openHealthStore opens a store in a fresh state directory.
func openHealthStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, dir
}

// writeHealth records one instance's health row.
func writeHealth(t *testing.T, s *store.Store, instance string, u store.HealthUpdate) {
	t.Helper()
	if err := s.UpdateConnectorHealth(context.Background(), instance, u); err != nil {
		t.Fatalf("UpdateConnectorHealth(%q): %v", instance, err)
	}
}

// healthInstance is one jsonl instance entry.
func healthInstance(name string, enabled bool) config.ConnectorInstanceConfig {
	return config.ConnectorInstanceConfig{Name: name, Kind: config.ConnectorKindJSONL, Enabled: enabled}
}

// healthDeployment is a connector deployment over instances.
func healthDeployment(instances ...config.ConnectorInstanceConfig) core.Deployment {
	return core.Deployment{
		Kind:   core.DeploymentConnector,
		Config: core.DeploymentConfig{Connectors: config.ConnectorsConfig{Present: true, Instances: instances}},
	}
}

// healthBaseStatus is Aggregate's verdict with every existing
// condition clear.
func healthBaseStatus() availability.Status {
	up := availability.ProbeResult{Up: true}
	return availability.Aggregate(up, up, up, up, availability.UpgradeProbeResult{})
}

// readHealth runs the provider's connector probe on a clock one minute
// after healthLastOK, under testkit.ProbeBackstopTimeout.
func readHealth(t *testing.T, p *availability.Probes) availability.ConnectorProbeResult {
	t.Helper()
	probe := availability.Probes{
		Connectors: p.Connectors,
		Now:        func() time.Time { return healthLastOK.Add(time.Minute) },
		Timeout:    testkit.ProbeBackstopTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	return probe.ProbeConnectors(ctx)
}

// TestConnectorHealthSource_EnabledInstancesOnly pins the records both
// providers read. The disabled instance's auth row is ignored although
// its name sorts first, so the ingest reason names the enabled instance
// with no recorded health. The malformed_source detail names a
// conversation; only its line reaches status.
func TestConnectorHealthSource_EnabledInstancesOnly(t *testing.T) {
	const (
		work     = testkit.ConnectorsInstanceWork
		home     = testkit.ConnectorsInstanceHome
		archive  = testkit.ConnectorsInstanceDisabled
		renamed  = testkit.ConnectorsInstanceRenamed
		badLine  = 12
		malClass = string(ingest.ClassMalformedSource)
	)
	detail := (&ingest.Error{Class: ingest.ClassMalformedSource, Line: badLine, Detail: "conversation " + testkit.JSONLChannelOne}).HealthDetail()

	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			s, dir := openHealthStore(t)
			writeHealth(t, s, work, store.HealthUpdate{State: malClass, ErrorDetail: detail, LastSuccessfulCycleAt: healthLastOK})
			writeHealth(t, s, archive, store.HealthUpdate{State: string(ingest.ClassAuth), LastSuccessfulCycleAt: healthLastOK})
			writeHealth(t, s, renamed, store.HealthUpdate{State: availability.ConnectorStateOK, LastSuccessfulCycleAt: healthLastOK})
			// File order, not name order; renamed has a row but no entry.
			dep := healthDeployment(healthInstance(work, true), healthInstance(archive, false), healthInstance(home, true))

			p := provider(t, s, dir, dep)
			// Capture configuration before binding. The next read must see the
			// durable Tenant even without health or configured Credentials.
			for name, tenant := range map[string]string{
				work: testkit.StatusTenantID, home: testkit.StatusTenantOther,
				archive: "T_DISABLED", renamed: "T_UNCONFIGURED",
			} {
				testkit.BindStatusTenant(t, s, name, tenant)
			}
			got := readHealth(t, p)
			if got.Err != nil {
				t.Fatalf("ProbeConnectors Err = %v", got.Err)
			}
			want := []availability.ConnectorHealthRecord{
				{Name: home, TenantID: testkit.StatusTenantOther},
				{Name: work, Recorded: true, State: malClass, Line: badLine, LastSuccessfulCycleAt: healthLastOK, TenantID: testkit.StatusTenantID},
			}
			if len(got.Records) != len(want) {
				t.Fatalf("records = %+v, want %+v", got.Records, want)
			}
			for i := range want {
				g, w := got.Records[i], want[i]
				if !reflect.DeepEqual(g, w) {
					t.Errorf("record %d = %+v, want %+v", i, g, w)
				}
			}

			status := availability.AggregateConnectors(healthBaseStatus(), got)
			if want := availability.FormatConnectorStaleReason(home, ""); status.Ingest.Reason != want {
				t.Errorf("ingest reason = %q, want %q (the disabled %q's auth error ignored)", status.Ingest.Reason, want, archive)
			}
			body, err := json.Marshal(status)
			if err != nil {
				t.Fatalf("marshal status: %v", err)
			}
			for _, leak := range []string{testkit.JSONLChannelOne, detail, archive, renamed, "T_DISABLED", "T_UNCONFIGURED"} {
				if strings.Contains(string(body), leak) {
					t.Errorf("status carries %q:\n%s", leak, body)
				}
			}
			// Tenant withholding must work independently of Credentials too.
			public := core.Status(t.Context(), credentialHealthStatus{st: status}, core.StatusAudience{})
			publicRaw, err := json.Marshal(public)
			if err != nil {
				t.Fatal(err)
			}
			for _, withheld := range []string{`"` + testkit.ConnectorFieldTenantID + `"`, testkit.StatusTenantID, testkit.StatusTenantOther} {
				if strings.Contains(string(publicRaw), withheld) {
					t.Fatal("credential-free non-admin status leaked a Tenant")
				}
			}
			if status.Connectors[0].TenantID != testkit.StatusTenantOther || status.Connectors[1].TenantID != testkit.StatusTenantID {
				t.Fatal("scoping mutated the credential-free provider's Tenants")
			}
		})
	}
}

// TestConnectorHealthSource_LineOnlyForMalformedSource pins that a line
// in the stored detail reaches status only for a malformed_source
// state: the same "line N;..." detail under another state yields no
// line.
func TestConnectorHealthSource_LineOnlyForMalformedSource(t *testing.T) {
	const (
		work    = testkit.ConnectorsInstanceWork
		badLine = 7
	)
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			for _, class := range []ingest.ErrorClass{ingest.ClassSourceUnavailable, ingest.ClassInternal} {
				s, dir := openHealthStore(t)
				detail := (&ingest.Error{Class: class, Line: badLine, Detail: "read failed"}).HealthDetail()
				if ingest.HealthDetailLine(detail) != badLine {
					t.Fatalf("test invariant: detail %q carries no line %d", detail, badLine)
				}
				writeHealth(t, s, work, store.HealthUpdate{State: string(class), ErrorDetail: detail, LastSuccessfulCycleAt: healthLastOK})

				got := readHealth(t, provider(t, s, dir, healthDeployment(healthInstance(work, true))))
				if got.Err != nil {
					t.Fatalf("%s: ProbeConnectors Err = %v", class, got.Err)
				}
				if len(got.Records) != 1 || got.Records[0].State != string(class) || got.Records[0].Line != 0 {
					t.Errorf("%s: records = %+v, want one %q record with no line", class, got.Records, class)
				}
			}
		})
	}
}

// TestConnectorHealthSource_NoBlockWithoutEnabledInstances pins that open
// mode and a config error wire no source, and a connector deployment
// whose instances are all disabled reads no record, so status is
// unchanged: no block and no connector reason.
func TestConnectorHealthSource_NoBlockWithoutEnabledInstances(t *testing.T) {
	deps := []struct {
		name       string
		dep        core.Deployment
		wantSource bool
	}{
		{"open_mode", core.Deployment{Kind: core.DeploymentOpen}, false},
		{"config_error", core.Deployment{Kind: core.DeploymentConfigError, ConfigError: &config.ConnectorsConfigError{}}, false},
		{"only_disabled_instances", healthDeployment(healthInstance(testkit.ConnectorsInstanceDisabled, false)), true},
	}
	for surface, provider := range healthProviders {
		for _, tc := range deps {
			t.Run(surface+"/"+tc.name, func(t *testing.T) {
				s, dir := openHealthStore(t)
				writeHealth(t, s, testkit.ConnectorsInstanceDisabled, store.HealthUpdate{State: string(ingest.ClassAuth)})

				p := provider(t, s, dir, tc.dep)
				if (p.Connectors != nil) != tc.wantSource {
					t.Fatalf("Connectors seam wired = %v, want %v", p.Connectors != nil, tc.wantSource)
				}
				base := healthBaseStatus()
				if got := availability.AggregateConnectors(base, readHealth(t, p)); !reflect.DeepEqual(got, base) {
					t.Fatalf("status changed:\n got %+v\nwant %+v", got, base)
				}
			})
		}
	}
}

// TestIngestSourceConfigured pins the ingest-source rule on both
// providers: a deployment has an ingest source exactly when at
// least one connector instance, enabled or not, is configured. Open
// mode, a config error (its instances are unknown) and a latch with no
// instance have none, so their ingest path reports ReasonNoIngestSource,
// the reason the removed legacy tail's slot now carries.
func TestIngestSourceConfigured(t *testing.T) {
	enabled := healthInstance(testkit.ConnectorsInstanceWork, true)
	disabled := healthInstance(testkit.ConnectorsInstanceDisabled, false)
	cases := []struct {
		name string
		dep  core.Deployment
		want bool
	}{
		{"enabled_instance", healthDeployment(enabled), true},
		{"only_a_disabled_instance", healthDeployment(disabled), true},
		{"open_mode", core.Deployment{Kind: core.DeploymentOpen}, false},
		{"config_error", core.Deployment{Kind: core.DeploymentConfigError, ConfigError: &config.ConnectorsConfigError{}}, false},
		{"latch_without_instances", core.Deployment{Kind: core.DeploymentConnector, Latch: core.EnforcementLatch{Set: true, SetAt: healthLastOK}}, false},
	}
	for surface, provider := range healthProviders {
		for _, tc := range cases {
			t.Run(surface+"/"+tc.name, func(t *testing.T) {
				s, dir := openHealthStore(t)

				p := provider(t, s, dir, tc.dep)
				if p.IngestSourceConfigured != tc.want {
					t.Fatalf("IngestSourceConfigured = %v, want %v", p.IngestSourceConfigured, tc.want)
				}
				want := availability.ProbeResult{Up: true}
				if !tc.want {
					want = availability.ProbeResult{Reason: availability.ReasonNoIngestSource}
				}
				if got := p.ProbeIngestSource(); got != want {
					t.Fatalf("ProbeIngestSource = %+v, want %+v", got, want)
				}
			})
		}
	}
}

// TestConnectorHealthSource_RateLimitAndRequestCounts pins the request
// accounting both providers read: an enabled
// instance's recorded rate-limited flag, and its per-method figures over
// the 60-minute window judged on the probes' clock (the stored minutes
// are months before the wall clock, so a wall-clock window would show
// none), each method's last-60-minutes total and busiest minute, a
// minute before the window left out. A configured key with no counts in the
// window keeps an empty list, a disabled instance's counts are never read, and a
// kind without thread windows (jsonl) carries none.
func TestConnectorHealthSource_RateLimitAndRequestCounts(t *testing.T) {
	const (
		work, home, archive = testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome, testkit.ConnectorsInstanceDisabled
		history, members    = "test.history", "test.members"
	)
	ctx := context.Background()
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			s, dir := openHealthStore(t)
			writeHealth(t, s, work, store.HealthUpdate{State: string(ingest.ClassRateLimited), LastSuccessfulCycleAt: healthLastOK,
				RateLimited: true, At: healthLastOK, ReplaceCredentials: true,
				Credentials: []store.ConnectorCredential{{Credential: testkit.SecretsUnusedKey, State: ingest.CredentialStateAuth}}})
			writeHealth(t, s, home, store.HealthUpdate{State: availability.ConnectorStateOK, LastSuccessfulCycleAt: healthLastOK})
			add := func(instance string, counts ...store.RequestCount) {
				t.Helper()
				if err := s.AddRequestCounts(ctx, instance, counts, time.Time{}); err != nil {
					t.Fatalf("AddRequestCounts(%q): %v", instance, err)
				}
			}
			// readHealth judges at healthLastOK + 1 minute: the window
			// starts 58 minutes before healthLastOK.
			add(work,
				store.RequestCount{Credential: testkit.SecretsUnusedKey, Method: history, Minute: healthLastOK, Count: 99}, // retired Reader
				store.RequestCount{Credential: testkit.SecretsTokenKey, Method: history, Minute: healthLastOK, Count: 3},
				store.RequestCount{Credential: testkit.SecretsTokenKey, Method: history, Minute: healthLastOK.Add(-58 * time.Minute), Count: 2},
				store.RequestCount{Credential: testkit.SecretsTokenKey, Method: members, Minute: healthLastOK.Add(-time.Minute), Count: 1},
				store.RequestCount{Credential: testkit.SecretsTokenKey, Method: members, Minute: healthLastOK.Add(-59 * time.Minute), Count: 9}, // before the window
			)
			add(home, store.RequestCount{Credential: testkit.SecretsTokenKey, Method: history, Minute: healthLastOK, Count: 4}) // no configured Credential
			add(archive, store.RequestCount{Credential: testkit.SecretsTokenKey, Method: history, Minute: healthLastOK, Count: 7})
			fixture := testkit.ConnectorsSlack(
				testkit.SlackReaders(testkit.SecretsTokenKeyOther, testkit.SecretsTokenKey),
				testkit.SlackThreadHorizon(testkit.ConnectorsSlackThreadHorizon),
				testkit.SlackThreadRereadWindow(testkit.ConnectorsSlackRereadWindow),
			)
			fixture.Write(t, dir)
			cfg, err := config.ReadConnectorsConfig(dir)
			if err != nil {
				t.Fatal(err)
			}
			dep := healthDeployment(cfg.Instances[0], healthInstance(home, true), healthInstance(archive, false))

			p := provider(t, s, dir, dep)
			// Providers capture names and windows once, independently of later
			// mutations to the deployment used to construct them.
			dep.Config.Connectors.Instances[0].Slack.Readers[0] = testkit.SecretsTokenKey
			dep.Config.Connectors.Instances[0].Slack.Readers = dep.Config.Connectors.Instances[0].Slack.Readers[:1]
			got := readHealth(t, p)
			if got.Err != nil {
				t.Fatalf("ProbeConnectors Err = %v", got.Err)
			}
			if len(got.Records) != 2 || got.Records[0].Name != home || got.Records[1].Name != work {
				t.Fatalf("records = %+v, want %s then %s", got.Records, home, work)
			}
			h, w := got.Records[0], got.Records[1]
			if h.RateLimited || h.Credentials != nil || h.ThreadHorizon != 0 || h.ThreadRereadWindow != 0 {
				t.Errorf("%s record = %+v, want not limited, no Credentials, no thread windows", home, h)
			}
			wantCounts := []availability.ConnectorRequestCount{
				{Method: history, Last60Minutes: 5, BusiestMinute: 3},
				{Method: members, Last60Minutes: 1, BusiestMinute: 1},
			}
			wantCredentials := []availability.ConnectorCredentialStatus{
				{Key: testkit.SecretsTokenKeyOther, RequestCounts: []availability.ConnectorRequestCount{}},
				{Key: testkit.SecretsTokenKey, RequestCounts: wantCounts},
			}
			if !w.RateLimited || w.Credentials == nil || !reflect.DeepEqual(*w.Credentials, wantCredentials) || w.ThreadHorizon != testkit.ConnectorsSlackThreadHorizon || w.ThreadRereadWindow != testkit.ConnectorsSlackRereadWindow {
				t.Errorf("%s record = %+v (Credentials %v), want rate limited with %+v and configured thread windows", work, w, w.Credentials, wantCredentials)
			}
			// Reopening a provider captures the replacement Reader set. Old
			// reports/counts must not add either the removed or retired key.
			reopened := readHealth(t, provider(t, s, dir, dep))
			if reopened.Err != nil || len(reopened.Records) != 2 || reopened.Records[1].Credentials == nil ||
				!reflect.DeepEqual(*reopened.Records[1].Credentials, wantCredentials[1:]) {
				t.Fatalf("reopened provider did not capture the replacement Reader set: %+v", reopened)
			}
			// No new write: ageing is controlled solely by the injected read clock.
			p = &availability.Probes{Connectors: p.Connectors, Now: func() time.Time { return healthLastOK.Add(time.Hour) }, Timeout: testkit.ProbeBackstopTimeout}
			aged := p.ProbeConnectors(t.Context())
			wantEmpty := []availability.ConnectorCredentialStatus{
				{Key: testkit.SecretsTokenKeyOther, RequestCounts: []availability.ConnectorRequestCount{}},
				{Key: testkit.SecretsTokenKey, RequestCounts: []availability.ConnectorRequestCount{}},
			}
			if aged.Err != nil || len(aged.Records) != 2 || aged.Records[1].Credentials == nil || !reflect.DeepEqual(*aged.Records[1].Credentials, wantEmpty) {
				t.Fatalf("aged records = %+v (%v), want configured key with no counts", aged.Records, aged.Err)
			}
		})
	}
}

// TestConnectorHealthSource_SlowReadKeepsTheRecords pins that readHealth,
// the read every case here makes, does not depend on host speed:
// on both providers a connector-health read that takes twice serve's
// per-probe deadline gives the records a prompt read gives, with no
// error.
//
// Timing: the delay is the stimulus, not a wait. Any delay past
// DefaultProbeTimeout misses serve's deadline whatever the host load,
// since load only lengthens the read; readHealth's own deadline,
// testkit.ProbeBackstopTimeout, is a one-minute backstop.
func TestConnectorHealthSource_SlowReadKeepsTheRecords(t *testing.T) {
	const work = testkit.ConnectorsInstanceWork
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			s, dir := openHealthStore(t)
			writeHealth(t, s, work, store.HealthUpdate{State: availability.ConnectorStateOK, LastSuccessfulCycleAt: healthLastOK})
			p := provider(t, s, dir, healthDeployment(healthInstance(work, true)))

			prompt := readHealth(t, p)
			if prompt.Err != nil || len(prompt.Records) != 1 || prompt.Records[0].Name != work || !prompt.Records[0].Recorded {
				t.Fatalf("precondition: prompt read = %+v, want one recorded %s record and no error", prompt, work)
			}
			next, ok := p.Connectors.(availability.ConnectorHealthAtSource)
			if !ok {
				t.Fatalf("precondition: connector-health source %T does not read at the probes' clock", p.Connectors)
			}

			slow := readHealth(t, &availability.Probes{Connectors: testkit.SlowConnectorHealth{Next: next, Delay: 2 * availability.DefaultProbeTimeout}})
			if slow.Err != nil {
				t.Fatalf("read slower than serve's %s deadline: ProbeConnectors Err = %v", availability.DefaultProbeTimeout, slow.Err)
			}
			if !reflect.DeepEqual(slow.Records, prompt.Records) {
				t.Errorf("slow read records = %+v, want the prompt read's %+v", slow.Records, prompt.Records)
			}
		})
	}
}

// credentialHealthStatus supplies the already-aggregated source result to
// core.Status. No query or ingest gate is called by this status-only test.
type credentialHealthStatus struct {
	core.StatusProvider
	st availability.Status
}

func (p credentialHealthStatus) Status(context.Context) availability.Status { return p.st }

func TestConnectorHealthSource_CredentialReportsAndScoping(t *testing.T) {
	s, dir := openHealthStore(t)
	secret := testkit.WriteSecretsFile(t, testkit.SecretsFixture{Variant: testkit.SecretsValid})
	secret.Setenv(t)
	fixtures := testkit.CredentialStatusFixtures()
	fullSource := serve.ConnectorHealthWithCredentials(s, map[string][]string{
		fixtures[0].Want.Name: fixtures[0].Names, testkit.ConnectorsInstanceHome: nil,
	})
	writeHealth(t, s, testkit.ConnectorsInstanceHome, store.HealthUpdate{
		State: testkit.ConnectorStateOK, LastSuccessfulCycleAt: *fixtures[0].Want.LastSuccessfulCycleAt})
	for i, f := range fixtures {
		t.Run(f.Name, func(t *testing.T) {
			f.Write(t, s, i == 0)
			source := fullSource
			if !slices.Equal(f.Names, fixtures[0].Names) {
				source = serve.ConnectorHealthWithCredentials(s, map[string][]string{
					f.Want.Name: f.Names, testkit.ConnectorsInstanceHome: nil,
				})
			}
			p := &availability.Probes{Connectors: source, Now: func() time.Time { return f.Now }, Timeout: testkit.ProbeBackstopTimeout}
			probe := p.ProbeConnectors(t.Context())
			if probe.Err != nil {
				testkit.AssertNoSecrets(t, "credential health probe error", []byte(probe.Err.Error()), secret.AdminSecret)
				t.Fatal("credential health probe failed; error omitted")
			}
			joined := availability.AggregateConnectors(healthBaseStatus(), probe)
			if want := f.Status(true, false); !reflect.DeepEqual(joined.Connectors, want.Connectors) || joined.Ingest != want.Ingest {
				t.Fatal("joined status differs from the fixture's connectors or ingest state")
			}
			provider := credentialHealthStatus{st: joined}
			for _, disabled := range []bool{false, true} {
				dep := healthDeployment(healthInstance(f.Want.Name, true), healthInstance(testkit.ConnectorsInstanceHome, true))
				dep.Config.Visibility = config.VisibilityConfig{Present: true, Enforce: !disabled}
				dep.Clock = testkit.NewTestClock(f.Now)
				dep = dep.LoadAdminSecret(dir)
				for _, admin := range []bool{false, true} {
					decl := core.CallerDeclaration{}
					if admin {
						decl = core.DeclareCaller(secret.AdminSecret.Reveal())
					}
					got := core.Status(t.Context(), provider, dep.StatusAudience(t.Context(), s, decl))
					want := f.Status(admin, disabled)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("admin=%t disabled=%t: scoped status differs from the fixture", admin, disabled)
					}
				}
			}
			if !reflect.DeepEqual(provider.st.Connectors, f.Status(true, false).Connectors) {
				t.Fatal("a non-admin read mutated the provider's Credential or Tenant details")
			}
		})
	}
}

// Real Reader cycles bind each instance independently, even when workspace
// native IDs overlap. Both providers must preserve each key, identity and count.
func TestConnectorHealthSource_ReaderWorkspaces(t *testing.T) {
	scenario := fakeslack.BotScenario()
	h := testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{
		Instances: testkit.SlackTwoWorkspaceInstances(), Fake: fakeslack.Options{Scenario: &scenario},
	}})
	sh := h.Slack
	secrets := []testkit.TestSecret{sh.Secrets.AdminSecret}
	for _, secret := range sh.ReaderTokens {
		secrets = append(secrets, secret)
	}
	for name, report := range sh.CycleAll(t) {
		if report.InstanceError != nil {
			t.Fatalf("%s cycle failed", name)
		}
	}
	work := sh.ForInstance(t, testkit.ConnectorsInstanceWork)
	home := sh.ForInstance(t, testkit.ConnectorsInstanceHome)
	dep := healthDeployment(work.Config, home.Config)
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			p := provider(t, h.Store, h.StateDir, dep)
			p.Now, p.Timeout = sh.Clock.Now, testkit.ProbeBackstopTimeout
			got := p.ProbeConnectors(t.Context())
			raw, err := json.Marshal(got.Records)
			if err != nil {
				t.Fatal("Reader records could not be encoded for the secret scan")
			}
			// A redaction regression must stop before record or Credential
			// mismatch diagnostics can format the observed values below.
			if testkit.CountSecretMatches(raw, secrets...) != 0 {
				testkit.AssertNoSecrets(t, surface+" Reader records", raw, secrets...)
				t.FailNow()
			}
			if got.Err != nil {
				testkit.AssertNoSecrets(t, surface+" Reader probe error", []byte(got.Err.Error()), secrets...)
				t.Fatal("Reader provider failed; error omitted")
			}
			if len(got.Records) != 2 {
				t.Fatalf("Reader record count = %d, want 2", len(got.Records))
			}
			for i, want := range []struct{ name, key, tenant, native string }{
				{home.InstanceName, testkit.SecretsTokenKeyOther, fakeslack.BotTeamID, fakeslack.BotWorkspaceUser},
				{work.InstanceName, testkit.SecretsTokenKey, fakeslack.TeamID, fakeslack.UserDMBotPublic},
			} {
				r := got.Records[i]
				if r.Name != want.name || r.TenantID != want.tenant || r.State != testkit.ConnectorStateOK || r.Credentials == nil || len(*r.Credentials) != 1 {
					t.Fatalf("%s instance record = %+v", want.name, r)
				}
				c := (*r.Credentials)[0]
				if c.Key != want.key || c.State != testkit.CredentialStateOK || c.PosterID != want.name+":"+want.native || c.DuplicateOf != "" || c.NeededScope != "" {
					t.Fatalf("%s Reader = %+v", want.name, c)
				}
				counts := map[string]int{}
				for _, count := range c.RequestCounts {
					counts[count.Method] = count.Last60Minutes
				}
				if !reflect.DeepEqual(counts, sh.Fake.TokenCounts(want.key)) || len(counts) == 0 {
					t.Fatalf("%s Reader counts must be nonempty and equal the named fake counts", want.name)
				}
			}
		})
	}
}
