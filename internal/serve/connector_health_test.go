package serve_test

// Connector health and the tail rule as serve wires them into status
// (SR-14.3).
//
// Scope: what the store-backed health source hands the aggregator (one
// record per enabled instance, sorted by name; a disabled instance's
// row ignored, even in auth error; an enabled instance with no row
// unrecorded; the line of a malformed_source state parsed from the
// stored detail, its free text never passed on; the rate-limited flag
// and the per-method request counts over the window on the probes'
// clock), when there is no
// source (open mode, a config error), and when the tail signal does not
// apply (no legacy tail configured and at least one instance
// configured). Each case runs against both providers, the resident
// process's (Runtime.BuildAvailabilityProbes) and the one-shot CLI's
// (OpenOneshotAvailability with WithOneshotDeployment), so both status
// surfaces read the same durable rows the same way. Only the connector
// seam and the tail probe run: the other probes would dial sidecars.
// The connector read runs under healthProbeTimeout, not serve's
// per-probe deadline, so a read slower than serve's deadline on a loaded
// host still hands over its records (b.eft).
//
// Not here: the aggregation rules themselves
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
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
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
		return rt.BuildAvailabilityProbes(nil, io.Discard)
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

// healthProbeTimeout is the per-probe deadline of readHealth, and the
// context bound of each probe here. Serve's own deadline
// (availability.DefaultProbeTimeout, 500ms) is product behaviour for a
// live process; under full-suite load an in-process store read can miss
// it, and the tests would fail on host speed rather than on what the
// records say (b.eft). A minute is a backstop far beyond what a read
// needs (docs/guides/test-writing-guide.md).
const healthProbeTimeout = time.Minute

// readHealth runs the provider's connector probe on a clock one minute
// after healthLastOK, under healthProbeTimeout.
func readHealth(t *testing.T, p *availability.Probes) availability.ConnectorProbeResult {
	t.Helper()
	probe := availability.Probes{
		Connectors: p.Connectors,
		Now:        func() time.Time { return healthLastOK.Add(time.Minute) },
		Timeout:    healthProbeTimeout,
	}
	ctx, cancel := context.WithTimeout(context.Background(), healthProbeTimeout)
	defer cancel()
	return probe.ProbeConnectors(ctx)
}

// healthClearSlackTokens unsets the legacy tail's credentials, so the
// tail is not configured.
func healthClearSlackTokens(t *testing.T) {
	t.Setenv(slack.AppTokenEnvVar, "")
	t.Setenv(slack.BotTokenEnvVar, "")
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
			healthClearSlackTokens(t)
			s, dir := openHealthStore(t)
			writeHealth(t, s, work, store.HealthUpdate{State: malClass, ErrorDetail: detail, LastSuccessfulCycleAt: healthLastOK})
			writeHealth(t, s, archive, store.HealthUpdate{State: string(ingest.ClassAuth), LastSuccessfulCycleAt: healthLastOK})
			writeHealth(t, s, renamed, store.HealthUpdate{State: availability.ConnectorStateOK, LastSuccessfulCycleAt: healthLastOK})
			// File order, not name order; renamed has a row but no entry.
			dep := healthDeployment(healthInstance(work, true), healthInstance(archive, false), healthInstance(home, true))

			got := readHealth(t, provider(t, s, dir, dep))
			if got.Err != nil {
				t.Fatalf("ProbeConnectors Err = %v", got.Err)
			}
			want := []availability.ConnectorHealthRecord{
				{Name: home},
				{Name: work, Recorded: true, State: malClass, Line: badLine, LastSuccessfulCycleAt: healthLastOK},
			}
			if len(got.Records) != len(want) {
				t.Fatalf("records = %+v, want %+v", got.Records, want)
			}
			for i := range want {
				g, w := got.Records[i], want[i]
				if g.Name != w.Name || g.Recorded != w.Recorded || g.State != w.State || g.Line != w.Line || !g.LastSuccessfulCycleAt.Equal(w.LastSuccessfulCycleAt) {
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
			for _, leak := range []string{testkit.JSONLChannelOne, detail, archive, renamed} {
				if strings.Contains(string(body), leak) {
					t.Errorf("status carries %q:\n%s", leak, body)
				}
			}
		})
	}
}

// TestConnectorHealthSource_LineOnlyForMalformedSource pins that a line
// in the stored detail reaches status only for a malformed_source
// state: the same "line N; ..." detail under another state yields no
// line.
func TestConnectorHealthSource_LineOnlyForMalformedSource(t *testing.T) {
	const (
		work    = testkit.ConnectorsInstanceWork
		badLine = 7
	)
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			healthClearSlackTokens(t)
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
				healthClearSlackTokens(t)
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

// TestTailNotApplicable pins SR-14.3's tail rule on both providers: the
// tail signal does not apply exactly when the legacy tail is not
// configured and at least one instance, enabled or not, is. Open mode,
// a config error and a latch with no instance keep it, so their tail
// probe still reports ReasonTailDown with no tail running.
func TestTailNotApplicable(t *testing.T) {
	const token = "placeholder"
	enabled := healthInstance(testkit.ConnectorsInstanceWork, true)
	disabled := healthInstance(testkit.ConnectorsInstanceDisabled, false)
	cases := []struct {
		name              string
		dep               core.Deployment
		appToken          string
		botToken          string
		wantNotApplicable bool
	}{
		{"enabled_instance_no_legacy_tail", healthDeployment(enabled), "", "", true},
		{"only_a_disabled_instance_no_legacy_tail", healthDeployment(disabled), "", "", true},
		{"instance_and_app_token", healthDeployment(enabled), slack.AppTokenPrefix + token, "", false},
		{"instance_and_bot_token", healthDeployment(enabled), "", slack.BotTokenPrefix + token, false},
		{"open_mode_no_legacy_tail", core.Deployment{Kind: core.DeploymentOpen}, "", "", false},
		{"config_error_no_legacy_tail", core.Deployment{Kind: core.DeploymentConfigError, ConfigError: &config.ConnectorsConfigError{}}, "", "", false},
		{"latch_without_instances_no_legacy_tail", core.Deployment{Kind: core.DeploymentConnector, Latch: core.EnforcementLatch{Set: true, SetAt: healthLastOK}}, "", "", false},
	}
	for surface, provider := range healthProviders {
		for _, tc := range cases {
			t.Run(surface+"/"+tc.name, func(t *testing.T) {
				t.Setenv(slack.AppTokenEnvVar, tc.appToken)
				t.Setenv(slack.BotTokenEnvVar, tc.botToken)
				s, dir := openHealthStore(t)

				p := provider(t, s, dir, tc.dep)
				if p.TailNotApplicable != tc.wantNotApplicable {
					t.Fatalf("TailNotApplicable = %v, want %v", p.TailNotApplicable, tc.wantNotApplicable)
				}
				ctx, cancel := context.WithTimeout(context.Background(), healthProbeTimeout)
				defer cancel()
				// No tail is wired, as in a process with no legacy tail.
				want := availability.ProbeResult{Up: true}
				if !tc.wantNotApplicable {
					want = availability.ProbeResult{Reason: availability.ReasonTailDown}
				}
				if got := p.ProbeTail(ctx); got != want {
					t.Fatalf("ProbeTail = %+v, want %+v", got, want)
				}
			})
		}
	}
}

// TestConnectorHealthSource_RateLimitAndRequestCounts pins the request
// accounting both providers read (SR-4.3, SR-5.2): an enabled
// instance's recorded rate-limited flag, and its per-method figures over
// the 60-minute window judged on the probes' clock (the stored minutes
// are months before the wall clock, so a wall-clock window would show
// none), each method's last-60-minutes total and busiest minute, a
// minute before the window left out. An instance with no counts in the
// window has none, a disabled instance's counts are never read, and a
// kind without thread windows (jsonl) carries none.
func TestConnectorHealthSource_RateLimitAndRequestCounts(t *testing.T) {
	const (
		work, home, archive = testkit.ConnectorsInstanceWork, testkit.ConnectorsInstanceHome, testkit.ConnectorsInstanceDisabled
		history, members    = "test.history", "test.members"
	)
	ctx := context.Background()
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			healthClearSlackTokens(t)
			s, dir := openHealthStore(t)
			writeHealth(t, s, work, store.HealthUpdate{State: string(ingest.ClassRateLimited), LastSuccessfulCycleAt: healthLastOK,
				RateLimited: true, At: healthLastOK})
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
				store.RequestCount{Method: history, Minute: healthLastOK, Count: 3},
				store.RequestCount{Method: history, Minute: healthLastOK.Add(-58 * time.Minute), Count: 2},
				store.RequestCount{Method: members, Minute: healthLastOK.Add(-time.Minute), Count: 1},
				store.RequestCount{Method: members, Minute: healthLastOK.Add(-59 * time.Minute), Count: 9}, // before the window
			)
			add(home, store.RequestCount{Method: history, Minute: healthLastOK.Add(-2 * time.Hour), Count: 4}) // before the window
			add(archive, store.RequestCount{Method: history, Minute: healthLastOK, Count: 7})
			dep := healthDeployment(healthInstance(work, true), healthInstance(home, true), healthInstance(archive, false))

			got := readHealth(t, provider(t, s, dir, dep))
			if got.Err != nil {
				t.Fatalf("ProbeConnectors Err = %v", got.Err)
			}
			if len(got.Records) != 2 || got.Records[0].Name != home || got.Records[1].Name != work {
				t.Fatalf("records = %+v, want %s then %s", got.Records, home, work)
			}
			h, w := got.Records[0], got.Records[1]
			if h.RateLimited || (h.RequestCounts != nil && len(*h.RequestCounts) != 0) || h.ThreadHorizon != 0 || h.ThreadRereadWindow != 0 {
				t.Errorf("%s record = %+v, want not limited, no counts in the window, no thread windows", home, h)
			}
			wantCounts := []availability.ConnectorRequestCount{
				{Method: history, Last60Minutes: 5, BusiestMinute: 3},
				{Method: members, Last60Minutes: 1, BusiestMinute: 1},
			}
			if !w.RateLimited || w.RequestCounts == nil || !reflect.DeepEqual(*w.RequestCounts, wantCounts) || w.ThreadHorizon != 0 {
				t.Errorf("%s record = %+v (counts %v), want rate limited with %+v and no thread windows", work, w, w.RequestCounts, wantCounts)
			}
		})
	}
}

// TestConnectorHealthSource_SlowReadKeepsTheRecords pins that readHealth,
// the read every case here makes, does not depend on host speed (b.eft):
// on both providers a connector-health read that takes twice serve's
// per-probe deadline gives the records a prompt read gives, with no
// error.
//
// Timing: the delay is the stimulus, not a wait. Any delay past
// DefaultProbeTimeout misses serve's deadline whatever the host load,
// since load only lengthens the read; readHealth's own deadline,
// healthProbeTimeout, is a one-minute backstop.
func TestConnectorHealthSource_SlowReadKeepsTheRecords(t *testing.T) {
	const work = testkit.ConnectorsInstanceWork
	for surface, provider := range healthProviders {
		t.Run(surface, func(t *testing.T) {
			healthClearSlackTokens(t)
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
