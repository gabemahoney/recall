package testkit

// Scope: the Slack harness's Status (slack_harness.go) on a slow host. A
// connector-health read that takes longer than serve's per-probe deadline
// (availability.DefaultProbeTimeout) still gives the status a prompt read
// gives, connector block included. Under full-suite load such a read
// once missed that deadline, the block was dropped and admin status had
// no entry for the instance.
//
// In package testkit (not testkit_test): the slow read (a
// SlowConnectorHealth over Status's own source) is injected through the
// unexported statusProbes seam that Status builds its probes with, since
// Status takes no probes and a real store read cannot be made slow on
// demand.
//
// Not here: the probe deadline itself (internal/availability), what the
// connector block holds (the slackconn tests, through AdminStatus), and
// SlowConnectorHealth itself (slow_connector_health_test.go).

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// TestSlackHarnessStatus_SlowConnectorHealthReadKeepsTheBlock: admin
// status over a connector-health read that takes twice serve's per-probe
// deadline holds the instance's connector entry and equals admin status
// over a prompt read, which holds the entry and an ingest reason other
// than ReasonConnectorHealthUnavailable.
//
// Timing: the delay is the stimulus, not a wait. Any delay past
// DefaultProbeTimeout misses serve's deadline whatever the host load,
// since load only lengthens the read; the harness's own deadline,
// ProbeBackstopTimeout, is a one-minute backstop. Parallel: the test
// has its own state directory, fake and secrets file, and sets no
// environment.
func TestSlackHarnessStatus_SlowConnectorHealthReadKeepsTheBlock(t *testing.T) {
	t.Parallel()
	s := Load(t, Options{Slack: &SlackOptions{Cycles: 1, Readers: SlackDMRosterReaders(), Fake: SlackDMListFake()}}).Slack
	admin := core.DeclareCaller(s.Secrets.AdminSecret.Reveal())
	secrets := []TestSecret{s.Secrets.AdminSecret}
	for _, token := range s.ReaderTokens {
		secrets = append(secrets, token)
	}

	hasEntry := func(st availability.Status) bool {
		return slices.ContainsFunc(st.Connectors, func(c availability.ConnectorStatus) bool { return c.Name == s.InstanceName })
	}

	prompt := s.Status(t, admin)
	AssertNoSecrets(t, "prompt Slack status", []byte(fmt.Sprint(prompt)), secrets...)
	if !hasEntry(prompt) || prompt.Ingest.Reason == availability.ReasonConnectorHealthUnavailable {
		t.Fatalf("precondition: prompt read: connector entry for %s %v, ingest %s %q; want the entry and a readable connector health",
			s.InstanceName, hasEntry(prompt), prompt.Ingest.State, prompt.Ingest.Reason)
	}

	ctx := context.Background()
	d := s.deployment(t, ctx, "Status")
	p := s.statusProbes(d)
	next, ok := p.Connectors.(availability.ConnectorHealthAtSource)
	if !ok {
		t.Fatalf("precondition: Status's connector-health source %T does not read at the probes' clock", p.Connectors)
	}
	p.Connectors = SlowConnectorHealth{Next: next, Delay: 2 * availability.DefaultProbeTimeout}
	slow := core.Status(ctx, p, d.StatusAudience(ctx, s.h.Store, admin))

	AssertNoSecrets(t, "slow Slack status", []byte(fmt.Sprint(slow)), secrets...)
	if !hasEntry(slow) {
		t.Errorf("slow read: admin status has no connector entry for %s (ingest %s %q)", s.InstanceName, slow.Ingest.State, slow.Ingest.Reason)
	}
	if err := CheckStatusEquivalence(map[string]availability.Status{"prompt read": prompt, "slow read": slow}); err != nil {
		t.Errorf("admin status over a connector-health read slower than serve's %s deadline differs from a prompt read's: %v",
			availability.DefaultProbeTimeout, err)
	}
}
