package testkit

// Scope: the Slack harness's Status (slack_harness.go) on a slow host. A
// connector-health read that takes longer than serve's per-probe deadline
// (availability.DefaultProbeTimeout) still gives the status a prompt read
// gives, connector block included. Under full-suite load such a read
// once missed that deadline, the block was dropped and admin status had
// no entry for the instance (b.r4f).
//
// In package testkit (not testkit_test): the slow read is injected
// through the unexported statusProbes seam that Status builds its probes
// with, since Status takes no probes and a real store read cannot be made
// slow on demand.
//
// Not here: the probe deadline itself (internal/availability), and what
// the connector block holds (the slackconn tests, through AdminStatus).

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
)

// slowConnectorHealth reads through next after delay, or returns ctx's
// error once ctx is done first. It implements ConnectorHealthAt as next
// does, so the probe still reads on the probes' clock.
type slowConnectorHealth struct {
	next  availability.ConnectorHealthAtSource
	delay time.Duration
}

func (s slowConnectorHealth) wait(ctx context.Context) error {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s slowConnectorHealth) ConnectorHealth(ctx context.Context) ([]availability.ConnectorHealthRecord, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.next.ConnectorHealth(ctx)
}

func (s slowConnectorHealth) ConnectorHealthAt(ctx context.Context, now time.Time) ([]availability.ConnectorHealthRecord, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.next.ConnectorHealthAt(ctx, now)
}

// TestSlackHarnessStatus_SlowConnectorHealthReadKeepsTheBlock: admin
// status over a connector-health read that takes twice serve's per-probe
// deadline holds the instance's connector entry and equals admin status
// over a prompt read, which holds the entry and an ingest reason other
// than ReasonConnectorHealthUnavailable.
//
// Timing: the delay is the stimulus, not a wait. Any delay past
// DefaultProbeTimeout misses serve's deadline whatever the host load,
// since load only lengthens the read; the harness's own deadline,
// slackStatusProbeTimeout, is a one-minute backstop. Parallel: the test
// has its own state directory, fake and secrets file, and sets no
// environment.
func TestSlackHarnessStatus_SlowConnectorHealthReadKeepsTheBlock(t *testing.T) {
	t.Parallel()
	s := Load(t, Options{Slack: &SlackOptions{Cycles: 1}}).Slack
	admin := core.DeclareCaller(s.Secrets.AdminSecret.Reveal())

	hasEntry := func(st availability.Status) bool {
		return slices.ContainsFunc(st.Connectors, func(c availability.ConnectorStatus) bool { return c.Name == s.InstanceName })
	}

	prompt := s.Status(t, admin)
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
	p.Connectors = slowConnectorHealth{next: next, delay: 2 * availability.DefaultProbeTimeout}
	slow := core.Status(ctx, p, d.StatusAudience(ctx, s.h.Store, admin))

	if !hasEntry(slow) {
		t.Errorf("slow read: admin status has no connector entry for %s (ingest %s %q)", s.InstanceName, slow.Ingest.State, slow.Ingest.Reason)
	}
	if err := CheckStatusEquivalence(map[string]availability.Status{"prompt read": prompt, "slow read": slow}); err != nil {
		t.Errorf("admin status over a connector-health read slower than serve's %s deadline differs from a prompt read's: %v",
			availability.DefaultProbeTimeout, err)
	}
}
