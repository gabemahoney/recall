package testkit

// SlowConnectorHealth makes a connector-health read slow on demand, for
// tests that pin a read slower than serve's per-probe deadline
// (availability.DefaultProbeTimeout): a real store read cannot be made
// slow at will, so the test wraps the real source in this one and hands
// it to the probes in its place (b.r4f, b.eft).

import (
	"context"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
)

// SlowConnectorHealth is an availability.ConnectorHealthAtSource that
// waits Delay before each read and then reads through Next, or returns
// ctx's error once ctx is done first. ConnectorHealth reads through
// Next.ConnectorHealth and ConnectorHealthAt through
// Next.ConnectorHealthAt, so a probe still reads on the probes' clock as
// it does on Next. Next must be set.
type SlowConnectorHealth struct {
	Next  availability.ConnectorHealthAtSource
	Delay time.Duration
}

var _ availability.ConnectorHealthAtSource = SlowConnectorHealth{}

// wait returns nil after Delay, or ctx's error once ctx is done first.
func (s SlowConnectorHealth) wait(ctx context.Context) error {
	timer := time.NewTimer(s.Delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ConnectorHealth reads through Next.ConnectorHealth after Delay.
func (s SlowConnectorHealth) ConnectorHealth(ctx context.Context) ([]availability.ConnectorHealthRecord, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Next.ConnectorHealth(ctx)
}

// ConnectorHealthAt reads through Next.ConnectorHealthAt at now after
// Delay.
func (s SlowConnectorHealth) ConnectorHealthAt(ctx context.Context, now time.Time) ([]availability.ConnectorHealthRecord, error) {
	if err := s.wait(ctx); err != nil {
		return nil, err
	}
	return s.Next.ConnectorHealthAt(ctx, now)
}
