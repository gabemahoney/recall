package testkit

// Scope: SlowConnectorHealth (slow_connector_health.go), the slow
// connector-health source the slow-read regression tests hand to the
// probes. Each read waits Delay, then calls the matching method of Next
// (ConnectorHealth or ConnectorHealthAt with the given clock) and passes
// its answer on; once ctx is done first it returns ctx's error and never
// calls Next.
//
// Not here: what a slow read does to status (slack_harness_test.go,
// internal/serve/connector_health_test.go).

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
)

// recordingConnectorHealth is a Next that records each method called and
// the clock ConnectorHealthAt was given, and answers with one record
// named after the method.
type recordingConnectorHealth struct {
	calls []string
	at    time.Time
}

func (r *recordingConnectorHealth) ConnectorHealth(context.Context) ([]availability.ConnectorHealthRecord, error) {
	r.calls = append(r.calls, "ConnectorHealth")
	return []availability.ConnectorHealthRecord{{Name: "ConnectorHealth"}}, nil
}

func (r *recordingConnectorHealth) ConnectorHealthAt(_ context.Context, now time.Time) ([]availability.ConnectorHealthRecord, error) {
	r.calls = append(r.calls, "ConnectorHealthAt")
	r.at = now
	return []availability.ConnectorHealthRecord{{Name: "ConnectorHealthAt"}}, nil
}

// slowHealthNow is the clock ConnectorHealthAt is read at.
var slowHealthNow = time.Date(2026, 3, 4, 12, 1, 0, 0, time.UTC)

// slowHealthReads are SlowConnectorHealth's two reads, by method.
var slowHealthReads = []struct {
	method string
	read   func(context.Context, SlowConnectorHealth) ([]availability.ConnectorHealthRecord, error)
}{
	{"ConnectorHealth", func(ctx context.Context, s SlowConnectorHealth) ([]availability.ConnectorHealthRecord, error) {
		return s.ConnectorHealth(ctx)
	}},
	{"ConnectorHealthAt", func(ctx context.Context, s SlowConnectorHealth) ([]availability.ConnectorHealthRecord, error) {
		return s.ConnectorHealthAt(ctx, slowHealthNow)
	}},
}

// TestSlowConnectorHealth_ReadsThroughNextAfterDelay: each read calls
// only Next's matching method, ConnectorHealthAt with the clock it was
// given, returns Next's records, and returns no sooner than Delay.
//
// Timing: elapsed >= Delay cannot flake, since a timer fires no sooner
// than its duration on the monotonic clock and load only lengthens the
// read; no upper bound is asserted.
func TestSlowConnectorHealth_ReadsThroughNextAfterDelay(t *testing.T) {
	t.Parallel()
	const delay = 20 * time.Millisecond
	for _, r := range slowHealthReads {
		t.Run(r.method, func(t *testing.T) {
			next := &recordingConnectorHealth{}
			start := time.Now()
			got, err := r.read(context.Background(), SlowConnectorHealth{Next: next, Delay: delay})
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("%s: err = %v, want nil", r.method, err)
			}
			if want := []string{r.method}; !slices.Equal(next.calls, want) {
				t.Errorf("%s: Next calls = %v, want %v", r.method, next.calls, want)
			}
			if want := []availability.ConnectorHealthRecord{{Name: r.method}}; !reflect.DeepEqual(got, want) {
				t.Errorf("%s: records = %+v, want Next's %+v", r.method, got, want)
			}
			if r.method == "ConnectorHealthAt" && !next.at.Equal(slowHealthNow) {
				t.Errorf("%s: Next read at %v, want %v", r.method, next.at, slowHealthNow)
			}
			if elapsed < delay {
				t.Errorf("%s: returned after %v, want no sooner than Delay %v", r.method, elapsed, delay)
			}
		})
	}
}

// TestSlowConnectorHealth_ContextDoneFirstSkipsNext: a read whose ctx is
// done before Delay returns ctx's own error (cancelled or past its
// deadline) and no records, and never calls Next.
//
// Timing: ctx is done before the read starts and Delay is a minute, so
// the ctx branch is the only one ready; the minute is never waited
// unless the helper ignores ctx, and then the test fails on Next's call.
func TestSlowConnectorHealth_ContextDoneFirstSkipsNext(t *testing.T) {
	t.Parallel()
	dones := []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"cancelled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, context.Canceled},
		{"deadline_passed", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Unix(0, 0))
		}, context.DeadlineExceeded},
	}
	for _, d := range dones {
		for _, r := range slowHealthReads {
			t.Run(d.name+"/"+r.method, func(t *testing.T) {
				ctx, cancel := d.ctx()
				defer cancel()
				next := &recordingConnectorHealth{}
				got, err := r.read(ctx, SlowConnectorHealth{Next: next, Delay: time.Minute})
				if !errors.Is(err, d.want) {
					t.Errorf("err = %v, want %v", err, d.want)
				}
				if got != nil {
					t.Errorf("records = %+v, want none", got)
				}
				if len(next.calls) != 0 {
					t.Errorf("Next calls = %v, want none", next.calls)
				}
			})
		}
	}
}
