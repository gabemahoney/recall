package serve_test

// The per-probe deadline of OpenOneshotAvailability's provider (b.aws).
//
// Scope: with no WithOneshotProbeTimeout, or with a deadline that is not
// positive, the one-shot provider's probes run on serve's own deadline
// (availability.DefaultProbeTimeout), which a real one-shot CLI keeps;
// with a positive deadline they run on it. The deadline is read from what
// a probe reports: a chunker probe whose dependency never answers, run
// under a context already cancelled, reports its timeout reason at once,
// and that reason names the deadline the probe ran on
// (availability.FormatTimeoutReason). No case waits for a deadline.
//
// Not here: how a probe enforces its deadline
// (internal/availability/probes_test.go), cmd/recall's test seam that
// passes the option (cmd/recall/testmain_test.go), and the provider's
// connector and ingest-source wiring (connector_health_test.go).

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// TestOpenOneshotAvailability_ProbeTimeout: the deadline the one-shot
// provider's probes run on, per WithOneshotProbeTimeout.
func TestOpenOneshotAvailability_ProbeTimeout(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	for _, tc := range []struct {
		name string
		opts []serve.OneshotOption
		want time.Duration
	}{
		{"no option keeps serve's deadline", nil, availability.DefaultProbeTimeout},
		{"zero keeps serve's deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(0)}, availability.DefaultProbeTimeout},
		{"negative keeps serve's deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(-time.Second)}, availability.DefaultProbeTimeout},
		{"positive is the deadline", []serve.OneshotOption{serve.WithOneshotProbeTimeout(testkit.ProbeBackstopTimeout)}, testkit.ProbeBackstopTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, err := serve.OpenOneshotAvailability(t.TempDir(), io.Discard, tc.opts...)
			if err != nil {
				t.Fatalf("OpenOneshotAvailability: %v", err)
			}
			t.Cleanup(func() { _ = o.Close() })
			p, ok := o.Provider.(*availability.Probes)
			if !ok {
				t.Fatalf("one-shot Provider is %T, want *availability.Probes", o.Provider)
			}
			// Replace the built chunker seam, which would dial the closed
			// endpoint, with one that answers only after the test.
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			p.Chunker = availability.HealthCheckFunc(func(context.Context) error {
				<-release
				return nil
			})
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			want := availability.FormatTimeoutReason(availability.ReasonChunkerDown, tc.want)
			if got := p.ProbeChunker(ctx); got.Up || got.Reason != want {
				t.Errorf("chunker probe = %+v, want down with %q (Probes.Timeout %v)", got, want, p.Timeout)
			}
		})
	}
}
