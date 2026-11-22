package serve_test

// The per-probe deadline and semantic-off construction of
// OpenOneshotAvailability's provider.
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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/testkit"
)

// Off wiring must bypass backend constructors as well as probes. Serial:
// malformed overrides are in-process only, never passed to a child launcher.
func TestOpenOneshotAvailability_SemanticOff(t *testing.T) {
	testkit.SetClosedSidecarEnv(t)
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, "://invalid")
	t.Setenv(config.LLMEndpointEnvVar, "://invalid")
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprint("explicit snapshot=", explicit), func(t *testing.T) {
			h := testkit.Load(t, testkit.Options{Channels: []string{}})
			testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "")
			var sink bytes.Buffer
			opts := []serve.OneshotOption{serve.WithOneshotReadOnly(), serve.WithOneshotProbeTimeout(testkit.ProbeBackstopTimeout)}
			if explicit {
				testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "")
				opts = append(opts, serve.WithOneshotSemanticSearch(false))
			}
			o, err := serve.OpenOneshotAvailability(h.StateDir, &sink, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer o.Close()
			p := o.Provider.(*availability.Probes)
			if p.Embedder != nil || p.Chunker != nil || p.Timeout != testkit.ProbeBackstopTimeout {
				t.Fatalf("off provider resolved a backend or lost timeout: %+v", p)
			}
			st := p.Status(t.Context())
			if st.Query != (availability.PathStatus{State: availability.StateOperational}) || st.Ingest.Reason != availability.ReasonNoIngestSource || st.SemanticSearch == nil || *st.SemanticSearch != (availability.SemanticSearchStatus{State: testkit.StatusSemanticSearchOff, Reason: availability.ReasonSemanticSearchOff}) {
				t.Fatalf("off status: %+v", st)
			}
			if sink.Len() != 0 {
				t.Fatalf("off constructor/probes warned: %s", &sink)
			}
			// Upgrade remains live even though the switch snapshot is fixed.
			testkit.SeedUpgradeState(t, h.Store.DB(), 1, 2)
			if got := p.QueryVerdict(t.Context()); got.Reason != availability.FormatUpgradeReason(availability.UpgradeProgress{InProgress: true, Done: 1, Total: 2}) || !got.SemanticSearchOff {
				t.Fatalf("upgrade verdict: %+v", got)
			}
		})
	}
	dir := t.TempDir()
	testkit.WithSemanticSearchConfig(t, dir, "off", "")
	o, err := serve.OpenOneshotAvailability(dir, io.Discard, serve.WithOneshotReadOnly())
	if o != nil {
		_ = o.Close()
	}
	if !errors.Is(err, core.ErrNoDatabase) {
		t.Fatalf("off read-only provider initialized missing DB: %v", err)
	}
}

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
