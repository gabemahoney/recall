package serve

// BuildAvailabilityProbes wiring for recovered probe panics and semantic-off
// constructor bypasses, while retaining the database probe.
//
// Scope: the resident process's status provider sends a recovered probe
// panic to the logSink it was built with (recall serve passes stderr), so
// the panic is logged, not silently turned into a down probe. The panic
// is injected through the chunker seam of the provider
// BuildAvailabilityProbes returned (the legacy tail seam the caller used
// to inject is gone), and only the chunker probe runs: the
// provider's own embedder and chunker seams would dial the sidecars.
// Probe recovery itself (every probe, nil Log, concurrent entries) is
// pinned in internal/availability/probes_test.go.
// OpenOneshotAvailability's logSink wiring is not covered: it exposes no
// seam a test can make panic.

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

const injectedProbePanic = "injected chunker panic"

// Serial: constructor-rejection overrides are scoped with t.Setenv.
func TestBuildAvailabilityProbes_SemanticOff(t *testing.T) {
	t.Setenv(config.EmbedderEnvVar, "invalid-tier")
	t.Setenv(config.TEIEndpointEnvVar, "://invalid")
	t.Setenv(config.LLMEndpointEnvVar, "://invalid")
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rt := &Runtime{Store: s}
	WithSemanticSearch(false)(rt)
	var sink bytes.Buffer
	p := rt.BuildAvailabilityProbes(&sink)
	p.Timeout = time.Minute
	if !p.SemanticSearchOff || p.Embedder != nil || p.Chunker != nil || sink.Len() != 0 {
		t.Fatalf("off resolved a backend: probes=%+v log=%q", p, sink.String())
	}
	if st := p.Status(t.Context()); st.Query.State != availability.StateOperational || st.SemanticSearch == nil || st.SemanticSearch.Reason != availability.ReasonSemanticSearchOff {
		t.Fatalf("off runtime status: %+v", st)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if v := p.QueryVerdict(t.Context()); !v.Refuse || v.Reason != availability.ReasonDatabaseUnavailable || !v.SemanticSearchOff {
		t.Fatalf("off lost database probe: %+v", v)
	}
}

// raiseChunkerPanic is the named frame the injected panic comes from, so
// the logged stack can be checked for the panic site.
func raiseChunkerPanic() error { panic(injectedProbePanic) }

// TestBuildAvailabilityProbes_LogsRecoveredProbePanicToLogSink pins that a
// panicking chunker probe reports down with its usual reason and writes
// one entry, with a stack, to the logSink BuildAvailabilityProbes was
// given.
func TestBuildAvailabilityProbes_LogsRecoveredProbePanicToLogSink(t *testing.T) {
	var sink bytes.Buffer
	// A nil *Runtime is a supported receiver (no store yet: DB and Upgrade
	// stay nil), which keeps this test off the filesystem.
	var rt *Runtime
	probes := rt.BuildAvailabilityProbes(&sink)
	// Replace the built chunker seam, which would dial llama-server, with
	// one that panics; the Log the provider was built with stays.
	probes.Chunker = availability.HealthCheckFunc(func(context.Context) error { return raiseChunkerPanic() })
	// A backstop for serve's 500 ms per-probe deadline, so the recovery,
	// not host speed, decides the result.
	probes.Timeout = time.Minute

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	got := probes.ProbeChunker(ctx)
	if got.Up || got.Reason != availability.ReasonChunkerDown {
		t.Fatalf("panicking chunker: got %+v, want down with %q", got, availability.ReasonChunkerDown)
	}

	// Construction may also have warned about unconfigured sidecars; only the
	// panic entry is asserted.
	out := sink.String()
	if n := strings.Count(out, injectedProbePanic); n != 1 {
		t.Fatalf("logSink carries the panic value %d times, want exactly 1 entry:\n%s", n, out)
	}
	if !strings.Contains(out, "serve.raiseChunkerPanic(") {
		t.Errorf("logSink entry has no stack reaching the panic site:\n%s", out)
	}
}
