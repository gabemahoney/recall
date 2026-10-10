package serve

// BuildAvailabilityProbes wiring for recovered probe panics (b.f74).
//
// Scope: the resident process's status provider sends a recovered probe
// panic to the logSink it was built with (recall serve passes stderr), so
// the panic is logged, not silently turned into a down probe. The panic
// is injected through the chunker seam of the provider
// BuildAvailabilityProbes returned (the legacy tail seam the caller used
// to inject is gone, b.u26), and only the chunker probe runs: the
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
)

const injectedProbePanic = "b.f74: injected chunker panic"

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
