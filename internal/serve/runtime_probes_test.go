package serve

// BuildAvailabilityProbes wiring for recovered probe panics (b.f74).
//
// Scope: the resident process's status provider sends a recovered probe
// panic to the logSink it was built with (recall serve passes stderr), so
// the panic is logged, not silently turned into a down probe. Only the tail
// probe runs. Its seam is the one the caller injects, and the other probes
// would dial the embedder and llama-server sidecars. Probe recovery itself
// (every probe, nil Log, concurrent entries) is pinned in
// internal/availability/probes_test.go. OpenOneshotAvailability's logSink
// wiring is not covered: it exposes no seam a test can make panic.

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
)

const injectedProbePanic = "b.f74: injected tail panic"

// raiseTailPanic is the named frame the injected panic comes from, so the
// logged stack can be checked for the panic site.
func raiseTailPanic() bool { panic(injectedProbePanic) }

// panicTail is a tail signal source whose reads panic.
type panicTail struct{}

func (panicTail) TailConnected() bool     { return raiseTailPanic() }
func (panicTail) GapRepairComplete() bool { return raiseTailPanic() }

// TestBuildAvailabilityProbes_LogsRecoveredProbePanicToLogSink pins that a
// panicking tail probe reports down with its usual reason and writes one
// entry, with a stack, to the logSink BuildAvailabilityProbes was given.
func TestBuildAvailabilityProbes_LogsRecoveredProbePanicToLogSink(t *testing.T) {
	var sink bytes.Buffer
	// A nil *Runtime is a supported receiver (no store yet: DB and Upgrade
	// stay nil), which keeps this test off the filesystem.
	var rt *Runtime
	probes := rt.BuildAvailabilityProbes(panicTail{}, &sink)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got := probes.ProbeTail(ctx)
	if got.Up || got.Reason != availability.ReasonTailDown {
		t.Fatalf("panicking tail: got %+v, want down with %q", got, availability.ReasonTailDown)
	}

	// Construction may also have warned about unconfigured sidecars; only the
	// panic entry is asserted.
	out := sink.String()
	if n := strings.Count(out, injectedProbePanic); n != 1 {
		t.Fatalf("logSink carries the panic value %d times, want exactly 1 entry:\n%s", n, out)
	}
	if !strings.Contains(out, "serve.raiseTailPanic(") {
		t.Errorf("logSink entry has no stack reaching the panic site:\n%s", out)
	}
}
