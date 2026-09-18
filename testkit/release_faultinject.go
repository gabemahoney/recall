//go:build release

package testkit

// Release-tier fault-injection wiring (Epic E16 / t3.o7w.yr.qt.3y).
//
// # Design decision — how to inject faults against a REAL backend
//
// The unit tier's FakeTEIServer / FakeLlamaServer flip fault state
// in-process; that seam does not exist at the release tier where the
// backends are real binaries owned by ops. This file wires the
// smallest release-tier fault equivalent:
//
//   - StartReleaseServeWithFaultProxies stands up ONE TCPFaultProxy in
//     front of each backend (TEI + llama-server) BEFORE StartReleaseServe
//     dials `/info` for the model-config probe. The proxies default to
//     forwarding, so the probe path is identical to the
//     unfaulted release smoke; the endpoint env vars the resident
//     subprocess sees point at the loopback proxies, so flipping a
//     proxy to Block mode later transparently breaks its backend's
//     reachability from the subprocess's perspective without touching
//     the real backend.
//
//   - FaultModeEmbedderDown → SetBlock(true) on the TEI proxy.
//   - FaultModeChunkerDown  → SetBlock(true) on the llama proxy.
//   - FaultModeUpgradeInProgress → INSERT-OR-REPLACE the singleton
//     upgrade_state row via availability.NewUpgradeStateWriter against
//     the harness's state dir. The resident subprocess's aggregator
//     reads the row on the next Status call and reports the upgrade
//     reason (D5 precedence). Teardown DELETEs the row.
//   - FaultModeTailDown — NO INJECT/CLEAR CYCLE at release tier. The
//     tail row asserts the NATURAL DISCONNECTED STATE of the release
//     harness (no RECALL_SLACK_* env in the make release-validate path,
//     so the resident subprocess never wires a slack tail — the
//     aggregator's TailConnected signal is always false and its ingest
//     path already reports availability.ReasonTailDown). The failure-
//     matrix subtest therefore asserts the entry's expected triple
//     against that natural state — the "expected triple across
//     surfaces" pin holds without an active fault flip. This is a
//     documentation decision, not an inject/clear the harness skips:
//     there is no fault to inject because the target state already
//     obtains. A future E16.x change that wires slack at release tier
//     will need to add an active injection alongside the new env.
//
// # Non-destructive teardown
//
// Every fault (Block=true, upgrade row) is undone before the subtest
// returns so subsequent failure-matrix entries see a clean baseline.
// TCPFaultProxy.SetBlock(false) restores forwarding; the upgrade row
// clear DELETEs the singleton. A teardown-verify step (Status called
// after clear, both paths must be operational) proves the reset stuck.

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// ReleaseFaultHarness bundles a *ReleaseHarness with the fault-injection
// side-cars the failure-matrix suite drives. TEIProxy and LLMProxy are
// the loopback forwarders in front of the real backends; the resident
// subprocess's RECALL_TEI_ENDPOINT / RECALL_LLM_ENDPOINT env vars point
// at these, so a proxy SetBlock(true) breaks reachability without
// touching the real sidecar.
type ReleaseFaultHarness struct {
	*ReleaseHarness

	// TEIProxy fronts the real TEI backend. FaultModeEmbedderDown
	// flips this to Block; teardown restores forwarding.
	TEIProxy *TCPFaultProxy

	// LLMProxy fronts the real llama-server backend. FaultModeChunkerDown
	// flips this to Block; teardown restores forwarding.
	LLMProxy *TCPFaultProxy

	// RealTEIEndpoint / RealLLMEndpoint are the un-proxied URLs the
	// probes forward to. Retained on the handle for diagnostics.
	RealTEIEndpoint string
	RealLLMEndpoint string
}

// StartReleaseServeWithFaultProxies is the entry point the failure-
// matrix release suite uses. It reads the two release env vars, spins
// up a TCPFaultProxy in front of each, temporarily overrides the env
// vars via t.Setenv to point at the proxy URLs, then delegates to
// StartReleaseServe. The resident subprocess dials the proxies for
// both the /info probe and the running queries.
func StartReleaseServeWithFaultProxies(tb testing.TB, opts ReleaseHarnessOptions) (*ReleaseFaultHarness, error) {
	tb.Helper()

	tei, err := requiredEnv(config.TEIEndpointEnvVar)
	if err != nil {
		return nil, err
	}
	llm, err := requiredEnv(config.LLMEndpointEnvVar)
	if err != nil {
		return nil, err
	}

	teiProxy, err := StartTCPFaultProxy(tb, tei)
	if err != nil {
		return nil, fmt.Errorf("release-fault harness: TEI proxy: %w", err)
	}
	llmProxy, err := StartTCPFaultProxy(tb, llm)
	if err != nil {
		return nil, fmt.Errorf("release-fault harness: llama proxy: %w", err)
	}

	// Re-point the release env vars at the proxies for the scope of
	// this test. t.Setenv restores the prior value on cleanup so a
	// parallel test tree doesn't inherit the override.
	tb.Setenv(config.TEIEndpointEnvVar, teiProxy.URL())
	tb.Setenv(config.LLMEndpointEnvVar, llmProxy.URL())

	base, err := StartReleaseServe(tb, opts)
	if err != nil {
		return nil, fmt.Errorf("release-fault harness: StartReleaseServe: %w", err)
	}
	return &ReleaseFaultHarness{
		ReleaseHarness:  base,
		TEIProxy:        teiProxy,
		LLMProxy:        llmProxy,
		RealTEIEndpoint: tei,
		RealLLMEndpoint: llm,
	}, nil
}

// InjectFault installs the fault named by mode. Returns a Clear
// function the caller MUST invoke before the next entry runs so faults
// do not leak across subtests. Clear is also registered via tb.Cleanup
// as a belt-and-braces so a test that fatals before its manual Clear
// still restores the baseline.
//
// FaultModeTailDown returns a no-op Clear per the release-tier design
// decision documented at the file head.
func (h *ReleaseFaultHarness) InjectFault(tb testing.TB, mode FaultMode) (clear func()) {
	tb.Helper()
	switch mode {
	case FaultModeEmbedderDown:
		h.TEIProxy.SetBlock(true)
		cleared := false
		clear = func() {
			if cleared {
				return
			}
			cleared = true
			h.TEIProxy.SetBlock(false)
		}
	case FaultModeChunkerDown:
		h.LLMProxy.SetBlock(true)
		cleared := false
		clear = func() {
			if cleared {
				return
			}
			cleared = true
			h.LLMProxy.SetBlock(false)
		}
	case FaultModeUpgradeInProgress:
		clear = h.injectUpgradeInProgress(tb)
	case FaultModeTailDown:
		// Documented no-op at release tier — see file head.
		clear = func() {}
	default:
		tb.Fatalf("InjectFault: unknown mode %q", mode)
	}
	tb.Cleanup(clear)
	return clear
}

// injectUpgradeInProgress writes the singleton upgrade_state row via
// the canonical availability writer. Teardown DELETEs the row.
func (h *ReleaseFaultHarness) injectUpgradeInProgress(tb testing.TB) func() {
	tb.Helper()
	db, closer := openStateDB(tb, h.StateDir)
	writer := availability.NewUpgradeStateWriter(db)
	if err := writer.SetInProgress(0, 0); err != nil {
		_ = closer()
		tb.Fatalf("injectUpgradeInProgress: SetInProgress: %v", err)
	}
	cleared := false
	return func() {
		if cleared {
			return
		}
		cleared = true
		if err := writer.Clear(); err != nil {
			tb.Logf("injectUpgradeInProgress.clear: %v", err)
		}
		_ = closer()
	}
}

// openStateDB opens a fresh *sql.DB against the harness state dir's
// SQLite file. Delegates to store.Open so the DSN, driver name, and
// per-connection PRAGMAs (journal_mode=WAL, foreign_keys=ON,
// busy_timeout, synchronous=NORMAL) are BYTE-IDENTICAL to the resident
// subprocess's — no risk of a WAL-mode mismatch or a driver-name typo
// causing a mid-gate open error. The db filename is derived through
// config.DBPath (the canonical resolver), so a future rename lands in
// one place.
//
// Injected via a var so a unit-tier test can stub it if needed; the
// happy path itself is exercised by
// TestOpenStateDB_RoundTripUpgradeState under `go test ./testkit/...`.
var openStateDB = func(tb testing.TB, stateDir string) (*sql.DB, func() error) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("openStateDB: store.Open(%q): %v", stateDir, err)
	}
	return s.DB(), func() error { return s.Close() }
}

// WaitBackendsReady polls Status until both TEI probe and llama probe
// report operational OR the deadline elapses. Used AFTER a fault clear
// so the teardown-verify subtest sees a truly-restored surface (a fast-
// following entry would race the aggregator's probe cadence otherwise).
func (h *ReleaseFaultHarness) WaitBackendsReady(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		statuses, err := Status(ctx, h.ServeHarness)
		if err == nil {
			allUp := true
			for _, s := range statuses {
				if s.Query.State != availability.StateOperational {
					allUp = false
					break
				}
			}
			if allUp {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("WaitBackendsReady: query path did not return to operational within %s", timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}
