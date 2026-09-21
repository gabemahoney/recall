package main

// Serve-wiring unit pins (t3.d9w.72.8i.21) for the SR-6.1 invocation-log
// retention cap and the SR-7 rejection-recorder gate. These are the
// UNIT-tier half of the serve wiring, driven in-process (run() + isolate()
// with t.Setenv, the query_log_switch_test.go precedent) — no subprocess,
// no port bind. The malformed-cap in-process run refuses at
// config.ResolveInvocationLogCap, which fires BEFORE serve.OpenRuntime, so
// nothing binds a socket. The gating half constructs mcp.Deps directly via
// buildMCPDeps over a real serve.Runtime (OpenRuntime on a temp state dir),
// so the nil-vs-non-nil recorder is observed at the buildMCPDeps seam
// without standing up the whole host.
//
// Scope split (the other half is Task ys acceptance-tier):
//   - The subprocess raw-exec startup REFUSAL (recall serve exits non-zero
//     on a malformed cap when launched as a child process) is acceptance
//     scope (t3.d9w.72.ys.3i).
//   - The structural control-server comparison (a nil recorder yields a
//     server bit-for-bit the pre-feature server) is also acceptance scope.
// These unit pins cover the resolution + wiring seams that feed those
// acceptance assertions.
//
// Env vars only ever appear via internal/config constants
// (config.InvocationLogCapEnvVar / config.QueryLogEnvVar) — no env-name
// literals.

import (
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/serve"
)

// TestServeInvocationCapMalformedHardFails pins SR-6.1: a non-integer
// RECALL_INVOCATION_LOG_CAP refuses to start with a non-zero exit and a
// stderr line naming the variable. The cap is resolved UNCONDITIONALLY —
// so this asserts the refusal fires even with query logging OFF (the
// recorder-building gate is downstream and never reached).
//
// The isolated temp state dir has no model_config.yaml, but that gate is
// downstream of the cap resolution: the malformed cap returns first, so
// the observed failure is the cap error, not a model_config refusal.
func TestServeInvocationCapMalformedHardFailsWithLoggingOff(t *testing.T) {
	isolate(t)
	// Logging OFF: proves the cap resolution is unconditional (not gated
	// on RECALL_QUERY_LOG). The recorder closure is only built when logging
	// is enabled, yet the cap hard-fail must still fire.
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOff)
	t.Setenv(config.InvocationLogCapEnvVar, "not-an-int")
	stateDir := filepath.Join(t.TempDir(), "s")

	code, stdout, stderr := run(t, "--state-dir", stateDir, "serve")

	if code == 0 {
		t.Fatalf("malformed %s must exit non-zero; got 0. stderr=%q", config.InvocationLogCapEnvVar, stderr)
	}
	if !strings.Contains(stderr, config.InvocationLogCapEnvVar) {
		t.Fatalf("stderr should name the variable %q; got %q", config.InvocationLogCapEnvVar, stderr)
	}
	// The refusal is the cap gate, not a downstream model_config gate: the
	// cap resolver runs before LoadModelConfig, so a missing model_config
	// never masks the cap error.
	if strings.Contains(stderr, config.ModelConfigFileName) {
		t.Fatalf("cap refusal must precede the model_config gate; stderr names %q: %q",
			config.ModelConfigFileName, stderr)
	}
	if strings.TrimSpace(stdout) != "" {
		t.Fatalf("stdout must be clean on a rejected invocation; got %q", stdout)
	}
}

// TestServeInvocationCapMalformedHardFailsWithLoggingOn is the logging-ON
// mirror: the cap resolution is identical regardless of the query-log
// switch, so the refusal fires the same way. Pairing the two makes the
// unconditional-resolution pin explicit rather than incidental.
func TestServeInvocationCapMalformedHardFailsWithLoggingOn(t *testing.T) {
	isolate(t)
	t.Setenv(config.QueryLogEnvVar, config.QueryLogOn)
	t.Setenv(config.InvocationLogCapEnvVar, "0") // zero is rejected (want positive)
	stateDir := filepath.Join(t.TempDir(), "s")

	code, _, stderr := run(t, "--state-dir", stateDir, "serve")

	if code == 0 {
		t.Fatalf("malformed %s must exit non-zero; got 0. stderr=%q", config.InvocationLogCapEnvVar, stderr)
	}
	if !strings.Contains(stderr, config.InvocationLogCapEnvVar) {
		t.Fatalf("stderr should name the variable %q; got %q", config.InvocationLogCapEnvVar, stderr)
	}
}

// TestServeInvocationCapValidDoesNotFailAtCapGate pins the negative side:
// a valid (and, in the unset case, defaulted) cap does NOT produce the cap
// resolution error. The assertion is scoped to the ABSENCE of the cap
// error — serve still fails later in a unit env (no model_config.yaml on
// the fresh temp state dir), but that failure is downstream and out of
// scope for this cap-gate pin. Asserting non-zero-with-a-different-cause
// would couple this test to the model_config gate; asserting only the
// cap error's absence keeps it a clean cap-gate pin.
func TestServeInvocationCapValidDoesNotFailAtCapGate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string // "" means leave unset (defaulted)
		set   bool
	}{
		{name: "unset defaults", value: "", set: false},
		{name: "valid positive integer", value: "500", set: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			if tc.set {
				t.Setenv(config.InvocationLogCapEnvVar, tc.value)
			}
			stateDir := filepath.Join(t.TempDir(), "s")

			_, _, stderr := run(t, "--state-dir", stateDir, "serve")

			// The cap resolver's error string is "<VAR>=...: invalid value";
			// its absence proves the cap gate passed. A later model_config
			// failure is expected and not asserted here.
			if strings.Contains(stderr, "invalid value") && strings.Contains(stderr, config.InvocationLogCapEnvVar) {
				t.Fatalf("valid cap must not trip the cap gate; stderr=%q", stderr)
			}
		})
	}
}

// TestServeInvocationRecorderGating pins SR-7: the rejection recorder is
// built ONLY when query logging is enabled (nil otherwise). buildMCPDeps
// takes *serve.Runtime, so the gate is exercised at that seam over a real
// runtime opened on a temp state dir (isolate() primes the fake embedder
// tier so OpenRuntime comes up without a network backend). With logging
// off the recorder is nil (mcp.Deps treats nil as NOT INSTALLED, so the
// server is the pre-feature server); with logging on it is non-nil.
//
// This test reproduces RunE's gating decision at the same buildMCPDeps
// seam RunE uses: the recorder closure itself is constructed in RunE (it
// captures the resolved cap, rt.Store, and stderr), so the unit-tier pin
// asserts the gate that decides whether that closure is threaded through —
// nil vs non-nil — which is the SR-7 "built only when logging enabled"
// invariant.
func TestServeInvocationRecorderGating(t *testing.T) {
	for _, tc := range []struct {
		name           string
		loggingEnabled bool
		wantRecorder   bool
	}{
		{name: "logging off yields nil recorder", loggingEnabled: false, wantRecorder: false},
		{name: "logging on yields non-nil recorder", loggingEnabled: true, wantRecorder: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			// Resolve/create the state dir through the same seam RunE uses
			// before OpenRuntime (config.ResolveStateDir creates the dir);
			// store.Open itself does not mkdir the parent.
			stateDir, err := config.ResolveStateDir(filepath.Join(t.TempDir(), "s"))
			if err != nil {
				t.Fatalf("resolve state dir: %v", err)
			}
			rt, err := serve.OpenRuntime(context.Background(), stateDir, io.Discard)
			if err != nil {
				t.Fatalf("OpenRuntime: %v", err)
			}
			defer func() { _ = rt.Close() }()

			// Mirror RunE's gate: the recorder closure is built only when
			// logging is enabled and stays nil otherwise.
			var recordRejection mcp.RejectionRecorderFunc
			if tc.loggingEnabled {
				recordRejection = func(class core.RejectionClass, attempted string, rawArgs json.RawMessage, errText string) {}
			}

			// prov is nil here: buildStatusClosure(nil) is a valid status
			// seam (the recorder gate under test is independent of the
			// availability provider), and the cap value is irrelevant to the
			// nil-vs-non-nil recorder gate.
			deps := buildMCPDeps(rt, nil, io.Discard, tc.loggingEnabled, recordRejection)

			gotRecorder := deps.RecordRejection != nil
			if gotRecorder != tc.wantRecorder {
				t.Fatalf("logging=%v: deps.RecordRejection non-nil = %v, want %v",
					tc.loggingEnabled, gotRecorder, tc.wantRecorder)
			}
		})
	}
}
