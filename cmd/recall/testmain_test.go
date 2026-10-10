package main

// The package-wide default-state-directory pin.
//
// Every test in this package runs the CLI in process, and a few re-exec
// the test binary. The CLI resolves the state directory as --state-dir,
// else RECALL_STATE_DIR, else $XDG_DATA_HOME/recall, else
// $HOME/.local/share/recall (config.ResolveStateDir). A rejection of an
// invocation without --state-dir (an unknown command, say) records its
// invocation-log row in the state directory the ENVIRONMENT resolves, so
// under the developer's inherited env it would land in their real
// ~/.local/share/recall/recall.db. isolate() pins HOME to a temp dir for
// the tests that call it; TestMain pins the rest of the package: it
// clears RECALL_STATE_DIR and points XDG_DATA_HOME at a fresh,
// package-owned temp dir before any test runs, so even a test that never
// calls isolate (and every re-exec'd child, which inherits this env)
// resolves the default inside that dir. t.Setenv in a test still
// overrides it and restores this pin afterwards.
//
// The package-wide closed-sidecar pin (b.gbr).
//
// The in-process CLI resolves the embedder and chunker endpoints from
// RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT, falling back to the
// production defaults (127.0.0.1:8080 and :8081), the live sidecars of a
// host running a recall stack: every status and query probes the chunker
// whatever the embedder tier, an in-process serve's chunk and summary
// workers call it, and a test without the fake tier embeds through the
// embedder. TestMain pins both variables to testkit.ClosedSidecarEndpoint
// before any test runs, overwriting any value in the developer's shell,
// so no test in this package (and no re-exec'd child) reaches a live
// sidecar. A test that wants one sets the variable to a fake's URL
// (testkit.StartFakeLlamaServer, StartFakeTEIServer) with t.Setenv, which
// restores this pin afterwards.

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

func TestMain(m *testing.M) {
	dataHome, err := os.MkdirTemp("", "cmdrecall-datahome-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "cmd/recall TestMain: create data home: %v\n", err)
		os.Exit(1)
	}
	if err := pinDefaultStateDir(dataHome); err != nil {
		_ = os.RemoveAll(dataHome)
		fmt.Fprintf(os.Stderr, "cmd/recall TestMain: %v\n", err)
		os.Exit(1)
	}
	if err := pinClosedSidecars(); err != nil {
		_ = os.RemoveAll(dataHome)
		fmt.Fprintf(os.Stderr, "cmd/recall TestMain: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dataHome)
	os.Exit(code)
}

// pinClosedSidecars sets RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT to
// testkit.ClosedSidecarEndpoint (testkit.ClosedSidecarEnv).
func pinClosedSidecars() error {
	for _, kv := range testkit.ClosedSidecarEnv() {
		name, value, _ := strings.Cut(kv, "=")
		if err := os.Setenv(name, value); err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}
	return nil
}

// pinDefaultStateDir clears RECALL_STATE_DIR and sets XDG_DATA_HOME to
// dataHome, so config.DefaultStateDir resolves to dataHome/recall.
func pinDefaultStateDir(dataHome string) error {
	if err := os.Unsetenv(config.StateDirEnvVar); err != nil {
		return fmt.Errorf("unset %s: %w", config.StateDirEnvVar, err)
	}
	if err := os.Setenv("XDG_DATA_HOME", dataHome); err != nil {
		return fmt.Errorf("set XDG_DATA_HOME: %w", err)
	}
	return nil
}

// TestPackageEnv_DefaultStateDirIsTestOwned: under TestMain's pin, with
// no test override, the default state directory resolves inside the
// package-owned temp dir, never below the developer's home.
func TestPackageEnv_DefaultStateDirIsTestOwned(t *testing.T) {
	if v, ok := os.LookupEnv(config.StateDirEnvVar); ok {
		t.Fatalf("%s = %q in the test process, want unset", config.StateDirEnvVar, v)
	}
	got, err := config.DefaultStateDir()
	if err != nil {
		t.Fatalf("DefaultStateDir: %v", err)
	}
	dataHome := os.Getenv("XDG_DATA_HOME")
	if dataHome == "" || !strings.HasPrefix(filepath.Base(dataHome), "cmdrecall-datahome-") {
		t.Fatalf("XDG_DATA_HOME = %q, want TestMain's package-owned temp dir", dataHome)
	}
	if want := filepath.Join(dataHome, config.DefaultStateDirName); got != want {
		t.Fatalf("DefaultStateDir = %q, want %q", got, want)
	}
}

// TestPackageEnv_SidecarEndpointsClosed: under TestMain's pin, with no
// test override, both sidecar endpoints resolve to
// testkit.ClosedSidecarEndpoint, never the production defaults, and an
// in-process `recall status` reports the chunker down. On a host whose
// live chunker answers on the default, a status that fell back to it
// reports the chunker up.
//
// The in-process status keeps serve's per-probe deadline
// (availability.DefaultProbeTimeout), which is product behaviour with no
// test seam, so on a loaded host a probe can miss it (b.vya). A probe
// that times out reports its reason's FormatTimeoutReason form: from the
// DB or embedder it outranks the chunker (D5 precedence) and hides it,
// and from the chunker it cannot tell a refused connection from a slow
// live chunker. ClosedSidecarEndpoint refuses a connection at once, so a
// timed-out chunker probe comes from load alone. On any of those forms
// status runs again until no probe times out, under a one-minute
// wall-clock deadline, and the test then requires the bare
// ReasonChunkerDown.
func TestPackageEnv_SidecarEndpointsClosed(t *testing.T) {
	resolvers := []struct {
		name    string
		resolve func(flag string) (string, error)
	}{
		{config.TEIEndpointEnvVar, config.ResolveTEIEndpoint},
		{config.LLMEndpointEnvVar, config.ResolveLLMEndpoint},
	}
	for _, r := range resolvers {
		if got, err := r.resolve(""); err != nil || got != testkit.ClosedSidecarEndpoint {
			t.Errorf("%s resolves to %q (err %v), want testkit.ClosedSidecarEndpoint %q", r.name, got, err, testkit.ClosedSidecarEndpoint)
		}
	}
	// isolate primes the fake embedder, which is always up, so the
	// chunker decides the ingest reason unless a probe times out.
	isolate(t)
	var timedOut []string
	for _, reason := range []string{availability.ReasonDatabaseUnavailable, availability.ReasonEmbedderDown, availability.ReasonChunkerDown} {
		timedOut = append(timedOut, availability.FormatTimeoutReason(reason, availability.DefaultProbeTimeout))
	}
	stateDir := t.TempDir()
	deadline := time.Now().Add(time.Minute)
	st, _ := statusJSON(t, stateDir, nil)
	for slices.Contains(timedOut, st.Ingest.Reason) && time.Now().Before(deadline) {
		st, _ = statusJSON(t, stateDir, nil)
	}
	if slices.Contains(timedOut, st.Ingest.Reason) {
		t.Fatalf("status ingest = %+v on every run for a minute: a probe timed out each time, so the chunker never answered", st.Ingest)
	}
	if st.Ingest.Reason != availability.ReasonChunkerDown {
		t.Errorf("status ingest = %+v, want reason %q", st.Ingest, availability.ReasonChunkerDown)
	}
}
