package testkit

// Tests: the harness subprocess environment's builder, HermeticRecallEnv,
// and its strips and pins over the base it is given, among them the
// closed sidecar-endpoint pins; and, over the test
// process's environment, the config-home and secrets-file pins
// and the default-state-directory pin.
//
// sanitisedServeEnv, HermeticRecallEnv over the test process's
// environment, is the env every harness subprocess (serve, CLI, status,
// standalone CLI) and every acceptance launcher starts from.
// TestHermeticRecallEnv_BuildsOnBase covers every strip and pin, whatever
// the base holds for each name (no entry, empty, the sidecars' production
// defaults or another value), and that the base, not the process
// environment, is read. The sanitisedServeEnv tests cover only what the
// XDG_CONFIG_HOME, RECALL_SECRETS_FILE, RECALL_STATE_DIR and
// XDG_DATA_HOME pins point at. What a harness serve does with the
// endpoint pins (it reaches no production sidecar) is
// sidecar_endpoints_test.go's. Config and secrets: whatever the developer's
// shell holds, the child sees HarnessConfigHome(), an empty read-only
// directory with no supervisor config or secrets file in it, and an
// empty secrets-file override. The secrets fixture's own pins are in
// secrets_test.go.

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/sqlitewasm"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

func TestSanitisedServeEnv_PinsConfigHome(t *testing.T) {
	cases := []struct {
		name   string
		parent func(t *testing.T)
	}{
		{
			name: "developer config home holding a supervisor config and secrets file, override set",
			parent: func(t *testing.T) {
				home := WriteSupervisorConfig(t, SupervisorVariantFull).ConfigHome
				WriteSecretsFile(t, SecretsFixture{ConfigHome: home})
				WriteSecretsFile(t, SecretsFixture{ConfigHome: home, AtOverride: true}).Setenv(t)
			},
		},
		{
			name: "developer config home and override unset",
			parent: func(t *testing.T) {
				for _, name := range []string{config.ConfigHomeEnvVar, config.SecretsFileEnvVar} {
					t.Setenv(name, "")
					if err := os.Unsetenv(name); err != nil {
						t.Fatalf("unset %s: %v", name, err)
					}
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.parent(t)
			child := sanitisedServeEnv()

			got := pinnedChildValue(t, child, config.ConfigHomeEnvVar)
			if got != HarnessConfigHome() {
				t.Fatalf("child %s = %q, want the harness config home %q", config.ConfigHomeEnvVar, got, HarnessConfigHome())
			}
			if override := pinnedChildValue(t, child, config.SecretsFileEnvVar); override != "" {
				t.Fatalf("child %s = %q, want empty (the default location inside the harness config home)", config.SecretsFileEnvVar, override)
			}

			info, err := os.Stat(got)
			if err != nil || !info.IsDir() {
				t.Fatalf("harness config home %q is not a directory: %v", got, err)
			}
			if perm := info.Mode().Perm(); perm != harnessConfigHomePerm {
				t.Fatalf("harness config home mode = %v, want read-only %v", perm, harnessConfigHomePerm)
			}
			entries, err := os.ReadDir(got)
			if err != nil {
				t.Fatalf("read harness config home: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("harness config home %q holds %d entries, want none", got, len(entries))
			}
		})
	}
}

// pinnedChildValue returns name's value in env, failing t unless env
// holds exactly one entry for it.
func pinnedChildValue(t *testing.T, env []string, name string) string {
	t.Helper()
	var got []string
	for _, kv := range env {
		if value, ok := strings.CutPrefix(kv, name+"="); ok {
			got = append(got, value)
		}
	}
	if len(got) != 1 {
		t.Fatalf("child env has %d %s entries, want exactly 1", len(got), name)
	}
	return got[0]
}

// TestSanitisedServeEnv_PinsDefaultStateDir: whatever RECALL_STATE_DIR
// and XDG_DATA_HOME the parent holds (set to a developer-shaped path, or
// unset so the default would fall back below $HOME), the child sees no
// RECALL_STATE_DIR and exactly one XDG_DATA_HOME, the read-only, empty
// HarnessDataHome(). The default state directory a child resolves
// without --state-dir is therefore HarnessDataHome()/recall, which the
// resolver cannot create, never the developer's real one.
func TestSanitisedServeEnv_PinsDefaultStateDir(t *testing.T) {
	cases := []struct {
		name   string
		parent func(t *testing.T)
	}{
		{
			name: "state dir and data home set in the parent",
			parent: func(t *testing.T) {
				dev := t.TempDir()
				t.Setenv(config.StateDirEnvVar, filepath.Join(dev, "state"))
				t.Setenv(xdgDataHomeEnvVar, filepath.Join(dev, "data"))
			},
		},
		{
			name: "state dir and data home unset in the parent",
			parent: func(t *testing.T) {
				for _, name := range []string{config.StateDirEnvVar, xdgDataHomeEnvVar} {
					t.Setenv(name, "")
					if err := os.Unsetenv(name); err != nil {
						t.Fatalf("unset %s: %v", name, err)
					}
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.parent(t)
			child := sanitisedServeEnv()

			for _, kv := range child {
				if strings.HasPrefix(kv, config.StateDirEnvVar+"=") {
					t.Fatalf("child env carries %s; want it stripped", config.StateDirEnvVar)
				}
			}
			got := pinnedChildValue(t, child, xdgDataHomeEnvVar)
			if got != HarnessDataHome() {
				t.Fatalf("child %s = %q, want the harness data home %q", xdgDataHomeEnvVar, got, HarnessDataHome())
			}

			info, err := os.Stat(got)
			if err != nil || !info.IsDir() {
				t.Fatalf("harness data home %q is not a directory: %v", got, err)
			}
			if perm := info.Mode().Perm(); perm != harnessDataHomePerm {
				t.Fatalf("harness data home mode = %v, want read-only %v", perm, harnessDataHomePerm)
			}
			entries, err := os.ReadDir(got)
			if err != nil {
				t.Fatalf("read harness data home: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("harness data home %q holds %d entries, want none", got, len(entries))
			}
		})
	}
}

// TestHermeticRecallEnv_BuildsOnBase: HermeticRecallEnv reads the base it
// is given, never the test process's environment, and leaves it
// unmodified. The result is base's entries for every name it neither
// strips nor pins, in order, followed by the pins, one entry per pinned
// name; a stripped name has no entry. That holds whatever base holds for
// the pinned and stripped names: no entry, an empty value, the
// production default (for RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT,
// the live sidecar of a host running a recall stack) or another value.
// Left unset or empty, a sidecar endpoint would fall back to its
// production default; pinned, it is ClosedSidecarEndpoint.
func TestHermeticRecallEnv_BuildsOnBase(t *testing.T) {
	t.Parallel()
	conceptTable, err := EnsureFakeConceptTablePath()
	if err != nil {
		t.Fatalf("EnsureFakeConceptTablePath: %v", err)
	}
	// Every planted base value is a test-owned path no pin or default
	// has; a name only base sets shows the process environment is not
	// read.
	planted := filepath.Join(t.TempDir(), "base-value")
	kept := []string{"PATH=" + planted, "TESTKIT_HERMETIC_BASE_ONLY=" + planted, "HOME=" + planted}
	// production is the pinned name's production default, set only for
	// the sidecar endpoints.
	pins := []struct{ name, want, production string }{
		{config.TEIEndpointEnvVar, ClosedSidecarEndpoint, config.DefaultTEIEndpoint},
		{config.LLMEndpointEnvVar, ClosedSidecarEndpoint, config.DefaultLLMEndpoint},
		{config.ConfigHomeEnvVar, HarnessConfigHome(), ""},
		{config.SecretsFileEnvVar, "", ""},
		{xdgDataHomeEnvVar, HarnessDataHome(), ""},
		{sqlitewasm.CompileCacheDirEnvVar, recallCompileCacheDir, ""},
		{config.EmbedderEnvVar, config.EmbedderTierFake, ""},
		{config.FakeConceptTablePathEnvVar, conceptTable, ""},
	}
	stripped := []string{config.QueryLogEnvVar, config.InvocationLogCapEnvVar, config.StateDirEnvVar, config.ConnectorBaseURLEnvVar,
		store.TopicBatchSpacingEnvVar, store.TopicRetryInitialEnvVar, worker.TopicReembedCheckEnvVar, serve.SlackStartWaitEnvVar}
	cases := []struct {
		name string
		// value is base's entry for a pinned or stripped name whose
		// production default is production ("" for none); ok false
		// leaves the name out of base.
		value func(production string) (value string, ok bool)
	}{
		{
			name:  "pinned and stripped names unset in base",
			value: func(string) (string, bool) { return "", false },
		},
		{
			name:  "pinned and stripped names empty in base",
			value: func(string) (string, bool) { return "", true },
		},
		{
			name: "sidecar endpoints on their production defaults in base",
			value: func(production string) (string, bool) {
				if production == "" {
					return planted, true
				}
				return production, true
			},
		},
		{
			name:  "pinned and stripped names on another value in base",
			value: func(string) (string, bool) { return planted, true },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// base interleaves the kept entries with its entry, if any,
			// for every pinned and stripped name.
			base := []string{kept[0]}
			for _, p := range pins {
				if v, ok := tc.value(p.production); ok {
					base = append(base, p.name+"="+v)
				}
			}
			base = append(base, kept[1])
			for _, name := range stripped {
				if v, ok := tc.value(""); ok {
					base = append(base, name+"="+v)
				}
			}
			base = append(base, kept[2])
			before := slices.Clone(base)

			got := HermeticRecallEnv(base)
			if !slices.Equal(base, before) {
				t.Errorf("HermeticRecallEnv modified its base:\n got  %q\n want %q", base, before)
			}
			if len(got) != len(kept)+len(pins) || !slices.Equal(got[:len(kept)], kept) {
				t.Fatalf("HermeticRecallEnv(%q) = %q; want base's kept entries %q, then one entry per pin", base, got, kept)
			}
			for _, p := range pins {
				if v := pinnedChildValue(t, got, p.name); v != p.want {
					t.Errorf("%s = %q, want %q", p.name, v, p.want)
				}
			}
			for _, name := range stripped {
				if v, ok := lastEnvValue(got, name); ok {
					t.Errorf("%s = %q; want it stripped", name, v)
				}
			}
		})
	}
}
