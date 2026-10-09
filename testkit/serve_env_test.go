package testkit

// Tests: the harness subprocess environment's config-home and
// secrets-file pins (SR-18.3), its default-state-directory pin and its
// closed sidecar-endpoint pins (b.gbr, b.mzt).
//
// sanitisedServeEnv is the env every harness subprocess (serve, CLI,
// status, standalone CLI) starts from. This file covers only its
// XDG_CONFIG_HOME, RECALL_SECRETS_FILE, RECALL_STATE_DIR and
// XDG_DATA_HOME pins, its RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT
// pins, and its strip of the connectors' base-URL override
// (config.ConnectorBaseURLEnvVar). What a harness serve does with the
// endpoint pins (it reaches no production sidecar) is
// sidecar_endpoints_test.go's. Config and secrets: whatever the developer's
// shell holds, the child sees HarnessConfigHome(), an empty read-only
// directory with no supervisor config or secrets file in it, and an
// empty secrets-file override. The backend-selector strip and fake-tier
// priming are exercised by every harness test that starts serve; the
// secrets fixture's own pins are in secrets_test.go.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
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

// TestSanitisedServeEnv_PinsClosedSidecars: whatever the parent holds
// for RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT (unset, empty, the
// production default, which is the live sidecar of a host running a
// recall stack, or some other endpoint), the child sees exactly one entry
// for each, on ClosedSidecarEndpoint. Left unset or empty, the child
// would fall back to the production default.
func TestSanitisedServeEnv_PinsClosedSidecars(t *testing.T) {
	endpoints := []struct{ name, production string }{
		{config.TEIEndpointEnvVar, config.DefaultTEIEndpoint},
		{config.LLMEndpointEnvVar, config.DefaultLLMEndpoint},
	}
	cases := []struct {
		name   string
		parent func(t *testing.T, name, production string)
	}{
		{
			name: "unset in the parent",
			parent: func(t *testing.T, name, _ string) {
				t.Setenv(name, "")
				if err := os.Unsetenv(name); err != nil {
					t.Fatalf("unset %s: %v", name, err)
				}
			},
		},
		{
			name:   "empty in the parent",
			parent: func(t *testing.T, name, _ string) { t.Setenv(name, "") },
		},
		{
			name:   "the production default in the parent",
			parent: func(t *testing.T, name, production string) { t.Setenv(name, production) },
		},
		{
			name:   "another endpoint in the parent",
			parent: func(t *testing.T, name, _ string) { t.Setenv(name, "http://localhost:9") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, e := range endpoints {
				tc.parent(t, e.name, e.production)
			}
			child := sanitisedServeEnv()
			for _, e := range endpoints {
				if got := pinnedChildValue(t, child, e.name); got != ClosedSidecarEndpoint {
					t.Errorf("child %s = %q, want ClosedSidecarEndpoint %q", e.name, got, ClosedSidecarEndpoint)
				}
			}
		})
	}
}

// TestSanitisedServeEnv_StripsConnectorBaseURL: a connector base-URL
// override in the parent environment never reaches a harness child, so
// a developer's shell cannot point a test's serve at another source;
// StartServe sets it only from ServeOptions.ConnectorBaseURL.
func TestSanitisedServeEnv_StripsConnectorBaseURL(t *testing.T) {
	t.Setenv(config.ConnectorBaseURLEnvVar, "http://127.0.0.1:1/api/")
	for _, kv := range sanitisedServeEnv() {
		if strings.HasPrefix(kv, config.ConnectorBaseURLEnvVar+"=") {
			t.Fatalf("child env carries %s; want it stripped", config.ConnectorBaseURLEnvVar)
		}
	}
}
