package testkit

// Tests: the harness subprocess environment's config-home pin (SR-18.3).
//
// sanitisedServeEnv is the env every harness subprocess (serve, CLI,
// status, standalone CLI) starts from. This file covers only its
// XDG_CONFIG_HOME pin: whatever the developer's shell holds, the child
// sees HarnessConfigHome(), an empty read-only directory with no
// supervisor config in it. The backend-selector strip and fake-tier
// priming are exercised by every harness test that starts serve.

import (
	"os"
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
			name: "developer config home holding a supervisor config",
			parent: func(t *testing.T) {
				WriteSupervisorConfig(t, SupervisorVariantFull).Setenv(t)
			},
		},
		{
			name: "developer config home unset",
			parent: func(t *testing.T) {
				t.Setenv(config.ConfigHomeEnvVar, "")
				if err := os.Unsetenv(config.ConfigHomeEnvVar); err != nil {
					t.Fatalf("unset %s: %v", config.ConfigHomeEnvVar, err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.parent(t)
			parentValue, parentSet := os.LookupEnv(config.ConfigHomeEnvVar)

			var got []string
			for _, kv := range sanitisedServeEnv() {
				if value, ok := strings.CutPrefix(kv, config.ConfigHomeEnvVar+"="); ok {
					got = append(got, value)
				}
			}
			if len(got) != 1 {
				t.Fatalf("child env has %d %s entries %q, want exactly 1", len(got), config.ConfigHomeEnvVar, got)
			}
			if got[0] != HarnessConfigHome() {
				t.Fatalf("child %s = %q, want the harness config home %q", config.ConfigHomeEnvVar, got[0], HarnessConfigHome())
			}
			if parentSet && got[0] == parentValue {
				t.Fatalf("child %s leaked the parent's value %q", config.ConfigHomeEnvVar, parentValue)
			}

			info, err := os.Stat(got[0])
			if err != nil || !info.IsDir() {
				t.Fatalf("harness config home %q is not a directory: %v", got[0], err)
			}
			if perm := info.Mode().Perm(); perm != harnessConfigHomePerm {
				t.Fatalf("harness config home mode = %v, want read-only %v", perm, harnessConfigHomePerm)
			}
			entries, err := os.ReadDir(got[0])
			if err != nil {
				t.Fatalf("read harness config home: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("harness config home %q holds %d entries, want none", got[0], len(entries))
			}
		})
	}
}
