package acceptance

// The suite's own recall child environments pin both sidecar endpoints
// closed (b.gbr, b.mzt).
//
// serveEnv (the base of startServe, the CLI runners and the bridge
// launchers), hermeticCLIEnv (children run without --state-dir) and
// sanitisedCLIEnv (the cross-surface cursor's raw CLI child) mirror
// testkit's sanitisedServeEnv rather than call it, so each pins
// RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT to
// testkit.ClosedSidecarEndpoint itself. Left unset, a child falls back to
// the production defaults, the live sidecars of a host running a recall
// stack, and every status and query it runs probes the chunker there.
//
// That a serve and CLI child started on testkit's environment reach no
// production sidecar is testkit's guard (testkit/sidecar_endpoints_test.go);
// this file covers only the mirrors' pins.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// TestChildEnvs_PinClosedSidecars: with the parent holding the production
// defaults, each helper's environment has exactly one entry per sidecar
// endpoint, on testkit.ClosedSidecarEndpoint. Serial: it calls t.Setenv.
func TestChildEnvs_PinClosedSidecars(t *testing.T) {
	t.Setenv(config.TEIEndpointEnvVar, config.DefaultTEIEndpoint)
	t.Setenv(config.LLMEndpointEnvVar, config.DefaultLLMEndpoint)
	helpers := []struct {
		name string
		env  []string
	}{
		{"serveEnv", serveEnv()},
		{"hermeticCLIEnv", hermeticCLIEnv(t)},
		{"sanitisedCLIEnv", sanitisedCLIEnv(t)},
	}
	for _, h := range helpers {
		for _, name := range []string{config.TEIEndpointEnvVar, config.LLMEndpointEnvVar} {
			var got []string
			for _, kv := range h.env {
				if value, ok := strings.CutPrefix(kv, name+"="); ok {
					got = append(got, value)
				}
			}
			if len(got) != 1 || got[0] != testkit.ClosedSidecarEndpoint {
				t.Errorf("%s: %s entries = %q, want exactly one, %q", h.name, name, got, testkit.ClosedSidecarEndpoint)
			}
		}
	}
}
