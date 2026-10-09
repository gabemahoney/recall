//go:build release

package testkit

// Tests: CheckSidecarEnv's release-tier exemption (b.gbr, b.mzt). The
// release harness serves the real sidecars, by default on the production
// ports, so a release-tagged build lets a production port through; an
// unset or empty endpoint is still refused. Its twin,
// sidecar_tier_untagged_test.go, pins the refusal outside the release
// tier. Nothing here binds or dials a port, so it needs no live sidecar.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// TestCheckSidecarEnv_ReleaseTierAllowsProductionPorts: the production
// defaults pass in the release tier, and an empty or unset endpoint
// beside them is still refused.
func TestCheckSidecarEnv_ReleaseTierAllowsProductionPorts(t *testing.T) {
	t.Parallel()
	tei, llm := config.TEIEndpointEnvVar, config.LLMEndpointEnvVar
	runSidecarEnvCases(t, []sidecarEnvCase{
		{name: "both production defaults", env: sidecarEnv(config.DefaultTEIEndpoint, config.DefaultLLMEndpoint)},
		{name: "LLM empty beside the TEI default: still refused", env: sidecarEnv(config.DefaultTEIEndpoint, ""),
			refused: map[string]string{llm: refusedEmpty}},
		{name: "the LLM default then empty: the later empty entry wins",
			env:     append(sidecarEnv(config.DefaultTEIEndpoint, config.DefaultLLMEndpoint), llm+"="),
			refused: map[string]string{llm: refusedEmpty}},
		{name: "TEI unset beside the LLM default: still refused", env: []string{llm + "=" + config.DefaultLLMEndpoint},
			refused: map[string]string{tei: refusedUnset}},
	})
}
