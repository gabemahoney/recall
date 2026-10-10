//go:build release || integration

package testkit

// Tests: the production-port exemption of the release and integration
// tiers (b.gbr, b.mzt, b.u7o). The release harness serves the real
// sidecars, and an integration test targets a live one, by default on the
// production ports, so a build with either tag (sidecar_tier_release.go,
// sidecar_tier_integration.go) lets a production port through: in a
// child's environment (CheckSidecarEnv) and in the supervisor config a
// supervised serve's endpoints come from (checkSupervisedSidecarEnv). An
// unset or empty endpoint is still refused. The untagged twin,
// sidecar_tier_untagged_test.go, pins the refusal. Nothing here binds or
// dials a port, so it needs no live sidecar.

import (
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// TestCheckSidecarEnv_ExemptTierAllowsProductionPorts: the production
// defaults pass in the release and integration tiers, and an empty or
// unset endpoint beside them is still refused. A supervisor config on the
// production ports, named or left to their defaults, passes too.
func TestCheckSidecarEnv_ExemptTierAllowsProductionPorts(t *testing.T) {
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
	runSupervisedEnvCases(t, []supervisedEnvCase{
		{name: "a supervisor config on the production ports",
			env: writeSupervisorConfigAt(SupervisorVariantFull, productionSidecarPortsOption())},
		{name: "a supervisor config leaving the sidecar ports to their defaults",
			env: writeSupervisorConfigAt(SupervisorVariantRequiredOnly)},
	})
}
