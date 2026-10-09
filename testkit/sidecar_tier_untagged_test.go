//go:build !release

package testkit

// Tests: CheckSidecarEnv's production-port rule outside the release tier
// (b.gbr, b.mzt). Its twin, sidecar_tier_release_test.go, pins the
// release tier's exemption; the cases that hold in every tier are
// TestCheckSidecarEnv's (sidecar_endpoints_test.go). Nothing here binds
// or dials a port: CheckSidecarEnv only reads the environment.

import (
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
)

// TestCheckSidecarEnv_RefusesProductionPorts: an endpoint on a production
// sidecar port (the embedder's or the chunker's, for either variable) is
// refused on any host and under either scheme, with or without a path,
// and when it is the last entry for its name.
func TestCheckSidecarEnv_RefusesProductionPorts(t *testing.T) {
	t.Parallel()
	closed := ClosedSidecarEndpoint
	tei, llm := config.TEIEndpointEnvVar, config.LLMEndpointEnvVar
	embedder, chunker := config.DefaultEmbedderPort, config.DefaultChunkerPort
	at := func(format string, port int) string { return fmt.Sprintf(format, port) }
	runSidecarEnvCases(t, []sidecarEnvCase{
		{name: "the TEI default", env: sidecarEnv(config.DefaultTEIEndpoint, closed),
			refused: map[string]string{tei: refusedPort}},
		{name: "the LLM default", env: sidecarEnv(closed, config.DefaultLLMEndpoint),
			refused: map[string]string{llm: refusedPort}},
		{name: "the embedder port on localhost", env: sidecarEnv(at("http://localhost:%d", embedder), closed),
			refused: map[string]string{tei: refusedPort}},
		{name: "the chunker port on localhost", env: sidecarEnv(closed, at("http://localhost:%d", chunker)),
			refused: map[string]string{llm: refusedPort}},
		{name: "the chunker port on a non-loopback IP", env: sidecarEnv(closed, at("http://10.0.0.7:%d", chunker)),
			refused: map[string]string{llm: refusedPort}},
		{name: "the embedder port on [::1]", env: sidecarEnv(at("http://[::1]:%d", embedder), closed),
			refused: map[string]string{tei: refusedPort}},
		{name: "the chunker port over https", env: sidecarEnv(closed, at("https://127.0.0.1:%d", chunker)),
			refused: map[string]string{llm: refusedPort}},
		{name: "the embedder port with a trailing path", env: sidecarEnv(at("http://127.0.0.1:%d/v1/embed/", embedder), closed),
			refused: map[string]string{tei: refusedPort}},
		{name: "the chunker port for the TEI variable", env: sidecarEnv(at("http://127.0.0.1:%d", chunker), closed),
			refused: map[string]string{tei: refusedPort}},
		{name: "the pin then the LLM default: the later default wins",
			env: append(ClosedSidecarEnv(), llm+"="+config.DefaultLLMEndpoint), refused: map[string]string{llm: refusedPort}},
		{name: "both defaults, naming both", env: sidecarEnv(config.DefaultTEIEndpoint, config.DefaultLLMEndpoint),
			refused: map[string]string{tei: refusedPort, llm: refusedPort}},
		{name: "a production port and an empty value, naming both", env: sidecarEnv(at("http://localhost:%d", chunker), ""),
			refused: map[string]string{tei: refusedPort, llm: refusedEmpty}},
	})
}
