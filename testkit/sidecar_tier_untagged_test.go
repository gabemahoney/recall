//go:build !release && !integration

package testkit

// Tests: the production-port rule outside the release and integration
// tiers (b.gbr, b.mzt, b.u7o), for CheckSidecarEnv, for
// checkSupervisedSidecarEnv (the endpoints a supervisor config gives
// serve) and for the supervisor launchers that run it. Its twin,
// sidecar_tier_exempt_test.go, pins those tiers' exemption; the cases
// that hold in every tier are
// TestCheckSidecarEnv's and TestCheckSupervisedSidecarEnv's
// (sidecar_endpoints_test.go). Nothing here binds or dials a port, or
// starts a process: the checks only read the environment and the config
// file.

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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

// TestCheckSupervisedSidecarEnv_RefusesProductionPorts: a supervisor
// config that puts a sidecar on a production port, by naming it or by
// leaving the port to its default, is refused for the endpoint serve
// would get from it, whatever the child's own environment holds. The
// config is found as the supervisor finds it: XDG_CONFIG_HOME's last
// entry, else $HOME/.config when XDG_CONFIG_HOME is unset or empty. A
// config the loader refuses passes, on the same ports, as the supervisor
// starts nothing then.
func TestCheckSupervisedSidecarEnv_RefusesProductionPorts(t *testing.T) {
	t.Parallel()
	tei, llm := config.TEIEndpointEnvVar, config.LLMEndpointEnvVar
	both := map[string]string{tei: refusedPort, llm: refusedPort}
	production := func(t *testing.T) SupervisorConfigFixture {
		return WriteSupervisorConfig(t, SupervisorVariantFull, productionSidecarPortsOption())
	}
	// homeHolding returns a HOME whose .config is f's config home.
	homeHolding := func(t *testing.T, f SupervisorConfigFixture) string {
		home := t.TempDir()
		if err := os.Symlink(f.ConfigHome, filepath.Join(home, ".config")); err != nil {
			t.Fatalf("link HOME/.config to the fixture's config home: %v", err)
		}
		return home
	}
	runSupervisedEnvCases(t, []supervisedEnvCase{
		{name: "both sidecar ports on the production defaults", refused: both,
			env: writeSupervisorConfigAt(SupervisorVariantFull, productionSidecarPortsOption())},
		{name: "only the chunker on its production port", refused: map[string]string{llm: refusedPort},
			env: writeSupervisorConfigAt(SupervisorVariantFull,
				WithSupervisorSidecarPorts(SupervisorFixtureEmbedderPort, config.DefaultChunkerPort))},
		{name: "the sidecar ports left to their defaults", refused: both,
			env: writeSupervisorConfigAt(SupervisorVariantRequiredOnly)},
		{name: "the deploy template's ports", refused: both,
			env: writeSupervisorConfigAt(SupervisorVariantTemplateFilled)},
		{name: "the child's own endpoints pinned closed do not help", refused: both,
			env: func(t *testing.T) ([]string, string) {
				env, path := supervisorConfigEnv(production(t))
				return append(env, ClosedSidecarEnv()...), path
			}},
		{name: "a config the loader refuses, on the production ports",
			env: writeSupervisorConfigAt(SupervisorVariantUnknownKey, productionSidecarPortsOption())},
		{name: "the config home unset: HOME's .config", refused: both,
			env: func(t *testing.T) ([]string, string) {
				home := homeHolding(t, production(t))
				return []string{"HOME=" + home}, config.SupervisorConfigPathIn(filepath.Join(home, ".config"))
			}},
		{name: "the config home empty: HOME's .config", refused: both,
			env: func(t *testing.T) ([]string, string) {
				home := homeHolding(t, production(t))
				return []string{"HOME=" + home, config.ConfigHomeEnvVar + "="},
					config.SupervisorConfigPathIn(filepath.Join(home, ".config"))
			}},
		{name: "the config home set: HOME's .config is not read",
			env: func(t *testing.T) ([]string, string) {
				ok := WriteSupervisorConfig(t, SupervisorVariantFull)
				return []string{"HOME=" + homeHolding(t, production(t)), ok.Env()}, ok.Path
			}},
		{name: "the last config home entry wins: production", refused: both,
			env: func(t *testing.T) ([]string, string) {
				prod := production(t)
				return []string{WriteSupervisorConfig(t, SupervisorVariantFull).Env(), prod.Env()}, prod.Path
			}},
		{name: "the last config home entry wins: fixture ports",
			env: func(t *testing.T) ([]string, string) {
				ok := WriteSupervisorConfig(t, SupervisorVariantFull)
				return []string{production(t).Env(), ok.Env()}, ok.Path
			}},
	})
}

// TestSupervisorLaunchers_RefuseProductionSidecarPorts: the supervisor
// harness and the respawn-loop kit run nothing when the supervisor config
// their child would read gives serve a production sidecar port, though the
// harness pins the child's own endpoints closed: the launch fails the test
// with a refusal naming the config and both endpoints. The harness's hook
// binary and the kit's scripts do not exist (runSupervisorLaunch), so a
// launch the check let through fails on the exec instead.
func TestSupervisorLaunchers_RefuseProductionSidecarPorts(t *testing.T) {
	t.Parallel()
	missing := func(h *SupervisorHarness, name string) string { return filepath.Join(h.Root, name+"-never-written") }
	launches := []struct {
		name   string
		launch func(*SupervisorHarness)
	}{
		{"SupervisorHarness.StartSupervisor", func(h *SupervisorHarness) { h.StartSupervisor() }},
		{"SupervisorHarness.RunCLI", func(h *SupervisorHarness) { h.RunCLI(time.Minute, "--help") }},
		{"RespawnLoopKit.StartLoopScript", func(h *SupervisorHarness) {
			NewRespawnLoopKit(h).StartLoopScript(missing(h, "loop"), RespawnLoopTiming{})
		}},
		{"RespawnLoopKit.RunStartCommandAt", func(h *SupervisorHarness) {
			NewRespawnLoopKit(h).RunStartCommandAt(missing(h, "start"))
		}},
	}
	tei, llm := config.TEIEndpointEnvVar, config.LLMEndpointEnvVar
	for _, l := range launches {
		t.Run(l.name, func(t *testing.T) {
			t.Parallel()
			var cfgPath string
			rec := runSupervisorLaunch(t, func(h *SupervisorHarness) {
				cfgPath = h.Config.Path
				l.launch(h)
			}, WithSupervisorHarnessConfig(productionSidecarPortsOption()))
			if !rec.fatal {
				t.Fatalf("the launch returned; want it refused")
			}
			if !strings.Contains(rec.msg, cfgPath) {
				t.Errorf("refusal does not name the supervisor config %s:\n%s", cfgPath, rec.msg)
			}
			requireSidecarVerdict(t, l.name, fmt.Errorf("%s", rec.msg), map[string]string{tei: refusedPort, llm: refusedPort})
		})
	}
}
