package testkit

// Closed sidecar endpoints.
//
// The untagged suite never contacts a real sidecar. recall resolves the
// embedder's URL from RECALL_TEI_ENDPOINT (config.TEIEndpointEnvVar) and
// the chunker's from RECALL_LLM_ENDPOINT (config.LLMEndpointEnvVar), and
// when a variable is unset or empty it falls back to the production
// default, config.DefaultTEIEndpoint (127.0.0.1:8080) or
// config.DefaultLLMEndpoint (127.0.0.1:8081): the live sidecars on a host
// that runs a recall stack. Serve dials the chunker's default even with the
// fake embedder (its chunker health probe on every status and query, and
// its chunk and summary workers), so a test that leaves the variables unset
// sends work to the host's live chunker.
//
// So every environment a harness builds for a recall process pins both
// variables to ClosedSidecarEndpoint (ClosedSidecarEnv). There is one
// builder for such an environment, HermeticRecallEnv (surfacerunner.go):
// every testkit launcher that starts a recall child from the test
// process's environment uses it, and so does a launcher outside testkit.
// The supervisor harness, whose environment is built from scratch, adds
// ClosedSidecarEnv to it; the eval harness, which cannot import testkit,
// pins the same value (package sidecarpin). A test process that runs
// recall code in process pins them for its own environment
// (SetClosedSidecarEnv, or a package TestMain). A test that wants a sidecar
// opts in by setting the variable after the pin to a fake's URL
// (StartFakeTEIServer, StartFakeLlamaServer): through ServeOptions.Env
// (os/exec's last entry wins) or a later t.Setenv. Setting a variable to
// empty undoes the pin and reaches the default again, so no test does.
//
// The launchers enforce that (CheckSidecarEnv): each checks a child's
// final environment, after every override, and refuses to start a child
// whose endpoint is unset, empty or on a production sidecar port. So a
// test that undoes the pin through its own override fails at launch
// rather than reaching a live sidecar. The environment is the whole of
// what a child can be told: recall has no endpoint flag (every caller
// resolves config.ResolveTEIEndpoint and ResolveLLMEndpoint with no flag
// value), so no argv names a sidecar. The one exception is `recall
// supervise run`: the supervisor gives the serve it runs endpoints built
// from the supervisor config's embedder.port and chunker.port, and probes
// its sidecars there, whatever its own environment holds. So the
// supervisor harness and the respawn-loop kit also check the config a
// child's environment names (checkSupervisedSidecarEnv).
//
// Two tiers are exempt from the port rule only (productionSidecarsAllowed):
// the release tier, whose harness serves the real sidecars
// (`//go:build release`, sidecar_tier_release.go), and the integration
// tier, whose tests target a live sidecar (`//go:build integration`,
// sidecar_tier_integration.go). An unset or empty endpoint is refused in
// every tier.

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit/sidecarpin"
	"gopkg.in/yaml.v3"
)

// ClosedSidecarEndpoint is the sidecar URL a test environment pins both
// endpoint variables to: loopback port 1. It is loopback, so the
// embedder and chunker clients' loopback check accepts it and their
// requests fail on the connection, as they do on a host with no sidecar
// running. Nothing listens on port 1 by convention (its registered
// service, TCPMUX, is obsolete), and it is no recall stack's port. It is
// below every port a test is handed: the testkit pickers' bands all lie
// above portBandsFloor (1024), and the kernel gives a :0 listener or an
// outgoing connection a port from its ephemeral range. Being privileged
// is not what keeps it free: a host may let any process bind a low port
// (net.ipv4.ip_unprivileged_port_start = 0, Docker's default for a
// container). A connection to it is refused at once, so a health probe
// reports the sidecar down without waiting out its deadline and a
// worker's request fails immediately. The value lives in package
// sidecarpin, so test-support code that cannot import testkit (the eval
// harness) pins the same one.
const ClosedSidecarEndpoint = sidecarpin.ClosedEndpoint

// sidecarEndpointVars are the variables recall resolves its sidecar URLs
// from; unset or empty, each falls back to its production default.
var sidecarEndpointVars = []string{config.TEIEndpointEnvVar, config.LLMEndpointEnvVar}

// ClosedSidecarEnv returns the "NAME=value" entries that pin
// RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT to ClosedSidecarEndpoint,
// for a recall subprocess's environment.
func ClosedSidecarEnv() []string {
	return []string{
		config.TEIEndpointEnvVar + "=" + ClosedSidecarEndpoint,
		config.LLMEndpointEnvVar + "=" + ClosedSidecarEndpoint,
	}
}

// SetClosedSidecarEnv pins RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT to
// ClosedSidecarEndpoint in the test process for tb's duration (tb.Setenv),
// for a test that runs recall code in process. Like tb.Setenv, it cannot
// be used in a parallel test.
func SetClosedSidecarEnv(tb testing.TB) {
	tb.Helper()
	tb.Setenv(config.TEIEndpointEnvVar, ClosedSidecarEndpoint)
	tb.Setenv(config.LLMEndpointEnvVar, ClosedSidecarEndpoint)
}

// CheckSidecarEnv reports whether env, the environment a recall child is
// about to start with ("NAME=value" entries, the last entry for a name
// winning, as os/exec applies them), keeps the child off the production
// sidecars. It reads env only: nothing is dialled or bound.
//
// RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT must each have a non-empty
// effective value, since unset or empty the child falls back to the
// production default. The value must not be on a production sidecar port,
// on any host: config.DefaultEmbedderPort or config.DefaultChunkerPort
// (8080, 8081), or the port of config.DefaultTEIEndpoint or
// config.DefaultLLMEndpoint. ClosedSidecarEndpoint passes, and so does a
// fake's URL (StartFakeTEIServer, StartFakeLlamaServer, any httptest
// server: an ephemeral loopback port). A value recall cannot read as a URL
// with a host passes too, since recall refuses it before dialling
// anything. A URL with no port is on its scheme's default port (80 or
// 443).
//
// The error names every offending variable. In a release- or
// integration-tier build (productionSidecarsAllowed), a production port
// passes, but unset or empty is still an error: the release harness sets
// both variables explicitly (StartReleaseServe), and so must an
// integration test that launches a recall child.
//
// Every testkit launcher of a recall child calls it on the child's final
// environment and refuses to start the child on an error. A launcher
// outside testkit calls it, or RequireSidecarEnv, the same way. The
// respawn-loop kit is the exception: what it starts (the start command,
// the loop) passes no sidecar variable on to recall, so it checks only
// the supervisor config (checkSupervisedSidecarEnv).
func CheckSidecarEnv(env []string) error {
	var errs []error
	for _, name := range sidecarEndpointVars {
		value, set := lastEnvValue(env, name)
		switch {
		case !set:
			errs = append(errs, fmt.Errorf("%s is unset, so recall falls back to its production default", name))
		case value == "":
			errs = append(errs, fmt.Errorf("%s is empty, so recall falls back to its production default", name))
		case !productionSidecarsAllowed:
			if port, ok := endpointPort(value); ok && isProductionSidecarPort(port) {
				errs = append(errs, fmt.Errorf("%s=%s is on production sidecar port %d", name, value, port))
			}
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return fmt.Errorf("testkit: refusing to start a recall child that could reach a live sidecar "+
		"(keep ClosedSidecarEnv's pin, or set the variable to a fake's URL): %w", errors.Join(errs...))
}

// RequireSidecarEnv is CheckSidecarEnv for a launcher that fails its test
// rather than returning an error: it calls tb.Fatalf on an error, so it is
// called from the test's goroutine, before the child starts.
func RequireSidecarEnv(tb testing.TB, env []string) {
	tb.Helper()
	if err := CheckSidecarEnv(env); err != nil {
		tb.Fatalf("%v", err)
	}
}

// checkSupervisedSidecarEnv reports whether a `recall supervise run`
// started with env, directly or by a respawn loop, would run serve
// against a live sidecar. The supervisor does not read RECALL_TEI_ENDPOINT
// or RECALL_LLM_ENDPOINT: it gives serve endpoints built from the
// supervisor config's embedder.port and chunker.port
// (supervise.ServeEnvironment), and probes and launches its sidecars on
// those ports. So this loads the config the child would (XDG_CONFIG_HOME
// from env, else $HOME/.config) with the supervisor's loader and runs
// CheckSidecarEnv on the endpoints serve would get: a config that leaves
// a sidecar port to its default (8080, 8081) or names a production port
// is refused, outside the release and integration tiers. A config the
// loader refuses, or no resolvable config path, passes: the supervisor
// starts nothing then. Nothing is dialled or bound. The loader's off
// snapshot exempts derived endpoints only with an explicit serve.state_dir:
// default resolution can differ between this process and the child.
// Launchers still check their final environment with CheckSidecarEnv.
func checkSupervisedSidecarEnv(env []string) error {
	home, _ := lastEnvValue(env, config.ConfigHomeEnvVar)
	if home == "" {
		userHome, _ := lastEnvValue(env, "HOME")
		if userHome == "" {
			return nil
		}
		home = filepath.Join(userHome, ".config")
	}
	path := config.SupervisorConfigPathIn(home)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	cfg, err := config.ParseSupervisorConfig(path, data)
	if err != nil {
		return nil
	}
	if cfg.SemanticSearchOff {
		// Inspect only key presence in the same validated bytes. The
		// production parser owns the switch decision and all validation.
		var explicit struct {
			Serve struct {
				StateDir string `yaml:"state_dir"`
			} `yaml:"serve"`
		}
		if err := yaml.Unmarshal(data, &explicit); err == nil && explicit.Serve.StateDir != "" {
			return nil
		}
	}
	lookup := func(name string) (string, bool) { return lastEnvValue(env, name) }
	if err := CheckSidecarEnv(supervise.ServeEnvironment(cfg, lookup)); err != nil {
		return fmt.Errorf("the sidecar endpoints supervisor config %s gives serve (embedder.port, chunker.port; "+
			"pick them with WithSupervisorFreePorts): %w", path, err)
	}
	return nil
}

// lastEnvValue returns the value of name's last entry in env, and whether
// env has one: the value os/exec hands a child.
func lastEnvValue(env []string, name string) (string, bool) {
	prefix := name + "="
	value, set := "", false
	for _, kv := range env {
		if len(kv) >= len(prefix) && kv[:len(prefix)] == prefix {
			value, set = kv[len(prefix):], true
		}
	}
	return value, set
}

// endpointPort returns the TCP port recall would dial for endpoint, and
// false when endpoint is not an http or https URL with a host (recall
// refuses one, config.ResolveTEIEndpoint and ResolveLLMEndpoint) or its
// port is not a number.
func endpointPort(endpoint string) (int, bool) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return 0, false
	}
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "http":
			return 80, true
		case "https":
			return 443, true
		}
		return 0, false
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return 0, false
	}
	return n, true
}

// isProductionSidecarPort reports whether port is a production sidecar's:
// the supervisor's default embedder or chunker port, or the port of
// recall's default TEI or LLM endpoint (the same two today).
func isProductionSidecarPort(port int) bool {
	if port == config.DefaultEmbedderPort || port == config.DefaultChunkerPort {
		return true
	}
	for _, endpoint := range []string{config.DefaultTEIEndpoint, config.DefaultLLMEndpoint} {
		if p, ok := endpointPort(endpoint); ok && p == port {
			return true
		}
	}
	return false
}
