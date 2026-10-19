//go:build release

package testkit

// Release-tier harness (Epic E16 / t3.o7w.yr.qt.5m). Sibling of
// surfacerunner.go's StartServe for the real-backend release tier:
//
//   - reads and validates the endpoint env vars set by the `make
//     release-validate` target (RECALL_TEI_ENDPOINT, RECALL_LLM_ENDPOINT);
//     both MUST be set explicitly — an unset value is a wiring error, not
//     a silent fall-through to the compiled-in defaults;
//   - probes the TEI backend once for the served model ID and writes an
//     absent model_config.yaml under either a fresh temp state dir or the
//     caller-owned existing ReleaseHarnessOptions.StateDir. Existing model
//     configuration and deployment fixtures are preserved there; the explicit
//     StartReleaseUpgrade path intentionally transitions fake to real config;
//   - starts the recall binary against that state dir with the
//     release-tier env (RECALL_EMBEDDER=tei, both endpoint vars) so the
//     subprocess resolves the real backends;
//   - polls the surviving surfaces' status until every reachable check
//     agrees on "operational" (bounded by ReleaseHarnessOptions.
//     ReadinessTimeout);
//   - the MCP surface binds a random free loopback port (StartServe's
//     PickServePort) propagated through the harness handle so parallel
//     release runs (e.g. developer + CI) do not collide;
//   - teardown stops the recall subprocess through ServeHarness.Close.
//     Fresh directories retain automatic cleanup; an existing StateDir is
//     never removed by the harness and retains its caller's cleanup owner.
//
// # Why in the testkit package
//
// The release harness reuses ServeHarness's process lifecycle, env
// sanitisation, and readiness polling verbatim — factoring it into a
// separate package would duplicate the state-dir bookkeeping and the
// subprocess supervision. The `release` build tag keeps this file out
// of untagged builds so a stray `go test ./...` never dials a real TEI
// endpoint or creates a release state dir.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
)

// ReleaseEndpointEnvVars enumerates the two env vars the release-tier
// harness requires. Exported so the make target's usage doc and the
// harness's error messages spell the same names.
var ReleaseEndpointEnvVars = []string{
	config.TEIEndpointEnvVar, // RECALL_TEI_ENDPOINT
	config.LLMEndpointEnvVar, // RECALL_LLM_ENDPOINT
}

// DefaultReleaseReadinessTimeout bounds the wait for BOTH the resident
// process's MCP loopback surface to answer at the HTTP level
// AND the release harness's model-config probe to return. Real TEI
// cold-start can take a few seconds; a generous ceiling keeps flakes
// off the release gate.
const DefaultReleaseReadinessTimeout = 30 * time.Second

// releaseProbeTimeout bounds the single /info probe used to identify the
// TEI model. Kept independent of DefaultReleaseReadinessTimeout so an
// operator can tell probe-side failures from serve-side ones by which
// timeout fires.
const releaseProbeTimeout = 10 * time.Second

// ReleaseHarnessOptions controls a StartReleaseServe invocation. All
// fields are optional; the zero value produces a ready-to-run harness
// against the env-configured backends.
type ReleaseHarnessOptions struct {
	// StateDir names an existing directory owned by the calling test. Its
	// model configuration and deployment fixtures are written only if absent.
	// The caller retains directory cleanup ownership across stop/start cycles.
	// Empty keeps the fresh, automatically removed directory behavior.
	StateDir string

	// Configuration fixtures are written by StartServe only when absent in
	// the fresh state directory or caller-owned StateDir.
	Connectors   *ConnectorsFixture
	Visibility   *VisibilityFixture
	Secrets      *SecretsFixture
	TopicsConfig *TopicsConfigFixture

	// BeforeStart seeds test-owned state before any resident worker starts.
	// It runs after the real model configuration has been written.
	BeforeStart func(testing.TB, string)

	// ReadinessTimeout overrides DefaultReleaseReadinessTimeout when
	// non-zero. Applied to the resident process's readiness poll.
	ReadinessTimeout time.Duration

	// ExtraEnv is appended to the release-tier env (RECALL_EMBEDDER=tei,
	// RECALL_TEI_ENDPOINT=..., RECALL_LLM_ENDPOINT=...) before the
	// subprocess starts. Callers who need to seed additional knobs (e.g.
	// RECALL_SHUTDOWN_GRACE) put them here; the release harness's own
	// tier-selection env wins over ExtraEnv only when a caller does not
	// override it.
	ExtraEnv []string
}

// ReleaseHarness wraps a *ServeHarness with the release-tier metadata
// (the model ID probed from TEI, the endpoints in use, the temp state
// dir). Callers pass ReleaseHarness.ServeHarness through to the existing
// query / status runners.
type ReleaseHarness struct {
	*ServeHarness

	// TEIEndpoint is the resolved TEI base URL. Copied here so callers
	// (and diagnostics) do not re-read os.Environ.
	TEIEndpoint string

	// LLMEndpoint is the resolved llama-server base URL.
	LLMEndpoint string

	// TEIModelID is the model ID the TEI backend reported at
	// StartReleaseServe time. Recorded so a release-tier assertion can
	// pin the identity without another probe.
	TEIModelID string
}

// StartReleaseServe brings up a release-tier `recall serve` subprocess.
// Without StateDir it owns a fresh temp directory removed on tb cleanup.
// With StateDir the caller owns the existing test directory and its removal;
// existing model configuration and deployment fixtures survive byte for byte.
// An absent model_config.yaml is seeded with the currently served TEI model.
//
// Endpoint env vars MUST be set — this is the release tier and a silent
// dial against the compiled-in defaults would mask an operator wiring
// mistake. An unset var returns a typed error naming the missing key.
func StartReleaseServe(tb testing.TB, opts ReleaseHarnessOptions) (*ReleaseHarness, error) {
	tb.Helper()
	if opts.StateDir != "" {
		info, err := os.Stat(opts.StateDir)
		if err != nil || !info.IsDir() {
			return nil, fmt.Errorf("release harness: existing test-owned StateDir required: %v", err)
		}
	}
	return startReleaseServe(tb, opts, opts.StateDir)
}

func startReleaseServe(tb testing.TB, opts ReleaseHarnessOptions, stateDir string) (*ReleaseHarness, error) {
	tb.Helper()
	tei, err := requiredEnv(config.TEIEndpointEnvVar)
	if err != nil {
		return nil, err
	}
	llm, err := requiredEnv(config.LLMEndpointEnvVar)
	if err != nil {
		return nil, err
	}
	// Structural validation of the endpoint URLs (scheme + host). Reuses
	// the config resolvers so an invalid URL surfaces with the same
	// diagnostic the serve subprocess would emit.
	if _, err := config.ResolveTEIEndpoint(tei); err != nil {
		return nil, fmt.Errorf("release harness: invalid %s: %w", config.TEIEndpointEnvVar, err)
	}
	if _, err := config.ResolveLLMEndpoint(llm); err != nil {
		return nil, fmt.Errorf("release harness: invalid %s: %w", config.LLMEndpointEnvVar, err)
	}

	// Probe TEI /info for the served model ID so the model_config.yaml
	// we seed matches — the E15 startup config gate refuses when the
	// configured model does not equal the backend's served model.
	probeCtx, cancel := context.WithTimeout(context.Background(), releaseProbeTimeout)
	defer cancel()
	modelID, err := probeTEIModelID(probeCtx, tei)
	if err != nil {
		return nil, fmt.Errorf("release harness: probe %s /info: %w", tei, err)
	}

	// A fresh harness owns its directory; an upgrade keeps the fake harness's
	// test-owned directory and its existing cleanup owner.
	if stateDir == "" {
		stateDir = tb.TempDir()
	}

	// Seed the model_config.yaml BEFORE StartServe. The auto-write in
	// ensureFakeModelConfigForStartServe is a no-op when the file
	// already exists, so our real-model config survives.
	body := fmt.Sprintf("embedding_model: %s\n", modelID)
	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if opts.StateDir != "" {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(config.ModelConfigPath(stateDir), flags, 0o600)
	if err == nil {
		_, err = f.WriteString(body)
		err = errors.Join(err, f.Close())
	}
	if err != nil && !(opts.StateDir != "" && errors.Is(err, os.ErrExist)) {
		return nil, fmt.Errorf("release harness: write model_config.yaml: %w", err)
	}
	// StartServe normally writes every supplied fixture. A retained directory
	// instead keeps the bytes it already has, including deliberately bad config.
	var retainedSecrets *WrittenSecrets
	if opts.StateDir != "" {
		for _, fixture := range []struct {
			path  string
			clear func()
		}{
			{config.ConnectorsConfigPath(stateDir), func() { opts.Connectors = nil }},
			{config.VisibilityConfigPath(stateDir), func() { opts.Visibility = nil }},
			{config.TopicsConfigPath(stateDir), func() { opts.TopicsConfig = nil }},
		} {
			if _, err := os.Lstat(fixture.path); err == nil {
				fixture.clear()
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		if secret := opts.Secrets; secret != nil && secret.ConfigHome != "" && !secret.AtOverride {
			path := config.SecretsFilePathIn(secret.ConfigHome)
			if _, err := os.Lstat(path); err == nil {
				retainedSecrets = &WrittenSecrets{Path: path, ConfigHome: secret.ConfigHome, AdminSecret: secret.AdminSecret, Env: secretsEnv(secret.ConfigHome, "")}
				opts.Secrets = nil
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
	}
	if opts.BeforeStart != nil {
		opts.BeforeStart(tb, stateDir)
	}

	// Release-tier env. Order matters: opts.ExtraEnv is appended AFTER
	// our tier-selection env so a caller who needs to override a knob
	// (e.g. RECALL_SHUTDOWN_GRACE for the graceful-shutdown test) wins
	// under exec's last-wins rule. Our RECALL_EMBEDDER=tei survives an
	// ExtraEnv that does NOT respell it.
	env := []string{
		config.EmbedderEnvVar + "=" + config.EmbedderTierTEI,
		config.TEIEndpointEnvVar + "=" + tei,
		config.LLMEndpointEnvVar + "=" + llm,
	}
	env = append(env, opts.ExtraEnv...)
	if retainedSecrets != nil {
		env = append(env, retainedSecrets.Env...)
	}

	readiness := opts.ReadinessTimeout
	if readiness == 0 {
		readiness = DefaultReleaseReadinessTimeout
	}
	sh, err := StartServe(tb, ServeOptions{
		StateDir:         stateDir,
		Env:              env,
		ReadinessTimeout: readiness,
		Connectors:       opts.Connectors,
		Visibility:       opts.Visibility,
		Secrets:          opts.Secrets,
		TopicsConfig:     opts.TopicsConfig,
	})
	if err != nil {
		return nil, fmt.Errorf("release harness: StartServe: %w", err)
	}
	if retainedSecrets != nil {
		sh.Secrets = retainedSecrets
	}

	return &ReleaseHarness{
		ServeHarness: sh,
		TEIEndpoint:  tei,
		LLMEndpoint:  llm,
		TEIModelID:   modelID,
	}, nil
}

// probeTEIModelID does one GET /info against baseURL and returns the
// backend's model_id. Uses net/http directly (rather than the tei client)
// so the release harness stays free of loopback-enforcement — a release
// deployment MAY route TEI through a non-loopback host in the future.
func probeTEIModelID(ctx context.Context, baseURL string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/info", nil)
	if err != nil {
		return "", fmt.Errorf("build /info request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("dial: %w", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(body))
	}
	var info struct {
		ModelID string `json:"model_id"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return "", fmt.Errorf("decode /info: %w", err)
	}
	if info.ModelID == "" {
		return "", errors.New("/info response missing model_id")
	}
	return info.ModelID, nil
}

// StartReleaseFakeServe prepares the first leg of a fake-to-real upgrade.
// Both release endpoints are required before any expensive fixture setup.
// It seeds the fake model configuration in the caller-owned StateDir when set;
// otherwise its state lives under tb.TempDir and is removed by tb cleanup.
func StartReleaseFakeServe(tb testing.TB, opts ReleaseHarnessOptions) (*ServeHarness, error) {
	tb.Helper()
	for _, key := range ReleaseEndpointEnvVars {
		if _, err := requiredEnv(key); err != nil {
			return nil, err
		}
	}
	dir := opts.StateDir
	if dir == "" {
		dir = tb.TempDir()
	} else {
		info, err := os.Stat(dir)
		if err != nil {
			return nil, fmt.Errorf("release fake harness: existing test-owned StateDir required: %w", err)
		}
		if !info.IsDir() {
			return nil, errors.New("release fake harness: StateDir must be an existing test-owned directory")
		}
	}
	WithConfigModel(tb, dir, UpgradeFakeModelIDAlpha)
	if opts.BeforeStart != nil {
		opts.BeforeStart(tb, dir)
	}
	env := append([]string{config.EmbedderEnvVar + "=" + config.EmbedderTierFake, fake.EnvFakeModelID + "=" + UpgradeFakeModelIDAlpha, fake.EnvFakeBasisSeed + "=" + fmt.Sprintf("0x%016x", UpgradeFakeSeedAlpha)}, opts.ExtraEnv...)
	return StartServe(tb, ServeOptions{StateDir: dir, Env: env, Connectors: opts.Connectors, Visibility: opts.Visibility, Secrets: opts.Secrets, TopicsConfig: opts.TopicsConfig})
}

// StartReleaseUpgrade starts the real-model leg on the fake harness's same
// test-owned state. The caller stops fakeServe before adding pending values.
// BeforeStart belongs to the initial seed and is not repeated on restart.
func StartReleaseUpgrade(tb testing.TB, fakeServe *ServeHarness, opts ReleaseHarnessOptions) (*ReleaseHarness, error) {
	tb.Helper()
	if fakeServe == nil {
		return nil, errors.New("release upgrade: missing fake harness")
	}
	if err := fakeServe.Close(); err != nil {
		return nil, err
	}
	opts.BeforeStart = nil
	// This API intentionally transitions the configured model from fake to
	// real, unlike the normal retained-directory start/restart API.
	opts.StateDir = ""
	return startReleaseServe(tb, opts, fakeServe.StateDir)
}
