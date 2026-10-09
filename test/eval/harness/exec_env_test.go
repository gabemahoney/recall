package harness

// The recall child's environment as Executor.Run builds it
// (sanitizedEnv): the config isolation pins replace whatever the
// parent holds, so an eval query can never read the developer's real
// secrets file (SR-15.1), and the sidecar-endpoint pins replace it too,
// so the query's chunker probe never reaches the host's live sidecars
// (b.gbr). Hermetic: no binary, no subprocess. The fake-tier pins Run
// appends after it are covered end to end by the e2e and isolation
// tests.

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit"
)

// TestSanitizedEnv_PinsConfigIsolation: with both locators set in the
// parent, the child sees each exactly once, XDG_CONFIG_HOME as the
// given test-owned directory and RECALL_SECRETS_FILE empty; with the
// state-dir locators set in the parent, RECALL_STATE_DIR is dropped and
// XDG_DATA_HOME sits inside that test-owned directory, so the default
// state dir never resolves to the developer's; with the sidecar
// endpoints set in the parent to the production defaults (the host's
// live sidecars), the child sees each exactly once, on
// testkit.ClosedSidecarEndpoint; the tier knobs are dropped and other
// variables pass through.
func TestSanitizedEnv_PinsConfigIsolation(t *testing.T) {
	parentHome := t.TempDir()
	t.Setenv(config.ConfigHomeEnvVar, parentHome)
	t.Setenv(config.SecretsFileEnvVar, filepath.Join(parentHome, "elsewhere.env"))
	t.Setenv("RECALL_EMBEDDER", "tei")
	t.Setenv(config.StateDirEnvVar, filepath.Join(parentHome, "state"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(parentHome, "data"))
	t.Setenv(config.TEIEndpointEnvVar, config.DefaultTEIEndpoint)
	t.Setenv(config.LLMEndpointEnvVar, config.DefaultLLMEndpoint)
	const passName, passValue = "EVAL_ENV_PASS_THROUGH", "kept"
	t.Setenv(passName, passValue)

	configHome := t.TempDir()
	got := map[string][]string{}
	for _, kv := range sanitizedEnv(configHome) {
		k, v, _ := strings.Cut(kv, "=")
		got[k] = append(got[k], v)
	}

	want := map[string]string{
		config.ConfigHomeEnvVar:  configHome,
		config.SecretsFileEnvVar: "",
		"XDG_DATA_HOME":          filepath.Join(configHome, "data"),
		config.TEIEndpointEnvVar: testkit.ClosedSidecarEndpoint,
		config.LLMEndpointEnvVar: testkit.ClosedSidecarEndpoint,
		passName:                 passValue,
	}
	for k, v := range want {
		if vs := got[k]; len(vs) != 1 || vs[0] != v {
			t.Errorf("child %s = %q, want exactly one entry %q", k, vs, v)
		}
	}
	for _, name := range []string{"RECALL_EMBEDDER", config.StateDirEnvVar} {
		if vs, ok := got[name]; ok {
			t.Errorf("child %s = %q, want dropped", name, vs)
		}
	}
}
