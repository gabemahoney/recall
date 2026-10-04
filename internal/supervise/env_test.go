package supervise_test

// Scope: serve's environment under supervision (SR-15.3, SR-15.1, SR-15.2).
// A real supervisor (the testkit hook binary) launches the fake child with
// sentinels in the supervisor's own environment; the fake records the
// environment it actually received. Asserted: it equals the exported
// allowlist (supervise.ServeEnvAllowlist) exactly, and no sentinel name or
// generated value reaches serve, the state or the logs.
//
// Every secret-shaped value is generated at run time, and no failure
// message in this file prints a value: mismatches are reported by variable
// name only.
//
// Not here: the supervisor's process behaviour (supervisor_test.go).

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// envArbitraryVarName is a variable no allowlist entry names.
const envArbitraryVarName = "RECALL_SUPERVISE_ENV_TEST_ARBITRARY"

// envGenerated returns prefix plus 24 random bytes in hex.
func envGenerated(t *testing.T, prefix string) string {
	t.Helper()
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("generate a sentinel value: %v", err)
	}
	return prefix + hex.EncodeToString(b)
}

// envSplit parses "NAME=value" entries, failing on a malformed or
// repeated name (reported by name only).
func envSplit(t *testing.T, entries []string) map[string]string {
	t.Helper()
	out := make(map[string]string, len(entries))
	for i, e := range entries {
		name, value, ok := strings.Cut(e, "=")
		if !ok {
			t.Errorf("serve environment entry %d has no '='", i)
			continue
		}
		if _, dup := out[name]; dup {
			t.Errorf("serve environment names %s more than once", name)
		}
		out[name] = value
	}
	return out
}

func TestServeEnvironmentIsExactlyTheAllowlist(t *testing.T) {
	t.Parallel()

	// Sentinels in the supervisor's environment that serve must not get:
	// an arbitrary variable, each Slack token variable (the Socket Mode
	// app and bot tokens and the backfill token; token-shaped, generated
	// now) and the global state-directory variable.
	type sentinel struct{ name, value string }
	sentinels := []sentinel{
		{envArbitraryVarName, envGenerated(t, "arbitrary-")},
		{slack.AppTokenEnvVar, envGenerated(t, slack.AppTokenPrefix)},
		{slack.BotTokenEnvVar, envGenerated(t, slack.BotTokenPrefix)},
		{slack.BackfillTokenEnvVar, envGenerated(t, slack.BotTokenPrefix)},
	}
	// Allowlisted variables set to values serve must (pass-through) or
	// must not (fixed) receive. One pass-through is set empty: an empty
	// value is not passed.
	supervisorEnv := []string{
		"PATH=" + envGenerated(t, "/sentinel-path-"),
		"LANG=" + envGenerated(t, "sentinel-lang-"),
		config.TEIEndpointEnvVar + "=" + envGenerated(t, "http://127.0.0.1:1/tei-"),
		config.LLMEndpointEnvVar + "=" + envGenerated(t, "http://127.0.0.1:1/llm-"),
		config.InvocationLogCapEnvVar + "=" + envGenerated(t, "cap-"),
		config.QueryLogEnvVar + "=",
	}
	for _, s := range sentinels {
		supervisorEnv = append(supervisorEnv, s.name+"="+s.value)
	}
	generated := append([]sentinel(nil), sentinels...)
	h := testkit.NewSupervisorHarness(t, testkit.WithSupervisorHarnessEnv(supervisorEnv...))
	// The harness pins the state-directory variable to a test-owned path;
	// it is a sentinel too.
	stateDirValue, ok := h.LookupEnv(config.StateDirEnvVar)
	if !ok || stateDirValue == "" {
		t.Fatalf("harness does not set %s", config.StateDirEnvVar)
	}
	sentinels = append(sentinels, sentinel{config.StateDirEnvVar, stateDirValue})

	sup, serve := supStartRunning(t, h)
	rec := h.FakeRecord(serve.PID)
	got := envSplit(t, rec.Env)

	// The expectation, straight from the exported definition: fixed
	// entries carry their value; pass-through entries carry the
	// supervisor's value when set and non-empty.
	want := map[string]string{}
	for _, e := range supervise.ServeEnvAllowlist {
		if !e.PassThrough {
			want[e.Name] = e.Value
			continue
		}
		if v, ok := h.LookupEnv(e.Name); ok && v != "" {
			want[e.Name] = v
		}
	}
	// Not vacuous: every allowlist entry but the empty one is expected.
	if len(want) != len(supervise.ServeEnvAllowlist)-1 {
		t.Fatalf("expected %d allowlisted variables, built %d; the test no longer sets every pass-through", len(supervise.ServeEnvAllowlist)-1, len(want))
	}

	var extra, missing, differ []string
	for name := range got {
		if _, ok := want[name]; !ok {
			extra = append(extra, name)
		}
	}
	for name, w := range want {
		g, ok := got[name]
		switch {
		case !ok:
			missing = append(missing, name)
		case g != w:
			differ = append(differ, name)
		}
	}
	sort.Strings(extra)
	sort.Strings(missing)
	sort.Strings(differ)
	if len(extra)+len(missing)+len(differ) > 0 {
		t.Errorf("serve environment differs from the allowlist (names only): extra %v, missing %v, wrong value %v", extra, missing, differ)
	}

	// No sentinel name or value reaches serve's environment or argv.
	received := strings.Join(append(append([]string{}, rec.Env...), rec.Args...), "\n")
	for _, s := range sentinels {
		if _, ok := got[s.name]; ok {
			t.Errorf("serve received sentinel variable %s", s.name)
		}
		if strings.Contains(received, s.value) {
			t.Errorf("serve's environment or argv contains the value of sentinel %s", s.name)
		}
	}

	// No generated secret value is written anywhere the supervisor writes.
	written := map[string]string{
		"supervisor stdout": sup.Stdout(),
		"supervisor stderr": sup.Stderr(),
		"supervisor log":    h.SupervisorLog(),
		"serve log":         h.ServeLog(),
	}
	if data, err := os.ReadFile(config.SupervisorStatePath(h.StateDir)); err == nil {
		written["supervisor state"] = string(data)
	} else {
		t.Errorf("read the supervisor state: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(h.ControlDir, supervise.ControlRecordFileName)); err == nil {
		written["control record"] = string(data)
	} else {
		t.Errorf("read the control record: %v", err)
	}
	for where, text := range written {
		for _, s := range generated {
			if strings.Contains(text, s.value) {
				t.Errorf("%s contains the value of sentinel %s", where, s.name)
			}
		}
	}
}
