package main

// Wiring tests for the name-eval command (SR-10.3, SR-18.5): arm
// selection, the explicit -out path, flag refusals and a hermetic
// embedding arm.
//
// Scope: what run() selects, where it writes and what it refuses. The
// metric arithmetic, the bar verdict, the threshold and list-composition
// rules (names/metrics and embedding tests) and the phonetic+fuzzy arm's
// determinism on the committed set (names offline test) are pinned in
// test/eval/names and are not repeated here.
//
// Hermetic: $TMPDIR points at an empty t.TempDir() and is asserted empty
// after every case, RECALL_TEI_ENDPOINT defaults to a closed loopback
// port so nothing can reach a real embedder, and the embedding arm runs
// only against testkit.StartFakeTEIServer (in-process, loopback, zero
// vectors) or an in-test loopback httptest server that fails /embed
// after the probe. That makes the embedding cases code-path tests only.
//
// Out of scope: the single live run of the embedding arm against the
// real embedder. It is done once, by hand, per the usage in main.go, and
// never from go test.

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/test/eval/names"
	"github.com/gabemahoney/recall/testkit"
)

// hermetic points $TMPDIR at an empty t.TempDir(), registers a cleanup
// that fails the test if anything is left in it (so every return path of
// every case is checked), and points RECALL_TEI_ENDPOINT at a closed
// loopback port so a stray probe can never reach a real embedder.
func hermetic(t *testing.T) {
	t.Helper()
	scratch := t.TempDir()
	t.Setenv("TMPDIR", scratch)
	if got := os.TempDir(); got != scratch {
		t.Fatalf("os.TempDir() = %q after $TMPDIR redirect, want %q (the empty-scratch check would be vacuous)", got, scratch)
	}
	t.Setenv(config.TEIEndpointEnvVar, closedLoopbackURL(t))
	// Registered after t.TempDir(), so it runs before the dir is removed.
	t.Cleanup(func() {
		entries, err := os.ReadDir(scratch)
		if err != nil {
			t.Errorf("read redirected temp dir %q: %v", scratch, err)
			return
		}
		var left []string
		for _, e := range entries {
			left = append(left, e.Name())
		}
		if len(left) > 0 {
			t.Errorf("run() left %v in os.TempDir() %q; the command must create no temp dir", left, scratch)
		}
	})
}

// closedLoopbackURL returns an http URL on a loopback port that was just
// bound and released, so a dial is refused at once.
func closedLoopbackURL(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve loopback port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("release loopback port: %v", err)
	}
	return "http://" + addr
}

// runCmd invokes run with args and returns what it wrote and its error.
func runCmd(t *testing.T, args ...string) (stdout, stderr []byte, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err = run(args, &out, &errOut)
	return out.Bytes(), errOut.Bytes(), err
}

// decodeResults parses stdout both as the results document and as its
// raw top-level keys (to tell JSON null from an absent key).
func decodeResults(t *testing.T, stdout []byte) (names.Results, map[string]json.RawMessage) {
	t.Helper()
	var res names.Results
	if err := json.Unmarshal(stdout, &res); err != nil {
		t.Fatalf("stdout is not the results JSON: %v\n%s", err, stdout)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(stdout, &raw); err != nil {
		t.Fatalf("stdout top level is not an object: %v", err)
	}
	return res, raw
}

// requireArmMetrics checks an arm reported both metrics for every
// category and overall (values are pinned in test/eval/names).
func requireArmMetrics(t *testing.T, arm string, m names.ArmMetrics) {
	t.Helper()
	if len(m.Categories) == 0 {
		t.Fatalf("%s: no categories in results", arm)
	}
	for _, c := range m.Categories {
		if c.Queries > 0 && (c.Top5HitRate == nil || c.WrongPersonRate == nil) {
			t.Errorf("%s: category %s has %d queries but a null metric", arm, c.Category, c.Queries)
		}
	}
	if m.Overall.Queries == 0 || m.Overall.Top5HitRate == nil || m.Overall.WrongPersonRate == nil {
		t.Fatalf("%s: overall = %+v, want queries and both metrics", arm, m.Overall)
	}
}

// requireNull fails unless key is present at the top level as JSON null.
func requireNull(t *testing.T, raw map[string]json.RawMessage, key string) {
	t.Helper()
	v, ok := raw[key]
	if !ok {
		t.Fatalf("results have no %q key; want it present as null", key)
	}
	if string(v) != "null" {
		t.Fatalf("results %q = %s, want null", key, v)
	}
}

// dirNames lists dir's entry names (nil when dir does not exist).
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read %s: %v", dir, err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// requireNoFile fails if path exists.
func requireNoFile(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s exists after a failed run (stat err %v); a failure must leave no results file", path, err)
	}
}

// requireErrContains fails unless err is a non-help error whose message
// contains every substring.
func requireErrContains(t *testing.T, err error, subs ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("run() succeeded; want an error containing %q", subs)
	}
	if errors.Is(err, flag.ErrHelp) {
		t.Fatalf("run() returned flag.ErrHelp (exit 0); want a refusal containing %q", subs)
	}
	for _, s := range subs {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("run() error %q does not contain %q", err, s)
		}
	}
}

// TestRun_DefaultIsPhoneticFuzzyOnlyOffline: with no flags the command
// prints the phonetic+fuzzy results to stdout, writes no file and never
// contacts the embedder, even when RECALL_TEI_ENDPOINT names a live one.
// The fake is set unhealthy, so a probe would also fail the run.
func TestRun_DefaultIsPhoneticFuzzyOnlyOffline(t *testing.T) {
	hermetic(t)
	fake := testkit.StartFakeTEIServer(t)
	fake.SetHealthy(false)
	t.Setenv(config.TEIEndpointEnvVar, fake.URL)

	watched := []string{".", filepath.Join("..", "..", "results"), filepath.Join("..", "..", "names")}
	before := make(map[string][]string, len(watched))
	for _, d := range watched {
		before[d] = dirNames(t, d)
	}

	stdout, stderr, err := runCmd(t)
	if err != nil {
		t.Fatalf("run() = %v; stderr:\n%s", err, stderr)
	}
	if len(stderr) != 0 {
		t.Errorf("stderr = %q, want empty on success", stderr)
	}
	res, raw := decodeResults(t, stdout)
	if res.Schema != names.ResultsSchema {
		t.Errorf("schema = %d, want %d", res.Schema, names.ResultsSchema)
	}
	if res.Run.Commit == "" || res.Run.StartedAt == "" {
		t.Errorf("run = %+v, want the commit and start time recorded", res.Run)
	}
	if !strings.HasPrefix(res.Set.ContentHash, "sha256:") {
		t.Errorf("set.content_hash = %q, want a sha256: hash", res.Set.ContentHash)
	}
	requireArmMetrics(t, "phonetic_fuzzy", res.PhoneticFuzzy)
	requireNull(t, raw, "embedding")
	requireNull(t, raw, "verdict")
	if _, ok := raw["per_query"]; ok {
		t.Errorf("per_query present without -per-query")
	}

	if n := fake.EmbedRequests(); n != 0 {
		t.Errorf("fake embedder got %d /embed requests on a default run, want 0", n)
	}
	for _, d := range watched {
		if after := dirNames(t, d); !slices.Equal(before[d], after) {
			t.Errorf("%s entries changed by a default run: before %v, after %v", d, before[d], after)
		}
	}
}

// TestRun_PerQueryAddsCandidateLists: -per-query adds one entry per
// query; without the embedding arm nothing is appended (null).
func TestRun_PerQueryAddsCandidateLists(t *testing.T) {
	hermetic(t)

	stdout, stderr, err := runCmd(t, "-per-query")
	if err != nil {
		t.Fatalf("run(-per-query) = %v; stderr:\n%s", err, stderr)
	}
	res, _ := decodeResults(t, stdout)
	if got, want := len(res.PerQuery), res.PhoneticFuzzy.Overall.Queries; got != want || got == 0 {
		t.Fatalf("per_query has %d entries, want one per query (%d)", got, want)
	}
	for _, q := range res.PerQuery {
		if q.ID == "" || q.Label == "" {
			t.Errorf("per_query entry %+v lacks id or label", q)
		}
		if q.EmbeddingAppended != nil {
			t.Errorf("per_query %s embedding_appended = %v without -embedding, want null", q.ID, q.EmbeddingAppended)
		}
	}
}

// TestRun_OutWritesSameBytesAsStdout: -out creates the file with exactly
// the bytes printed to stdout.
func TestRun_OutWritesSameBytesAsStdout(t *testing.T) {
	hermetic(t)
	path := filepath.Join(t.TempDir(), "results.json")

	stdout, stderr, err := runCmd(t, "-out", path)
	if err != nil {
		t.Fatalf("run(-out) = %v; stderr:\n%s", err, stderr)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("results file not written at -out: %v", err)
	}
	if !bytes.Equal(got, stdout) {
		t.Fatalf("-out file (%d bytes) differs from stdout (%d bytes)", len(got), len(stdout))
	}
	decodeResults(t, got)
}

// TestRun_OutExistingFileRefused: an existing file at -out is refused
// before any arm runs and is left byte-for-byte unchanged.
func TestRun_OutExistingFileRefused(t *testing.T) {
	hermetic(t)
	path := filepath.Join(t.TempDir(), "results.json")
	const prior = "prior results, not to be overwritten\n"
	if err := os.WriteFile(path, []byte(prior), 0o644); err != nil {
		t.Fatalf("seed existing file: %v", err)
	}

	stdout, _, err := runCmd(t, "-out", path)
	requireErrContains(t, err, path, "file exists", "refusing to overwrite")
	if len(stdout) != 0 {
		t.Errorf("stdout = %d bytes, want none (refused before any arm ran)", len(stdout))
	}
	got, rerr := os.ReadFile(path)
	if rerr != nil {
		t.Fatalf("read existing file: %v", rerr)
	}
	if string(got) != prior {
		t.Fatalf("existing file changed to %q, want %q", got, prior)
	}
}

// TestRun_OutMissingDirectoryRefused: -out in a directory that does not
// exist is refused up front, and the directory is not created.
func TestRun_OutMissingDirectoryRefused(t *testing.T) {
	hermetic(t)
	dir := filepath.Join(t.TempDir(), "missing")
	path := filepath.Join(dir, "results.json")

	stdout, _, err := runCmd(t, "-out", path)
	requireErrContains(t, err, "-out", "directory")
	if len(stdout) != 0 {
		t.Errorf("stdout = %d bytes, want none (refused before any arm ran)", len(stdout))
	}
	requireNoFile(t, dir)
}

// TestRun_EmbeddingAgainstFake: -embedding against the fake embedder
// completes and records the embedding section (variant, probed model
// identity, threshold and method) and the verdict. The fake's zero
// vectors make this a code-path test, not an evaluation.
func TestRun_EmbeddingAgainstFake(t *testing.T) {
	cases := []struct {
		name string
		// viaEnv names the fake in RECALL_TEI_ENDPOINT instead of the
		// -tei-endpoint flag.
		viaEnv bool
	}{
		{name: "tei-endpoint flag", viaEnv: false},
		{name: "RECALL_TEI_ENDPOINT", viaEnv: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hermetic(t) // env var names a closed port unless overridden
			fake := testkit.StartFakeTEIServer(t)
			path := filepath.Join(t.TempDir(), "results.json")
			args := []string{"-embedding", "-out", path}
			if tc.viaEnv {
				t.Setenv(config.TEIEndpointEnvVar, fake.URL)
			} else {
				// The flag must win over the (closed-port) env var.
				args = append(args, "-tei-endpoint", fake.URL)
			}

			stdout, stderr, err := runCmd(t, args...)
			if err != nil {
				t.Fatalf("run(%q) = %v; stderr:\n%s", args, err, stderr)
			}
			if fake.EmbedRequests() == 0 {
				t.Fatalf("fake embedder got no /embed requests; the embedding arm did not use it")
			}
			res, raw := decodeResults(t, stdout)
			requireArmMetrics(t, "phonetic_fuzzy", res.PhoneticFuzzy)
			if res.Embedding == nil {
				t.Fatalf("embedding = null with -embedding; raw %s", raw["embedding"])
			}
			emb := res.Embedding
			if emb.Variant != names.VariantDefault {
				t.Errorf("embedding.variant = %q, want names.VariantDefault", emb.Variant)
			}
			if emb.Embedder.ModelID != fake.ModelID() {
				t.Errorf("embedding.embedder.model_id = %q, want the probed %q", emb.Embedder.ModelID, fake.ModelID())
			}
			if emb.Embedder.Dim <= 0 {
				t.Errorf("embedding.embedder.dim = %d, want the probed dimension", emb.Embedder.Dim)
			}
			var thr map[string]json.RawMessage
			var embRaw map[string]json.RawMessage
			if err := json.Unmarshal(raw["embedding"], &embRaw); err != nil {
				t.Fatalf("embedding section: %v", err)
			}
			if err := json.Unmarshal(embRaw["threshold"], &thr); err != nil {
				t.Fatalf("embedding.threshold is not an object: %v (%s)", err, embRaw["threshold"])
			}
			if _, ok := thr["threshold"]; !ok {
				t.Errorf("embedding.threshold has no threshold value: %s", embRaw["threshold"])
			}
			if strings.TrimSpace(emb.Threshold.Method) == "" {
				t.Errorf("embedding.threshold.method is empty; the label-free method must be recorded")
			}
			if emb.Threshold.Queries != res.PhoneticFuzzy.Overall.Queries {
				t.Errorf("embedding.threshold.queries = %d, want %d (every query)", emb.Threshold.Queries, res.PhoneticFuzzy.Overall.Queries)
			}
			requireArmMetrics(t, "embedding", emb.ArmMetrics)
			if res.Verdict == nil || res.Verdict.Rule == "" {
				t.Errorf("verdict = %+v with both arms run, want the bar verdict", res.Verdict)
			}

			got, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("results file not written at -out: %v", err)
			}
			if !bytes.Equal(got, stdout) {
				t.Errorf("-out file differs from stdout")
			}
		})
	}
}

// TestRun_EmbeddingUnreachableFails: an embedder that cannot be reached
// fails the run at the probe with a message naming the endpoint, prints
// nothing to stdout and writes no results file.
func TestRun_EmbeddingUnreachableFails(t *testing.T) {
	hermetic(t)
	endpoint := closedLoopbackURL(t)
	path := filepath.Join(t.TempDir(), "results.json")

	stdout, _, err := runCmd(t, "-embedding", "-tei-endpoint", endpoint, "-out", path)
	requireErrContains(t, err, "probing the embedder", endpoint)
	if len(stdout) != 0 {
		t.Errorf("stdout = %d bytes after a failed probe, want none", len(stdout))
	}
	requireNoFile(t, path)
}

// TestRun_EmbeddingFailsAfterProbe: an embedder that passes the probe
// (/info answers like TEI and the probe's single /embed succeeds) but
// then answers every /embed with HTTP 500 fails the run in the embedding
// arm, prints nothing to stdout and writes no results file.
func TestRun_EmbeddingFailsAfterProbe(t *testing.T) {
	hermetic(t)
	var embeds atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("/info", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"model_id":"name-eval-failing-embedder"}`))
	})
	mux.HandleFunc("/embed", func(w http.ResponseWriter, r *http.Request) {
		if embeds.Add(1) > 1 {
			http.Error(w, `{"error":"injected failure","error_type":"backend"}`, http.StatusInternalServerError)
			return
		}
		// The probe's dimension check: one input, one vector.
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([][]float32{make([]float32, 8)})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	path := filepath.Join(t.TempDir(), "x.json")

	stdout, _, err := runCmd(t, "-embedding", "-tei-endpoint", srv.URL, "-out", path)
	requireErrContains(t, err, "embedding arm", "500")
	if strings.Contains(err.Error(), "probing the embedder") {
		t.Errorf("run() error %q blames the probe; the probe succeeded", err)
	}
	if n := embeds.Load(); n < 2 {
		t.Errorf("/embed got %d requests, want the probe's plus at least one from the arm", n)
	}
	if len(stdout) != 0 {
		t.Errorf("stdout = %d bytes after the embedding arm failed, want none", len(stdout))
	}
	requireNoFile(t, path)
}

// TestRun_Refusals: bad invocations are refused with an error (exit 1),
// print no results and write no file.
func TestRun_Refusals(t *testing.T) {
	cases := []struct {
		name string
		args []string
		// env, when set, replaces RECALL_TEI_ENDPOINT.
		env string
		// want are stable substrings of the error or of the flag
		// package's stderr message.
		want []string
	}{
		{name: "tei-endpoint without embedding", args: []string{"-tei-endpoint", "http://127.0.0.1:1"}, want: []string{"-tei-endpoint", "-embedding"}},
		{name: "non-loopback endpoint flag", args: []string{"-embedding", "-tei-endpoint", "http://192.0.2.1:8080"}, want: []string{"not loopback"}},
		{name: "non-loopback endpoint env", args: []string{"-embedding"}, env: "http://192.0.2.1:8080", want: []string{"not loopback"}},
		{name: "unknown flag", args: []string{"-no-such-flag"}, want: []string{"no-such-flag"}},
		{name: "bad bool value", args: []string{"-embedding=maybe"}, want: []string{"embedding"}},
		{name: "out without value", args: []string{"-out"}, want: []string{"out"}},
		{name: "positional argument", args: []string{"extra"}, want: []string{"unexpected arguments", "extra"}},
		{name: "positional after flags", args: []string{"-per-query", "extra"}, want: []string{"unexpected arguments"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hermetic(t)
			if tc.env != "" {
				t.Setenv(config.TEIEndpointEnvVar, tc.env)
			}
			stdout, stderr, err := runCmd(t, tc.args...)
			requireErrContains(t, err)
			msg := err.Error() + "\n" + string(stderr)
			for _, s := range tc.want {
				if !strings.Contains(msg, s) {
					t.Errorf("refusal %q / stderr %q does not mention %q", err, stderr, s)
				}
			}
			if len(stdout) != 0 {
				t.Errorf("stdout = %d bytes on a refused invocation, want none", len(stdout))
			}
		})
	}
}

// TestRun_HelpIsNotAnError: -h prints usage to stderr and returns
// flag.ErrHelp, which main maps to exit 0, running nothing.
func TestRun_HelpIsNotAnError(t *testing.T) {
	hermetic(t)
	stdout, stderr, err := runCmd(t, "-h")
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("run(-h) = %v, want flag.ErrHelp", err)
	}
	if len(stdout) != 0 {
		t.Errorf("stdout = %q on -h, want none", stdout)
	}
	for _, f := range []string{"-embedding", "-tei-endpoint", "-out", "-per-query"} {
		if !bytes.Contains(stderr, []byte(f)) {
			t.Errorf("usage on stderr does not list %s", f)
		}
	}
}

// TestRun_OutsideRepositoryFails: the commit is read with git from the
// working directory; outside a repository the run fails before any arm
// and writes nothing.
func TestRun_OutsideRepositoryFails(t *testing.T) {
	hermetic(t)
	dir := t.TempDir()
	t.Setenv("GIT_CEILING_DIRECTORIES", filepath.Dir(dir))
	t.Chdir(dir)
	path := filepath.Join(t.TempDir(), "results.json")

	stdout, _, err := runCmd(t, "-out", path)
	requireErrContains(t, err, "recall commit")
	if len(stdout) != 0 {
		t.Errorf("stdout = %d bytes outside a repository, want none", len(stdout))
	}
	requireNoFile(t, path)
}
