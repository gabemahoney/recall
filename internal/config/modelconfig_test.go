package config_test

// Unit tests for the model_config.yaml readers and loader. Strict parsing
// and lenient switch fallback never probe or write; loading probes only
// when semantic search is on.
//
// # Contract under test
//
// LoadModelConfig is startup's earliest failure gate. It reads the
// operator-edited YAML from the state directory, parses it, probes the
// TEI backend via the injected Prober, and refuses cleanly on any of
// four faults. Each fault carries a typed *LoadModelConfigError with a
// stable Kind and an operator-facing Msg that names the specific
// evidence (path, model ID, dimensions).
//
// # Model mismatch vs degraded startup
//
// Fault iii (unservable-model) fires ONLY when the probe SUCCEEDS and
// the served identity differs from the configured model — the error
// then names BOTH IDs. A transport-level probe failure
// (*core.BackendUnreachableError, arriving from the Prober adapter
// wrapped with config.ErrProbeUnreachable) is NOT a refusal: the loader
// skips model/dim validation and returns success so the availability
// aggregator can report the embedder-down state at runtime. That
// "degraded startup" invariant is the sharpest edge here — it prevents
// a transient TEI outage from wedging serve behind a config-refusal.
//
// # Fault i / ii isolation
//
// Faults i and ii touch no network and no DB. Their prober is a static
// stub that never fires because the fault trips before the probe step.
//
// # Fault iii / iv HTTP path
//
// Faults iii and iv are exercised against a fake TEI HTTP server
// (httptest.Server) fronted by a real *tei.Client. This proves the
// loader's classification through the same Prober adapter production
// uses, and pins the exact model-id / dimension evidence the operator
// sees on stderr.
//
// # No literals outside testkit
//
// Model IDs come from the testkit upgrade-fixture surface
// (UpgradeFakeModelIDAlpha / UpgradeFakeModelIDBeta). Corpus content
// is not touched — the loader test never opens the store.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// -----------------------------------------------------------------------
// Prober helpers.
//
// The loader's Prober seam accepts (modelID, dim, err). Two shapes here:
//
//   - staticProber returns fixed values; used by fault i/ii and the
//     unreachable-degraded-startup test to avoid any network at all.
//   - teiProber adapts a real *tei.Client so fault iii / iv drive the
//     loader through the production probe path against a fake TEI
//     HTTP server.
// -----------------------------------------------------------------------

type staticProber struct {
	modelID string
	dim     int
	err     error
	calls   int
}

func (p *staticProber) ProbeModel(ctx context.Context) (string, int, error) {
	p.calls++
	return p.modelID, p.dim, p.err
}

type teiProber struct{ c *tei.Client }

func (p teiProber) ProbeModel(ctx context.Context) (string, int, error) {
	r, err := p.c.Probe(ctx)
	if err != nil {
		return "", 0, err
	}
	return r.ModelID, r.Dim, nil
}

// -----------------------------------------------------------------------
// Fixture helpers.
// -----------------------------------------------------------------------

// writeValidConfigYAML writes model_config.yaml under dir naming the
// supplied embedding model. Returns the absolute path for evidence
// assertions.
func writeValidConfigYAML(t *testing.T, dir, embeddingModel string) string {
	t.Helper()
	return writeModelConfigYAML(t, dir, fmt.Sprintf("embedding_model: %s\n", embeddingModel))
}

// writeModelConfigYAML preserves raw YAML so parser tests can vary scalar
// spelling, quoting and invalid shapes without a serializer normalizing them.
func writeModelConfigYAML(t *testing.T, dir, body string) string {
	t.Helper()
	path := config.ModelConfigPath(dir)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write %q: %v", path, err)
	}
	return path
}

// newFakeTEIServer stands up an httptest server mimicking TEI's /info
// and /embed endpoints. modelID is what /info reports; dim is the
// length of the vector /embed emits (measured by tei.Client.Probe as
// the served dimension).
func newFakeTEIServer(t *testing.T, modelID string, dim int) *httptest.Server {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/info":
			_ = json.NewEncoder(w).Encode(map[string]string{"model_id": modelID})
		case "/embed":
			// One vector of the configured dimension; contents do not
			// matter — the client only measures length.
			vec := make([]float32, dim)
			_ = json.NewEncoder(w).Encode([][]float32{vec})
		default:
			http.NotFound(w, r)
		}
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func newTEIClient(t *testing.T, baseURL string) *tei.Client {
	t.Helper()
	c, err := tei.New(tei.Options{BaseURL: baseURL, RequestTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("tei.New(%q): %v", baseURL, err)
	}
	return c
}

// mustAbs is filepath.Abs with test-friendly failure semantics — the
// loader normalizes stateDir via filepath.Abs so evidence assertions
// against the emitted error must compare against the absolute form.
func mustAbs(t *testing.T, dir string) string {
	t.Helper()
	a, err := filepath.Abs(dir)
	if err != nil {
		t.Fatalf("filepath.Abs(%q): %v", dir, err)
	}
	return a
}

// checkModelConfigReadOnly checks the operator file and the whole state
// directory, including unexpected database files, even if an assertion fails.
func checkModelConfigReadOnly(t *testing.T, dir string) {
	t.Helper()
	before := testkit.SnapshotDir(t, dir)
	t.Cleanup(func() {
		if diff := before.Diff(testkit.SnapshotDir(t, dir)); len(diff) != 0 {
			t.Errorf("config read changed state directory: %v", diff)
		}
	})
}

func TestReadModelConfig_SemanticSearch(t *testing.T) {
	model := testkit.UpgradeFakeModelIDAlpha
	trimmedModelYAML := fmt.Sprintf("embedding_model: %q\n", " \t"+model+" \t")
	cases := []struct {
		name    string
		body    string
		want    config.ModelConfig
		invalid bool
	}{
		{"omitted", trimmedModelYAML, config.ModelConfig{SemanticSearch: true, EmbeddingModel: model}, false},
		{"on", "semantic_search: on\n" + trimmedModelYAML, config.ModelConfig{SemanticSearch: true, EmbeddingModel: model}, false},
		{"single-quoted-on", "semantic_search: 'on'\n" + trimmedModelYAML, config.ModelConfig{SemanticSearch: true, EmbeddingModel: model}, false},
		{"double-quoted-on", "semantic_search: \"on\"\n" + trimmedModelYAML, config.ModelConfig{SemanticSearch: true, EmbeddingModel: model}, false},
		{"off", "semantic_search: off\n" + trimmedModelYAML, config.ModelConfig{EmbeddingModel: model}, false},
		{"single-quoted-off", "semantic_search: 'off'\n" + trimmedModelYAML, config.ModelConfig{EmbeddingModel: model}, false},
		{"double-quoted-off", "semantic_search: \"off\"\n" + trimmedModelYAML, config.ModelConfig{EmbeddingModel: model}, false},
		{"off-without-model", "semantic_search: off\n", config.ModelConfig{}, false},
		{"omitted-without-model", "{}\n", config.ModelConfig{}, true},
		{"on-without-model", "semantic_search: on\n", config.ModelConfig{}, true},
		{"off-empty-model", "semantic_search: off\nembedding_model: \"\"\n", config.ModelConfig{}, true},
		{"off-whitespace-model", "semantic_search: off\nembedding_model: \" \\t \"\n", config.ModelConfig{}, true},
		{"off-null-model", "semantic_search: off\nembedding_model: null\n", config.ModelConfig{}, true},
		{"off-sequence-model", "semantic_search: off\nembedding_model: []\n", config.ModelConfig{}, true},
		{"off-mapping-model", "semantic_search: off\nembedding_model: {}\n", config.ModelConfig{}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeModelConfigYAML(t, dir, tc.body)
			checkModelConfigReadOnly(t, dir)
			got, err := config.ReadModelConfig(dir)
			if tc.invalid {
				if !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
					t.Fatalf("ReadModelConfig error = %v; want FaultUnparsable", err)
				}
				prober := &staticProber{err: errors.New("unexpected probe")}
				if _, err := config.LoadModelConfig(t.Context(), dir, store.EmbeddingDim, prober); !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
					t.Errorf("LoadModelConfig error = %v; want FaultUnparsable", err)
				}
				if prober.calls != 0 {
					t.Errorf("invalid model probed backend %d times; want 0", prober.calls)
				}
			} else {
				if err != nil {
					t.Fatalf("ReadModelConfig: %v", err)
				}
				if got != tc.want {
					t.Errorf("ReadModelConfig = %+v; want %+v", got, tc.want)
				}
			}
			// Invalid models must also prevent a lenient reader from accepting off.
			if got, want := config.ReadSemanticSearch(dir), tc.invalid || tc.want.SemanticSearch; got != want {
				t.Errorf("ReadSemanticSearch = %t; want %t", got, want)
			}
		})
	}
}

func TestReadModelConfig_InvalidSemanticSearch(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ name, value string }{
		{"uppercase", "ON"},
		{"mixed-case", "Off"},
		{"boolean-true", "true"},
		{"boolean-false", "false"},
		{"yaml-boolean-spelling", "yes"},
		{"number", "0"},
		{"null", "null"},
		{"empty", ""},
		{"empty-string", "\"\""},
		{"padded-string", "\" off \""},
		{"sequence", "[off]"},
		{"mapping", "{value: off}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := writeModelConfigYAML(t, dir, fmt.Sprintf("semantic_search: %s\nembedding_model: %s\n", tc.value, testkit.UpgradeFakeModelIDAlpha))
			checkModelConfigReadOnly(t, dir)
			// A relative input must still produce the resolved absolute diagnostic.
			relativeDir, err := filepath.Rel(cwd, dir)
			if err != nil {
				t.Fatal(err)
			}
			want := fmt.Sprintf("model_config.yaml at %s is unparsable: semantic_search must be on or off", path)
			_, readErr := config.ReadModelConfig(relativeDir)
			prober := &staticProber{err: errors.New("unexpected probe")}
			_, loadErr := config.LoadModelConfig(t.Context(), relativeDir, store.EmbeddingDim, prober)
			_, nilProberErr := config.LoadModelConfig(t.Context(), relativeDir, store.EmbeddingDim, nil)
			for name, err := range map[string]error{"ReadModelConfig": readErr, "LoadModelConfig": loadErr, "LoadModelConfig(nil prober)": nilProberErr} {
				if !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
					t.Fatalf("%s error = %v; want FaultUnparsable", name, err)
				}
				if err.Error() != want {
					t.Errorf("%s error = %q; want %q", name, err, want)
				}
			}
			if prober.calls != 0 {
				t.Errorf("invalid config probed backend %d times; want 0", prober.calls)
			}
			if !config.ReadSemanticSearch(relativeDir) {
				t.Error("ReadSemanticSearch = false for invalid switch; want true")
			}
		})
	}
}

func TestLoadModelConfig_SemanticSearchOff(t *testing.T) {
	cases := []struct {
		name       string
		model      string
		withProber bool
	}{
		{"no-model-nil-prober", "", false},
		{"no-model-with-prober", "", true},
		{"model-nil-prober", testkit.UpgradeFakeModelIDAlpha, false},
		{"model-with-prober", testkit.UpgradeFakeModelIDAlpha, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			body := "# Operator comment must survive reads.\nsemantic_search: off\n"
			if tc.model != "" {
				body += fmt.Sprintf("embedding_model: %q\n", " \t"+tc.model+" \t")
			}
			writeModelConfigYAML(t, dir, body)
			checkModelConfigReadOnly(t, dir)
			recorder := &staticProber{err: errors.New("unexpected probe")}
			var prober config.Prober
			if tc.withProber {
				prober = recorder
			}
			got, err := config.LoadModelConfig(t.Context(), dir, store.EmbeddingDim, prober)
			if err != nil {
				t.Fatalf("LoadModelConfig off: %v", err)
			}
			want := config.LoadModelConfigResult{Config: config.ModelConfig{EmbeddingModel: tc.model}}
			if got == nil || *got != want {
				t.Errorf("LoadModelConfig off = %+v; want %+v", got, want)
			}
			if recorder.calls != 0 {
				t.Errorf("semantic search off probed backend %d times; want 0", recorder.calls)
			}
		})
	}
}

func TestReadSemanticSearch_FileFailuresDefaultOn(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*testing.T, string)
		fault config.LoadModelConfigFault
	}{
		{"missing", nil, config.FaultMissingFile},
		{"unreadable", func(t *testing.T, dir string) {
			// Reading a directory fails even when CI runs with elevated privileges.
			if err := os.Mkdir(config.ModelConfigPath(dir), 0o700); err != nil {
				t.Fatal(err)
			}
		}, 0},
		{"malformed-yaml", func(t *testing.T, dir string) {
			writeModelConfigYAML(t, dir, "[\n")
		}, config.FaultUnparsable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.setup != nil {
				tc.setup(t, dir)
			}
			checkModelConfigReadOnly(t, dir)
			_, err := config.ReadModelConfig(dir)
			if err == nil {
				t.Fatal("ReadModelConfig succeeded; want strict file refusal")
			}
			if tc.fault != 0 {
				if !config.IsLoadModelConfigFault(err, tc.fault) {
					t.Errorf("ReadModelConfig error = %v; want %s", err, tc.fault)
				}
			} else {
				var pathErr *os.PathError
				if !errors.As(err, &pathErr) || pathErr.Path != config.ModelConfigPath(dir) {
					t.Errorf("ReadModelConfig error = %v; want filesystem read error for config path", err)
				}
			}
			if !config.ReadSemanticSearch(dir) {
				t.Error("ReadSemanticSearch = false for file failure; want true")
			}
		})
	}
}

// -----------------------------------------------------------------------
// Happy path.
// -----------------------------------------------------------------------

// TestLoadModelConfig_ValidConfigLoads pins the happy path: a well-
// formed model_config.yaml plus a probe that reports the same model
// and the required dimension returns a Result with those values
// mirrored back.
func TestLoadModelConfig_ValidConfigLoads(t *testing.T) {
	dir := t.TempDir()
	writeValidConfigYAML(t, dir, testkit.UpgradeFakeModelIDAlpha)

	srv := newFakeTEIServer(t, testkit.UpgradeFakeModelIDAlpha, store.EmbeddingDim)
	prober := teiProber{c: newTEIClient(t, srv.URL)}

	res, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err != nil {
		t.Fatalf("LoadModelConfig: %v", err)
	}
	if res == nil {
		t.Fatalf("nil result on success")
	}
	if !res.Config.SemanticSearch {
		t.Error("Config.SemanticSearch = false for omitted switch; want true")
	}
	if got, want := res.Config.EmbeddingModel, testkit.UpgradeFakeModelIDAlpha; got != want {
		t.Errorf("Config.EmbeddingModel = %q; want %q", got, want)
	}
	if got, want := res.ProbedModelID, testkit.UpgradeFakeModelIDAlpha; got != want {
		t.Errorf("ProbedModelID = %q; want %q", got, want)
	}
	if got, want := res.ProbedDim, store.EmbeddingDim; got != want {
		t.Errorf("ProbedDim = %d; want %d", got, want)
	}
}

// -----------------------------------------------------------------------
// Fault i: missing file.
//
// Contract: the error is typed FaultMissingFile and names the expected
// absolute path so an operator can act. No network is touched — the
// prober would fatal if reached, so the static stub's zero error signals
// a spurious probe call.
// -----------------------------------------------------------------------

func TestLoadModelConfig_FaultI_MissingFile(t *testing.T) {
	dir := t.TempDir() // deliberately empty — no model_config.yaml written
	prober := &staticProber{modelID: testkit.UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim}

	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error for missing file")
	}
	if !config.IsLoadModelConfigFault(err, config.FaultMissingFile) {
		t.Fatalf("kind mismatch: err=%v; want FaultMissingFile", err)
	}

	expectedPath := config.ModelConfigPath(mustAbs(t, dir))
	if !strings.Contains(err.Error(), expectedPath) {
		t.Errorf("error missing expected path %q: %v", expectedPath, err)
	}
	if !strings.Contains(err.Error(), config.ModelConfigFileName) {
		t.Errorf("error missing config file name %q: %v", config.ModelConfigFileName, err)
	}
}

// -----------------------------------------------------------------------
// Fault ii: unparsable YAML.
//
// The error names the file location and the parse failure so the
// operator can point at the offending line. Two sub-cases: outright
// garbage bytes, and the structurally-valid-but-empty embedding_model
// case (a common paste-error shape).
// -----------------------------------------------------------------------

func TestLoadModelConfig_FaultII_UnparsableYAML(t *testing.T) {
	dir := t.TempDir()
	path := config.ModelConfigPath(dir)
	// Deliberately non-narrative bytes so the lint (which scans
	// for distinctive corpus fragments outside testkit) cannot collide.
	if err := os.WriteFile(path, []byte("::: not yaml :::\n"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	prober := &staticProber{modelID: testkit.UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim}

	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error")
	}
	if !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
		t.Fatalf("kind mismatch: err=%v; want FaultUnparsable", err)
	}
	expectedPath := config.ModelConfigPath(mustAbs(t, dir))
	if !strings.Contains(err.Error(), expectedPath) {
		t.Errorf("error missing file location %q: %v", expectedPath, err)
	}
	if !strings.Contains(err.Error(), "unparsable") {
		t.Errorf("error missing 'unparsable' label: %v", err)
	}
}

func TestLoadModelConfig_FaultII_EmptyEmbeddingModelField(t *testing.T) {
	dir := t.TempDir()
	path := config.ModelConfigPath(dir)
	if err := os.WriteFile(path, []byte("embedding_model: \"\"\n"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	prober := &staticProber{modelID: testkit.UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim}

	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error for empty embedding_model")
	}
	if !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
		t.Fatalf("kind mismatch: err=%v; want FaultUnparsable", err)
	}
	if !strings.Contains(err.Error(), "embedding_model") {
		t.Errorf("error must name the offending field: %v", err)
	}
}

// -----------------------------------------------------------------------
// Fault iii: probe SUCCEEDS but reports a different model ID.
//
// Team-lead ruling: this is the only shape that trips fault iii. The
// error must name BOTH the requested model (from config) and the served
// model (backend response) so the operator can spot the mismatch at a
// glance.
// -----------------------------------------------------------------------

func TestLoadModelConfig_FaultIII_ProbeReportsDifferentModel(t *testing.T) {
	dir := t.TempDir()
	writeValidConfigYAML(t, dir, testkit.UpgradeFakeModelIDAlpha)

	// Fake TEI reports Beta as the served model — the config asked for
	// Alpha, so this is the "unservable" mismatch.
	srv := newFakeTEIServer(t, testkit.UpgradeFakeModelIDBeta, store.EmbeddingDim)
	prober := teiProber{c: newTEIClient(t, srv.URL)}

	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error for probe/config model mismatch")
	}
	if !config.IsLoadModelConfigFault(err, config.FaultUnservable) {
		t.Fatalf("kind mismatch: err=%v; want FaultUnservable", err)
	}
	if !strings.Contains(err.Error(), testkit.UpgradeFakeModelIDAlpha) {
		t.Errorf("error missing configured model %q: %v",
			testkit.UpgradeFakeModelIDAlpha, err)
	}
	if !strings.Contains(err.Error(), testkit.UpgradeFakeModelIDBeta) {
		t.Errorf("error missing served model %q: %v",
			testkit.UpgradeFakeModelIDBeta, err)
	}
}

// -----------------------------------------------------------------------
// Fault iv: dimension mismatch.
//
// Probe succeeds with the correct model ID but reports a non-required
// dimension. The error names the model and BOTH dimensions.
// -----------------------------------------------------------------------

func TestLoadModelConfig_FaultIV_DimensionMismatch(t *testing.T) {
	dir := t.TempDir()
	writeValidConfigYAML(t, dir, testkit.UpgradeFakeModelIDAlpha)

	const probedDim = 768 // deliberately != store.EmbeddingDim
	if probedDim == store.EmbeddingDim {
		t.Fatalf("test fixture bug: probedDim must differ from required dim")
	}
	srv := newFakeTEIServer(t, testkit.UpgradeFakeModelIDAlpha, probedDim)
	prober := teiProber{c: newTEIClient(t, srv.URL)}

	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error for dimension mismatch")
	}
	if !config.IsLoadModelConfigFault(err, config.FaultDimensionMismatch) {
		t.Fatalf("kind mismatch: err=%v; want FaultDimensionMismatch", err)
	}
	if !strings.Contains(err.Error(), testkit.UpgradeFakeModelIDAlpha) {
		t.Errorf("error missing configured model %q: %v",
			testkit.UpgradeFakeModelIDAlpha, err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%d", probedDim)) {
		t.Errorf("error missing probed dim %d: %v", probedDim, err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%d", store.EmbeddingDim)) {
		t.Errorf("error missing required dim %d: %v", store.EmbeddingDim, err)
	}
}

// -----------------------------------------------------------------------
// Corrected semantics:
// a probe transport failure — a *core.BackendUnreachableError wrapped
// with config.ErrProbeUnreachable — must NOT refuse startup. The loader
// treats it as "degraded": model/dim validation is skipped and
// LoadModelConfig returns success so the availability aggregator can
// surface the embedder-down state at runtime.
//
// This test pins the invariant against future refactors that might be
// tempted to re-add the "any probe error => refusal" collapse.
// -----------------------------------------------------------------------

func TestLoadModelConfig_ProbeUnreachableIsDegradedNotRefusal(t *testing.T) {
	dir := t.TempDir()
	writeValidConfigYAML(t, dir, testkit.UpgradeFakeModelIDAlpha)

	// Shape matches cmd/recall's coreEmbedderProber adapter: an
	// unreachable transport error, tagged with the loader's
	// ErrProbeUnreachable sentinel via %w.
	underlying := &core.BackendUnreachableError{
		Op:  "probe",
		Err: errors.New("dial tcp 127.0.0.1: connection refused"),
	}
	prober := &staticProber{
		err: fmt.Errorf("%w: %v", config.ErrProbeUnreachable, underlying),
	}

	res, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, prober)
	if err != nil {
		t.Fatalf("unreachable probe must NOT refuse startup; got err=%v", err)
	}
	if res == nil {
		t.Fatalf("nil result on degraded-startup path")
	}
	if !res.ProbeUnreachable || prober.calls != 1 {
		t.Errorf("degraded startup: ProbeUnreachable = %t, probe calls = %d; want true, 1", res.ProbeUnreachable, prober.calls)
	}
	if got, want := res.Config.EmbeddingModel, testkit.UpgradeFakeModelIDAlpha; got != want {
		t.Errorf("Config.EmbeddingModel = %q; want %q (config still returned)", got, want)
	}
	// The loader skipped probe validation so ProbedModelID / ProbedDim
	// are indeterminate; we do not assert them.
}

// -----------------------------------------------------------------------
// Guard-rail + label coverage.
// -----------------------------------------------------------------------

// TestLoadModelConfig_RejectsEmptyStateDir + nil prober are programmer-
// error guards — they never touch the filesystem, so verifying them is
// pure surface coverage. Kept together because they exercise the same
// bail-early discipline the loader relies on.
func TestLoadModelConfig_RejectsEmptyStateDir(t *testing.T) {
	prober := &staticProber{modelID: testkit.UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim}
	_, err := config.LoadModelConfig(context.Background(), "", store.EmbeddingDim, prober)
	if err == nil {
		t.Fatalf("expected error on empty stateDir")
	}
	// Not a fault classification — a programmer error surfaces as a
	// plain error, not a *LoadModelConfigError.
	if config.IsLoadModelConfigFault(err, config.FaultMissingFile) {
		t.Errorf("empty stateDir must not classify as FaultMissingFile: %v", err)
	}
}

func TestLoadModelConfig_RejectsNilProber(t *testing.T) {
	dir := t.TempDir()
	writeValidConfigYAML(t, dir, testkit.UpgradeFakeModelIDAlpha)
	_, err := config.LoadModelConfig(context.Background(), dir, store.EmbeddingDim, nil)
	if err == nil {
		t.Fatalf("expected error on nil prober")
	}
}

// TestLoadModelConfigFault_StringLabels pins the operator-facing labels
// each fault kind renders as. These strings land in log lines and
// process exit messages; a silent drift would rot every acceptance
// test's diagnostic.
func TestLoadModelConfigFault_StringLabels(t *testing.T) {
	cases := []struct {
		f    config.LoadModelConfigFault
		want string
	}{
		{config.FaultMissingFile, "missing-file"},
		{config.FaultUnparsable, "unparsable"},
		{config.FaultUnservable, "unservable-model"},
		{config.FaultDimensionMismatch, "dimension-mismatch"},
	}
	for _, c := range cases {
		if got := c.f.String(); got != c.want {
			t.Errorf("Fault(%d).String() = %q; want %q", c.f, got, c.want)
		}
	}
	// The default arm is exercised so a stray sentinel never renders
	// as an empty string.
	if got := config.LoadModelConfigFault(999).String(); !strings.Contains(got, "999") {
		t.Errorf("unknown fault String() = %q; want string mentioning the value", got)
	}
}

// TestIsLoadModelConfigFault_NonMatchingErrors pins the negative arm of
// the fault classifier — a plain error, or a *LoadModelConfigError with
// the wrong Kind, must NOT report as the requested fault. Prevents a
// caller from accidentally routing an ordinary I/O error as a refusal.
func TestIsLoadModelConfigFault_NonMatchingErrors(t *testing.T) {
	plain := errors.New("plain error")
	if config.IsLoadModelConfigFault(plain, config.FaultMissingFile) {
		t.Errorf("plain error must not classify as FaultMissingFile")
	}
	if config.IsLoadModelConfigFault(nil, config.FaultMissingFile) {
		t.Errorf("nil must not classify as FaultMissingFile")
	}
	// Wrong Kind on the typed error.
	typed := &config.LoadModelConfigError{Kind: config.FaultUnparsable, Msg: "x"}
	if config.IsLoadModelConfigFault(typed, config.FaultMissingFile) {
		t.Errorf("FaultUnparsable must not report as FaultMissingFile")
	}
}
