package testkit

// Self-tests for the E15 upgrade-test harness helpers
// (t3.o7w.zn.3b.f1).
//
// Coverage:
//
//   - WithMissingConfig / WithUnparsableConfig / WithConfigModel each
//     shape the on-disk model_config.yaml so LoadModelConfig fires the
//     matching fault or accepts the config.
//   - WithActiveModelInDB pre-populates the store's active-model row
//     via the same accessor the resident process uses.
//   - ReadActiveModelIDFromDB / CountEmbeddingsByModel / ReadUpgradeStateRow
//     return correct values against a seeded corpus.
//   - Kill / StatusSnapshot / SpawnStandaloneCLI are the subprocess-
//     lifecycle helpers; SpawnStandaloneCLI's env keeps an unknown
//     command's state-dir fallback inside a test-owned directory.
//
// # Subprocess-scope tests
//
// Kill and SpawnStandaloneCLI need a running `recall serve` — those
// tests build the binary (via EnsureRecallBinary) and stand up a
// harness. StatusSnapshot is exercised as part of the Kill test since
// both need a live subprocess.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
)

// TestWithMissingConfig pins the shape helper: after WithMissingConfig
// runs against a stateDir, the loader's fault-i branch fires.
func TestWithMissingConfig(t *testing.T) {
	dir := t.TempDir()
	// Sanity: an empty state dir already lacks the file, but call the
	// helper anyway to prove idempotence.
	WithMissingConfig(t, dir)
	if _, err := os.Stat(config.ModelConfigPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("expected model_config.yaml absent; stat err = %v", err)
	}

	// Now write one and confirm the helper removes it.
	WithConfigModel(t, dir, UpgradeFakeModelIDAlpha)
	WithMissingConfig(t, dir)
	if _, err := os.Stat(config.ModelConfigPath(dir)); !os.IsNotExist(err) {
		t.Fatalf("expected model_config.yaml removed; stat err = %v", err)
	}

	// Drive the loader against a stub Prober — fault i must fire.
	ctx := context.Background()
	_, err := config.LoadModelConfig(ctx, dir, store.EmbeddingDim, &stubProber{modelID: UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim})
	if !config.IsLoadModelConfigFault(err, config.FaultMissingFile) {
		t.Fatalf("LoadModelConfig: err = %v; want FaultMissingFile", err)
	}
}

// TestWithUnparsableConfig pins the fault-ii shape.
func TestWithUnparsableConfig(t *testing.T) {
	dir := t.TempDir()
	WithUnparsableConfig(t, dir)
	ctx := context.Background()
	_, err := config.LoadModelConfig(ctx, dir, store.EmbeddingDim, &stubProber{modelID: UpgradeFakeModelIDAlpha, dim: store.EmbeddingDim})
	if !config.IsLoadModelConfigFault(err, config.FaultUnparsable) {
		t.Fatalf("LoadModelConfig: err = %v; want FaultUnparsable", err)
	}
}

// TestWithConfigModel pins the happy shape: the helper writes a valid
// YAML that the loader accepts against a matching prober.
func TestWithConfigModel(t *testing.T) {
	dir := t.TempDir()
	WithConfigModel(t, dir, UpgradeFakeModelIDAlpha)
	ctx := context.Background()
	res, err := config.LoadModelConfig(ctx, dir, store.EmbeddingDim, &stubProber{
		modelID: UpgradeFakeModelIDAlpha,
		dim:     store.EmbeddingDim,
	})
	if err != nil {
		t.Fatalf("LoadModelConfig: %v", err)
	}
	if res.Config.EmbeddingModel != UpgradeFakeModelIDAlpha {
		t.Errorf("Config.EmbeddingModel = %q; want %q", res.Config.EmbeddingModel, UpgradeFakeModelIDAlpha)
	}
}

// TestWithConfigModel_FaultUnservable pins the composed shape: valid
// YAML naming model-A but a prober that reports model-B → fault iii.
func TestWithConfigModel_FaultUnservable(t *testing.T) {
	dir := t.TempDir()
	WithConfigModel(t, dir, UpgradeFakeModelIDAlpha)
	ctx := context.Background()
	_, err := config.LoadModelConfig(ctx, dir, store.EmbeddingDim, &stubProber{
		modelID: UpgradeFakeModelIDBeta, // different from config
		dim:     store.EmbeddingDim,
	})
	if !config.IsLoadModelConfigFault(err, config.FaultUnservable) {
		t.Fatalf("LoadModelConfig: err = %v; want FaultUnservable", err)
	}
}

// TestWithConfigModel_FaultDimensionMismatch pins the composed shape:
// prober-reported dim differs from requiredDim → fault iv.
func TestWithConfigModel_FaultDimensionMismatch(t *testing.T) {
	dir := t.TempDir()
	WithConfigModel(t, dir, UpgradeFakeModelIDAlpha)
	ctx := context.Background()
	_, err := config.LoadModelConfig(ctx, dir, store.EmbeddingDim, &stubProber{
		modelID: UpgradeFakeModelIDAlpha,
		dim:     store.EmbeddingDim + 1, // any disagreement
	})
	if !config.IsLoadModelConfigFault(err, config.FaultDimensionMismatch) {
		t.Fatalf("LoadModelConfig: err = %v; want FaultDimensionMismatch", err)
	}
}

// TestWithActiveModelInDB round-trips through ReadActiveModelIDFromDB.
func TestWithActiveModelInDB(t *testing.T) {
	dir := t.TempDir()
	WithActiveModelInDB(t, dir, UpgradeFakeModelIDBeta)

	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	id, ok := ReadActiveModelIDFromDB(t, s)
	if !ok || id != UpgradeFakeModelIDBeta {
		t.Errorf("ReadActiveModelIDFromDB = (%q, %v); want (%q, true)",
			id, ok, UpgradeFakeModelIDBeta)
	}

	// Clearing round-trips to (empty, false).
	WithActiveModelInDB(t, dir, "")
	id, ok = ReadActiveModelIDFromDB(t, s)
	if ok || id != "" {
		t.Errorf("after clear: ReadActiveModelIDFromDB = (%q, %v); want (\"\", false)", id, ok)
	}
}

// TestReadUpgradeStateRow_Absent proves the tolerance contract: a
// fresh DB with no upgrade_state table returns the zero row without
// error (matches the availability reader's behaviour).
func TestReadUpgradeStateRow_Absent(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	row := ReadUpgradeStateRow(t, s.DB())
	if row.InProgress || row.Done != 0 || row.Total != 0 {
		t.Errorf("absent row: got %+v; want zero", row)
	}
}

// TestReadUpgradeStateRow_AfterSeed round-trips through SeedUpgradeState.
func TestReadUpgradeStateRow_AfterSeed(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	SeedUpgradeState(t, s.DB(), 3, 10)
	row := ReadUpgradeStateRow(t, s.DB())
	if !row.InProgress || row.Done != 3 || row.Total != 10 {
		t.Errorf("post-seed: got %+v; want {true 3 10}", row)
	}

	ClearUpgradeState(t, s.DB())
	row = ReadUpgradeStateRow(t, s.DB())
	if row.InProgress || row.Done != 0 || row.Total != 0 {
		t.Errorf("post-clear: got %+v; want zero", row)
	}
}

// TestCountEmbeddingsByModel_Empty pins the empty-DB shape.
func TestCountEmbeddingsByModel_Empty(t *testing.T) {
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	m := CountEmbeddingsByModel(t, s.DB())
	if len(m) != 0 {
		t.Errorf("empty DB: got %v; want empty map", m)
	}
}

// TestCountEmbeddingsByModel_AfterDrain drives a real drain through the
// corpus and asserts the counts match by model ID. This proves the
// helper reads the same rows the resident process's KNN uses.
func TestCountEmbeddingsByModel_AfterDrain(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	// E15 t3.o7w.zn.3b.9m removed the embed worker's auto-bootstrap.
	// The active model ID must be set BEFORE the drain claims its
	// first row. Load builds a shared temp dir; pre-seed the row via
	// a stateDir override so WithActiveModelInDB and Load share the
	// same file.
	dir := t.TempDir()
	WithActiveModelInDB(t, dir, fake.ModelID)
	h := Load(t, Options{
		StateDir: dir,
		Embedder: &EmbedderOptions{
			Kind:         EmbedderFake,
			ConceptTable: ct,
		},
		Drain: &DrainOptions{Mode: DrainFull},
	})
	m := CountEmbeddingsByModel(t, h.Store.DB())
	if len(m) == 0 {
		t.Fatalf("expected at least one embedded row; got %v", m)
	}
	// The Load-fake reports its default ModelID; the count is the
	// number of drained embed rows. Sanity: the map has exactly one
	// key (the fake model) and its count is positive.
	if len(m) != 1 {
		t.Errorf("expected exactly 1 model ID in counts; got %d: %v", len(m), m)
	}
	for _, c := range m {
		if c <= 0 {
			t.Errorf("count = %d; want > 0", c)
		}
	}
}

// TestKill_HardStopsAResidentSubprocess brings up a StartServe harness
// (fake-tier default), issues Kill, and asserts the process reaps
// within the shutdown budget. This is the never-wedge acceptance's
// escape hatch: even if a fault leaves the process idling, Kill
// makes exit deterministic.
func TestKill_HardStopsAResidentSubprocess(t *testing.T) {
	ct, err := NewFakeConceptTable()
	if err != nil {
		t.Fatalf("NewFakeConceptTable: %v", err)
	}
	dir := t.TempDir()
	WithActiveModelInDB(t, dir, fake.ModelID)
	handle := Load(t, Options{
		StateDir: dir,
		Embedder: &EmbedderOptions{Kind: EmbedderFake, ConceptTable: ct},
	})
	if err := handle.Close(); err != nil {
		t.Fatalf("handle.Close: %v", err)
	}

	h, err := StartServe(t, ServeOptions{StateDir: dir})
	if err != nil {
		t.Fatalf("StartServe: %v", err)
	}

	// Confirm the harness is answering status before Kill — this
	// exercises StatusSnapshot too.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := StatusSnapshot(ctx, h); err != nil {
		t.Fatalf("StatusSnapshot pre-Kill: %v\n--- output ---\n%s", err, h.Output.String())
	}

	Kill(t, h)

	if h.Cmd.ProcessState == nil {
		t.Errorf("after Kill: Cmd.ProcessState still nil (process not reaped)")
	}
}

// TestSpawnStandaloneCLI_Version pins that the helper returns the exit
// code + output from a stateless CLI invocation. `recall --help`
// exits 0 with a stable banner substring.
func TestSpawnStandaloneCLI_Version(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	code, out, err := SpawnStandaloneCLI(ctx, dir, nil, "--help")
	if err != nil {
		t.Fatalf("SpawnStandaloneCLI: %v", err)
	}
	if code != 0 {
		t.Errorf("exit code = %d; want 0\noutput:\n%s", code, string(out))
	}
	if len(out) == 0 {
		t.Errorf("expected non-empty --help output; got empty")
	}
}

// TestSpawnStandaloneCLI_UnknownCommandStaysInTestOwnedStateDir: an
// unknown command is rejected before cobra parses --state-dir, so the
// CLI invocation-log write resolves the state directory from the
// environment. With only the base env, that is the read-only
// HarnessDataHome(), which stays empty: no state dir, no database. The
// control leg pins RECALL_STATE_DIR through env and shows the same
// invocation does write a database there, so the empty data home is
// the pin at work, not a write path that never runs.
func TestSpawnStandaloneCLI_UnknownCommandStaysInTestOwnedStateDir(t *testing.T) {
	logOn := config.QueryLogEnvVar + "=" + config.QueryLogOn
	cases := []struct {
		name   string
		envDir bool
		wantDB bool
	}{
		{name: "base env", envDir: false, wantDB: false},
		{name: "RECALL_STATE_DIR pinned via env", envDir: true, wantDB: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			flagDir := t.TempDir()
			env := []string{logOn}
			envStateDir := filepath.Join(t.TempDir(), "env-state")
			if tc.envDir {
				env = append(env, config.StateDirEnvVar+"="+envStateDir)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			code, out, err := SpawnStandaloneCLI(ctx, flagDir, env, "no-such-command")
			if err != nil {
				t.Fatalf("SpawnStandaloneCLI: %v", err)
			}
			if code == 0 {
				t.Fatalf("unknown command exited 0\noutput:\n%s", out)
			}

			entries, err := os.ReadDir(HarnessDataHome())
			if err != nil {
				t.Fatalf("read harness data home: %v", err)
			}
			if len(entries) != 0 {
				t.Fatalf("harness data home holds %d entries after an unknown command, want none", len(entries))
			}
			_, statErr := os.Stat(filepath.Join(envStateDir, config.DBFileName))
			if gotDB := statErr == nil; gotDB != tc.wantDB {
				t.Fatalf("env state dir database present = %v, want %v (stat: %v)", gotDB, tc.wantDB, statErr)
			}
		})
	}
}

// -----------------------------------------------------------------------
// Fixture types
// -----------------------------------------------------------------------

// stubProber satisfies config.Prober for unit-tier tests. Returns the
// configured model ID + dim; a non-nil probeErr overrides both (fault
// iii).
type stubProber struct {
	modelID  string
	dim      int
	probeErr error
}

func (p *stubProber) ProbeModel(ctx context.Context) (string, int, error) {
	if p.probeErr != nil {
		return "", 0, p.probeErr
	}
	return p.modelID, p.dim, nil
}

var _ = errors.New // silence unused-import guard if the file trims
