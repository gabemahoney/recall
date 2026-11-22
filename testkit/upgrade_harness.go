package testkit

// upgrade-test harness helpers.
//
// # Purpose
//
// The acceptance tests (config refusal, never-wedge, startup
// routing, and — when the upgrade engine lands in a later task —
// end-to-end upgrade progression) need reproducible ways to shape the
// state directory BEFORE starting the resident process, and to inspect
// the resident process's durable state during and after a run.
//
// This file bundles the shape helpers as "options" that mutate a fresh
// state directory in-place, and the inspection helpers as pure reads
// off a *store.Store or *sql.DB.
//
// # Options vs harness
//
// The With* helpers are self-contained functions that a test invokes
// against a stateDir returned by testkit.Load (h.StateDir) or an
// os.MkdirTemp — they DO NOT hide the state directory behind a fluent
// struct. Two reasons:
//
//   - Composability: an acceptance test typically builds one state dir,
//     applies zero or more options, closes the load handle, then hands
//     the dir to StartServe. A functional-options struct would require
//     ordering constraints that the top-level shape does not have.
//   - Discoverability: `testkit.WithConfigModel(dir, "id")` grep-tells
//     the reader exactly what happened; a hidden option carried on a
//     struct does not.
//
// # Discipline
//
// Every helper fatals via testing.TB on error — a broken helper cannot
// silently mask an intended state. No helper reaches into unexported
// state on structs owned by other packages; the DB inspection helpers
// use only the exported store API and the availability schema
// constants (D3 single-source-of-truth).

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// -----------------------------------------------------------------------
// Config-file shape options
//
// The three helpers below mutate the model_config.yaml under stateDir
// so a subsequent StartServe (or LoadModelConfig) sees the intended
// fault case. They fatal via tb on any I/O error; the failure is a
// wiring bug, not a runtime signal.
// -----------------------------------------------------------------------

// ensureDefaultFakeModelConfig writes model_config.yaml under stateDir
// naming defaultFakeModelID UNLESS the file already exists. Called
// from testkit.Load so every test that hands its state dir to a
// resident-process harness (StartServe / test-local startServe)
// already satisfies the loader's fault-i gate. Callers that
// intentionally exercise a config fault call WithMissingConfig /
// WithUnparsableConfig / WithConfigModel AFTER Load — each overwrites
// (or removes) the default landing here.
func ensureDefaultFakeModelConfig(tb testing.TB, stateDir string) {
	tb.Helper()
	if stateDir == "" {
		return
	}
	path := config.ModelConfigPath(stateDir)
	if _, err := os.Stat(path); err == nil {
		return
	}
	body := fmt.Sprintf("embedding_model: %s\n", defaultFakeModelID)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		tb.Fatalf("testkit.Load: auto-write default model_config.yaml at %q: %v", path, err)
	}
}

// ensureFakeModelConfigForStartServe writes a default valid
// model_config.yaml under stateDir naming the fake tier's model ID
// UNLESS the file already exists. Called from StartServe so
// pre-existing acceptance tests (which never touched the file) still
// pass the loader's fault-i / fault-iii gates. Tests that
// intentionally break the config write their fault BEFORE calling
// StartServe — WithMissingConfig / WithUnparsableConfig /
// WithConfigModel each land the file in a shape the loader observes
// on first read.
//
// The model ID chosen is: RECALL_FAKE_MODEL_ID from env (if set,
// matches the subprocess's Probe override) — otherwise the default
// fake.ModelID constant.
func ensureFakeModelConfigForStartServe(tb testing.TB, stateDir string, env []string) {
	tb.Helper()
	if stateDir == "" {
		return
	}
	path := config.ModelConfigPath(stateDir)
	if _, err := os.Stat(path); err == nil {
		return // caller already wrote one
	}
	modelID := envLookup(env, envFakeModelIDName)
	if modelID == "" {
		// Fall back to the fake's default identity. Import
		// internal/embed/fake here would cycle; instead we stringify
		// the constant known to be stable by the unit-tier
		// convention.
		modelID = defaultFakeModelID
	}
	body := fmt.Sprintf("embedding_model: %s\n", modelID)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		tb.Fatalf("testkit.StartServe: auto-write default model_config.yaml at %q: %v", path, err)
	}
}

// envFakeModelIDName / defaultFakeModelID mirror internal/embed/fake's
// EnvFakeModelID and ModelID constants without an import cycle
// (surfacerunner would otherwise re-export the fake). Kept as
// package-local constants — a rename on the fake side means updating
// this file and the fake in the same commit.
const (
	envFakeModelIDName = "RECALL_FAKE_MODEL_ID"
	defaultFakeModelID = "recall-fake-embedder-v1"
)

// envLookup finds a "KEY=..." entry in env and returns its value; ""
// when not present. Kept private — used only by
// ensureFakeModelConfigForStartServe.
func envLookup(env []string, key string) string {
	prefix := key + "="
	for _, kv := range env {
		if len(kv) >= len(prefix) && kv[:len(prefix)] == prefix {
			return kv[len(prefix):]
		}
	}
	return ""
}

// WithMissingConfig ensures no model_config.yaml exists under stateDir.
// Removes an existing file if one is present; no-op when the file is
// already absent. Used to drive fault i (missing-file) at startup.
//
// # Not composable with StartServe for fault-i assertions
//
// StartServe auto-writes a default model_config.yaml naming the fake
// tier's model ID when the file is absent (see the
// ensureFakeModelConfigForStartServe hook in surfacerunner.go). That
// means calling WithMissingConfig and THEN StartServe silently
// restores a valid file before the subprocess reads it — the fault-i
// gate never fires and the test would pass vacuously.
//
// Fault-i acceptance tests must drive the subprocess directly (see
// runServeExpectingExit in test/acceptance/upgrade_config_refusal_test.go)
// so no auto-write intercepts the shape WithMissingConfig established.
// Faults ii/iii/iv compose with StartServe because those helpers
// WRITE a file — StartServe's "only write if absent" logic leaves the
// caller's file untouched.
func WithMissingConfig(tb testing.TB, stateDir string) {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.WithMissingConfig: empty stateDir")
	}
	path := config.ModelConfigPath(stateDir)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		tb.Fatalf("testkit.WithMissingConfig: remove %q: %v", path, err)
	}
}

// WithUnreadableConfig makes model_config.yaml a directory, so reads fail
// even when the test runs with privileges that bypass file permissions.
func WithUnreadableConfig(tb testing.TB, stateDir string) {
	tb.Helper()
	WithMissingConfig(tb, stateDir)
	if err := os.Mkdir(config.ModelConfigPath(stateDir), 0o700); err != nil {
		tb.Fatal(err)
	}
}

// WithUnparsableConfig writes an intentionally-malformed YAML body into
// the model_config.yaml under stateDir. Drives fault ii (unparsable) at
// startup. The body is a distinctive fragment ("::: not yaml :::") so
// the loader's error message and a diagnostic search both surface the
// same evidence.
func WithUnparsableConfig(tb testing.TB, stateDir string) {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.WithUnparsableConfig: empty stateDir")
	}
	path := config.ModelConfigPath(stateDir)
	if err := os.WriteFile(path, []byte(unparsableConfigBody), 0o600); err != nil {
		tb.Fatalf("testkit.WithUnparsableConfig: write %q: %v", path, err)
	}
}

// unparsableConfigBody is the fixed body WithUnparsableConfig writes.
// Exported constant would leak into the deny-set semantics
// only if it collided with corpus content; the fragment is
// deliberately non-narrative so no lint hit is possible.
const unparsableConfigBody = "::: not yaml :::\n"

// WithConfigModel writes a valid model_config.yaml under stateDir that
// names embeddingModel as the active model. Used to drive match /
// mismatch startup routing. embeddingModel MUST be non-empty (an empty
// value would land as fault ii at load time, which is what
// WithUnparsableConfig is for).
func WithConfigModel(tb testing.TB, stateDir, embeddingModel string) {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.WithConfigModel: empty stateDir")
	}
	if embeddingModel == "" {
		tb.Fatalf("testkit.WithConfigModel: empty embeddingModel (use WithUnparsableConfig to drive the empty-value fault)")
	}
	path := config.ModelConfigPath(stateDir)
	body := fmt.Sprintf("embedding_model: %s\n", embeddingModel)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		tb.Fatalf("testkit.WithConfigModel: write %q: %v", path, err)
	}
}

// WithSemanticSearchConfig writes an explicit switch fixture, with an optional
// model. An invalid switch is useful for refusal tests; neither Load nor
// StartServe replaces this operator-owned file.
func WithSemanticSearchConfig(tb testing.TB, stateDir, value, model string) {
	tb.Helper()
	body := "semantic_search: " + value + "\n"
	if model != "" {
		body += fmt.Sprintf("embedding_model: %q\n", model)
	}
	if err := os.WriteFile(config.ModelConfigPath(stateDir), []byte(body), 0o600); err != nil {
		tb.Fatal(err)
	}
}

// StartupSnapshot compares durable schema and data without opening a writable
// store. Table rows are hashed independently and sorted, so ordering and empty
// WAL/SHM companions cannot masquerade as a mutation.
type StartupSnapshot struct {
	UserVersion int
	Schema      []string
	Rows        map[string][]string
}

// ReadStartupSnapshot captures all tables when tables is empty, or the named
// tables otherwise. It never migrates; callers can check refusals before any
// writable inspection helper has a chance to conceal a premature migration.
func ReadStartupSnapshot(tb testing.TB, stateDir string, tables ...string) StartupSnapshot {
	tb.Helper()
	s, err := store.OpenReadOnly(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tx, err := s.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		tb.Fatal(err)
	}
	defer tx.Rollback()
	out := StartupSnapshot{Rows: map[string][]string{}}
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&out.UserVersion); err != nil {
		tb.Fatal(err)
	}
	rows, err := tx.QueryContext(ctx, "SELECT type, name, tbl_name, coalesce(sql, '') FROM sqlite_schema ORDER BY type, name")
	if err != nil {
		tb.Fatal(err)
	}
	for rows.Next() {
		var kind, name, table, ddl string
		if err := rows.Scan(&kind, &name, &table, &ddl); err != nil {
			tb.Fatal(err)
		}
		out.Schema = append(out.Schema, fmt.Sprintf("%s|%s|%s|%s", kind, name, table, ddl))
	}
	if err := rows.Err(); err != nil {
		tb.Fatal(err)
	}
	rows.Close()
	if len(tables) == 0 {
		// Virtual tables expose their durable content themselves. Their shadow
		// tables are storage details (FTS index blobs are not ordinary rows).
		rows, err := tx.QueryContext(ctx, "SELECT name FROM pragma_table_list WHERE schema = 'main' AND type IN ('table', 'virtual') AND name != 'sqlite_schema'")
		if err != nil {
			tb.Fatal(err)
		}
		for rows.Next() {
			var table string
			if err := rows.Scan(&table); err != nil {
				tb.Fatal(err)
			}
			tables = append(tables, table)
		}
		if err := rows.Err(); err != nil {
			tb.Fatal(err)
		}
		rows.Close()
	}
	for _, table := range tables {
		rows, err := tx.QueryContext(ctx, `SELECT * FROM "`+strings.ReplaceAll(table, `"`, `""`)+`"`)
		if err != nil {
			tb.Fatalf("snapshot %s: %v", table, err)
		}
		cols, err := rows.Columns()
		if err != nil {
			tb.Fatal(err)
		}
		out.Rows[table] = []string{}
		for rows.Next() {
			cells := make([]any, len(cols))
			dest := make([]any, len(cols))
			for i := range cells {
				dest[i] = &cells[i]
			}
			if err := rows.Scan(dest...); err != nil {
				tb.Fatalf("snapshot %s scan: %v", table, err)
			}
			b, err := json.Marshal(cells)
			if err != nil {
				tb.Fatal(err)
			}
			out.Rows[table] = append(out.Rows[table], fmt.Sprintf("%x", sha256.Sum256(b)))
		}
		if err := rows.Err(); err != nil {
			tb.Fatalf("snapshot %s rows: %v", table, err)
		}
		rows.Close()
		slices.Sort(out.Rows[table])
	}
	return out
}

// WithActiveModelInDB pre-populates the DB's active-model row so a
// subsequent StartServe sees the requested model as "prior active".
// The helper opens the store at stateDir, writes the row via the
// exported SetActiveModelID accessor, and closes the store — leaving
// the SQLite file in the shape the resident process would see if it
// had ever completed an embedding pass under that model.
//
// activeModelID may be one of the UpgradeFakeModelID* constants or any
// stable identifier a test picks. An empty string clears the row (the
// same effect as never having initialized).
func WithActiveModelInDB(tb testing.TB, stateDir, activeModelID string) {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.WithActiveModelInDB: empty stateDir")
	}
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.WithActiveModelInDB: open store at %q: %v", stateDir, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.SetActiveModelID(ctx, activeModelID); err != nil {
		_ = s.Close()
		tb.Fatalf("testkit.WithActiveModelInDB: SetActiveModelID: %v", err)
	}
	if err := s.Close(); err != nil {
		tb.Fatalf("testkit.WithActiveModelInDB: close store: %v", err)
	}
}

// -----------------------------------------------------------------------
// Harness lifecycle helpers
//
// Kill is a hard-stop variant of ServeHarness.Close (SIGKILL rather
// than SIGTERM) used by the never-wedge acceptance to prove the
// resident process's exit behaviour under a fault sequence — the
// harness can also be killed if a test decides SIGTERM is not enough
// to reproduce a symptom. Restart already exists on the testkit.Handle
// side (see restart.go) and is unchanged; this file adds no ServeHarness
// restart because a subprocess restart is naturally StartServe with the
// same stateDir, which the acceptance patterns already exercise.
// -----------------------------------------------------------------------

// Kill sends SIGKILL to the harness's subprocess and waits up to the
// harness's shutdown timeout for the process table entry to reap.
// Distinct from Close (which sends SIGTERM and allows graceful drain)
// because the never-wedge acceptance requires the ability to prove
// the process has exited under a specific fault, without the drain
// path's opportunity to mask it. Idempotent — a second Kill after
// the process is gone is a no-op.
func Kill(tb testing.TB, h *ServeHarness) {
	tb.Helper()
	if h == nil {
		tb.Fatalf("testkit.Kill: nil harness")
	}
	if h.Cmd == nil {
		return
	}
	if h.Cmd.ProcessState != nil {
		return
	}
	if err := h.Cmd.Process.Signal(syscall.SIGKILL); err != nil {
		if !errors.Is(err, os.ErrProcessDone) {
			tb.Fatalf("testkit.Kill: SIGKILL: %v", err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- h.Cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(h.shutdownTimeout):
		tb.Fatalf("testkit.Kill: subprocess did not reap within %s after SIGKILL", h.shutdownTimeout)
	}
}

// -----------------------------------------------------------------------
// Status snapshot
//
// StatusSnapshot is a thin wrapper over the existing cross-surface
// Status runner. It exists so an acceptance test can say
// "give me the current status, do not care about cross-surface
// equivalence" without repeating the ctx / harness plumbing — the
// existing Status() helper both fans out AND asserts equivalence,
// which is more than the upgrade tests want (mismatch startup
// routing wants ONE poll to prove the reason is present; a full
// cross-surface pass with equivalence would still work but be an
// unnecessarily broad assertion).
//
// StatusSnapshot returns the CLI surface's decoded availability.Status
// as the canonical view. Acceptance tests wanting to also assert
// CLI/MCP parity call Status() directly.
// -----------------------------------------------------------------------

// StatusSnapshot returns the resident process's Status as seen from
// the CLI surface. On any wire failure the returned error carries the
// subprocess buffered output — the same diagnostic pattern the existing
// Status runner uses.
func StatusSnapshot(ctx context.Context, h *ServeHarness) (availability.Status, error) {
	return RunCLIStatus(ctx, h)
}

// -----------------------------------------------------------------------
// DB inspection helpers
//
// The three helpers below expose durable state through the exported
// schema constants. They open no store and no db of their own — the
// caller passes the *sql.DB (from h.Store.DB() when the load-side
// handle is still open, or from a fresh store.Open when the resident
// process holds the file). Every access goes through the availability
// schema constants (D3) or the store's exported accessors, so a
// schema rename lands in one place.
// -----------------------------------------------------------------------

// ReadActiveModelIDFromDB reads the DB's recorded active embedding
// model ID via the exported store accessor. Returns "" and ok=false
// when the row is absent (fresh DB / cleared during upgrade entry).
// Wraps store.Store.GetActiveModelID so tests share one code path
// with the resident process's view.
func ReadActiveModelIDFromDB(tb testing.TB, s *store.Store) (string, bool) {
	tb.Helper()
	if s == nil {
		tb.Fatalf("testkit.ReadActiveModelIDFromDB: nil store")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id, ok, err := s.GetActiveModelID(ctx)
	if err != nil {
		tb.Fatalf("testkit.ReadActiveModelIDFromDB: %v", err)
	}
	return id, ok
}

// CountEmbeddingsByModel returns modelID → count over the durable
// embeddings vec0 table. Used to prove that a completed upgrade
// deleted old-model vectors, and to prove partial progress at any
// point during a running upgrade (the count for the new model rises
// monotonically as the re-embed pass advances).
//
// A model_id of "" (unset row) is bucketed under the empty-string
// key; callers wanting to reject that shape check for it explicitly.
//
// The query addresses the vec0 table by name via a package-local
// constant that mirrors the migration DDL. This is the ONE place in
// testkit that spells the table name; a rename in the migration would
// require touching this constant plus the migration in one commit.
func CountEmbeddingsByModel(tb testing.TB, db *sql.DB) map[string]int {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.CountEmbeddingsByModel: nil db")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// vec0 tables reject `GROUP BY model_id` on the virtual table in
	// some builds; project the model_id column and count in Go to keep
	// the query minimal and portable across sqlite-vec versions.
	rows, err := db.QueryContext(ctx,
		fmt.Sprintf("SELECT model_id FROM %s", embeddingsTableName),
	)
	if err != nil {
		tb.Fatalf("testkit.CountEmbeddingsByModel: query: %v", err)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var id sql.NullString
		if err := rows.Scan(&id); err != nil {
			tb.Fatalf("testkit.CountEmbeddingsByModel: scan: %v", err)
		}
		key := ""
		if id.Valid {
			key = id.String
		}
		out[key]++
	}
	if err := rows.Err(); err != nil {
		tb.Fatalf("testkit.CountEmbeddingsByModel: rows: %v", err)
	}
	return out
}

// embeddingsTableName is the vec0 virtual table name from
// internal/store/migrations/002_embeddings.sql. Kept here as a
// package-local constant so this file is the ONE place under testkit
// that spells the identifier — a rename in the migration lands in
// exactly two places (the SQL + this constant).
const embeddingsTableName = "embeddings"

// ReadUpgradeStateRow reads the canonical D3 singleton row through the
// availability schema constants. Absent row / missing table both
// materialize as the zero-value UpgradeStateRow (InProgress=false,
// Done=0, Total=0) — matches the availability reader's contract so
// tests can assert "no upgrade recorded" without knowing whether the
// migration has installed the table yet.
//
// TargetModelID is the row's recorded target; it is empty for
// a row that records none (target_model NULL) and for a legacy table
// without the column, which is read without migrating it.
//
// Uses only the exported UpgradeStateTableName / UpgradeStateCol*
// constants — the same source of truth writer will use. A
// rename in availability lands in one commit and this helper follows.
func ReadUpgradeStateRow(tb testing.TB, db *sql.DB) availability.UpgradeStateRow {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.ReadUpgradeStateRow: nil db")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	withTarget, err := upgradeStateHasTargetModel(ctx, db)
	if err != nil {
		tb.Fatalf("testkit.ReadUpgradeStateRow: %v", err)
	}
	cols := fmt.Sprintf("%s, %s, %s",
		availability.UpgradeStateColInProgress,
		availability.UpgradeStateColDone,
		availability.UpgradeStateColTotal,
	)
	if withTarget {
		cols += ", " + availability.UpgradeStateColTargetModel
	}
	stmt := fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s = 1",
		cols,
		availability.UpgradeStateTableName,
		availability.UpgradeStateColID,
	)
	row := db.QueryRowContext(ctx, stmt)
	var inProgress int
	var done, total int
	var target sql.NullString
	dest := []any{&inProgress, &done, &total}
	if withTarget {
		dest = append(dest, &target)
	}
	err = row.Scan(dest...)
	if errors.Is(err, sql.ErrNoRows) {
		return availability.UpgradeStateRow{}
	}
	if err != nil {
		// "no such table" is treated as "no upgrade" — matches the
		// availability reader's tolerance so an early-lifecycle probe
		// does not require the migration.
		if isNoSuchTable(err) {
			return availability.UpgradeStateRow{}
		}
		tb.Fatalf("testkit.ReadUpgradeStateRow: scan: %v", err)
	}
	return availability.UpgradeStateRow{
		InProgress:    inProgress != 0,
		Done:          done,
		Total:         total,
		TargetModelID: target.String,
	}
}

// isNoSuchTable matches SQLite's "no such table" message without
// importing the driver's error types. A brittle string match here is
// acceptable because the message is stable across SQLite versions and
// the fallback (Fatalf on the scan error) still surfaces the real
// diagnostic.
func isNoSuchTable(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return contains(msg, "no such table")
}

// contains is strings.Contains without the import — one call site.
func contains(hay, needle string) bool {
	if len(needle) == 0 {
		return true
	}
	for i := 0; i+len(needle) <= len(hay); i++ {
		if hay[i:i+len(needle)] == needle {
			return true
		}
	}
	return false
}

// -----------------------------------------------------------------------
// Standalone CLI helper
//
// A test-side helper for the acceptance case "concurrent standalone CLI
// refuses during the upgrade window" (DONE clause). The
// helper builds the recall binary via the same one-shot builder the
// harness uses, then execs it against the given stateDir with the
// supplied args. The subprocess opens the SAME SQLite file the resident
// serve process holds (WAL journal — two openers coexist).
//
// Return: exit code, combined stdout+stderr, and any exec error. Kept
// as (int, []byte, error) rather than a wrapped struct so the caller
// can assert exactly what clause requires: non-zero exit,
// message contains the upgrade reason.
// -----------------------------------------------------------------------

// SpawnStandaloneCLI runs `recall <args...>` as a separate subprocess
// against stateDir. Returns the exit code, the combined stdout+stderr,
// and any exec-side error (the exit code and output are still valid
// on a non-nil exec error so a caller failing on exit code sees the
// child's diagnostic).
//
// env is appended to sanitisedServeEnv() so the child sees byte-
// identical environment to the resident harness process; pass the
// same ServeOptions.Env the acceptance test handed StartServe to keep
// both sides on the same embedder tier, or the harness's
// ServeHarness.Env, which also carries a ServeOptions.Secrets file's
// pins. The base pins XDG_CONFIG_HOME to HarnessConfigHome() and
// RECALL_SECRETS_FILE to empty, so with neither the child reads no
// secrets file (secrets.go). It also strips RECALL_STATE_DIR and pins
// XDG_DATA_HOME to the read-only HarnessDataHome(), so no child can
// resolve, or write to, the developer's real default state directory; a
// rejection's invocation-log row, an unknown command's included, goes to
// stateDir (the --state-dir passed). An env that leaves either sidecar
// endpoint unset, empty or on a production sidecar port is refused before
// the child starts: CheckSidecarEnv's error, exit code -1.
func SpawnStandaloneCLI(ctx context.Context, stateDir string, env []string, args ...string) (int, []byte, error) {
	if stateDir == "" {
		return -1, nil, errors.New("testkit.SpawnStandaloneCLI: empty stateDir")
	}
	bin, err := EnsureRecallBinary()
	if err != nil {
		return -1, nil, fmt.Errorf("testkit.SpawnStandaloneCLI: %w", err)
	}
	fullArgs := append([]string{"--state-dir", stateDir}, args...)
	cmd := exec.CommandContext(ctx, bin, fullArgs...)
	cmd.Env = append(sanitisedServeEnv(), env...)
	if err := CheckSidecarEnv(cmd.Env); err != nil {
		return -1, nil, fmt.Errorf("testkit.SpawnStandaloneCLI: %w", err)
	}
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
			err = nil // exit code carries the signal; exec is not itself in error
		} else {
			code = -1
		}
	}
	return code, out, err
}

// -----------------------------------------------------------------------
// Small utility: OpenState opens an inspection-only *store.Store at
// stateDir and registers t.Cleanup for its Close. Used by acceptance
// tests that need to inspect the DB WHILE the resident subprocess is
// running (WAL lets two openers coexist).
// -----------------------------------------------------------------------

// OpenStateForInspection opens the store at stateDir for read-only
// inspection and registers Close on tb.Cleanup. Returns the store —
// callers use it to drive ReadActiveModelIDFromDB, CountEmbeddingsByModel,
// and the availability upgrade-state accessor.
//
// Concurrent-open discipline: the store uses WAL journal mode so a
// resident process holding the file does NOT block this open. The one
// gotcha is that a store.Open registers migrations; the second opener
// runs the same idempotent migrations against the shared file. This
// mirrors what a standalone CLI does — the state-dir file is truly
// shared.
func OpenStateForInspection(tb testing.TB, stateDir string) *store.Store {
	tb.Helper()
	if stateDir == "" {
		tb.Fatalf("testkit.OpenStateForInspection: empty stateDir")
	}
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.OpenStateForInspection: open %q: %v", stateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })
	return s
}

// stateDirPath is a legibility helper for tests that print a
// state-dir path in a diagnostic. Same shape as filepath.Clean.
func stateDirPath(stateDir string) string { return filepath.Clean(stateDir) }

// silence unused-var warning if a future refactor removes references.
var _ = stateDirPath
