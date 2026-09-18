//go:build release

package acceptance

// Release-tier acceptance sweep (Epic E16 / t3.o7w.yr.qt.3y).
//
// One `recall serve` subprocess against the real TEI + llama-server
// sidecars (proxied by testkit's TCPFaultProxy so failure-matrix
// entries can flip embedder/chunker reachability), the full curated
// corpus + AllOptionalChannels ingested and drained, then a recursive
// alphabetical discovery of every .jsonl entry file under
// testkit/testdata/queries/. Each file becomes a named t.Run subtest;
// within, every entry runs through the shared testkit runner. A single
// entry's failure names its own subtest and never short-circuits its
// siblings.
//
// Failure-matrix subtests (files under failure_matrix/): the entry's
// named FaultMode is injected BEFORE the entry runs, the SR-8 status
// triple is asserted across CLI / MCP / REST, the entry runs (a
// query-down mode short-circuits into a refusal-substring check via
// entry.ExpectedQueryError; a query-up mode runs the normal expected
// block), the fault is cleared, and a teardown-verify Status call
// proves both backends returned to operational before the next subtest
// starts.
//
// A trailing sanity subtest counts the entries discovered by the
// embed layer and diffs against a direct os.DirFS walk of the on-disk
// tree — a fixture drop that forgot to rebuild the embed surfaces
// here rather than as a silent under-count.

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"
)

// releaseSuiteSetupTimeout bounds the harness bring-up + drain so a
// broken corpus or a wedged backend fails the suite in a bounded time.
// Sized for CPU-backed sidecars (~1s per llama boundary decision); a
// GPU-backed deployment completes in single-digit minutes but the
// bound has to cover the CPU floor. Envelope over
// testkit.DefaultReleaseDrainTimeout by ~15 min to leave room for the
// pre-drain harness bring-up (build + serve + probe).
const releaseSuiteSetupTimeout = 60 * time.Minute

// releaseFaultRecoveryTimeout bounds the WaitBackendsReady poll between
// failure-matrix entries.
const releaseFaultRecoveryTimeout = 20 * time.Second

// TestReleaseSuite_AllQueryFiles is the load-bearing E16 gate. Sequential:
// bring up the harness (with fault proxies), load-and-drain the full
// corpus, discover every entry file, run each entry through the shared
// runner with fault wrapping where applicable.
func TestReleaseSuite_AllQueryFiles(t *testing.T) {
	fh, err := testkit.StartReleaseServeWithFaultProxies(t, testkit.ReleaseHarnessOptions{})
	if err != nil {
		t.Fatalf("StartReleaseServeWithFaultProxies: %v", err)
	}

	setupCtx, setupCancel := context.WithTimeout(context.Background(), releaseSuiteSetupTimeout)
	defer setupCancel()
	if err := testkit.LoadAndDrainCorpus(setupCtx, t, fh.ReleaseHarness, testkit.LoadAndDrainOptions{}); err != nil {
		t.Fatalf("LoadAndDrainCorpus: %v", err)
	}

	// The query-loading Handle reads Items from the state dir the
	// resident subprocess owns (WAL journal mode makes the second
	// opener safe). LoadQueries needs this Handle to resolve every
	// expected external ID; the runner then dispatches through core.
	qh := testkit.OpenReleaseQueryHandle(t, fh.ReleaseHarness)
	entries := testkit.LoadQueries(t, qh)
	if len(entries) == 0 {
		t.Fatalf("LoadQueries returned zero entries — either the embed regressed or the loader dropped every file")
	}

	// Group by file so each file's entries share a subtest scope; a
	// file with N entries yields one file-level t.Run with N nested
	// entry-level t.Runs.
	byFile := make(map[string][]testkit.QueryEntry)
	var files []string
	for _, e := range entries {
		if _, seen := byFile[e.File]; !seen {
			files = append(files, e.File)
		}
		byFile[e.File] = append(byFile[e.File], e)
	}
	sort.Strings(files)

	ctx := context.Background()
	for _, file := range files {
		file := file
		fileEntries := byFile[file]
		t.Run(file, func(t *testing.T) {
			for _, entry := range fileEntries {
				entry := entry
				t.Run(entry.Name, func(t *testing.T) {
					runReleaseEntry(ctx, t, fh, qh, entry)
				})
			}
		})
	}

	// Sanity: discovered file count matches the on-disk walk. Failure
	// here means the embed slipped out of sync with the checked-in
	// fixtures — a fixture drop must not silently under-cover.
	t.Run("_sanity_discovery_count_matches_disk", func(t *testing.T) {
		embedded, err := testkit.ListEmbeddedQueryFiles()
		if err != nil {
			t.Fatalf("ListEmbeddedQueryFiles: %v", err)
		}
		if len(embedded) == 0 {
			t.Fatalf("embedded discovery returned zero files")
		}
		disk, err := listDiskQueryFiles(t)
		if err != nil {
			t.Fatalf("listDiskQueryFiles: %v", err)
		}
		if len(embedded) != len(disk) {
			t.Fatalf("embed/disk file count mismatch: embed=%d disk=%d\n  embed: %v\n  disk:  %v",
				len(embedded), len(disk), embedded, disk)
		}
		// Every discovered file must have loaded at least one entry —
		// a broken JSONL that parsed to zero entries would otherwise
		// slip past.
		for _, f := range embedded {
			if _, ok := byFile[f]; !ok {
				// entry.File is stored relative to queriesDir; strip
				// the embed root prefix for comparison.
				rel := strings.TrimPrefix(f, testkit.QueryFilesEmbedRoot+"/")
				if _, ok := byFile[rel]; !ok {
					t.Errorf("file %q discovered but no entries loaded — parse error would hide here", f)
				}
			}
		}
	})
}

// runReleaseEntry runs one loaded entry with fault-matrix wrapping when
// applicable. Non-failure-matrix entries run directly through the
// shared testkit.RunEntry seam; failure-matrix entries walk the D4
// wrapping sequence documented at the top of this file.
func runReleaseEntry(ctx context.Context, t *testing.T, fh *testkit.ReleaseFaultHarness, qh *testkit.Handle, entry testkit.QueryEntry) {
	t.Helper()
	if entry.Fault == "" {
		res := testkit.RunEntry(ctx, qh, entry)
		if !res.Passed {
			t.Errorf("%s", res.FailureMessage)
		}
		return
	}
	// Failure-matrix wrapping (D4): inject → assert triple → execute → clear → verify.
	clear := fh.InjectFault(t, entry.Fault)

	statuses, err := testkit.Status(ctx, fh.ServeHarness)
	if err != nil {
		clear()
		t.Fatalf("failure-matrix status fan-out: %v", err)
	}
	if err := assertStatusTripleAcrossSurfaces(entry, statuses); err != nil {
		clear()
		t.Fatalf("failure-matrix triple assertion: %v", err)
	}

	// Execute the entry. Query-down modes short-circuit to the refusal
	// substring — testkit.RunEntry over an OrderingEmpty entry with a
	// down backend will surface core.Query's error via
	// RunResult.FailureMessage; we assert the reason substring on that
	// message. Query-up modes run the normal expected block.
	res := testkit.RunEntry(ctx, qh, entry)
	if entry.Fault.QueryPathStaysUp() {
		if !res.Passed {
			clear()
			t.Errorf("query-up fault %q: entry unexpectedly failed: %s", entry.Fault, res.FailureMessage)
		}
	} else {
		if res.Passed {
			clear()
			t.Errorf("query-down fault %q: entry unexpectedly passed — the refusal path did not fire", entry.Fault)
		} else if entry.ExpectedQueryError != "" && !strings.Contains(res.FailureMessage, entry.ExpectedQueryError) {
			clear()
			t.Errorf("query-down fault %q: refusal message does not contain expected substring %q\n  got: %s",
				entry.Fault, entry.ExpectedQueryError, res.FailureMessage)
		}
	}

	// Teardown-verify: clear the fault and poll until both surfaces
	// report operational — the next entry must see a clean baseline.
	clear()
	if err := fh.WaitBackendsReady(ctx, releaseFaultRecoveryTimeout); err != nil {
		t.Errorf("teardown-verify: %v", err)
	}
}

// assertStatusTripleAcrossSurfaces walks every surface's decoded
// Status and asserts the entry's ExpectedStatusTriple holds. Reason is
// substring-checked so the FormatUpgradeReason prefix passes when the
// runtime appended an X-of-Y fragment.
func assertStatusTripleAcrossSurfaces(entry testkit.QueryEntry, statuses map[string]availability.Status) error {
	want := entry.ExpectedStatus
	if want == nil {
		return nil // Loader enforces non-nil for failure-matrix entries.
	}
	surfaces := make([]string, 0, len(statuses))
	for s := range statuses {
		surfaces = append(surfaces, s)
	}
	sort.Strings(surfaces)
	for _, surface := range surfaces {
		s := statuses[surface]
		if err := assertPath(surface, "query", want.Query, s.Query); err != nil {
			return err
		}
		if err := assertPath(surface, "ingest", want.Ingest, s.Ingest); err != nil {
			return err
		}
		if want.UpgradePresent && s.Upgrade == nil {
			return &statusTripleErr{surface: surface, field: "upgrade", msg: "expected non-nil Upgrade sub-object"}
		}
		if !want.UpgradePresent && s.Upgrade != nil {
			return &statusTripleErr{surface: surface, field: "upgrade", msg: "expected nil Upgrade sub-object"}
		}
	}
	return nil
}

func assertPath(surface, path string, want testkit.ExpectedPathStatus, got availability.PathStatus) error {
	if string(got.State) != want.State {
		return &statusTripleErr{surface: surface, field: path + ".state", msg: "want=" + want.State + " got=" + string(got.State)}
	}
	if want.Reason != "" && !strings.Contains(got.Reason, want.Reason) {
		return &statusTripleErr{surface: surface, field: path + ".reason", msg: "want-substring=" + want.Reason + " got=" + got.Reason}
	}
	return nil
}

type statusTripleErr struct{ surface, field, msg string }

func (e *statusTripleErr) Error() string {
	return "surface=" + e.surface + " " + e.field + ": " + e.msg
}

// listDiskQueryFiles walks the on-disk testkit/testdata/queries tree
// starting from a directory the sanity subtest locates via runtime.
// Caller within this test scope is fine — runtime.Caller points to
// this file, and the queries tree is at a fixed relative offset from
// the module root.
func listDiskQueryFiles(t *testing.T) ([]string, error) {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		return nil, os.ErrNotExist
	}
	// Walk up to module root (go.mod), then into testkit/testdata/queries.
	dir := filepath.Dir(self)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil, os.ErrNotExist
		}
		dir = parent
	}
	root := filepath.Join(dir, "testkit", "testdata", "queries")
	fsys := os.DirFS(root)
	files, err := testkit.ListQueryFilesFS(fsys, ".")
	if err != nil {
		return nil, err
	}
	// Re-prefix so the returned paths align with the embedded form
	// (queries/... vs bare relative) for a clean count-vs-count diff.
	out := make([]string, len(files))
	for i, f := range files {
		out[i] = testkit.QueryFilesEmbedRoot + "/" + f
	}
	return out, nil
}
