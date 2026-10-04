package supervise_test

// Scope: the log budget of SR-16.2 at the unit level — the production
// budget constants, the strict in-process RotatingWriter (rotation,
// generation order, file-count bound, write/rotation failures reported
// through onError and never panicking), the child-log path (OpenChildLog
// plus EnforceLogCap copy-truncate), and a sustained-write run proving
// every writer together stays inside an injected total. All runs use small
// injected caps in t.TempDir(); no test writes more than a few MB.
//
// One test runs supervise.Run in process on a FakeClock with injected
// limits (the only way to inject them; the CLI uses the production ones):
// the supervisor's own log keeps to them, and the child log cap is
// enforced on every LogCheckInterval of the clock, never between.
//
// Out of scope: that a supervised child's output lands in log_dir and that
// the production supervisor process caps it (supervisor_test.go).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/supervise"
	"github.com/gabemahoney/recall/testkit"
)

// TestMain lets this test binary stand in for the child an in-process
// supervise.Run launches. Run launches its own executable (here, this
// test binary) with serve's argv, which begins with "serve"; without
// this guard that launch would run this package's tests again. Invoked
// that way the binary exits 0 at once: a child that exits immediately.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == supervise.ServeArgs(config.SupervisorConfig{})[0] {
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// patternBytes returns n bytes of a repeating, position-dependent pattern
// starting at offset, so any slice of a stream can be checked in place.
func patternBytes(offset, n int) []byte {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[(offset+i)%len(alphabet)]
	}
	return b
}

// readOrNil returns the file's content, or nil when it does not exist.
func readOrNil(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

// fileSize returns the size of path, or -1 when it does not exist.
func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return -1
	}
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}

// writerFiles returns the names of the live log at path and every file
// beside it whose name starts with the live name (its generations).
func writerFiles(t *testing.T, path string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatalf("read dir %s: %v", filepath.Dir(path), err)
	}
	var names []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), filepath.Base(path)) {
			names = append(names, e.Name())
		}
	}
	return names
}

// dirBytes sums the sizes of the regular files in dir.
func dirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir %s: %v", dir, err)
	}
	var total int64
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", e.Name(), err)
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
	}
	return total
}

// goroutineLine is goroutine g's n-byte line ("g<digit>-" + filler +
// newline); g must be a single digit.
func goroutineLine(g, n int) string {
	return fmt.Sprintf("g%d-%s\n", g, strings.Repeat(string(rune('A'+g)), n-4))
}

// errorRecorder collects onError callbacks.
type errorRecorder struct {
	mu   sync.Mutex
	errs []error
}

func (r *errorRecorder) record(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *errorRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.errs)
}

func TestLogBudget_ProductionConstants(t *testing.T) {
	if supervise.LogBudgetTotal != 100*1000*1000 {
		t.Errorf("LogBudgetTotal = %d, want 100 MB (100000000)", supervise.LogBudgetTotal)
	}
	writers := supervise.LogWriters()
	want := []string{"loop", "supervisor", "serve", "embedder", "chunker"}
	if strings.Join(writers, ",") != strings.Join(want, ",") {
		t.Errorf("LogWriters() = %v, want %v", writers, want)
	}
	steadyState := supervise.LogFileCap * supervise.LogFilesPerWriter * int64(len(writers))
	if steadyState > supervise.LogBudgetTotal {
		t.Errorf("LogFileCap x LogFilesPerWriter x writers = %d, exceeds LogBudgetTotal %d", steadyState, supervise.LogBudgetTotal)
	}
	if supervise.LogWriterBudget != supervise.LogFileCap*supervise.LogFilesPerWriter {
		t.Errorf("LogWriterBudget = %d, want LogFileCap x LogFilesPerWriter = %d", supervise.LogWriterBudget, supervise.LogFileCap*supervise.LogFilesPerWriter)
	}
	wantDefault := supervise.RotationLimits{FileCap: supervise.LogFileCap, Files: supervise.LogFilesPerWriter}
	if supervise.DefaultRotationLimits != wantDefault {
		t.Errorf("DefaultRotationLimits = %+v, want %+v", supervise.DefaultRotationLimits, wantDefault)
	}
	if got := supervise.LogFileName("serve"); got != "serve.log" {
		t.Errorf("LogFileName(serve) = %q, want serve.log", got)
	}
	if got := supervise.RotatedLogPath("/d/serve.log", 2); got != "/d/serve.log.2" {
		t.Errorf("RotatedLogPath(/d/serve.log, 2) = %q, want /d/serve.log.2", got)
	}
}

func TestRotatingWriter_RotatesPastCapKeepingStreamInOrder(t *testing.T) {
	const fileCap, files = 100, 3
	cases := []struct {
		name   string
		writes []int // sizes of successive Write calls
	}{
		{name: "small writes cross the cap", writes: []int{30, 30, 30, 30, 30}},
		{name: "one write longer than the cap spans files", writes: []int{250}},
		{name: "write exactly filling the cap does not rotate early", writes: []int{100}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "logs", "supervisor.log")
			w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: fileCap, Files: files}, func(err error) {
				t.Errorf("unexpected onError: %v", err)
			})
			t.Cleanup(func() { _ = w.Close() })
			total := 0
			for _, n := range tc.writes {
				got, err := w.Write(patternBytes(total, n))
				if got != n || err != nil {
					t.Fatalf("Write(%d bytes) = %d, %v; want %d, nil", n, got, err, n)
				}
				total += n
			}
			// Oldest to newest: .2, .1, live. Their concatenation is the
			// tail of the written stream, and no file passes the cap.
			var kept []byte
			for _, p := range []string{supervise.RotatedLogPath(path, 2), supervise.RotatedLogPath(path, 1), path} {
				b := readOrNil(t, p)
				if int64(len(b)) > fileCap {
					t.Errorf("%s holds %d bytes, cap %d", filepath.Base(p), len(b), fileCap)
				}
				kept = append(kept, b...)
			}
			if want := patternBytes(total-len(kept), len(kept)); !bytes.Equal(kept, want) {
				t.Errorf("kept files are not the in-order tail of the stream:\n got %q\nwant %q", kept, want)
			}
			wantKept := total
			if wantKept > fileCap*files {
				wantKept = fileCap * files
			}
			if len(kept) != wantKept {
				t.Errorf("kept %d bytes, want %d", len(kept), wantKept)
			}
			if total <= fileCap && fileSize(t, supervise.RotatedLogPath(path, 1)) != -1 {
				t.Errorf("rotated at %d bytes, before passing the %d-byte cap", total, fileCap)
			}
		})
	}
}

func TestRotatingWriter_FileCountBounded(t *testing.T) {
	const fileCap = 64
	for _, files := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("files=%d", files), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "loop.log")
			w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: fileCap, Files: files}, func(err error) {
				t.Errorf("unexpected onError: %v", err)
			})
			t.Cleanup(func() { _ = w.Close() })
			total := 0
			for i := 0; i < 200; i++ { // 200 x 10 bytes = ~31 caps' worth
				_, _ = w.Write(patternBytes(total, 10))
				total += 10
				if names := writerFiles(t, path); len(names) > files {
					t.Fatalf("after %d bytes: %d files %v, want at most %d", total, len(names), names, files)
				}
			}
			for gen := 1; gen < files; gen++ {
				if got := fileSize(t, supervise.RotatedLogPath(path, gen)); got != fileCap {
					t.Errorf("generation %d holds %d bytes, want a full %d", gen, got, fileCap)
				}
			}
			if got := fileSize(t, supervise.RotatedLogPath(path, files)); got != -1 {
				t.Errorf("generation %d exists (%d bytes); only %d files are kept", files, got, files)
			}
			live := readOrNil(t, path)
			if want := patternBytes(total-len(live), len(live)); !bytes.Equal(live, want) || len(live) == 0 {
				t.Errorf("live file %q is not the newest tail of the stream", live)
			}
		})
	}
}

func TestRotatingWriter_DefaultLimitsAndExistingFile(t *testing.T) {
	// Incomplete limits fall back to production: a pre-existing (sparse)
	// live file one byte under LogFileCap rotates on a 2-byte write, and
	// the oldest of LogFilesPerWriter-1 rotated generations is dropped.
	dir := t.TempDir()
	path := filepath.Join(dir, "supervisor.log")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, supervise.LogFileCap-1); err != nil {
		t.Fatal(err)
	}
	for gen := 1; gen < supervise.LogFilesPerWriter; gen++ {
		if err := os.WriteFile(supervise.RotatedLogPath(path, gen), []byte(fmt.Sprintf("gen%d", gen)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	w := supervise.NewRotatingWriter(path, supervise.RotationLimits{}, nil)
	t.Cleanup(func() { _ = w.Close() })
	_, _ = w.Write([]byte("xy"))

	if got := fileSize(t, supervise.RotatedLogPath(path, 1)); got != supervise.LogFileCap {
		t.Errorf("generation 1 holds %d bytes, want the filled old live file of %d", got, supervise.LogFileCap)
	}
	if got := string(readOrNil(t, path)); got != "y" {
		t.Errorf("live file = %q, want %q (the byte past the cap)", got, "y")
	}
	for gen := 2; gen < supervise.LogFilesPerWriter; gen++ {
		want := fmt.Sprintf("gen%d", gen-1)
		if got := string(readOrNil(t, supervise.RotatedLogPath(path, gen))); got != want {
			t.Errorf("generation %d = %q, want %q (shifted one older)", gen, got, want)
		}
	}
	if got := fileSize(t, supervise.RotatedLogPath(path, supervise.LogFilesPerWriter)); got != -1 {
		t.Errorf("generation %d exists; the oldest generation must be dropped", supervise.LogFilesPerWriter)
	}
}

func TestRotatingWriter_ConcurrentWritesStayWholeAndCapped(t *testing.T) {
	// The line length divides the cap, so a strict writer never splits a
	// line across files; any interleaving inside a Write would show as a
	// malformed line.
	const fileCap, files, lineLen, goroutines, perGoroutine = 160, 4, 16, 8, 50
	path := filepath.Join(t.TempDir(), "supervisor.log")
	w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: fileCap, Files: files}, func(err error) {
		t.Errorf("unexpected onError: %v", err)
	})
	t.Cleanup(func() { _ = w.Close() })
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			line := []byte(goroutineLine(g, lineLen))
			for i := 0; i < perGoroutine; i++ {
				_, _ = w.Write(line)
			}
		}(g)
	}
	wg.Wait()

	names := writerFiles(t, path)
	if len(names) != files {
		t.Fatalf("files = %v, want %d", names, files)
	}
	for _, name := range names {
		b := readOrNil(t, filepath.Join(filepath.Dir(path), name))
		if len(b) > fileCap {
			t.Errorf("%s holds %d bytes, cap %d", name, len(b), fileCap)
		}
		for _, line := range strings.SplitAfter(string(b), "\n") {
			if line == "" {
				continue
			}
			if len(line) < 2 || line[1] < '0' || line[1] >= '0'+goroutines || line != goroutineLine(int(line[1]-'0'), lineLen) {
				t.Errorf("%s holds a torn line %q", name, line)
			}
		}
	}
}

func TestRotatingWriter_FailuresReportedOnceAndNeverPanic(t *testing.T) {
	t.Run("unopenable path", func(t *testing.T) {
		dir := t.TempDir()
		blocker := filepath.Join(dir, "logs")
		if err := os.WriteFile(blocker, []byte("not a directory"), 0o644); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(blocker, "supervisor.log")
		rec := &errorRecorder{}
		w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: 100, Files: 2}, rec.record)
		t.Cleanup(func() { _ = w.Close() })

		for i := 0; i < 3; i++ {
			if n, err := w.Write([]byte("dropped\n")); n != 8 || err != nil {
				t.Fatalf("Write on a failing path = %d, %v; want 8, nil (never fails)", n, err)
			}
		}
		if rec.count() != 1 {
			t.Fatalf("onError called %d times for one run of failures, want 1", rec.count())
		}
		if !strings.Contains(rec.errs[0].Error(), blocker) {
			t.Errorf("onError error %q does not name the log directory %s", rec.errs[0], blocker)
		}

		// The failure clears: the write lands and a later failure is a new
		// run, reported again.
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte("landed\n"))
		if got := string(readOrNil(t, path)); got != "landed\n" {
			t.Fatalf("after recovery the live file = %q, want %q", got, "landed\n")
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.RemoveAll(blocker); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(blocker, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write([]byte("dropped again\n"))
		if rec.count() != 2 {
			t.Errorf("onError called %d times after a second run of failures, want 2", rec.count())
		}
	})

	t.Run("rotation blocked keeps the cap", func(t *testing.T) {
		// Generation 1 is a non-empty directory, so rotation cannot shift
		// it away: data past the cap is dropped, never appended.
		dir := t.TempDir()
		path := filepath.Join(dir, "supervisor.log")
		gen1 := supervise.RotatedLogPath(path, 1)
		if err := os.MkdirAll(filepath.Join(gen1, "occupied"), 0o755); err != nil {
			t.Fatal(err)
		}
		rec := &errorRecorder{}
		w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: 50, Files: 2}, rec.record)
		t.Cleanup(func() { _ = w.Close() })
		for i := 0; i < 10; i++ {
			if n, err := w.Write(patternBytes(i*20, 20)); n != 20 || err != nil {
				t.Fatalf("Write during blocked rotation = %d, %v; want 20, nil", n, err)
			}
		}
		if got := fileSize(t, path); got != 50 {
			t.Errorf("live file holds %d bytes, want exactly the 50-byte cap", got)
		}
		if rec.count() != 1 {
			t.Errorf("onError called %d times for one run of rotation failures, want 1", rec.count())
		}
	})

	t.Run("nil onError", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "file", "supervisor.log")
		if err := os.WriteFile(filepath.Dir(path), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		w := supervise.NewRotatingWriter(path, supervise.RotationLimits{FileCap: 10, Files: 2}, nil)
		if n, err := w.Write([]byte("x")); n != 1 || err != nil {
			t.Errorf("Write with nil onError = %d, %v; want 1, nil", n, err)
		}
		if err := w.Close(); err != nil {
			t.Errorf("Close of a never-opened writer = %v, want nil", err)
		}
	})
}

func TestOpenChildLog_CreatesDirectoryAndAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "log_dir", "serve.log")
	f, err := supervise.OpenChildLog(path)
	if err != nil {
		t.Fatalf("OpenChildLog with a missing directory: %v", err)
	}
	_, _ = f.WriteString("first\n")
	_ = f.Close()
	f, err = supervise.OpenChildLog(path)
	if err != nil {
		t.Fatalf("OpenChildLog on an existing file: %v", err)
	}
	t.Cleanup(func() { _ = f.Close() })
	_, _ = f.WriteString("second\n")
	if got := string(readOrNil(t, path)); got != "first\nsecond\n" {
		t.Errorf("child log = %q, want both runs appended", got)
	}

	blocker := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := supervise.OpenChildLog(filepath.Join(blocker, "serve.log")); err == nil || !strings.Contains(err.Error(), blocker) {
		t.Errorf("OpenChildLog under a regular file: err = %v, want an error naming %s", err, blocker)
	}
}

func TestEnforceLogCap_CopyTruncate(t *testing.T) {
	const fileCap = 100
	cases := []struct {
		name     string
		files    int
		liveSize int // -1: no live file
		wantGen1 int // bytes in generation 1 afterwards; -1: absent
		wantLive int // bytes in the live file afterwards; -1: absent
	}{
		{name: "missing file is not an error", files: 3, liveSize: -1, wantGen1: -1, wantLive: -1},
		{name: "under the cap untouched", files: 3, liveSize: 99, wantGen1: -1, wantLive: 99},
		{name: "exactly the cap untouched", files: 3, liveSize: 100, wantGen1: -1, wantLive: 100},
		{name: "past the cap keeps newest cap bytes", files: 3, liveSize: 250, wantGen1: 100, wantLive: 0},
		{name: "single file truncates without a generation", files: 1, liveSize: 250, wantGen1: -1, wantLive: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "serve.log")
			if tc.liveSize >= 0 {
				if err := os.WriteFile(path, patternBytes(0, tc.liveSize), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := supervise.EnforceLogCap(path, supervise.RotationLimits{FileCap: fileCap, Files: tc.files}); err != nil {
				t.Fatalf("EnforceLogCap: %v", err)
			}
			if got := fileSize(t, path); got != int64(tc.wantLive) {
				t.Errorf("live file size = %d, want %d", got, tc.wantLive)
			}
			gen1 := supervise.RotatedLogPath(path, 1)
			if got := fileSize(t, gen1); got != int64(tc.wantGen1) {
				t.Fatalf("generation 1 size = %d, want %d", got, tc.wantGen1)
			}
			if tc.wantGen1 > 0 {
				if got, want := readOrNil(t, gen1), patternBytes(tc.liveSize-fileCap, fileCap); !bytes.Equal(got, want) {
					t.Errorf("generation 1 = %q, want the newest %d bytes %q", got, fileCap, want)
				}
			}
		})
	}
}

func TestEnforceLogCap_DefaultLimits(t *testing.T) {
	// Sparse live files: only the rotation's tail copy writes real bytes
	// (LogFileCap, 4 MB).
	path := filepath.Join(t.TempDir(), "serve.log")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, supervise.LogFileCap); err != nil {
		t.Fatal(err)
	}
	if err := supervise.EnforceLogCap(path, supervise.RotationLimits{}); err != nil {
		t.Fatalf("EnforceLogCap at the default cap: %v", err)
	}
	if got := fileSize(t, path); got != supervise.LogFileCap {
		t.Fatalf("a live file at exactly LogFileCap was changed to %d bytes", got)
	}
	if err := os.Truncate(path, supervise.LogFileCap+1); err != nil {
		t.Fatal(err)
	}
	if err := supervise.EnforceLogCap(path, supervise.RotationLimits{}); err != nil {
		t.Fatalf("EnforceLogCap past the default cap: %v", err)
	}
	if got := fileSize(t, path); got != 0 {
		t.Errorf("live file size = %d after enforcement, want 0", got)
	}
	if got := fileSize(t, supervise.RotatedLogPath(path, 1)); got != supervise.LogFileCap {
		t.Errorf("generation 1 holds %d bytes, want LogFileCap %d", got, supervise.LogFileCap)
	}
}

func TestEnforceLogCap_ChildAppendsContinueAndGenerationsBounded(t *testing.T) {
	// The child holds one O_APPEND descriptor across every enforcement
	// pass: after each truncation its next write lands at offset 0 of the
	// live file (no sparse gap), and the rotated generations stay bounded.
	const fileCap, files, burst = 100, 3, 70
	path := filepath.Join(t.TempDir(), "serve.log")
	child, err := supervise.OpenChildLog(path)
	if err != nil {
		t.Fatalf("OpenChildLog: %v", err)
	}
	t.Cleanup(func() { _ = child.Close() })
	limits := supervise.RotationLimits{FileCap: fileCap, Files: files}
	written := 0
	for round := 0; round < 30; round++ {
		before := fileSize(t, path)
		if _, err := child.Write(patternBytes(written, burst)); err != nil {
			t.Fatalf("child write: %v", err)
		}
		written += burst
		if got := fileSize(t, path); got != before+burst {
			t.Fatalf("round %d: live file grew from %d to %d, want +%d (append at the end)", round, before, got, burst)
		}
		if err := supervise.EnforceLogCap(path, limits); err != nil {
			t.Fatalf("round %d: EnforceLogCap: %v", round, err)
		}
		if got := fileSize(t, path); got > fileCap {
			t.Fatalf("round %d: live file %d bytes after enforcement, cap %d", round, got, fileCap)
		}
		if names := writerFiles(t, path); len(names) > files {
			t.Fatalf("round %d: %d files %v, want at most %d", round, len(names), names, files)
		}
		for gen := 1; gen < files; gen++ {
			if got := fileSize(t, supervise.RotatedLogPath(path, gen)); got > fileCap {
				t.Errorf("round %d: generation %d holds %d bytes, cap %d", round, gen, got, fileCap)
			}
		}
	}
	if fileSize(t, supervise.RotatedLogPath(path, files-1)) <= 0 {
		t.Errorf("after %d bytes the oldest generation %d was never filled", written, files-1)
	}
	if live := readOrNil(t, path); !bytes.Equal(live, patternBytes(written-len(live), len(live))) {
		t.Errorf("live file %q is not the newest tail of the child's output", live)
	}
}

func TestEnforceLogCap_ErrorsReturned(t *testing.T) {
	t.Run("stat failure other than missing", func(t *testing.T) {
		blocker := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(blocker, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(blocker, "serve.log")
		if err := supervise.EnforceLogCap(path, supervise.RotationLimits{FileCap: 10, Files: 2}); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("EnforceLogCap under a regular file: err = %v, want an error naming %s", err, path)
		}
	})
	t.Run("blocked generation leaves the live file intact", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "serve.log")
		if err := os.WriteFile(path, patternBytes(0, 30), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(supervise.RotatedLogPath(path, 1), "occupied"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := supervise.EnforceLogCap(path, supervise.RotationLimits{FileCap: 10, Files: 2}); err == nil || !strings.Contains(err.Error(), path) {
			t.Errorf("EnforceLogCap with generation 1 blocked: err = %v, want an error naming %s", err, path)
		}
		if got := fileSize(t, path); got != 30 {
			t.Errorf("live file %d bytes after a failed rotation, want the untouched 30", got)
		}
	})
}

func TestLogBudget_SustainedWritesStayWithinInjectedTotal(t *testing.T) {
	// The production budget scaled down 1000x: each writer keeps
	// Files x FileCap = 16 KB, five writers 80 KB, inside a 100 KB total
	// whose 20 KB of headroom covers the three child logs' overshoot
	// between enforcement passes (one burst each). The supervisor and the
	// loop write through RotatingWriter; serve, embedder and chunker write
	// through their own child-log descriptors with EnforceLogCap after
	// each burst. About 2.5 MB is written in total.
	const scale = 1000
	limits := supervise.RotationLimits{FileCap: supervise.LogFileCap / scale, Files: supervise.LogFilesPerWriter}
	injectedTotal := supervise.LogBudgetTotal / scale
	const burst, rounds = 2500, 200

	logDir := t.TempDir()
	type sink struct {
		path  string
		w     interface{ Write([]byte) (int, error) }
		child bool
	}
	var sinks []sink
	for _, name := range supervise.LogWriters() {
		path := filepath.Join(logDir, supervise.LogFileName(name))
		switch name {
		case supervise.LogWriterLoop, supervise.LogWriterSupervisor:
			rw := supervise.NewRotatingWriter(path, limits, func(err error) { t.Errorf("%s onError: %v", name, err) })
			t.Cleanup(func() { _ = rw.Close() })
			sinks = append(sinks, sink{path: path, w: rw})
		default:
			f, err := supervise.OpenChildLog(path)
			if err != nil {
				t.Fatalf("OpenChildLog %s: %v", name, err)
			}
			t.Cleanup(func() { _ = f.Close() })
			sinks = append(sinks, sink{path: path, w: f, child: true})
		}
	}

	var peak int64
	measure := func(when string, round int) {
		got := dirBytes(t, logDir)
		if got > peak {
			peak = got
		}
		if got > injectedTotal {
			t.Fatalf("round %d %s: logs hold %d bytes, injected total %d", round, when, got, injectedTotal)
		}
	}
	for round := 0; round < rounds; round++ {
		for _, s := range sinks {
			if _, err := s.w.Write(patternBytes(round*burst, burst)); err != nil {
				t.Fatalf("write %s: %v", filepath.Base(s.path), err)
			}
		}
		measure("before enforcement", round) // child lives may be past the cap here
		for _, s := range sinks {
			if s.child {
				if err := supervise.EnforceLogCap(s.path, limits); err != nil {
					t.Fatalf("EnforceLogCap %s: %v", filepath.Base(s.path), err)
				}
			}
		}
		measure("after enforcement", round)
	}
	steadyState := limits.FileCap * int64(limits.Files) * int64(len(sinks))
	if peak < steadyState-int64(len(sinks))*limits.FileCap {
		t.Errorf("peak %d bytes never approached the %d-byte steady state; the run did not exercise the caps", peak, steadyState)
	}
	for _, s := range sinks {
		if names := writerFiles(t, s.path); len(names) > limits.Files {
			t.Errorf("%s keeps %d files %v, want at most %d", filepath.Base(s.path), len(names), names, limits.Files)
		}
	}
}

func TestSupervisorRun_InjectedLogLimitsAndChildCapEachInterval(t *testing.T) {
	t.Parallel()
	const realBound = 10 * time.Second
	limits := supervise.RotationLimits{FileCap: 100, Files: 2}
	root := t.TempDir()
	port, err := testkit.PickFreePort()
	if err != nil {
		t.Fatalf("pick a port: %v", err)
	}
	// The sidecar binaries do not exist: both sidecars fail to launch and
	// back off for an hour, and serve is held until readiness_bound (one
	// LogCheckInterval of the fake clock) expires.
	cfg := config.SupervisorConfig{
		Serve:              config.SupervisorServeConfig{StateDir: filepath.Join(root, "state"), MCPPort: port},
		Embedder:           config.SupervisorEmbedderConfig{Binary: filepath.Join(root, "absent-embedder"), Port: port + 1},
		Chunker:            config.SupervisorChunkerConfig{Binary: filepath.Join(root, "absent-chunker"), Port: port + 2},
		ReadinessBound:     supervise.LogCheckInterval,
		HeartbeatInterval:  time.Hour,
		HeartbeatStaleness: 2 * time.Hour,
		LogDir:             filepath.Join(root, "logs"),
	}
	clk := supervise.NewFakeClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	// No relaunch happens while the clock moves a few seconds here.
	never := supervise.RestartPolicy{First: time.Hour, Max: time.Hour, HealthyAfter: time.Hour}
	stderr := &testkit.SafeBuffer{}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- supervise.Run(ctx, supervise.Options{
			Config:     cfg,
			ControlDir: filepath.Join(root, "control"),
			Clock:      clk,
			Stderr:     stderr,
			Policy:     never,
			LogLimits:  limits,
			LookupEnv:  func(string) (string, bool) { return "", false },
		})
	}()
	var once sync.Once
	var runErr error
	stop := func() error {
		once.Do(func() {
			cancel()
			select {
			case runErr = <-done:
			case <-time.After(realBound):
				runErr = fmt.Errorf("supervise.Run did not return within %s of its context ending", realBound)
			}
		})
		return runErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("stop the in-process supervisor: %v", err)
		}
	})

	// Once readiness_bound expires the launched child (this binary, see
	// TestMain) exits at once and serve backs off for an hour of fake time.
	// The clock moves in whole LogCheckIntervals, so the log check stays
	// due exactly one interval after the fake now.
	deadline := time.Now().Add(realBound)
	for {
		st, err := supervise.ReadState(cfg.Serve.StateDir)
		if err == nil {
			if cs := st.Children[supervise.ChildServe]; cs.State == supervise.ChildBackoff && cs.LastExit != nil {
				break
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("serve never recorded in backoff within %s (last read error %v)", realBound, err)
		}
		if next, ok := clk.NextDeadline(); ok && !next.After(clk.Now().Add(supervise.LogCheckInterval)) {
			clk.Advance(supervise.LogCheckInterval)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// waitArmed waits until the log check is the next timer: one
	// LogCheckInterval from the fake now (the heartbeat and the relaunch
	// are an hour away).
	waitArmed := func(round int) {
		t.Helper()
		deadline := time.Now().Add(realBound)
		for {
			if next, ok := clk.NextDeadline(); ok && next.Equal(clk.Now().Add(supervise.LogCheckInterval)) {
				return
			}
			if !time.Now().Before(deadline) {
				next, _ := clk.NextDeadline()
				t.Fatalf("round %d: next timer at %v, want the log check at %v", round, next, clk.Now().Add(supervise.LogCheckInterval))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	serveLog := filepath.Join(cfg.LogDir, supervise.LogFileName(supervise.LogWriterServe))
	gen1 := supervise.RotatedLogPath(serveLog, 1)
	for round := 1; round <= 3; round++ {
		waitArmed(round)
		marker := fmt.Sprintf("round %d tail\n", round)
		burst := append(bytes.Repeat([]byte("x"), int(limits.FileCap)), marker...)
		f, err := supervise.OpenChildLog(serveLog)
		if err != nil {
			t.Fatalf("open serve log: %v", err)
		}
		_, werr := f.Write(burst)
		cerr := f.Close()
		if werr != nil || cerr != nil {
			t.Fatalf("append to serve log: write %v, close %v", werr, cerr)
		}

		// The clock has not moved: nothing is enforced yet.
		time.Sleep(100 * time.Millisecond)
		if got := fileSize(t, serveLog); got != int64(len(burst)) {
			t.Fatalf("round %d: serve log is %d bytes before the interval elapsed, want the untouched %d", round, got, len(burst))
		}

		clk.Advance(supervise.LogCheckInterval)
		deadline := time.Now().Add(realBound)
		for fileSize(t, serveLog) != 0 || !bytes.HasSuffix(readOrNil(t, gen1), []byte(marker)) {
			if !time.Now().Before(deadline) {
				t.Fatalf("round %d: serve log not capped within %s of one interval: live %d bytes, generation 1 %q",
					round, realBound, fileSize(t, serveLog), readOrNil(t, gen1))
			}
			time.Sleep(20 * time.Millisecond)
		}
		if got := fileSize(t, gen1); got != limits.FileCap {
			t.Errorf("round %d: generation 1 is %d bytes, want the injected cap %d", round, got, limits.FileCap)
		}
	}
	if names := writerFiles(t, serveLog); len(names) > limits.Files {
		t.Errorf("serve log keeps %d files %v, want at most the injected %d", len(names), names, limits.Files)
	}

	// The supervisor's own log, complete once Run returns, keeps to the
	// injected limits: it rotated, no file passes the cap, and only
	// Files files remain.
	if err := stop(); err != nil {
		t.Fatalf("supervise.Run: %v", err)
	}
	supLog := filepath.Join(cfg.LogDir, supervise.LogFileName(supervise.LogWriterSupervisor))
	live, rotated := readOrNil(t, supLog), readOrNil(t, supervise.RotatedLogPath(supLog, 1))
	if live == nil || rotated == nil {
		t.Fatalf("supervisor log never rotated under a %d-byte cap: live present %v, generation 1 present %v", limits.FileCap, live != nil, rotated != nil)
	}
	for name, content := range map[string][]byte{"live": live, "generation 1": rotated} {
		if int64(len(content)) > limits.FileCap {
			t.Errorf("supervisor log %s is %d bytes, past the injected cap %d", name, len(content), limits.FileCap)
		}
	}
	if names := writerFiles(t, supLog); len(names) != limits.Files {
		t.Errorf("supervisor log keeps files %v, want exactly the injected %d", names, limits.Files)
	}
	// A line may span the two files; together they end with the clean stop.
	if kept := string(rotated) + string(live); !strings.HasSuffix(kept, "supervisor stopped\n") {
		t.Errorf("supervisor log does not end with the clean stop line:\n%q", kept)
	}
	if s := stderr.String(); s != "" {
		t.Errorf("supervisor reported log failures on stderr: %q", s)
	}
}
