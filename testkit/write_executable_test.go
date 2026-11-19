package testkit

// Tests: the writes of a file a test then runs at once:
// WriteExecutable, InstallFixture.PlaceOldBinary, which writes with it,
// and the eval harness's MaterializeWrapper, whose private
// writeExecutable mirrors it (the eval programs link the harness, so the
// harness cannot import testkit).
//
// The bug: a test wrote an executable with a plain os.WriteFile and ran it
// at once, and now and then exec failed with ETXTBSY ("text file busy").
// A process forked by another goroutine while the write descriptor is open
// holds a copy of it until that child execs, and the kernel refuses to
// exec a file that anything holds open for writing (golang/go#22315).
// TestWriteExecutable_RunsAtOnceUnderConcurrentForks recreates that load
// in one process: forker goroutines start short-lived processes nonstop
// while each case writes fresh executables its own way and runs each one
// at once. With a case's write switched back to a plain os.WriteFile, that
// case fails at the first ETXTBSY, within its first few dozen runs; as
// written none does.
//
// Not here: NewRespawnLoopKit's scripts and the stand-ins _test.go files
// write (writeStandIn, the gofmt lint's stub gofmt, the supervise and
// cmd/recall stand-ins). They are written with WriteExecutable too, but no
// test fails when one goes back to a plain os.WriteFile: the tests that
// run them would show it only as a rare flake, and the respawn-loop kit,
// whose starts retry an exec refused with ETXTBSY (startRetryingTextBusy),
// not even that.

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/harness"
)

// TestWriteExecutable_RunsAtOnceUnderConcurrentForks runs, per case, a
// fresh executable written the case's way, over and over for a bounded
// time, while forker goroutines run `true` nonstop, and fails the case at
// the first exec refused with ETXTBSY.
//
// Not parallel: its forks must never land in another test's write window.
func TestWriteExecutable_RunsAtOnceUnderConcurrentForks(t *testing.T) {
	const stressFor = time.Second // split evenly across the cases
	trueBin, err := exec.LookPath("true")
	if err != nil {
		t.Fatalf("look up true: %v", err)
	}
	trueContent, err := os.ReadFile(trueBin)
	if err != nil {
		t.Fatalf("read %s: %v", trueBin, err)
	}

	cases := []struct {
		name string
		// place writes a fresh executable into dir, an empty directory,
		// and returns the command that runs it.
		place func(t *testing.T, dir string) *exec.Cmd
	}{
		{
			name: "WriteExecutable",
			place: func(t *testing.T, dir string) *exec.Cmd {
				path := filepath.Join(dir, "true")
				if err := WriteExecutable(path, trueContent, 0o755); err != nil {
					t.Fatalf("WriteExecutable: %v", err)
				}
				return exec.Command(path)
			},
		},
		{
			// PlaceOldBinary reads no fixture field. Its file is a copy
			// of sleep, so `recall 0` exits at once.
			name: "InstallFixture.PlaceOldBinary",
			place: func(t *testing.T, dir string) *exec.Cmd {
				new(InstallFixture).PlaceOldBinary(t, dir)
				return exec.Command(filepath.Join(dir, InstallBinaryName), "0")
			},
		},
		{
			// The wrapper script execs `true` in place of recall, which
			// ignores the arguments and environment the wrapper passes.
			name: "harness.MaterializeWrapper",
			place: func(t *testing.T, dir string) *exec.Cmd {
				wrapper, _, err := harness.MaterializeWrapper(harness.WrapperSpec{
					BinPath:      trueBin,
					EvalStateDir: filepath.Join(dir, "eval-state"),
					ConceptsPath: filepath.Join(dir, "concepts.json"),
					Dir:          dir,
				})
				if err != nil {
					t.Fatalf("MaterializeWrapper: %v", err)
				}
				return exec.Command(wrapper)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runFreshUnderForks(t, trueBin, stressFor/time.Duration(len(cases)), tc.place)
		})
	}
}

// startForkWorkers runs trueBin continuously in this process's goroutines.
// It waits for each worker's first completion and returns the count and an
// idempotent stop that joins the workers and reports errors, also run at cleanup.
func startForkWorkers(t *testing.T, trueBin string, forkers int) (*atomic.Int64, func()) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	var forks atomic.Int64
	forkErrs := make(chan error, forkers)
	ready := make(chan struct{}, forkers)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range forkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			first := true
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := exec.CommandContext(ctx, trueBin).Run(); err != nil {
					forkErrs <- err
					return
				}
				forks.Add(1)
				if first {
					ready <- struct{}{}
					first = false
				}
			}
		}()
	}
	stopForkers := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
		cancel()
		close(forkErrs)
		for err := range forkErrs {
			t.Errorf("fork worker stopped early: %v", err)
		}
	})
	t.Cleanup(stopForkers)
	for range forkers {
		select {
		case <-ready:
		case err := <-forkErrs:
			t.Fatalf("start fork workers: %v", err)
		case <-ctx.Done():
			t.Fatalf("wait for fork workers: %v", ctx.Err())
		}
	}
	return &forks, stopForkers
}

// runFreshUnderForks calls place on a fresh directory and runs the command
// it returns, over and over for budget, while forker goroutines run
// trueBin nonstop. It fails at the first run refused with ETXTBSY, and
// when there were no runs or no forks.
func runFreshUnderForks(t *testing.T, trueBin string, budget time.Duration, place func(t *testing.T, dir string) *exec.Cmd) {
	t.Helper()
	forks, stopForkers := startForkWorkers(t, trueBin, 4)
	defer stopForkers()

	root := t.TempDir()
	runs := 0
	for deadline := time.Now().Add(budget); time.Now().Before(deadline); runs++ {
		dir := filepath.Join(root, strconv.Itoa(runs))
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		cmd := place(t, dir)
		if err := cmd.Run(); err != nil {
			if errors.Is(err, syscall.ETXTBSY) {
				t.Fatalf("run %d (forker processes finished so far: %d): exec of the file just written failed with ETXTBSY; a concurrent fork inherited its write descriptor: %v",
					runs, forks.Load(), err)
			}
			t.Fatalf("run %d: %v", runs, err)
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
	}

	stopForkers()
	if forks.Load() == 0 || runs == 0 {
		t.Fatalf("%d runs against %d forker processes; the test needs both to prove anything", runs, forks.Load())
	}
	t.Logf("%d runs against %d forker processes, none refused", runs, forks.Load())
}
