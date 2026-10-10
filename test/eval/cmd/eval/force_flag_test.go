package main

// -force-max-total flag-boundary validation (bee b.vo2). Scope: the
// negative-value rejection that run() performs immediately after
// flag.Parse(), before any corpus load. A negative value must return the
// "must be >= 1" error; 0 and positive values are accepted by the
// boundary (their downstream behavior is exercised in the harness package,
// not here). This is the only unit in cmd/eval — it drives run() in-process
// with a crafted os.Args rather than shelling out to `go run`.

import (
	"flag"
	"os"
	"strings"
	"testing"

	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// withArgs installs args as os.Args and a fresh flag.CommandLine for the
// duration of fn, restoring both afterward. run() registers flags on the
// process-global flag.CommandLine, so each invocation needs a clean set to
// avoid "flag redefined" panics across tests.
func withArgs(t *testing.T, args []string, fn func()) {
	t.Helper()
	origArgs := os.Args
	origFlags := flag.CommandLine
	t.Cleanup(func() {
		os.Args = origArgs
		flag.CommandLine = origFlags
	})
	os.Args = append([]string{"eval"}, args...)
	flag.CommandLine = flag.NewFlagSet("eval", flag.ContinueOnError)
	fn()
}

// TestForceMaxTotalFlag_NegativeRejected: a negative -force-max-total is
// rejected at the flag boundary with the "must be >= 1" contract message,
// BEFORE run() touches the corpus. The bogus -root proves the rejection
// happens first: were validation absent (or ordered after the manifest
// load), run() would instead fail trying to read the missing corpus, so
// this asserts the specific validation message, not merely "some error".
func TestForceMaxTotalFlag_NegativeRejected(t *testing.T) {
	var err error
	withArgs(t, []string{"-force-max-total", "-5", "-root", "/nonexistent-eval-root"}, func() {
		err = run()
	})
	if err == nil {
		t.Fatal("run() accepted -force-max-total -5; want a validation error")
	}
	msg := err.Error()
	if !strings.Contains(msg, "force-max-total") || !strings.Contains(msg, ">= 1") {
		t.Errorf("error %q does not name the -force-max-total >= 1 contract", msg)
	}
	// Prove the rejection preceded corpus loading: a manifest/read error
	// would mention the corpus path, not the flag contract.
	if strings.Contains(msg, "nonexistent-eval-root") {
		t.Errorf("validation ran AFTER corpus load (error is about the root, not the flag): %q", msg)
	}
}
