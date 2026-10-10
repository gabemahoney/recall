package acceptance

// Regression guard for b.r1z: the acceptance suite's build helpers must
// not leave fresh `recall-*` scratch directories behind in os.TempDir().
//
// Background. Two `sync.Once` build helpers used to mint a fresh
// os.MkdirTemp("", "recall-...-") directory per `go test` invocation and
// never remove it, on the (false, on this host) premise that "$TMPDIR is
// reaped by the OS". os.TempDir() here lands on the home filesystem with
// no reaper, so 621 such dirs (~21 MB each, each holding a compiled recall
// binary) accumulated over three days — 13+ GB. The fix routes those
// builds into a single STABLE, reused directory under os.UserCacheDir()
// (testkit.StableBuildDir), so a run adds nothing new to os.TempDir().
//
// This guard runs in TestMain: it snapshots the set of `recall-*` entries
// directly under os.TempDir() before m.Run() and re-inspects after. If the
// suite created a NEW recall-* entry in os.TempDir(), the guard fails the
// run with the offending names. That is exactly the property the old code
// violated (a new recall-serve-lifecycle-* dir per run) and the new code
// upholds (the build output lives under the cache dir, not TempDir).
//
// WHICH DIR. Since b.hwb, os.TempDir() in this process is not the shared
// $TMPDIR but the process's private instance from testkit/proctmp
// (<$TMPDIR>/recall-tmp/proc-*/, linked through testkit), where every
// os.MkdirTemp("", ...) of the run lands; the next recall test process
// reaps it once this one has exited, even after a kill or a timeout panic.
// The guard therefore still sees every recall-* dir a build helper of this
// run creates with os.MkdirTemp and does not remove. Only if proctmp could
// not claim an instance (it says so on stderr at start) is os.TempDir() the
// shared $TMPDIR, as before.
//
// SAFETY. This guard is strictly READ-ONLY on the temp dir. It never
// deletes, moves, or writes anything there; it only lists names and
// compares two snapshots. It also only considers entries matching this
// repo's own recall-* prefixes, so in the shared fallback, where other
// bots' and repos' suites write too, their scratch can never trip or be
// touched by it.

import (
	"os"
	"strings"
	"testing"
)

// recallTempPrefixes are the os.MkdirTemp("", ...) prefixes that an
// ACCEPTANCE run can itself produce — restricted deliberately (b.r1z test
// review item 4) to prefixes reachable from this package's build helpers:
//
//   - recall-testkit-surface-   — testkit.EnsureRecallBinary, reached via
//     requireRecallBin / the MCP + upgrade acceptance tests.
//   - recall-serve-lifecycle-   — the lifecycle suite's historical binary
//     prefix (requireRecallBin now delegates to EnsureRecallBinary, but the
//     old name is still guarded in case a stray call site reappears).
//   - recall-testkit-fake-tier- — testkit.EnsureFakeConceptTablePath, reached
//     via serveEnv / cross-surface cursor tests.
//
// The guard flags a new os.TempDir() entry only if its name begins with one
// of these — never a bare "recall" match — so sibling non-recall scratch and
// any unrelated "recall"-lookalike cannot trip it. All three are now supposed
// to live under the stable cache dir; any that reappears in os.TempDir() is a
// leak regression THIS suite caused.
//
// Deliberately EXCLUDED: recall-release-, recall-eval-, recall-score-probe-,
// and recall-isolation-shared-. Those call sites live in other packages
// (testkit.BuildReleaseHarness, test/eval/cmd/*, test/eval/harness) that an
// acceptance run never invokes. They were audited as self-cleaning or fixed
// in their own suites; including them here would let a CONCURRENT eval or
// release run by another bot false-positive the guard against work this
// suite never did, should os.TempDir() be the shared $TMPDIR (see WHICH
// DIR above).
var recallTempPrefixes = []string{
	"recall-testkit-surface-",
	"recall-serve-lifecycle-",
	"recall-testkit-fake-tier-",
}

// snapshotRecallTempDirs returns the set of names directly under
// os.TempDir() (the process's proctmp instance; see WHICH DIR) that match
// one of recallTempPrefixes. READ-ONLY: it lists the temp root and nothing
// more. Errors reading the root are returned so
// TestMain can decide whether the guard is meaningful (an unreadable temp
// root is not a leak).
func snapshotRecallTempDirs() (map[string]struct{}, error) {
	root := os.TempDir()
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	out := make(map[string]struct{})
	for _, e := range entries {
		name := e.Name()
		for _, p := range recallTempPrefixes {
			if strings.HasPrefix(name, p) {
				out[name] = struct{}{}
				break
			}
		}
	}
	return out, nil
}

// TestMain wraps the acceptance suite with the b.r1z leak guard. It
// snapshots recall-* entries in os.TempDir() before and after the run and
// reports (via a non-zero exit) any that the run newly created. Parallel
// tests finish inside m.Run, so the after-snapshot sees their output too.
// It also caps the default test parallelism (capDefaultParallel,
// parallel_cap_test.go).
func TestMain(m *testing.M) {
	capDefaultParallel()
	before, beforeErr := snapshotRecallTempDirs()

	code := m.Run()

	// Only enforce the guard if we could read the temp root both times;
	// an unreadable temp root is an environment problem, not a leak, and
	// must not mask a real test failure (preserve the suite's exit code).
	if beforeErr == nil {
		after, afterErr := snapshotRecallTempDirs()
		if afterErr == nil {
			var leaked []string
			for name := range after {
				if _, existed := before[name]; !existed {
					leaked = append(leaked, name)
				}
			}
			if len(leaked) > 0 {
				// READ-ONLY report — the guard never removes these; an
				// operator/orchestrator owns reclaiming leaked scratch. Print
				// the leaked names WHENEVER there are any, regardless of the
				// suite's exit code: a failing run that also leaked scratch
				// should still surface the leak (otherwise the report is
				// suppressed exactly when things are already going wrong).
				println("b.r1z leak guard: acceptance run left new recall-* dirs in os.TempDir() (" + os.TempDir() + "):")
				for _, name := range leaked {
					println("  " + name)
				}
				println("build helpers must write to testkit.StableBuildDir (cache dir), not os.MkdirTemp under $TMPDIR")
				// Only override a passing run's exit code; never clobber an
				// already-failing code (the test failure is the priority
				// signal, and the leak is now printed above regardless).
				if code == 0 {
					code = 1
				}
			}
		}
	}

	os.Exit(code)
}
