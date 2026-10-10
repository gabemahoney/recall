package slack

// Tests: operator disallow-list file semantics + boundary consultation
// (ticket t3.o7w.ve.3m.2m).
//
// Scope: this file exercises disallow.go at the FILE-SEMANTICS and
// MEMBERSHIP level — how the on-disk file is parsed, how a boundary
// re-consultation observes an operator edit, and how concurrent
// membership reads behave under the race detector. The "excluded
// channel never reaches the fake runner" backfill-boundary case is out
// of scope here and belongs to the coordinator tests in Task 2.
//
// # No-literals discipline
//
// Fixture strings — channel IDs, file names, comment/whitespace probes —
// are declared as named constants at the top of this file, and every
// test body references them symbolically. This matches the SR-10 rule
// enforced by testkit/lint_test.go: none of these constants overlap
// with the seed-corpus deny-set (they are made-up disallow-list IDs,
// not corpus authors / channels / external IDs).

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

// ---------------------------------------------------------------------
// Fixture constants — the only place literals live in this file.
// ---------------------------------------------------------------------

const (
	// disallowFileName is the on-disk name every subtest uses inside its
	// per-test t.TempDir(). Extracted so no test body carries the string.
	disallowFileName = "disallow.txt"

	// Three distinct Slack-style channel IDs. The "C" prefix matches
	// Slack's public-channel convention so a reader recognises them.
	// Kept short and made-up so they cannot collide with any real
	// corpus/testkit ID.
	chDisA = "C0DISALLOWA"
	chDisB = "C0DISALLOWB"
	chDisC = "C0DISALLOWC"

	// A channel ID that never appears in any list — used to prove the
	// "channel absent from the list passes" (no allow-list semantics)
	// invariant.
	chAdmit = "C0ADMITTED0"

	// Whitespace and comment probes for the parser cases. The prefix on
	// spacesAroundIDLine and tabsAroundIDLine matters: leading and
	// trailing whitespace must be trimmed on both sides.
	inlineCommentMarker = " # trailing comment after id"
	standaloneComment   = "# entire line is a comment"
	blankLine           = ""
	whitespaceOnlyLine  = "   \t  "
	spacesAroundIDLine  = "   " + chDisA + "   "
	tabsAroundIDLine    = "\t" + chDisB + "\t"
)

// ---------------------------------------------------------------------
// Helpers — every test writes/edits a disallow file inside its own
// t.TempDir(), so subtests are hermetic and can run t.Parallel().
// ---------------------------------------------------------------------

// writeDisallowFile writes body to <t.TempDir()>/disallowFileName and
// returns the absolute path. Failures fatal via t so callers do not
// have to check err on setup.
func writeDisallowFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), disallowFileName)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write disallow file: %v", err)
	}
	return path
}

// missingDisallowPath returns a path inside a fresh t.TempDir() that
// deliberately does NOT exist on disk. Used by the "missing file admits
// all" case; the tempdir itself exists so any accidental read of the
// parent still surfaces as a per-file ENOENT rather than a directory
// error we do not want to distinguish from.
func missingDisallowPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), disallowFileName)
}

// joinLines glues its arguments with '\n' so subtests can assemble a
// multi-line file body without embedding raw "\n" in fixture literals.
// A trailing newline is appended so the last line is well-formed by the
// bufio.Scanner's rules — matching what any real editor would produce.
func joinLines(lines ...string) string {
	var out []byte
	for _, l := range lines {
		out = append(out, l...)
		out = append(out, '\n')
	}
	return string(out)
}

// ---------------------------------------------------------------------
// File-semantics tests.
// ---------------------------------------------------------------------

// TestDisallow_ListExcludesExactlyListedIDs verifies the primary
// membership predicate: an ID present in the file returns true from
// Contains; an ID not present returns false. Also covers the
// "channel absent from the list passes" acceptance criterion — the
// component has no allow-list semantics, so a non-listed ID is always
// admitted.
func TestDisallow_ListExcludesExactlyListedIDs(t *testing.T) {
	t.Parallel()
	path := writeDisallowFile(t, joinLines(chDisA, chDisB))

	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got, want := set.Len(), 2; got != want {
		t.Fatalf("Set.Len = %d, want %d", got, want)
	}
	if !set.Contains(chDisA) {
		t.Errorf("Contains(%q) = false, want true", chDisA)
	}
	if !set.Contains(chDisB) {
		t.Errorf("Contains(%q) = false, want true", chDisB)
	}
	// chAdmit is on no list — proves no allow-list semantics.
	if set.Contains(chAdmit) {
		t.Errorf("Contains(%q) = true, want false (no allow-list semantics)", chAdmit)
	}
	// A listed-but-different ID stays out of the disallow decision.
	if set.Contains(chDisC) {
		t.Errorf("Contains(%q) = true, want false (not in file)", chDisC)
	}
}

// TestDisallow_EmptyFileAdmitsAll — an empty file yields an empty Set
// and every channel is admitted. Ceremony-free default when the
// operator has created the file but not yet named anything in it.
func TestDisallow_EmptyFileAdmitsAll(t *testing.T) {
	t.Parallel()
	path := writeDisallowFile(t, "")

	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load empty file: %v", err)
	}
	if got := set.Len(); got != 0 {
		t.Fatalf("Set.Len = %d, want 0", got)
	}
	if set.Contains(chDisA) {
		t.Errorf("Contains(%q) = true on empty file, want false", chDisA)
	}
	if set.Contains(chAdmit) {
		t.Errorf("Contains(%q) = true on empty file, want false", chAdmit)
	}
}

// TestDisallow_MissingFileAdmitsAllNoError — a missing file is not an
// error. The correct default for a fresh deployment; forcing operators
// to touch an empty placeholder file would defeat the "text file over
// SSH" convention.
func TestDisallow_MissingFileAdmitsAllNoError(t *testing.T) {
	t.Parallel()
	path := missingDisallowPath(t)

	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load missing file returned error: %v", err)
	}
	if set == nil {
		t.Fatalf("Load missing file returned nil Set")
	}
	if got := set.Len(); got != 0 {
		t.Fatalf("Set.Len = %d, want 0", got)
	}
	if set.Contains(chDisA) {
		t.Errorf("Contains(%q) = true on missing file, want false", chDisA)
	}
}

// TestDisallow_CommentsBlanksAndDuplicatesHandled covers the parser's
// grammar rules in one go: whole-line comments, inline trailing
// comments, blank lines, whitespace-only lines, leading/trailing
// whitespace on IDs, and duplicate entries dedup to a single membership.
func TestDisallow_CommentsBlanksAndDuplicatesHandled(t *testing.T) {
	t.Parallel()
	body := joinLines(
		standaloneComment,
		blankLine,
		whitespaceOnlyLine,
		spacesAroundIDLine,         // chDisA with surrounding spaces
		chDisA+inlineCommentMarker, // duplicate of chDisA with inline comment
		tabsAroundIDLine,           // chDisB with surrounding tabs
		chDisB,                     // duplicate of chDisB, no whitespace
		standaloneComment,
	)
	path := writeDisallowFile(t, body)

	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// Two distinct IDs after dedup, whitespace trim, comment strip.
	if got, want := set.Len(), 2; got != want {
		t.Fatalf("Set.Len = %d, want %d (dedup+trim+strip)", got, want)
	}
	if !set.Contains(chDisA) {
		t.Errorf("Contains(%q) = false, want true (whitespace trim)", chDisA)
	}
	if !set.Contains(chDisB) {
		t.Errorf("Contains(%q) = false, want true (tab trim)", chDisB)
	}
	// The comment marker text must not survive parsing as its own ID.
	// A false-positive here would mean the '#'-to-EOL rule was skipped.
	if set.Contains(inlineCommentMarker) {
		t.Errorf("Contains(inline comment text) = true, want false")
	}
}

// TestDisallow_EmptyChannelIDNeverMatches — Contains("") must always
// return false, even when a poorly-behaved caller hands over the empty
// string. Guards against a silent-bug amplifier where an empty ID would
// have been treated as "on the list" if the set happened to contain a
// blank entry from an earlier parser bug.
func TestDisallow_EmptyChannelIDNeverMatches(t *testing.T) {
	t.Parallel()
	// File containing only comments/whitespace → empty set, but the
	// invariant holds regardless of file contents.
	path := writeDisallowFile(t, joinLines(standaloneComment, whitespaceOnlyLine))

	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if set.Contains("") {
		t.Errorf("Contains(\"\") = true, want false")
	}
}

// TestDisallow_NilSetSafe — Contains and Len on a nil *Set are safe and
// answer "not disallowed" / "zero". Documented in disallow.go as the
// nil-safe contract; this test pins it so a future refactor cannot
// silently reintroduce a nil-deref.
func TestDisallow_NilSetSafe(t *testing.T) {
	t.Parallel()
	var s *Set
	if s.Contains(chDisA) {
		t.Errorf("(*Set)(nil).Contains = true, want false")
	}
	if got := s.Len(); got != 0 {
		t.Errorf("(*Set)(nil).Len = %d, want 0", got)
	}
}

// ---------------------------------------------------------------------
// Boundary consultation tests.
// ---------------------------------------------------------------------

// TestDisallow_EditBetweenConsultationsTakesEffectNextCall proves the
// re-read-per-boundary policy: after an operator edit, the NEXT
// consultation observes the change. Uses DisallowSource because that is
// the seam a boundary actually consults (Snapshot re-reads on each
// call); a Set snapshot deliberately does NOT observe mid-boundary
// edits, and that is separately covered by the immutable-snapshot case.
func TestDisallow_EditBetweenConsultationsTakesEffectNextCall(t *testing.T) {
	t.Parallel()
	// v1: only chDisA is disallowed.
	path := writeDisallowFile(t, joinLines(chDisA))
	src := DisallowSource{Path: path}

	snap1, err := src.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot v1: %v", err)
	}
	if !snap1.Contains(chDisA) {
		t.Fatalf("v1 Contains(%q) = false, want true", chDisA)
	}
	if snap1.Contains(chDisB) {
		t.Fatalf("v1 Contains(%q) = true, want false", chDisB)
	}

	// Operator edits: swap chDisA out, chDisB in.
	if err := os.WriteFile(path, []byte(joinLines(chDisB)), 0o600); err != nil {
		t.Fatalf("rewrite disallow file: %v", err)
	}

	// The prior snapshot must NOT observe the edit — that is the
	// "stable view for the duration of a boundary" guarantee.
	if !snap1.Contains(chDisA) {
		t.Errorf("prior snapshot lost %q after file edit (snapshots must be immutable)", chDisA)
	}
	if snap1.Contains(chDisB) {
		t.Errorf("prior snapshot gained %q after file edit (snapshots must be immutable)", chDisB)
	}

	// The NEXT consultation observes the edit.
	snap2, err := src.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot v2: %v", err)
	}
	if snap2.Contains(chDisA) {
		t.Errorf("v2 Contains(%q) = true, want false (edited out)", chDisA)
	}
	if !snap2.Contains(chDisB) {
		t.Errorf("v2 Contains(%q) = false, want true (edited in)", chDisB)
	}
}

// TestDisallow_SourceDisallowFuncRereadsPerCall pins the E13-tail-style
// consultation model: DisallowSource.DisallowFunc re-reads the file on
// every invocation, so an operator edit takes effect on the next
// per-message call without a restart.
func TestDisallow_SourceDisallowFuncRereadsPerCall(t *testing.T) {
	t.Parallel()
	path := writeDisallowFile(t, joinLines(chDisA))
	fn := DisallowSource{Path: path}.DisallowFunc()

	if !fn(chDisA) {
		t.Fatalf("pre-edit fn(%q) = false, want true", chDisA)
	}
	if fn(chDisB) {
		t.Fatalf("pre-edit fn(%q) = true, want false", chDisB)
	}

	if err := os.WriteFile(path, []byte(joinLines(chDisB)), 0o600); err != nil {
		t.Fatalf("rewrite disallow file: %v", err)
	}

	if fn(chDisA) {
		t.Errorf("post-edit fn(%q) = true, want false", chDisA)
	}
	if !fn(chDisB) {
		t.Errorf("post-edit fn(%q) = false, want true", chDisB)
	}
}

// TestDisallow_SourceDisallowFuncMissingFileAdmits verifies the
// conservative-admit-on-read-failure contract: if the file cannot be
// read (here: never existed), the returned closure admits every
// channel. Blocking silently on a read error would create an outage
// the operator cannot diagnose from ingest logs.
func TestDisallow_SourceDisallowFuncMissingFileAdmits(t *testing.T) {
	t.Parallel()
	fn := DisallowSource{Path: missingDisallowPath(t)}.DisallowFunc()
	if fn(chDisA) {
		t.Errorf("missing-file fn(%q) = true, want false (must admit)", chDisA)
	}
	if fn(chAdmit) {
		t.Errorf("missing-file fn(%q) = true, want false (must admit)", chAdmit)
	}
}

// TestDisallow_SetDisallowFuncSatisfiesSeam pins the compile-time and
// runtime bridge between the Set snapshot and the ingester's
// DisallowFunc seam. The seam is a plain function type, so the check
// is a straight equality-of-answers test rather than an interface
// assertion.
func TestDisallow_SetDisallowFuncSatisfiesSeam(t *testing.T) {
	t.Parallel()
	set, err := Load(writeDisallowFile(t, joinLines(chDisA)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	var seam DisallowFunc = set.DisallowFunc()
	if !seam(chDisA) {
		t.Errorf("seam(%q) = false, want true", chDisA)
	}
	if seam(chAdmit) {
		t.Errorf("seam(%q) = true, want false", chAdmit)
	}
}

// ---------------------------------------------------------------------
// Concurrency — race-detector coverage.
// ---------------------------------------------------------------------

// concurrentReaders is the goroutine fan-out used by the -race
// membership test. Sized generously (many more goroutines than typical
// core counts) so the runtime actually interleaves reads on the
// underlying map — a fan-out of one or two would rarely trip a
// concurrent-map-read data race even when one existed.
const concurrentReaders = 32

// concurrentReadsPerGoroutine bounds each goroutine's work so the test
// stays fast; the race detector needs interleaving, not volume.
const concurrentReadsPerGoroutine = 200

// TestDisallow_ConcurrentMembershipReadsRaceFree exercises Contains
// from many goroutines against a shared immutable Set. Must pass
// under `go test -race ./internal/ingest/slack/`; a failure here means
// the underlying map is not actually read-only after Load.
func TestDisallow_ConcurrentMembershipReadsRaceFree(t *testing.T) {
	t.Parallel()
	path := writeDisallowFile(t, joinLines(chDisA, chDisB, chDisC))
	set, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	// Two probes per goroutine: one hit, one miss. Both are required
	// so the race detector sees reads that hit the map's hash chain
	// AND reads that walk it and fall off — the two paths that would
	// exhibit different races if the map were being mutated.
	probes := []string{chDisA, chDisB, chDisC, chAdmit}

	var wg sync.WaitGroup
	wg.Add(concurrentReaders)
	for g := 0; g < concurrentReaders; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < concurrentReadsPerGoroutine; i++ {
				// Rotate the probe so each iteration mixes hits and
				// misses. Using a modulo of the loop counter keeps the
				// test deterministic without needing rand.
				_ = set.Contains(probes[i%len(probes)])
			}
		}()
	}
	wg.Wait()

	// Post-condition: the set is unchanged by concurrent reads.
	if got, want := set.Len(), 3; got != want {
		t.Fatalf("Set.Len after concurrent reads = %d, want %d", got, want)
	}
	if !set.Contains(chDisA) || !set.Contains(chDisB) || !set.Contains(chDisC) {
		t.Errorf("Set lost a listed ID under concurrent reads")
	}
	if set.Contains(chAdmit) {
		t.Errorf("Set gained an unlisted ID under concurrent reads")
	}
}

// TestDisallow_ConcurrentSourceDisallowFuncReadsRaceFree exercises the
// re-read-per-call DisallowSource.DisallowFunc from many goroutines
// against a file that is NOT being edited. Guards the "no shared
// mutable state across goroutines" claim in disallow.go: each call
// performs its own os.Open + parse + build, so nothing should race even
// though many goroutines share a Path string.
func TestDisallow_ConcurrentSourceDisallowFuncReadsRaceFree(t *testing.T) {
	t.Parallel()
	path := writeDisallowFile(t, joinLines(chDisA, chDisB))
	fn := DisallowSource{Path: path}.DisallowFunc()

	var wg sync.WaitGroup
	wg.Add(concurrentReaders)
	for g := 0; g < concurrentReaders; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < concurrentReadsPerGoroutine; i++ {
				_ = fn(chDisA)
				_ = fn(chAdmit)
			}
		}()
	}
	wg.Wait()
}
