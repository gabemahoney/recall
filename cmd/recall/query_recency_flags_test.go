package main

// CLI-surface --half-life-days validation tests (t3.o7w.8b.og.dt,
// SR-5.3). Drives `recall query` in-process via Execute, asserting:
//
//   - Every invalid numeric class (0, negative, ±Inf, NaN) is rejected
//     with a non-zero exit whose stderr NAMES the flag AND echoes the
//     offending value so the operator sees which class tripped the
//     guard — never a silent coercion to disabled.
//   - Non-numeric input is rejected by cobra's Float64 parser and
//     still names the flag (the guard doesn't fire; the parse does).
//   - Rejection happens BEFORE any DB access. Asserted by passing a
//     bogus --state-dir path: a "reached the store" bug would surface
//     as a state-dir error rather than the --half-life-days error the
//     assertion looks for (same pattern as query_pagination_test.go's
//     TestQueryPagination_MaxTotalRejected_P).
//   - --cursor + --half-life-days is rejected as a fresh-query
//     parameter conflict, naming both flags.
//
// Suffix R keeps helpers distinct from B / L / M / P / S in this
// package (per file-level suffix convention).

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// halfLifeFlag is the flag name under test. Kept as a const so the
// assertion loop reads "must name halfLifeFlag" rather than the literal.
const halfLifeFlag = "--half-life-days"

// cursorFlag is the exclusivity partner in the conflict case.
const cursorFlag = "--cursor"

// runR is the file-local Execute wrapper (suffix per convention).
func runR(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return run(t, args...)
}

// TestQueryFlags_HalfLifeInvalidRejected_R covers every invalid input
// class SR-5.3 pins as rejected-at-surface. A bogus state-dir path is
// passed so the pre-DB-access invariant is observable: if the CLI ever
// reached the store, the error would be about the missing state dir
// rather than the flag, and the assertion here would fail loudly.
func TestQueryFlags_HalfLifeInvalidRejected_R(t *testing.T) {
	cases := []struct {
		name string
		val  string
		// wantValueEcho is a substring of `val` the CLI must echo in
		// stderr so the operator identifies the offending value. For
		// non-numeric inputs cobra echoes the raw string; for our
		// guard's outputs the numeric rendering ("0", "-1", "+Inf",
		// "-Inf", "NaN") must appear.
		wantValueEcho string
	}{
		{name: "zero rejected (disabled sentinel must be omission, not =0)", val: "0", wantValueEcho: "0"},
		{name: "negative integer", val: "-1", wantValueEcho: "-1"},
		{name: "negative fractional", val: "-0.001", wantValueEcho: "-0.001"},
		{name: "positive infinity", val: "+Inf", wantValueEcho: "Inf"},
		{name: "negative infinity", val: "-Inf", wantValueEcho: "Inf"},
		{name: "NaN", val: "NaN", wantValueEcho: "NaN"},
		{name: "non-numeric garbage", val: "not-a-number", wantValueEcho: "not-a-number"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			// Pre-DB-access probe: this path does not exist, so a
			// "reached the store" regression would surface as a
			// state-dir error rather than the --half-life-days error.
			bogus := filepath.Join(t.TempDir(), "nonexistent")
			code, stdout, stderr := runR(t,
				"--state-dir", bogus,
				"query",
				halfLifeFlag, tc.val,
			)
			if code == 0 {
				t.Fatalf("%s %q must exit non-zero (silent coercion would ship a mis-configured query)",
					halfLifeFlag, tc.val)
			}
			if !strings.Contains(stderr, halfLifeFlag) {
				t.Fatalf("stderr must name %s so the operator knows which flag failed; got stderr=%q",
					halfLifeFlag, stderr)
			}
			if !strings.Contains(stderr, tc.wantValueEcho) {
				t.Fatalf("stderr must echo offending value substring %q; got stderr=%q",
					tc.wantValueEcho, stderr)
			}
			// No results envelope on rejection.
			if strings.Contains(stdout, "results") {
				t.Fatalf("stdout must be empty on surface rejection; got stdout=%q", stdout)
			}
		})
	}
}

// TestQueryFlags_HalfLifeValidAccepted_R is the positive control that
// pins the guard's fractional/positive-finite acceptance surface: a
// half-day (0.5) and integer half-life reach core cleanly on a valid
// state dir (empty store → exit 0). Without this control, a regression
// that rejected EVERY input would silently pass the negative table
// above.
func TestQueryFlags_HalfLifeValidAccepted_R(t *testing.T) {
	for _, val := range []string{"0.5", "1", "30"} {
		val := val
		t.Run(val, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runR(t,
				"--state-dir", stateDir,
				"query",
				halfLifeFlag, val,
			)
			if code != 0 {
				t.Fatalf("%s %s must exit 0 on empty store; got %d. stderr=%q",
					halfLifeFlag, val, code, stderr)
			}
		})
	}
}

// TestQueryFlags_HalfLifeCursorConflict_R pins SR-5.4 exclusivity: a
// fresh --half-life-days alongside --cursor is a fresh-query parameter
// conflict — the CLI must name BOTH flags so the operator knows which
// to drop. A valid cursor is minted at test time (same pattern as
// query_pagination_test.go's mintCursorP) so a codec drift doesn't
// invalidate a hardcoded token.
func TestQueryFlags_HalfLifeCursorConflict_R(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	validCursor := mintCursorP(t, h.StateDir)

	code, _, stderr := runR(t,
		"--state-dir", h.StateDir,
		"query",
		cursorFlag, validCursor,
		halfLifeFlag, "7",
	)
	if code == 0 {
		t.Fatalf("%s + %s must exit non-zero (silent success would ship a mixed request)",
			cursorFlag, halfLifeFlag)
	}
	if !strings.Contains(stderr, cursorFlag) {
		t.Fatalf("stderr must name %s as the exclusivity source; got %q", cursorFlag, stderr)
	}
	if !strings.Contains(stderr, halfLifeFlag) {
		t.Fatalf("stderr must name %s as the offending fresh-query parameter; got %q",
			halfLifeFlag, stderr)
	}
}
