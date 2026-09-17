package main

// CLI `recall status` binding tests (t3.o7w.kh.33.ge).
//
// The `recall status` subcommand is pure render-over-a-shared-struct
// (SR-5.5 + SR-7.2): its RunE resolves the state dir, opens the
// one-shot availability provider via internal/serve, calls
// core.Status against that provider, and delegates the wire-shaping
// to renderStatusJSON / renderStatusTable. Every field name, every
// enum spelling, every reason string comes from the availability
// package — the binding must not recompute, rename, or reshape.
//
// This file pins that contract at the rendering seam. For each of the
// documented state combinations we synthesize an availability.Status
// (playing the role of "what a stubbed core.Status returned"), pipe
// it through the exported render functions, and assert:
//
//   - --json output round-trips into an availability.Status that is
//     reflect.DeepEqual to the input (no field is dropped, added,
//     or rewritten).
//   - human table output contains the exact state strings
//     ("operational" / "not_operational"), the reason on any down
//     path, and — during upgrade — a progress line whose counts
//     match the stubbed UpgradeProgress.
//
// Structural render-only check: this file imports internal/availability
// only for the shared types (Status, PathStatus, UpgradeProgress and
// their constants) that the wire contract requires. It imports
// neither the aggregator entry points nor the probe fan-out (nothing
// under internal/availability that names Probe*, Aggregate*, or
// StatusProvider). A future refactor that pulls those symbols into
// this test breaks the render-only invariant.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/testkit"
)

// wordRE returns a compiled regexp that matches s only as a
// whole word (\b boundaries). Used by the human-table forbid check
// so a `not_operational` substring cannot be misread as an
// `operational` match.
func wordRE(s string) *regexp.Regexp {
	return regexp.MustCompile(`\b` + regexp.QuoteMeta(s) + `\b`)
}

// statusCase names one state combination the binding must render
// faithfully. Every field of the input Status is set explicitly so
// there is no ambiguity between "field absent" and "field zero".
type statusCase struct {
	name string
	in   availability.Status
	// tableMust are substrings the human table output MUST include
	// (state words, reason strings, and — when upgrade is in
	// progress — the progress fragment). Every entry is a testkit
	// constant or a computed value derived from stubbed counts.
	tableMust []string
	// tableForbid are substrings the human table output MUST NOT
	// contain — used to prove no upgrade line appears when Upgrade
	// is nil, and no stray reason word leaks in the both-operational
	// case.
	tableForbid []string
}

// statusCases enumerates the state combinations the binding renders.
// Each Status is a synthetic input; no probe fan-out is invoked.
func statusCases() []statusCase {
	return []statusCase{
		{
			name: "both_operational",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
			},
			tableForbid: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
				availability.ReasonEmbedderDown,
				availability.ReasonChunkerDown,
				availability.ReasonTailDown,
				availability.ReasonUpgradeInProgress,
			},
		},
		{
			name: "query_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateOperational},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
			},
		},
		{
			name: "ingest_down_chunker",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateOperational},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonChunkerDown},
			},
			tableMust: []string{
				testkit.StatusStateOperational,
				testkit.StatusStateNotOperational,
				availability.ReasonChunkerDown,
			},
		},
		{
			name: "both_down_database",
			in: availability.Status{
				Query:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
				Ingest: availability.PathStatus{State: availability.StateNotOperational, Reason: availability.ReasonDatabaseUnavailable},
			},
			tableMust: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonDatabaseUnavailable,
			},
			tableForbid: []string{
				testkit.StatusStateOperational,
			},
		},
		{
			name: "upgrade_in_progress_with_counts",
			in: func() availability.Status {
				p := availability.UpgradeProgress{InProgress: true, Done: 4, Total: 7}
				r := availability.FormatUpgradeReason(p)
				return availability.Status{
					Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: r},
					Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: r},
					Upgrade: &p,
				}
			}(),
			tableMust: []string{
				testkit.StatusStateNotOperational,
				availability.ReasonUpgradeInProgress,
				// The renderer writes "upgrade: re-embedded X of Y"
				// on the trailing line. Both counts must appear so a
				// silent zeroing (fmt string swap) trips the test.
				"re-embedded 4 of 7",
			},
		},
	}
}

// TestStatusCLI_JSONRoundTripsInput proves --json is a verbatim
// re-serialization of the input Status: for every state combination
// the emitted bytes decode back into a Status that is DeepEqual to
// the input. If the binding silently renamed a field, dropped a key,
// or transformed a value, this test would surface it as a mismatch.
func TestStatusCLI_JSONRoundTripsInput(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var got availability.Status
			if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
				t.Fatalf("decode --json output: %v\n--- output ---\n%s", err, buf.String())
			}
			if !reflect.DeepEqual(got, tc.in) {
				t.Fatalf("--json did not round-trip stubbed Status\nwant: %+v\n got: %+v\nraw: %s",
					tc.in, got, buf.String())
			}
		})
	}
}

// TestStatusCLI_JSONWireKeysMatchTestkit pins the field-name contract
// from the CLI side using the testkit constants. Decoding into a
// map[string]any and asserting the key set (per Status.Upgrade nil /
// non-nil) removes any risk that a future struct-tag typo silently
// passes reflect.DeepEqual against the same-typo input.
func TestStatusCLI_JSONWireKeysMatchTestkit(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusJSON(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusJSON: %v", err)
			}
			var m map[string]any
			if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
				t.Fatalf("decode --json into map: %v", err)
			}
			wantKeys := testkit.StatusTopLevelKeysNoUpgrade
			if tc.in.Upgrade != nil {
				wantKeys = testkit.StatusTopLevelKeysWithUpgrade
			}
			for _, k := range wantKeys {
				if _, ok := m[k]; !ok {
					t.Fatalf("--json missing top-level key %q; got %v", k, keysOf(m))
				}
			}
			if tc.in.Upgrade == nil {
				if _, ok := m[testkit.StatusFieldUpgrade]; ok {
					t.Fatalf("nil Status.Upgrade must elide %q from --json output; got %v",
						testkit.StatusFieldUpgrade, keysOf(m))
				}
			}
		})
	}
}

// TestStatusCLI_HumanTableContainsStateAndReasons pins the human table
// mode. For every case: the state words listed in tableMust appear at
// least once, the reason for every down path appears verbatim, and
// forbidden substrings (state words / reasons that should not apply)
// are absent. Progress-line rendering during upgrade is checked here
// too — "re-embedded X of Y" with counts drawn from the stub.
func TestStatusCLI_HumanTableContainsStateAndReasons(t *testing.T) {
	for _, tc := range statusCases() {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := renderStatusTable(&buf, tc.in); err != nil {
				t.Fatalf("renderStatusTable: %v", err)
			}
			out := buf.String()
			for _, need := range tc.tableMust {
				if !strings.Contains(out, need) {
					t.Fatalf("table output missing %q\n--- output ---\n%s", need, out)
				}
			}
			for _, forbid := range tc.tableForbid {
				if wordRE(forbid).MatchString(out) {
					t.Fatalf("table output contains forbidden word %q\n--- output ---\n%s", forbid, out)
				}
			}
			// Additional invariants derived directly from the input struct:
			// the reason for each down path must appear in the table.
			for _, side := range []struct {
				label string
				p     availability.PathStatus
			}{
				{testkit.StatusFieldQuery, tc.in.Query},
				{testkit.StatusFieldIngest, tc.in.Ingest},
			} {
				if side.p.State == availability.StateNotOperational {
					if side.p.Reason == "" {
						t.Fatalf("test case built a not-operational path with empty reason: %s", side.label)
					}
					if !strings.Contains(out, side.p.Reason) {
						t.Fatalf("table output missing reason %q for %s path\n--- output ---\n%s",
							side.p.Reason, side.label, out)
					}
				}
			}
			// Row labels — the render lists exactly one row per path.
			for _, row := range []string{testkit.StatusFieldQuery, testkit.StatusFieldIngest} {
				if !strings.Contains(out, row) {
					t.Fatalf("table output missing %q row label\n--- output ---\n%s", row, out)
				}
			}
			// Upgrade line: present iff Upgrade is in progress, and the
			// counts must be rendered when Total > 0.
			if tc.in.Upgrade != nil && tc.in.Upgrade.InProgress {
				want := fmt.Sprintf("re-embedded %d of %d", tc.in.Upgrade.Done, tc.in.Upgrade.Total)
				if !strings.Contains(out, want) {
					t.Fatalf("upgrade progress line missing %q\n--- output ---\n%s", want, out)
				}
			} else {
				if strings.Contains(out, "upgrade:") {
					t.Fatalf("no-upgrade Status must not emit an upgrade line\n--- output ---\n%s", out)
				}
			}
		})
	}
}

// TestStatusCLI_HumanTableEmptyReasonRendersDash proves the operator
// affordance: an operational path's empty Reason renders as "-" so
// columns stay aligned. The JSON path never emits that substitute —
// the round-trip test above is the JSON-side counterpart.
func TestStatusCLI_HumanTableEmptyReasonRendersDash(t *testing.T) {
	s := availability.Status{
		Query:  availability.PathStatus{State: availability.StateOperational},
		Ingest: availability.PathStatus{State: availability.StateOperational},
	}
	var buf bytes.Buffer
	if err := renderStatusTable(&buf, s); err != nil {
		t.Fatalf("renderStatusTable: %v", err)
	}
	out := buf.String()
	// A "-" placeholder must appear in the reason column at least
	// twice (one per path) — a future codec change that starts
	// emitting an empty column would break the alignment contract.
	if strings.Count(out, "-") < 2 {
		t.Fatalf("empty reasons must render as \"-\"; got:\n%s", out)
	}
}

// TestStatusCLI_UpgradeTotalZeroOmitsCounts covers the E15 "not yet
// counted" branch: Upgrade.InProgress=true with Total=0. The
// renderer must NOT print "re-embedded 0 of 0" — it uses the bare
// "upgrade: in progress" wording so an operator does not read a
// misleading zero-of-zero line.
func TestStatusCLI_UpgradeTotalZeroOmitsCounts(t *testing.T) {
	p := availability.UpgradeProgress{InProgress: true, Done: 0, Total: 0}
	s := availability.Status{
		Query:   availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(p)},
		Ingest:  availability.PathStatus{State: availability.StateNotOperational, Reason: availability.FormatUpgradeReason(p)},
		Upgrade: &p,
	}
	var buf bytes.Buffer
	if err := renderStatusTable(&buf, s); err != nil {
		t.Fatalf("renderStatusTable: %v", err)
	}
	out := buf.String()
	if strings.Contains(out, "re-embedded 0 of 0") {
		t.Fatalf("Total=0 must NOT render zero-of-zero counts:\n%s", out)
	}
	if !strings.Contains(out, "upgrade: in progress") {
		t.Fatalf("Total=0 upgrade must render the bare progress line:\n%s", out)
	}
}

// keysOf returns the sorted key list of a map, for readable failure
// messages when the expected key set does not match.
func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
