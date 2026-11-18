package main

// CLI-surface pagination validation tests. Drives
// `recall query` in-process via Execute, asserting:
// Read-only WAL cases also cover ordered paging and dropped log diagnostics.
//
//   - --cursor exclusivity: every fresh-query parameter that
//     exists today (positional text, --mode, --source, --scope,
//     --after, --before, --author, --filter, --k, --max-total)
//     combined with --cursor must yield a non-zero exit whose stderr
//     names the offending parameter. No combination silently succeeds.
//   - --max-total <=0 or past math.MaxInt64, and explicit --k 0 / --k
//     above core.MaxK, rejected BEFORE any DB access (a bogus state-dir
//     path is used so a "reached the store" bug would surface as a
//     state-dir error, not a k/max-total error).
//   - Malformed cursor → re-issue error, non-zero exit.
//   - k absent → default core.DefaultK observable in page size.
//   - Golden-path pagination: multi-page fresh query emits
//     has_more:true + cursor; resume yields the next page with no
//     overlap; the final page omits the cursor key ENTIRELY (assert
//     ABSENCE in the JSON, not empty string).
//
// Suffix P keeps helpers distinct from the existing B / L / M / S
// suffixes in this package.

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// Read-only pagination covers both WAL replay and best-effort log capture.
func TestQueryPagination_ReadOnlyWAL(t *testing.T) {
	for _, capture := range []string{"on", "off"} {
		t.Run(capture, func(t *testing.T) {
			testkit.SkipIfRoot(t)
			isolate(t)
			if capture == "off" {
				t.Setenv(config.QueryLogEnvVar, "off")
			}
			h := testkit.Load(t, testkit.Options{Channels: []string{}})
			fresh := []string{"--state-dir", h.StateDir, "query", "--mode", "browse", "--scope", testkit.ReadOnlyWALScope, "--k", "2", "--json"}
			var originCursor, originID string
			wantIDs := testkit.PrepareReadOnlyWAL(t, h, false, func() {
				code, out, diag := run(t, fresh...)
				if code != 0 || diag != "" {
					t.Fatalf("writable origin: exit=%d stderr=%q", code, diag)
				}
				originCursor = readOnlyPage(t, out).Cursor
				originID, _ = queryPageRequestID(t, out)
				if originCursor == "" || !testkit.WellFormedRequestID(originID) {
					t.Fatal("writable origin did not produce a cursor and request ID")
				}
			})
			before := testkit.SnapshotDir(t, h.StateDir)
			t.Cleanup(func() {
				if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
					t.Errorf("read-only query changed state: %v", diff)
				}
			})
			lastPage := func(t *testing.T, cursor, id, wantDiag string) {
				t.Helper()
				code, out, diag := run(t, "--state-dir", h.StateDir, "query", "--cursor", cursor, "--json")
				if code != 0 {
					t.Fatalf("read-only continuation: exit=%d stderr=%q", code, diag)
				}
				last := readOnlyPage(t, out)
				if last.HasMore || last.Cursor != "" || !slices.Equal(last.IDs, wantIDs[2:]) {
					t.Errorf("continuation=%+v; want IDs=%v and no cursor", last, wantIDs[2:])
				}
				if got, _ := queryPageRequestID(t, out); got != id {
					t.Errorf("continuation request_id=%q; want %q", got, id)
				}
				if diag != wantDiag {
					t.Errorf("continuation stderr=%q; want %q", diag, wantDiag)
				}
			}
			t.Run("fresh chain", func(t *testing.T) {
				code, out, diag := run(t, fresh...)
				if code != 0 {
					t.Fatalf("read-only fresh query: exit=%d stderr=%q", code, diag)
				}
				page := readOnlyPage(t, out)
				id, present := queryPageRequestID(t, out)
				if !present || !testkit.WellFormedRequestID(id) {
					t.Fatalf("fresh request_id invalid: %q", id)
				}
				wantDiag := ""
				if capture == "on" {
					wantDiag = fmt.Sprintf("recall query-log: insert failed for request_id %s: state directory is read-only\n", id)
				}
				if diag != wantDiag {
					t.Errorf("fresh stderr=%q; want %q", diag, wantDiag)
				}
				if !page.HasMore || page.Cursor == "" || !slices.Equal(page.IDs, wantIDs[:2]) {
					t.Fatalf("fresh page=%+v; want IDs=%v and cursor", page, wantIDs[:2])
				}
				// The missing origin row retains the existing silent rule.
				lastPage(t, page.Cursor, id, "")
			})
			t.Run("persisted origin", func(t *testing.T) {
				wantDiag := ""
				if capture == "on" {
					wantDiag = fmt.Sprintf("recall query-log: append failed for request_id %s: state directory is read-only\n", originID)
				}
				lastPage(t, originCursor, originID, wantDiag)
			})
		})
	}
}

func readOnlyPage(t *testing.T, out string) (page struct {
	IDs     []int64
	HasMore bool
	Cursor  string
}) {
	t.Helper()
	var wire struct {
		HasMore bool   `json:"has_more"`
		Cursor  string `json:"cursor"`
	}
	if err := json.Unmarshal([]byte(out), &wire); err != nil {
		t.Fatal(err)
	}
	page.HasMore, page.Cursor = wire.HasMore, wire.Cursor
	for _, env := range unmarshalQueryPage(t, out) {
		page.IDs = append(page.IDs, itemIDFromEnvelopeP(env))
	}
	return page
}

func TestQueryPagination_ReadOnlyMissingSHM(t *testing.T) {
	testkit.SkipIfRoot(t)
	isolate(t)
	h := testkit.Load(t, testkit.Options{Channels: []string{}})
	testkit.PrepareReadOnlyWAL(t, h, true, nil)
	before := testkit.SnapshotDir(t, h.StateDir)
	code, out, diag := run(t, "--state-dir", h.StateDir, "query", "--mode", "browse", "--json")
	wantReason := "recall.db-wal and recall.db-shm must already exist"
	if code != 1 || out != "" || !strings.Contains(diag, "read-only state directory") || !strings.Contains(diag, fmt.Sprintf("%q", h.StateDir)) || !strings.Contains(diag, wantReason) {
		t.Errorf("missing-shm query: exit=%d stdout=%q stderr=%q; want exit=1 stdout empty and read-only refusal naming %q with %q", code, out, diag, h.StateDir, wantReason)
	}
	if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
		t.Errorf("missing-shm query changed state: %v", diff)
	}
}

// A writable directory must not hide a database that cannot accept writes.
func TestQueryPagination_ReadOnlyDatabase(t *testing.T) {
	testkit.SkipIfRoot(t)
	isolate(t)
	h := testkit.Load(t, testkit.Options{Channels: []string{}})
	wantIDs := testkit.PrepareReadOnlyWAL(t, h, false, nil,
		testkit.ReadOnlyStateOptions{WritableDirectory: true})
	before := testkit.SnapshotDir(t, h.StateDir)
	code, out, diag := run(t, "--state-dir", h.StateDir, "query", "--mode", "browse", "--scope", testkit.ReadOnlyWALScope, "--json")
	if code != 0 {
		t.Errorf("read-only database query: exit=%d stderr=%q; want exit=0", code, diag)
	} else {
		page := readOnlyPage(t, out)
		if !slices.Equal(page.IDs, wantIDs) || page.HasMore || page.Cursor != "" {
			t.Errorf("read-only database page=%+v; want IDs=%v and no cursor", page, wantIDs)
		}
		id, present := queryPageRequestID(t, out)
		if !present || !testkit.WellFormedRequestID(id) {
			t.Errorf("read-only database request_id invalid: %q", id)
		}
		if want := fmt.Sprintf("recall query-log: insert failed for request_id %s: state directory is read-only\n", id); diag != want {
			t.Errorf("read-only database stderr=%q; want %q", diag, want)
		}
	}
	if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
		t.Errorf("database-only read changed state: %v", diff)
	}
}

func TestQueryPagination_ReadOnlySemantic(t *testing.T) {
	testkit.SkipIfRoot(t)
	isolate(t)
	h := loadFakeDrainedForCLI(t)
	args := []string{"--state-dir", h.StateDir, "query", testkit.ConceptQueryCostSurprise, "--json"}
	var wantIDs []int64
	testkit.PrepareReadOnlyWAL(t, h, false, func() {
		code, out, diag := run(t, args...)
		if code != 0 || diag != "" {
			t.Fatalf("writable semantic query: exit=%d stderr=%q", code, diag)
		}
		wantIDs = readOnlyPage(t, out).IDs
		if len(wantIDs) == 0 {
			t.Fatal("writable semantic query returned no results")
		}
	})
	before := testkit.SnapshotDir(t, h.StateDir)
	code, out, diag := run(t, args...)
	if code != 0 {
		t.Fatalf("read-only semantic query: exit=%d stderr=%q", code, diag)
	}
	if got := readOnlyPage(t, out).IDs; !slices.Equal(got, wantIDs) {
		t.Errorf("semantic IDs=%v; want %v", got, wantIDs)
	}
	id, _ := queryPageRequestID(t, out)
	if want := fmt.Sprintf("recall query-log: insert failed for request_id %s: state directory is read-only\n", id); diag != want {
		t.Errorf("semantic stderr=%q; want %q", diag, want)
	}
	if diff := before.Diff(testkit.SnapshotDir(t, h.StateDir)); len(diff) != 0 {
		t.Errorf("semantic query changed state: %v", diff)
	}
}

// runP drives Execute in-process. Wrapper exists only to keep the
// helper names in this file suffixed P per package convention.
func runP(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return run(t, args...)
}

// mintCursorP produces a valid cursor by running a fresh multi-page
// query and extracting the page-1 cursor. Every --cursor exclusivity
// case reuses this to distinguish "rejected because of the conflict"
// from "rejected because the cursor itself was malformed" — a shared
// bad-cursor value would confound the two failure modes.
func mintCursorP(t *testing.T, stateDir string) string {
	t.Helper()
	code, stdout, stderr := runP(t,
		"--state-dir", stateDir,
		"query",
		"--source", string(testkit.SourceSlackfake),
		"--scope", testkit.ChannelSecTriageRing,
		"--k", "4",
		"--json",
	)
	if code != 0 {
		t.Fatalf("mintCursorP: exit %d. stderr=%q", code, stderr)
	}
	var page struct {
		Results []map[string]any `json:"results"`
		HasMore bool             `json:"has_more"`
		Cursor  *string          `json:"cursor,omitempty"`
	}
	if err := json.Unmarshal([]byte(stdout), &page); err != nil {
		t.Fatalf("mintCursorP: parse: %v (%q)", err, stdout)
	}
	if !page.HasMore || page.Cursor == nil {
		t.Fatalf("mintCursorP: page 1 must have has_more:true + cursor; got has_more=%v cursor=%v",
			page.HasMore, page.Cursor)
	}
	return *page.Cursor
}

// TestQueryPagination_CursorExclusivity_P pins --cursor
// exclusivity for every fresh-query parameter that exists TODAY. Every
// case must exit non-zero AND stderr must name the offending
// parameter. The positive-cursor value is minted at test time so a
// codec change (new version byte, new payload field) doesn't invalidate
// a hardcoded token here.
func TestQueryPagination_CursorExclusivity_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	validCursor := mintCursorP(t, h.StateDir)

	cases := []struct {
		name      string
		extraArgs []string
		wantInErr string // substring the CLI must name in stderr
	}{
		{
			name:      "positional text",
			extraArgs: []string{"some query text"},
			wantInErr: "[text]",
		},
		{
			name:      "--mode",
			extraArgs: []string{"--mode", "lexical"},
			wantInErr: "--mode",
		},
		{
			name:      "--source",
			extraArgs: []string{"--source", string(testkit.SourceSlackfake)},
			wantInErr: "--source",
		},
		{
			name:      "--scope",
			extraArgs: []string{"--scope", testkit.ChannelSecTriageRing},
			wantInErr: "--scope",
		},
		{
			name:      "--after",
			extraArgs: []string{"--after", testkit.TimestampBeforeAll},
			wantInErr: "--after",
		},
		{
			name:      "--before",
			extraArgs: []string{"--before", testkit.TimestampAfterAll},
			wantInErr: "--before",
		},
		{
			name:      "--author",
			extraArgs: []string{"--author", testkit.AuthorMiraOkafor},
			wantInErr: "--author",
		},
		{
			name:      "--filter",
			extraArgs: []string{"--filter", "k1=v1"},
			wantInErr: "--filter",
		},
		{
			name:      "--k",
			extraArgs: []string{"--k", "5"},
			wantInErr: "--k",
		},
		{
			name:      "--max-total",
			extraArgs: []string{"--max-total", "50"},
			wantInErr: "--max-total",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--state-dir", h.StateDir, "query", "--cursor", validCursor}
			args = append(args, tc.extraArgs...)
			code, _, stderr := runP(t, args...)
			if code == 0 {
				t.Fatalf("--cursor + %s must exit non-zero (silent success would ship a mixed request)",
					tc.name)
			}
			if !strings.Contains(stderr, tc.wantInErr) {
				t.Fatalf("stderr must name %q; got %q", tc.wantInErr, stderr)
			}
			if !strings.Contains(stderr, "--cursor") {
				t.Fatalf("stderr must name --cursor as the exclusivity source; got %q", stderr)
			}
		})
	}
}

// TestQueryPagination_MaxTotalRejected_P pins that --max-total 0 and
// negative values are rejected BEFORE the store is opened. A bogus
// state-dir path is passed so a "reached the store" bug would surface
// as a state-dir error rather than a max-total error — the assertion
// on --max-total in stderr wouldn't fire. The value one past
// math.MaxInt64 cannot be represented, so flag parsing rejects
// it as out of range rather than clamping it.
func TestQueryPagination_MaxTotalRejected_P(t *testing.T) {
	isolate(t)
	for _, tc := range []struct{ val, wantInErr string }{
		{"0", "--max-total"},
		{"-1", "--max-total"},
		{"-100", "--max-total"},
		{"9223372036854775808", "out of range"},
	} {
		tc := tc
		t.Run("--max-total="+tc.val, func(t *testing.T) {
			bogus := filepath.Join(t.TempDir(), "nonexistent")
			code, _, stderr := runP(t,
				"--state-dir", bogus,
				"query",
				"--max-total", tc.val,
			)
			if code == 0 {
				t.Fatalf("--max-total %s must exit non-zero", tc.val)
			}
			if !strings.Contains(stderr, "--max-total") || !strings.Contains(stderr, tc.wantInErr) {
				t.Fatalf("stderr must name --max-total and contain %q; got %q", tc.wantInErr, stderr)
			}
		})
	}
}

// TestQueryPagination_ExplicitKZeroRejected_P pins that --k 0
// (KHasValue=true, K=0) is rejected. Distinct from the "k absent"
// case which defaults to DefaultK — the explicit zero must NOT
// silently default; the operator asked for 0 and the CLI refuses.
func TestQueryPagination_ExplicitKZeroRejected_P(t *testing.T) {
	isolate(t)
	bogus := filepath.Join(t.TempDir(), "nonexistent")
	code, _, stderr := runP(t,
		"--state-dir", bogus,
		"query",
		"--k", "0",
	)
	if code == 0 {
		t.Fatalf("--k 0 must exit non-zero (explicit zero must not silently default)")
	}
	if !strings.Contains(stderr, "--k") {
		t.Fatalf("stderr must name --k; got %q", stderr)
	}
}

// TestQueryPagination_KOverMaxRejected_P pins that --k above core.MaxK
// (=1000) is rejected before any DB access. Complements the k=MaxK+1
// case in query_flags_test.go by verifying the bogus-state-dir preflight
// path (i.e., the store is never touched).
func TestQueryPagination_KOverMaxRejected_P(t *testing.T) {
	isolate(t)
	bogus := filepath.Join(t.TempDir(), "nonexistent")
	code, _, stderr := runP(t,
		"--state-dir", bogus,
		"query",
		"--k", strconv.Itoa(core.MaxK+1),
	)
	if code == 0 {
		t.Fatalf("--k %d (> MaxK) must exit non-zero", core.MaxK+1)
	}
	if !strings.Contains(stderr, "--k") {
		t.Fatalf("stderr must name --k; got %q", stderr)
	}
}

// TestQueryPagination_MalformedCursorRejected_P pins that a malformed
// resume token (a garbage string, not base64-URL, rejected in the
// codec's decode step) exits non-zero with stderr exactly
// "recall: --cursor: " plus the codec's reason: the flag names the
// parameter once, so an operator knows which flag to fix. Only the
// garbage-string shape is tested here.
func TestQueryPagination_MalformedCursorRejected_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	const token = "not-a-valid-base64url-cursor-token!!!"
	code, _, stderr := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", token,
	)
	if code == 0 {
		t.Fatalf("malformed --cursor must exit non-zero")
	}
	// The flag names the parameter once, replacing the codec's own
	// "cursor: " word rather than stacking on it.
	_, derr := core.DecodeCursor(token)
	if derr == nil {
		t.Fatalf("premise: the codec accepted the cursor")
	}
	reason, ok := strings.CutPrefix(derr.Error(), "cursor: ")
	if !ok {
		t.Fatalf("codec message %q lacks the %q prefix", derr.Error(), "cursor: ")
	}
	if want := "recall: --cursor: " + reason + "\n"; stderr != want {
		t.Fatalf("stderr %q; want %q", stderr, want)
	}
}

// TestQueryPagination_KAbsentDefaultsToDefaultK_P is the observable form
// of "k defaults to core.DefaultK=25": a fresh query with no --k against a
// scope containing > DefaultK items must return exactly DefaultK results
// (and has_more: true since more remain under the DefaultMaxTotal quota).
// eng-infra (15 items) is now BELOW DefaultK, so it can no longer show the
// cap; the opt-in bulk channel (110 items) is used instead so the default
// truncation stays observable.
func TestQueryPagination_KAbsentDefaultsToDefaultK_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})

	code, stdout, stderr := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--json",
	)
	if code != 0 {
		t.Fatalf("default-k query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != core.DefaultK {
		t.Fatalf("default --k page size = %d, want %d (DefaultK)", len(envs), core.DefaultK)
	}
}

// TestQueryPagination_GoldenPathTwoPageWalk_P is the end-to-end
// pin at the CLI surface. Same corpus/query as the testkit
// pagination entry (scope=target scope, k=4, 7 items), driven
// through the CLI JSON path:
//
//  1. Page 1 has 4 results, has_more:true, a cursor key present in
//     the JSON.
//  2. Resume via that cursor returns 3 results, has_more:false, and
//     the JSON output MUST omit the "cursor" key entirely (assert
//     key ABSENCE via a raw-map inspection, not the decoded pointer
//     — a present-but-empty string would decode to a non-nil pointer
//     but fail this stronger check).
//  3. Union of page 1 ∪ page 2 = 7 unique item IDs, no overlap.
func TestQueryPagination_GoldenPathTwoPageWalk_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// Page 1.
	code1, out1, err1 := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--source", string(testkit.SourceSlackfake),
		"--scope", testkit.ChannelSecTriageRing,
		"--k", "4",
		"--json",
	)
	if code1 != 0 {
		t.Fatalf("page 1: exit %d. stderr=%q", code1, err1)
	}
	var page1 struct {
		Results []map[string]any `json:"results"`
		HasMore bool             `json:"has_more"`
		Cursor  *string          `json:"cursor,omitempty"`
	}
	if err := json.Unmarshal([]byte(out1), &page1); err != nil {
		t.Fatalf("page 1 parse: %v (%q)", err, out1)
	}
	if len(page1.Results) != 4 {
		t.Fatalf("page 1 result count = %d, want 4", len(page1.Results))
	}
	if !page1.HasMore {
		t.Fatalf("page 1 has_more = false, want true (7 items > k=4)")
	}
	if page1.Cursor == nil {
		t.Fatalf("page 1 cursor missing; a non-final page must issue a resume token")
	}
	// Raw-key check: on a non-final page, the JSON MUST contain the
	// "cursor" key. Complements the typed decode above.
	if !strings.Contains(out1, `"cursor"`) {
		t.Fatalf("page 1 JSON must contain \"cursor\" key; got %q", out1)
	}

	// Page 2 (resume).
	code2, out2, err2 := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", *page1.Cursor,
		"--json",
	)
	if code2 != 0 {
		t.Fatalf("page 2: exit %d. stderr=%q", code2, err2)
	}
	var page2 struct {
		Results []map[string]any `json:"results"`
		HasMore bool             `json:"has_more"`
		Cursor  *string          `json:"cursor,omitempty"`
	}
	if err := json.Unmarshal([]byte(out2), &page2); err != nil {
		t.Fatalf("page 2 parse: %v (%q)", err, out2)
	}
	if len(page2.Results) != 3 {
		t.Fatalf("page 2 result count = %d, want 3 (7 - 4)", len(page2.Results))
	}
	if page2.HasMore {
		t.Fatalf("page 2 has_more = true, want false (final page)")
	}
	if page2.Cursor != nil {
		t.Fatalf("page 2 cursor = %q, want nil (final page must omit cursor)", *page2.Cursor)
	}

	// KEY ABSENCE (not empty string) — the design pin. Round-trip
	// the JSON through a generic map so we can inspect the top-level
	// keys directly; a present-but-null or present-but-empty cursor
	// key would decode to a nil pointer above but fail this check.
	var raw map[string]any
	if err := json.Unmarshal([]byte(out2), &raw); err != nil {
		t.Fatalf("page 2 raw parse: %v", err)
	}
	if _, present := raw["cursor"]; present {
		t.Fatalf("page 2 JSON must OMIT the \"cursor\" key entirely (design pin: cursor field ABSENT on final page); got %q", out2)
	}

	// No overlap + union set equals the target-scope channel corpus.
	extractIDs := func(envs []map[string]any) map[int64]bool {
		out := make(map[int64]bool, len(envs))
		for _, e := range envs {
			out[itemIDFromEnvelopeP(e)] = true
		}
		return out
	}
	p1IDs := extractIDs(page1.Results)
	p2IDs := extractIDs(page2.Results)
	if len(p1IDs) != len(page1.Results) {
		t.Fatalf("page 1 has intra-page duplicate item IDs (%d unique of %d)", len(p1IDs), len(page1.Results))
	}
	if len(p2IDs) != len(page2.Results) {
		t.Fatalf("page 2 has intra-page duplicate item IDs (%d unique of %d)", len(p2IDs), len(page2.Results))
	}
	var overlaps []int64
	for id := range p2IDs {
		if p1IDs[id] {
			overlaps = append(overlaps, id)
		}
	}
	if len(overlaps) > 0 {
		t.Fatalf("pages overlap on item IDs %v; the contract forbids double-delivery", overlaps)
	}

	// Expected union = every target-scope item. Resolved through
	// the handle so a corpus edit updates this test automatically.
	wantIDs := map[int64]string{}
	for _, extID := range []string{
		testkit.ItemSecPhishReport, testkit.ItemSecAuditScope,
		testkit.ItemSecTokenRotate, testkit.ItemSecVulnReport,
		testkit.ItemSecCredPurge, testkit.ItemSecTeamRetro,
		testkit.ItemSecTeamLunch,
	} {
		wantIDs[h.Item(extID).ID] = extID
	}
	for id, ext := range wantIDs {
		if !p1IDs[id] && !p2IDs[id] {
			t.Errorf("union missing item %q (id=%d)", ext, id)
		}
	}
	for id := range p1IDs {
		if _, want := wantIDs[id]; !want {
			t.Errorf("union unexpected page 1 item id=%d (outside target scope)", id)
		}
	}
	for id := range p2IDs {
		if _, want := wantIDs[id]; !want {
			t.Errorf("union unexpected page 2 item id=%d (outside target scope)", id)
		}
	}
}

// TestQueryPagination_ContinuationEchoesPage1RequestID_P pins at
// the CLI JSON tier: a continuation via the CURRENT cursor echoes the
// exact request_id minted on page 1 (the chain id rides the cursor
// verbatim). Both ids route through the centralized queryPageRequestID
// accessor — no ad-hoc struct — and page 1's must be a well-formed v4
// UUID so a "continuation mints a fresh id" regression trips here.
func TestQueryPagination_ContinuationEchoesPage1RequestID_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// Page 1: a multi-page fresh query (the sec-triage channel has 7 items, k=4).
	code1, out1, err1 := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--source", string(testkit.SourceSlackfake),
		"--scope", testkit.ChannelSecTriageRing,
		"--k", "4",
		"--json",
	)
	if code1 != 0 {
		t.Fatalf("page 1: exit %d. stderr=%q", code1, err1)
	}
	page1ID, present := queryPageRequestID(t, out1)
	if !present {
		t.Fatalf("page 1 must carry request_id; got %q", out1)
	}
	if !testkit.WellFormedRequestID(page1ID) {
		t.Fatalf("page 1 request_id %q is not a canonical lowercase v4 UUID", page1ID)
	}
	var page1 struct {
		Cursor *string `json:"cursor,omitempty"`
	}
	if err := json.Unmarshal([]byte(out1), &page1); err != nil {
		t.Fatalf("page 1 parse: %v (%q)", err, out1)
	}
	if page1.Cursor == nil {
		t.Fatalf("page 1 must issue a resume cursor (7 items > k=4)")
	}

	// Page 2: resume via the current cursor.
	code2, out2, err2 := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", *page1.Cursor,
		"--json",
	)
	if code2 != 0 {
		t.Fatalf("page 2: exit %d. stderr=%q", code2, err2)
	}
	page2ID, present2 := queryPageRequestID(t, out2)
	if !present2 {
		t.Fatalf("continuation must echo the chain's request_id; got %q", out2)
	}
	if page2ID != page1ID {
		t.Fatalf("continuation request_id = %q, want page 1's %q (chain id must ride the cursor)", page2ID, page1ID)
	}
}

// TestQueryPagination_PreFeatureCursorOmitsRequestID_P pins the
// backward-compat contract at the CLI tier: continuing a PRE-FEATURE-shaped
// cursor (a chain minted before request_id existed) yields a page whose
// --json OMITS the request_id key entirely and whose human table prints NO
// request_id footer. The pre-feature cursor is constructed via the
// internal/core codec per existing package convention (see
// TestQueryPage_PreFeatureCursor_ServesWithoutRequestID): mint a real
// page-1 cursor through the CLI, decode it, blank RequestID (json:",omitempty"
// makes the re-encoded token byte-shaped like a pre-feature token), re-encode.
func TestQueryPagination_PreFeatureCursorOmitsRequestID_P(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// Mint a genuine page-1 continuation cursor (real keyset anchor).
	freshCursor := mintCursorP(t, h.StateDir)
	payload, err := core.DecodeCursor(freshCursor)
	if err != nil {
		t.Fatalf("decode fresh cursor: %v", err)
	}
	if payload.RequestID == "" {
		t.Fatalf("precondition: fresh page-1 cursor unexpectedly has no RequestID")
	}
	payload.RequestID = "" // strip → pre-feature shape (omitempty elides the key)
	preFeature, err := core.EncodeCursor(payload)
	if err != nil {
		t.Fatalf("re-encode pre-feature cursor: %v", err)
	}

	// --json continuation: the request_id key must be ABSENT entirely.
	codeJ, outJ, errJ := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", preFeature,
		"--json",
	)
	if codeJ != 0 {
		t.Fatalf("pre-feature --json continuation: exit %d. stderr=%q", codeJ, errJ)
	}
	if _, present := queryPageRequestID(t, outJ); present {
		t.Fatalf("pre-feature continuation --json must OMIT request_id key entirely; got %q", outJ)
	}
	// Raw-byte guard against a whitespace/casing false-negative.
	if strings.Contains(outJ, "request_id") {
		t.Fatalf("pre-feature continuation --json must not contain request_id anywhere: %q", outJ)
	}

	// Table continuation: NO request_id footer line.
	codeT, outT, errT := runP(t,
		"--state-dir", h.StateDir,
		"query",
		"--cursor", preFeature,
	)
	if codeT != 0 {
		t.Fatalf("pre-feature table continuation: exit %d. stderr=%q", codeT, errT)
	}
	if strings.Contains(outT, "--- request_id:") {
		t.Fatalf("pre-feature continuation table must print NO request_id footer; output:\n%s", outT)
	}
}

// itemIDFromEnvelopeP mirrors itemIDFromEnvelopeB (query_flags_test.go)
// with a P suffix so the helpers stay per-file. Extracts the first
// constituent's item_id from a decoded envelope map.
func itemIDFromEnvelopeP(env map[string]any) int64 {
	cs, ok := env["constituents"].([]any)
	if !ok || len(cs) == 0 {
		return -1
	}
	c0, ok := cs[0].(map[string]any)
	if !ok {
		return -1
	}
	switch v := c0["item_id"].(type) {
	case float64:
		return int64(v)
	case int64:
		return v
	}
	return -1
}

// _ shuts up "imported but unused" if a future refactor drops the
// fmt import — kept because RunResult failure messages already
// import fmt indirectly and a churn here would be noise.
var _ = fmt.Sprintf
