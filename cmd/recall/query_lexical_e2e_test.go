package main

// End-to-end CLI tests for `recall query <text> --mode lexical`
// (t3.o7w.co.d4.kq). Drives Execute in-process against a testkit-loaded
// state directory — the same harness E1 uses for the browse acceptance
// (query_e2e_test.go). Text queries only use testkit token constants so
// SR-10.1 lint stays green.
//
// Pins covered:
//   - Exact-token invocation + --json: exit 0, IDs equal to constant
//     expectations, score+mode fields present with correct type/value;
//   - Table rendering shows the same items in the same order and adds
//     the SCORE column (renderTable withScore branch);
//   - Filter flags compose end-to-end (positive: scope narrow; negative:
//     unknown source → `[]`, exit 0);
//   - Query text carrying FTS5 metacharacters passes argv→core intact —
//     no shell / cobra reinterpretation, no FTS syntax error;
//   - Invalid --mode exits non-zero, stderr names --mode.
//
// Suffix L keeps helpers clear of the E1 suffix B helpers in the same
// package.

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// TestQueryLexicalE2E_TokenSoloJSON pins the sharpest single-item case:
// TokenSolo → exactly ItemAlphaSoloToken, mode=lexical, score>0 finite.
func TestQueryLexicalE2E_TokenSoloJSON(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenSolo,
		"--mode", "lexical",
		"--json",
	)
	if code != 0 {
		t.Fatalf("lexical solo exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("json parse: %v (%q)", err, stdout)
	}
	if len(envs) != 1 {
		t.Fatalf("solo: got %d envelopes, want 1", len(envs))
	}
	wantID := h.Item(testkit.ItemAlphaSoloToken).ID
	if got := itemIDFromEnvelopeB(envs[0]); got != wantID {
		t.Errorf("solo: got item_id %d, want %d", got, wantID)
	}
	mode, ok := envs[0]["mode"].(string)
	if !ok || mode != "lexical" {
		t.Errorf("solo: mode = %v (%T), want \"lexical\"", envs[0]["mode"], envs[0]["mode"])
	}
	score, ok := envs[0]["score"].(float64)
	if !ok {
		t.Fatalf("solo: score not a JSON number: %v (%T)", envs[0]["score"], envs[0]["score"])
	}
	if score == 0 {
		t.Errorf("solo: score = 0; real lexical hit must carry non-degenerate score")
	}
}

// TestQueryLexicalE2E_TokenBeaconJSONSet pins the multi-item case: the
// full beacon set comes back through the CLI as a set match.
func TestQueryLexicalE2E_TokenBeaconJSONSet(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenBeacon,
		"--mode", "lexical",
		"--json",
	)
	if code != 0 {
		t.Fatalf("lexical beacon exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	if len(envs) != len(testkit.BeaconExpectedIDs) {
		t.Fatalf("beacon: got %d envelopes, want %d", len(envs), len(testkit.BeaconExpectedIDs))
	}

	got := make(map[int64]struct{}, len(envs))
	for _, e := range envs {
		got[itemIDFromEnvelopeB(e)] = struct{}{}
	}
	for _, extID := range testkit.BeaconExpectedIDs {
		wantID := h.Item(extID).ID
		if _, ok := got[wantID]; !ok {
			t.Errorf("beacon: expected item_id %d (%q) missing from CLI result", wantID, extID)
		}
	}
}

// TestQueryLexicalE2E_ScopeFilterComposition pins positive filter
// composition end-to-end: TokenBeacon + --scope alpha returns exactly
// the alpha-subset of the beacon set through the CLI surface.
func TestQueryLexicalE2E_ScopeFilterComposition(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenBeacon,
		"--mode", "lexical",
		"--scope", testkit.ChannelSearchQualityAlpha,
		"--json",
	)
	if code != 0 {
		t.Fatalf("lexical + scope exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	if len(envs) != len(testkit.BeaconExpectedInAlpha) {
		t.Fatalf("scope compose: got %d envelopes, want %d",
			len(envs), len(testkit.BeaconExpectedInAlpha))
	}
	got := make(map[int64]struct{}, len(envs))
	for _, e := range envs {
		got[itemIDFromEnvelopeB(e)] = struct{}{}
	}
	for _, extID := range testkit.BeaconExpectedInAlpha {
		wantID := h.Item(extID).ID
		if _, ok := got[wantID]; !ok {
			t.Errorf("scope compose: expected item_id %d (%q) missing", wantID, extID)
		}
	}
	outOfScope := h.Item(testkit.ItemBetaBeaconThree).ID
	if _, present := got[outOfScope]; present {
		t.Errorf("scope compose: out-of-scope item_id %d must not appear", outOfScope)
	}
}

// TestQueryLexicalE2E_NegativeFilterEmptyList pins the "negative filter
// → `[]`, exit 0" contract through the CLI surface.
func TestQueryLexicalE2E_NegativeFilterEmptyList(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenBeacon,
		"--mode", "lexical",
		"--source", "no-such-source-cli-l",
		"--json",
	)
	if code != 0 {
		t.Fatalf("negative filter must exit 0, got %d. stderr=%q", code, stderr)
	}
	if strings.TrimSpace(stdout) != "[]" {
		t.Fatalf("negative filter must emit `[]`, got %q", stdout)
	}
}

// TestQueryLexicalE2E_TableShowsScoreColumnAndItems pins the table
// rendering: header includes SCORE (renderTable's withScore branch),
// and every JSON item ID appears in the table output.
func TestQueryLexicalE2E_TableShowsScoreColumnAndItems(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// JSON call to establish expected order.
	codeJ, jsonOut, jsonErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenBeacon,
		"--mode", "lexical",
		"--json",
	)
	if codeJ != 0 {
		t.Fatalf("json run exit %d. stderr=%q", codeJ, jsonErr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(jsonOut), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	wantIDs := idsFromEnvsB(envs)

	// Table call, same query.
	codeT, tableOut, tableErr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenBeacon,
		"--mode", "lexical",
	)
	if codeT != 0 {
		t.Fatalf("table run exit %d. stderr=%q", codeT, tableErr)
	}

	// SCORE column must appear (browse header lacks it — this is the
	// text-query branch).
	if !strings.Contains(tableOut, "SCORE") {
		t.Fatalf("lexical table missing SCORE column header:\n%s", tableOut)
	}

	// Every want ID must appear in the table (in JSON order → table
	// order agreement); positions monotonically increase.
	lastPos := -1
	for i, wid := range wantIDs {
		needle := itemIDNeedleB(wid)
		pos := strings.Index(tableOut, needle)
		if pos < 0 {
			t.Fatalf("table missing item id %d (rank %d)\noutput:\n%s", wid, i, tableOut)
		}
		if pos <= lastPos {
			t.Fatalf("table order violation at rank %d for id %d (pos %d ≤ prev %d)\noutput:\n%s",
				i, wid, pos, lastPos, tableOut)
		}
		lastPos = pos
	}
}

// TestQueryLexicalE2E_MetacharacterPayloadPassesArgvIntact pins that a
// text argument containing FTS5-meaningful characters (colon, single
// quotes, hyphen, digits) survives argv→cobra→core intact and hits the
// expected item — proves neither the shell (test uses a Go slice, not
// a shell) nor cobra reinterprets the value.
func TestQueryLexicalE2E_MetacharacterPayloadPassesArgvIntact(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.QueryPunctError,
		"--mode", "lexical",
		"--json",
	)
	if code != 0 {
		t.Fatalf("punct payload exit %d. stderr=%q", code, stderr)
	}
	var envs []map[string]any
	if err := json.Unmarshal([]byte(stdout), &envs); err != nil {
		t.Fatalf("json parse: %v", err)
	}
	if len(envs) == 0 {
		t.Fatalf("punct payload: got 0 envelopes, want ≥1 with the punct-error item")
	}
	wantID := h.Item(testkit.ItemBetaErrorPunct).ID
	found := false
	for _, e := range envs {
		if itemIDFromEnvelopeB(e) == wantID {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("punct payload: expected item_id %d (ItemBetaErrorPunct) in result", wantID)
	}
}

// TestQueryLexicalE2E_InvalidModeNonZero pins that an unknown --mode
// value exits non-zero and the stderr message names the flag so
// operators know what to fix.
func TestQueryLexicalE2E_InvalidModeNonZero(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, _, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenSolo,
		"--mode", "not-a-mode-cli-l",
	)
	if code == 0 {
		t.Fatalf("invalid --mode must exit non-zero")
	}
	if !strings.Contains(stderr, "--mode") {
		t.Fatalf("stderr should name --mode, got %q", stderr)
	}
}
