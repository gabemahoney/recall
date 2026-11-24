package main

// End-to-end CLI tests for `recall query`. Drives
// Execute in-process against a testkit-loaded state directory, asserts
// the browse flow, empty-list contracts, --k honored, and
// table/JSON parity on identity+order.
//
// No corpus literals — item identity and ordering come from testkit
// Handle data at runtime.

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/testkit"
)

// Serial: each invocation re-reads config; malformed overrides must never
// reach the independent query resolver or the status provider while off.
func TestQuery_SemanticOffInvocation(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	for _, tc := range []struct {
		name  string
		off   bool
		write func()
	}{
		{"off", true, func() { testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "") }},
		{"explicit on outage", false, func() { testkit.WithSemanticSearchConfig(t, h.StateDir, "on", "") }},
		{"invalid file falls back on", false, func() { testkit.WithUnparsableConfig(t, h.StateDir) }},
		{"off again", true, func() { testkit.WithSemanticSearchConfig(t, h.StateDir, "off", "") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.write()
			if tc.off {
				t.Setenv(config.EmbedderEnvVar, "invalid-tier")
				t.Setenv(config.TEIEndpointEnvVar, "://invalid")
				t.Setenv(config.LLMEndpointEnvVar, "://invalid")
			} else {
				t.Setenv(config.EmbedderEnvVar, "tei")
			}
			code, out, diag := run(t, "--state-dir", h.StateDir, "status", "--json")
			if code != 0 || diag != "" {
				t.Fatalf("status exit=%d stderr=%q", code, diag)
			}
			var st availability.Status
			if err := json.Unmarshal([]byte(out), &st); err != nil {
				t.Fatal(err)
			}
			wantReason := availability.ReasonEmbedderDown
			if tc.off {
				wantReason = availability.ReasonSemanticSearchOff
				if st.SemanticSearch == nil || st.SemanticSearch.Reason != wantReason || st.Query.State != availability.StateOperational {
					t.Fatalf("off status: %+v", st)
				}
				code, out, diag = run(t, "--state-dir", h.StateDir, "query", "--json")
				if code != 0 || diag != "" || len(unmarshalQueryPage(t, out)) == 0 {
					t.Fatalf("off browse: exit=%d stderr=%q", code, diag)
				}
			} else if st.SemanticSearch != nil || st.Query.Reason != wantReason {
				t.Fatalf("on outage status: %+v", st)
			}
			code, out, diag = run(t, "--state-dir", h.StateDir, "query", testkit.ChannelEngInfraEmberwatch, "--json")
			if code != 1 || out != "" {
				t.Fatalf("semantic refusal: exit=%d stdout=%q stderr=%q", code, out, diag)
			}
			lines := strings.Split(strings.TrimSpace(diag), "\n")
			if len(lines) != 2 || !testkit.WellFormedRequestID(strings.TrimPrefix(lines[0], "request_id: ")) || lines[1] != testkit.CLIRefusalPrefix+wantReason {
				t.Fatalf("refusal or unexpected warning: %q", diag)
			}
		})
	}
}

// TestQuery_FreshJSONCarriesWellFormedRequestID_B pins at the CLI
// JSON tier: a fresh `recall query --json` mints and echoes a request_id
// that is a canonical lowercase v4 UUID. The value is pulled through the
// CENTRALIZED sibling accessor (queryPageRequestID) — no ad-hoc struct —
// and its shape checked via the shared testkit.WellFormedRequestID
// predicate so a version/variant-nibble or casing regression trips here.
func TestQuery_FreshJSONCarriesWellFormedRequestID_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--json",
	)
	if code != 0 {
		t.Fatalf("fresh --json query: exit %d. stderr=%q", code, stderr)
	}
	id, present := queryPageRequestID(t, stdout)
	if !present {
		t.Fatalf("fresh --json page must carry request_id key; got %q", stdout)
	}
	if !testkit.WellFormedRequestID(id) {
		t.Fatalf("fresh request_id %q is not a canonical lowercase v4 UUID", id)
	}
}

// TestQuery_FreshTableShowsRequestIDFooter_B pins the human-table
// footer: a fresh browse query's default (table) output ends the trailer
// block with a `--- request_id: <uuid>` line carrying a well-formed id.
// The existing table/JSON parity assertion (TestQuery_TableAgreesWithJSON_B)
// keys off item-id needles and monotonic position, so the appended footer
// does not disturb it; this test isolates the footer's presence and shape.
func TestQuery_FreshTableShowsRequestIDFooter_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, out, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
	)
	if code != 0 {
		t.Fatalf("fresh table query: exit %d. stderr=%q", code, stderr)
	}
	const marker = "--- request_id: "
	idx := strings.Index(out, marker)
	if idx < 0 {
		t.Fatalf("fresh table must print the %q footer; output:\n%s", marker, out)
	}
	// Extract the footer's id token (rest of that line) and shape-check it
	// through the shared predicate.
	rest := out[idx+len(marker):]
	if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
		rest = rest[:nl]
	}
	footerID := strings.TrimSpace(rest)
	if !testkit.WellFormedRequestID(footerID) {
		t.Fatalf("table footer request_id %q is not a canonical lowercase v4 UUID; output:\n%s", footerID, out)
	}
}

// expectedBrowseIDsB computes the newest-first, ID-DESC-tiebreak ordered
// external-ID slice for the given scope after applying an optional
// timestamp lower bound. Duplicates the query's ordering discipline in
// pure Go so the test can assert the CLI's output against it without
// re-reading the store.
func expectedBrowseIDsB(h *testkit.Handle, scope string, after time.Time, k int) []string {
	type row struct {
		extID string
		it    coretype.Item
	}
	rows := make([]row, 0)
	for id, it := range h.Items {
		if scope != "" && it.Scope != scope {
			continue
		}
		if !after.IsZero() && it.Timestamp.Before(after) {
			continue
		}
		rows = append(rows, row{extID: id, it: it})
	}
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].it.Timestamp.Equal(rows[j].it.Timestamp) {
			return rows[i].it.Timestamp.After(rows[j].it.Timestamp)
		}
		return rows[i].it.ID > rows[j].it.ID
	})
	if k > 0 && len(rows) > k {
		rows = rows[:k]
	}
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.extID
	}
	return out
}

// idsFromEnvsB returns the ordered internal item IDs from a decoded
// JSON envelope list.
func idsFromEnvsB(envs []map[string]any) []int64 {
	out := make([]int64, 0, len(envs))
	for _, e := range envs {
		out = append(out, itemIDFromEnvelopeB(e))
	}
	return out
}

// extIDToInternalB projects a []extID slice into []internalID via handle.
func extIDToInternalB(h *testkit.Handle, extIDs []string) []int64 {
	out := make([]int64, len(extIDs))
	for i, x := range extIDs {
		out[i] = h.Item(x).ID
	}
	return out
}

// TestQueryBrowse_ScopeAfterJSON is the executable form of
// the browse acceptance flow: temp state dir + corpus load +
// `--scope <chan> --after <t> --json` → matching items newest-first,
// item identity and order match the testkit-derived expectation, capped
// at k.
func TestQueryBrowse_ScopeAfterJSON(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	scope := testkit.ChannelEngInfraEmberwatch
	after, err := time.Parse(time.RFC3339, testkit.TimestampBeforeAll)
	if err != nil {
		t.Fatalf("parse after: %v", err)
	}

	// Default --k (core.DefaultK). eng-infra has 15 items, which is below
	// DefaultK=25, so the default no longer truncates this scope: all
	// matching items come back newest-first. Deriving the expectation with
	// DefaultK as the cap keeps this test tracking the product-decided
	// default rather than a stale literal.
	wantExtIDs := expectedBrowseIDsB(h, scope, after, core.DefaultK)
	if len(wantExtIDs) == 0 {
		t.Fatalf("test-setup: expected items in scope %q after %s, got 0",
			scope, testkit.TimestampBeforeAll)
	}
	wantIDs := extIDToInternalB(h, wantExtIDs)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", scope,
		"--after", testkit.TimestampBeforeAll,
		"--json",
	)
	if code != 0 {
		t.Fatalf("browse acceptance: exit %d. stderr=%q", code, stderr)
	}

	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != len(wantIDs) {
		t.Fatalf("--k default (%d) page size = %d, want %d", core.DefaultK, len(envs), len(wantIDs))
	}

	gotIDs := idsFromEnvsB(envs)
	for i := range wantIDs {
		if gotIDs[i] != wantIDs[i] {
			t.Fatalf("order mismatch at position %d: got %d, want %d\nfull got=%v\nfull want=%v",
				i, gotIDs[i], wantIDs[i], gotIDs, wantIDs)
		}
	}
}

// TestQuery_TableAgreesWithJSON_B pins that the human table default and
// --json emit the same items in the same order (one shared
// result struct across both surfaces). Asserted on structure (IDs
// appear in the same order) rather than exact whitespace.
func TestQuery_TableAgreesWithJSON_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	scope := testkit.ChannelEngInfraEmberwatch

	wantExtIDs := expectedBrowseIDsB(h, scope, time.Time{}, core.DefaultK)
	if len(wantExtIDs) == 0 {
		t.Fatalf("test-setup: no items in scope %q", scope)
	}
	wantIDs := extIDToInternalB(h, wantExtIDs)

	// Default (table) output.
	codeT, tableOut, tableErr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", scope,
	)
	if codeT != 0 {
		t.Fatalf("table run: exit %d. stderr=%q", codeT, tableErr)
	}

	// JSON output.
	codeJ, jsonOut, jsonErr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", scope,
		"--json",
	)
	if codeJ != 0 {
		t.Fatalf("json run: exit %d. stderr=%q", codeJ, jsonErr)
	}

	// JSON: parse and compare IDs.
	envs := unmarshalQueryPage(t, jsonOut)
	gotJSONIDs := idsFromEnvsB(envs)
	if len(gotJSONIDs) != len(wantIDs) {
		t.Fatalf("json len=%d want=%d", len(gotJSONIDs), len(wantIDs))
	}
	for i := range wantIDs {
		if gotJSONIDs[i] != wantIDs[i] {
			t.Fatalf("json order mismatch at %d: got %d want %d", i, gotJSONIDs[i], wantIDs[i])
		}
	}

	// Table: assert each ID appears; positions monotonically increase.
	lastPos := -1
	for i, wantID := range wantIDs {
		needle := itemIDNeedleB(wantID)
		pos := strings.Index(tableOut, needle)
		if pos < 0 {
			t.Fatalf("table missing item id %d (position %d in want)\noutput:\n%s", wantID, i, tableOut)
		}
		if pos <= lastPos {
			t.Fatalf("table order violation at pos %d for id %d (index %d ≤ prev %d)\noutput:\n%s",
				i, wantID, pos, lastPos, tableOut)
		}
		lastPos = pos
	}
}

// TestQuery_BrowseTableShowsTotalMatchingTrailer_B pins the
// CLI-surface affordance: a browse table (no --json) prints a "showing
// newest N of TOTAL matching" trailer so an operator SEES the magnitude of
// the newest-k window's truncation. Uses the opt-in bulk channel so TOTAL
// (110) genuinely exceeds the delivered page.
func TestQuery_BrowseTableShowsTotalMatchingTrailer_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})

	const k = 5
	code, out, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--k", strconv.Itoa(k),
	)
	if code != 0 {
		t.Fatalf("browse table run: exit %d. stderr=%q", code, stderr)
	}
	if !strings.Contains(out, "showing newest") {
		t.Fatalf("browse table must print the total-matching trailer; output:\n%s", out)
	}
	// The trailer must report the delivered page count and the full
	// population, in that order, on one line.
	wantN := "newest " + strconv.Itoa(k) + " of " + strconv.Itoa(testkit.BulkNoiseItemCount)
	if !strings.Contains(out, wantN) {
		t.Fatalf("trailer must read %q (page-of-total); output:\n%s", wantN, out)
	}
}

// TestQuery_LexicalTableOmitsTotalMatchingTrailer_B pins the parity side:
// a ranked-mode (lexical) table must NOT print the browse truncation
// trailer — ranking already spans the full filtered population.
func TestQuery_LexicalTableOmitsTotalMatchingTrailer_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, out, stderr := run(t,
		"--state-dir", h.StateDir,
		"query", testkit.TokenSolo,
		"--mode", "lexical",
	)
	if code != 0 {
		t.Fatalf("lexical table run: exit %d. stderr=%q", code, stderr)
	}
	if strings.Contains(out, "showing newest") {
		t.Fatalf("ranked (lexical) table must NOT print the browse total trailer; output:\n%s", out)
	}
}

// itemIDNeedleB returns a string the table renderer emits for a given
// internal item id. render.go formats constituent references as
// "<id>@<sourceref>" (all corpus rows carry a source_ref), so the
// "<id>@" pattern uniquely locates each row in the tabwriter output
// even after alignment collapses tabs into spaces.
func itemIDNeedleB(id int64) string {
	return " " + int64ToDecimalB(id) + "@"
}

// int64ToDecimalB avoids strconv import churn in the needle helper.
func int64ToDecimalB(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestQuery_JSONEmptyList_B pins that a filter matching nothing emits
// `[]` (not `null`, not an error object) and exits 0.
func TestQuery_JSONEmptyList_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--after", testkit.TimestampAfterAll, // past the whole corpus
		"--json",
	)
	if code != 0 {
		t.Fatalf("empty-match json: exit %d. stderr=%q", code, stderr)
	}
	// page shape: empty results is {"results":[],"has_more":false}
	// with no cursor field. The single-serialization-source invariant
	// still holds — `results` is always a non-nil `[]`, never `null`.
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 0 {
		t.Fatalf("empty-match must emit empty results, got %d envelopes (%q)", len(envs), stdout)
	}
	if strings.Contains(stdout, "\"cursor\"") {
		t.Fatalf("final page must omit cursor field entirely, got %q", stdout)
	}
}

// TestQuery_NonexistentPropertyFilter_B: a filter naming a property no
// item carries yields an empty result, exit 0 — never an error.
func TestQuery_NonexistentPropertyFilter_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--filter", "definitely-not-a-corpus-key-xyz=whatever",
		"--json",
	)
	if code != 0 {
		t.Fatalf("nonexistent-property filter must exit 0, got %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 0 {
		t.Fatalf("nonexistent-property must emit empty results, got %d envelopes (%q)", len(envs), stdout)
	}
}

// TestQuery_KHonoredEndToEnd_B: --k caps the returned envelope count
// end-to-end across both surfaces.
func TestQuery_KHonoredEndToEnd_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)
	scope := testkit.ChannelEngInfraEmberwatch

	code, stdout, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", scope,
		"--k", "3",
		"--json",
	)
	if code != 0 {
		t.Fatalf("--k 3 exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 3 {
		t.Fatalf("--k 3 must return 3 envelopes, got %d", len(envs))
	}

	// Compare to expected top-3.
	wantExtIDs := expectedBrowseIDsB(h, scope, time.Time{}, 3)
	wantIDs := extIDToInternalB(h, wantExtIDs)
	gotIDs := idsFromEnvsB(envs)
	for i := range wantIDs {
		if gotIDs[i] != wantIDs[i] {
			t.Fatalf("--k 3 order mismatch at %d: got %d want %d", i, gotIDs[i], wantIDs[i])
		}
	}
}

// TestQuery_InvalidFlagsNonZero_B is a spot-check that invalid flag
// values produce a non-zero exit (breadth is in query_flags_test.go).
func TestQuery_InvalidFlagsNonZero_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	code, _, stderr := run(t,
		"--state-dir", h.StateDir,
		"query",
		"--after", "not-a-timestamp",
	)
	if code == 0 {
		t.Fatalf("invalid --after must exit non-zero")
	}
	if !strings.Contains(stderr, "--after") {
		t.Fatalf("stderr should name --after, got %q", stderr)
	}
}

// TestQuery_IntentPersistsToQueryLog_B pins the end-to-end
// contract at the CLI tier: --intent records the EXACT (untrimmed-visible)
// string in query_log.intent, while omission and whitespace-only values
// leave the column NULL. The core owns trim+empty⇒NULL; this test asserts
// the observable persisted outcome via the typed testkit reader
// (Intent.Valid distinguishes NULL from a stored empty string) rather than
// re-deriving the rule. The delivered page is asserted UNCHANGED by the
// flag: intent is diagnostics-only with no ranking effect.
func TestQuery_IntentPersistsToQueryLog_B(t *testing.T) {
	cases := []struct {
		name        string
		passIntent  bool
		intent      string
		wantValid   bool
		wantPersist string
	}{
		{"present intent persists verbatim", true, "why did the deploy fail last night", true, "why did the deploy fail last night"},
		{"omitted intent is NULL", false, "", false, ""},
		{"whitespace-only intent is NULL", true, "   \t ", false, ""},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			h := testkit.Load(t)

			args := []string{
				"--state-dir", h.StateDir,
				"query",
				"--scope", testkit.ChannelEngInfraEmberwatch,
				"--json",
			}
			if tc.passIntent {
				args = append(args, "--intent", tc.intent)
			}

			code, stdout, stderr := run(t, args...)
			if code != 0 {
				t.Fatalf("intent query: exit %d. stderr=%q", code, stderr)
			}

			// Page output is unaffected by --intent: identity+order match
			// the same browse expectation regardless of the flag.
			wantExtIDs := expectedBrowseIDsB(h, testkit.ChannelEngInfraEmberwatch, time.Time{}, core.DefaultK)
			wantIDs := extIDToInternalB(h, wantExtIDs)
			envs := unmarshalQueryPage(t, stdout)
			gotIDs := idsFromEnvsB(envs)
			if len(gotIDs) != len(wantIDs) {
				t.Fatalf("intent must not change page: got %d envelopes, want %d", len(gotIDs), len(wantIDs))
			}
			for i := range wantIDs {
				if gotIDs[i] != wantIDs[i] {
					t.Fatalf("intent must not reorder page at %d: got %d want %d", i, gotIDs[i], wantIDs[i])
				}
			}

			// Persisted query_log.intent, read through the sole testkit
			// reader. Exactly one fresh-query row is expected.
			rows, err := testkit.ReadQueryLogStateDir(context.Background(), h.StateDir)
			if err != nil {
				t.Fatalf("read query_log: %v", err)
			}
			if len(rows) != 1 {
				t.Fatalf("fresh query must write exactly 1 query_log row, got %d", len(rows))
			}
			got := rows[0].Intent
			if got.Valid != tc.wantValid {
				t.Fatalf("query_log.intent Valid = %v, want %v (String=%q)", got.Valid, tc.wantValid, got.String)
			}
			if tc.wantValid && got.String != tc.wantPersist {
				t.Fatalf("query_log.intent = %q, want exact %q", got.String, tc.wantPersist)
			}
		})
	}
}

// TestQuery_PosterTableShowsMatchedPostersTrailer_B pins the human-table
// side of with --poster the table prints one "--- matched
// posters:" line after the browse total-matching trailer and before the
// pagination trailer. Each matched poster shows how the value matched it
// (the accrued name, or ID) and its current name, "-" when it has none; a
// value matching nobody prints "none". Without --poster the line is
// absent (covered by the existing byte-identity tests).
func TestQuery_PosterTableShowsMatchedPostersTrailer_B(t *testing.T) {
	stateDir := loadPosterStateB(t)

	authorOnly := testkit.JSONLPosterID(testkit.JSONLAuthorOnlyPoster)
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{
			name:  "ID match with no current name",
			value: authorOnly,
			want:  "--- matched posters: " + authorOnly + " (matched ID, current -)",
		},
		{
			name:  "name match with a current name",
			value: testkit.JSONLHumanAltName,
			want: "--- matched posters: " + human + " (matched " + strconv.Quote(testkit.JSONLHumanAltName) +
				", current " + strconv.Quote(testkit.JSONLHumanName) + ")",
		},
		{
			name:  "no match",
			value: testkit.CallerUnknownPosterID,
			want:  "--- matched posters: none",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, out, stderr := run(t, "--state-dir", stateDir, "query", "--poster", tc.value)
			if code != 0 {
				t.Fatalf("--poster table run: exit %d, stderr %q", code, stderr)
			}
			lines := strings.Split(out, "\n")
			at, total, trailer := -1, -1, -1
			for i, line := range lines {
				switch {
				case strings.HasPrefix(line, "--- matched posters:"):
					if at >= 0 {
						t.Fatalf("matched-posters line printed twice; output:\n%s", out)
					}
					at = i
					if line != tc.want {
						t.Fatalf("matched-posters line = %q, want %q", line, tc.want)
					}
				case strings.HasPrefix(line, "--- showing newest"):
					total = i
				case strings.Contains(line, noMoreMarkerBT):
					trailer = i
				}
			}
			if at < 0 {
				t.Fatalf("--poster table must print the matched-posters line; output:\n%s", out)
			}
			if total < 0 || total > at {
				t.Fatalf("matched-posters line must follow the browse total trailer; output:\n%s", out)
			}
			if trailer < 0 || trailer < at {
				t.Fatalf("matched-posters line must precede the pagination trailer; output:\n%s", out)
			}
		})
	}
}
