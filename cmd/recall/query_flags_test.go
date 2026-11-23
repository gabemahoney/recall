package main

// Flag-surface parse & validation tests for `recall query`
// Drives Execute in-process, asserts each dimension
// of the flag surface maps into the grammar / is rejected with an
// operator-actionable error naming the flag.
// Query size guidance must also appear verbatim in the MCP descriptor.
//
// Synthetic (non-corpus) keys and values only for pure parse checks.
// The accumulate-AND observability check uses testkit-derived metadata
// pulled from an item's parsed MetadataJSON at runtime (no literals).

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/testkit"
)

func TestQueryFlags_SizeGuidanceMatchesMCP(t *testing.T) {
	isolate(t)
	code, stdout, stderr := runFlagsB(t, "query", "--help")
	if code != 0 {
		t.Fatalf("query help: exit %d, stderr %q", code, stderr)
	}
	if !strings.Contains(stdout, core.QuerySizeDescription) {
		t.Error("CLI help omits the shared query size paragraph")
	}
	for _, tool := range mcp.Tools() {
		if tool.Name == "recall_query" {
			if !strings.Contains(tool.Description, core.QuerySizeDescription) {
				t.Error("MCP description omits the shared query size paragraph")
			}
			return
		}
	}
	t.Fatal("recall_query descriptor missing")
}

func TestQueryFlags_SemanticOffGuidanceMatchesMCP(t *testing.T) {
	isolate(t)
	code, stdout, stderr := runFlagsB(t, "query", "--help")
	if code != 0 {
		t.Fatalf("query help: exit %d, stderr %q", code, stderr)
	}
	const advice = "When semantic search is off, every mode but browse and lexical is refused, so use lexical or browse."
	if !strings.Contains(stdout, advice) {
		t.Error("CLI help omits the semantic-off advice")
	}
	for _, tool := range mcp.Tools() {
		if tool.Name == "recall_query" {
			if !strings.Contains(tool.Description, advice) {
				t.Error("MCP description omits the semantic-off advice")
			}
			return
		}
	}
	t.Fatal("recall_query descriptor missing")
}

// runFlagsB is a thin wrapper around the package-local run helper so a
// suffix keeps these CLI helpers distinct from other query test helpers.
func runFlagsB(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	return run(t, args...)
}

// TestQueryFlags_ValidTimestampParse_B verifies --after / --before accept
// RFC3339 and the invocation reaches core (exit 0 on empty store).
func TestQueryFlags_ValidTimestampParse_B(t *testing.T) {
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "s")

	code, _, stderr := runFlagsB(t,
		"--state-dir", stateDir,
		"query",
		"--after", testkit.TimestampBeforeAll,
		"--before", testkit.TimestampAfterAll,
	)
	if code != 0 {
		t.Fatalf("valid --after/--before should exit 0, got %d. stderr=%q", code, stderr)
	}
}

// TestQueryFlags_InvalidTimestampsRejected_B covers the timestamp
// contract: garbage timestamps produce a non-zero exit with a message
// naming the offending flag.
func TestQueryFlags_InvalidTimestampsRejected_B(t *testing.T) {
	cases := []struct {
		name string
		flag string
		bad  string
	}{
		{"--after garbage", "--after", "not-a-date"},
		{"--before garbage", "--before", "2027/01/01"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", tc.flag, tc.bad)
			if code == 0 {
				t.Fatalf("bad %s must exit non-zero", tc.flag)
			}
			if !strings.Contains(stderr, tc.flag) {
				t.Fatalf("stderr must name %s, got %q", tc.flag, stderr)
			}
		})
	}
}

// TestQueryFlags_KBoundaries_B pins the --k default/reject envelope
// (default core.DefaultK=25; k must be in [1, core.MaxK=1000]). k=51 —
// previously rejected as > the old MaxK=50 — is now ACCEPTED under the
// product decision that the caller controls page size.
func TestQueryFlags_KBoundaries_B(t *testing.T) {
	cases := []struct {
		name       string
		k          string
		wantReject bool
	}{
		{"k=1 valid boundary", "1", false},
		{"k=51 now accepted (was rejected under old MaxK=50)", "51", false},
		{"k=MaxK valid upper boundary", strconv.Itoa(core.MaxK), false},
		{"k=MaxK+1 rejected as > max", strconv.Itoa(core.MaxK + 1), true},
		{"k=-1 rejected as < 1", "-1", true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", "--k", tc.k)
			if tc.wantReject {
				if code == 0 {
					t.Fatalf("--k %s must exit non-zero", tc.k)
				}
				if !strings.Contains(stderr, "--k") {
					t.Fatalf("stderr must name --k, got %q", stderr)
				}
				return
			}
			if code != 0 {
				t.Fatalf("--k %s must exit 0 on empty store, got %d. stderr=%q", tc.k, code, stderr)
			}
		})
	}
}

// TestQueryFlags_FilterGrammar_B covers the --filter surface grammar
// (key-exists grammar): a bare key parses as the key-exists
// predicate, `key=` as strict empty-equality, only an empty key is
// rejected; plus the "no flags at all → valid" case.
func TestQueryFlags_FilterGrammar_B(t *testing.T) {
	t.Run("bare key accepted as key-exists (C1)", func(t *testing.T) {
		isolate(t)
		stateDir := filepath.Join(t.TempDir(), "s")
		code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", "--filter", "no-equals-here")
		if code != 0 {
			t.Fatalf("--filter without = is the bare key-exists form; expected exit 0, got %d. stderr=%q",
				code, stderr)
		}
	})

	t.Run("key= accepted as strict empty-equality", func(t *testing.T) {
		isolate(t)
		stateDir := filepath.Join(t.TempDir(), "s")
		code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", "--filter", "some-key=")
		if code != 0 {
			t.Fatalf("--filter key= must be valid, got exit %d. stderr=%q", code, stderr)
		}
	})

	t.Run("empty key rejected", func(t *testing.T) {
		isolate(t)
		stateDir := filepath.Join(t.TempDir(), "s")
		code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", "--filter", "=some-value")
		if code == 0 {
			t.Fatalf("--filter with empty key must exit non-zero")
		}
		if !strings.Contains(stderr, "--filter") {
			t.Fatalf("stderr must name --filter, got %q", stderr)
		}
	})

	t.Run("no flags at all is valid", func(t *testing.T) {
		isolate(t)
		stateDir := filepath.Join(t.TempDir(), "s")
		code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query")
		if code != 0 {
			t.Fatalf("no flags: expected exit 0, got %d. stderr=%q", code, stderr)
		}
	})

	t.Run("value may contain = (split on first)", func(t *testing.T) {
		isolate(t)
		stateDir := filepath.Join(t.TempDir(), "s")
		code, _, stderr := runFlagsB(t, "--state-dir", stateDir, "query", "--filter", "kx=a=b=c")
		if code != 0 {
			t.Fatalf("split-on-first '=': expected exit 0, got %d. stderr=%q", code, stderr)
		}
	})
}

// TestParseFilterPairs_ThreeShapes_B pins at the parse level that the
// three C1 grammar shapes yield THREE DISTINCT predicates:
//
//	bare `k`  → core.KV{Key:"k"}                          (key-exists)
//	`k=`      → core.KV{Key:"k", Value:"", ValueSet:true} (strict empty)
//	`k=v`     → core.KV{Key:"k", Value:"v", ValueSet:true} (strict equal)
//
// and that empty-key inputs ("" and "=v") are the only rejections.
func TestParseFilterPairs_ThreeShapes_B(t *testing.T) {
	got, err := parseFilterPairs([]string{"k", "k=", "k=v"})
	if err != nil {
		t.Fatalf("parseFilterPairs: %v", err)
	}
	want := []core.KV{
		{Key: "k"},
		{Key: "k", Value: "", ValueSet: true},
		{Key: "k", Value: "v", ValueSet: true},
	}
	if len(got) != len(want) {
		t.Fatalf("parseFilterPairs len = %d, want %d (%+v)", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("pair[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}

	for _, bad := range []string{"", "=v", "="} {
		if _, err := parseFilterPairs([]string{bad}); err == nil {
			t.Errorf("parseFilterPairs(%q): want empty-key error, got nil", bad)
		}
	}
}

// TestParseFilterPairs_MentionsPosterIDKeepsColon_B pins that
// `--filter mentions=<poster-id>` splits only at the first `=`: a
// poster ID's `<instance>:<native>` colon must survive intact in the
// value (placeholder poster from testkit).
func TestParseFilterPairs_MentionsPosterIDKeepsColon_B(t *testing.T) {
	got, err := parseFilterPairs([]string{coretype.MetaMentions + "=" + testkit.ContractPosterID})
	if err != nil {
		t.Fatalf("parseFilterPairs: %v", err)
	}
	want := core.KV{Key: coretype.MetaMentions, Value: testkit.ContractPosterID, ValueSet: true}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("parseFilterPairs = %+v, want [%+v]", got, want)
	}
	if !strings.Contains(got[0].Value, ":") {
		t.Fatalf("value %q lost the poster-ID colon", got[0].Value)
	}
}

// TestQueryFlags_AllFlagsCompose_B covers "combining all filter
// dimensions in one invocation yields a valid grammar" — the CLI must
// parse every flag together without error.
func TestQueryFlags_AllFlagsCompose_B(t *testing.T) {
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "s")
	code, _, stderr := runFlagsB(t,
		"--state-dir", stateDir,
		"query",
		"--source", string(testkit.SourceSlackfake),
		"--scope", testkit.ChannelEngInfraEmberwatch,
		"--author", testkit.AuthorMiraOkafor,
		"--after", testkit.TimestampBeforeAll,
		"--before", testkit.TimestampAfterAll,
		"--filter", "k1=v1",
		"--filter", "k2=v2",
		"--k", "5",
		"--json",
	)
	if code != 0 {
		t.Fatalf("all-flags compose: expected exit 0, got %d. stderr=%q", code, stderr)
	}
}

// TestQueryFlags_RepeatedFilterAccumulatesAsAND_B is the observability
// check: repeated --filter must AND-conjunct across the metadata∪
// annotations evaluation path. Achieved by taking TWO metadata keys off
// an item that carries them, running against the loaded corpus, and
// asserting the result is exactly that one item.
func TestQueryFlags_RepeatedFilterAccumulatesAsAND_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t)

	// Pick an item known to carry ≥2 metadata pairs. Runbook-merge has
	// two string-valued keys; using string values avoids any JSON-number
	// formatting concerns in this AND observability test.
	targetID := testkit.ItemInfraRunbookMerge
	it := h.Item(targetID)

	pairs, err := extractStringPairsB(it.MetadataJSON, 2)
	if err != nil {
		t.Fatalf("extract metadata pairs from %q: %v", targetID, err)
	}

	args := []string{
		"--state-dir", h.StateDir,
		"query",
		"--json",
	}
	for _, kv := range pairs {
		args = append(args, "--filter", fmt.Sprintf("%s=%s", kv[0], kv[1]))
	}

	code, stdout, stderr := runFlagsB(t, args...)
	if code != 0 {
		t.Fatalf("query with 2 accumulated --filter: exit %d. stderr=%q", code, stderr)
	}

	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != 1 {
		t.Fatalf("expected exactly 1 item to satisfy both --filter pairs, got %d", len(envs))
	}
	if got := itemIDFromEnvelopeB(envs[0]); got != it.ID {
		t.Fatalf("accumulated filter returned item_id=%d, want %d", got, it.ID)
	}
}

// TestQueryFlags_InvalidModeRejected_M pins the --mode surface: an
// unknown mode string must fail parse with a non-zero exit and a
// stderr message that names the flag and the valid mode set so an
// operator can self-correct without reading the source. Case-sensitive
// (matches core's enum contract) — mixed-case is rejected too.
func TestQueryFlags_InvalidModeRejected_M(t *testing.T) {
	cases := []struct {
		name string
		mode string
	}{
		{"garbage", "not-a-mode"},
		{"uppercase LEXICAL rejected (case-sensitive)", "LEXICAL"},
		{"titlecase Lexical rejected (case-sensitive)", "Lexical"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runFlagsB(t,
				"--state-dir", stateDir,
				"query",
				"some text",
				"--mode", tc.mode,
			)
			if code == 0 {
				t.Fatalf("--mode %q must exit non-zero", tc.mode)
			}
			if !strings.Contains(stderr, "--mode") {
				t.Fatalf("stderr must name --mode; got %q", stderr)
			}
			if !strings.Contains(stderr, tc.mode) {
				t.Fatalf("stderr must echo the offending value %q; got %q", tc.mode, stderr)
			}
			// Every valid mode must appear in the enumerated list so
			// the operator can pick a correct value without guessing.
			for _, want := range []string{"browse", "lexical", "semantic", "hybrid"} {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr must list valid mode %q; got %q", want, stderr)
				}
			}
		})
	}
}

// TestQueryFlags_ModeIgnoredWithoutText_M pins the degenerate
// framing at the CLI surface: with no positional text, --mode lexical
// (or any other mode value, including semantic/hybrid) must not error
// — the request short-circuits to browse in core. This prevents a
// future --mode default change from silently rejecting no-text
// invocations that were previously valid.
func TestQueryFlags_ModeIgnoredWithoutText_M(t *testing.T) {
	for _, mode := range []string{"browse", "lexical", "semantic", "hybrid"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runFlagsB(t,
				"--state-dir", stateDir,
				"query",
				"--mode", mode,
			)
			if code != 0 {
				t.Fatalf("no-text + --mode %s: expected exit 0 (degenerate browse), got %d. stderr=%q",
					mode, code, stderr)
			}
		})
	}
}

// TestQueryFlags_DefaultModeIsSemantic_M pins the default at
// the CLI flag surface: `recall query <text>` with no --mode produces
// JSON envelopes whose mode field is "semantic". Full e2e (paraphrase
// recall, table/JSON agreement, filter composition) lives in
// query_semantic_e2e_test.go — this test's single job is the flag-level
// mapping "no --mode + text → mode=semantic in envelope".
//
// The corpus is loaded through testkit with the fake embedder seam
// active so the CLI reaches a green backend without touching TEI.
// The paraphrase constant guarantees a non-empty semantic result.
func TestQueryFlags_DefaultModeIsSemantic_M(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)

	code, stdout, stderr := runFlagsB(t,
		"--state-dir", h.StateDir,
		"query", testkit.ConceptQueryCostSurprise,
		"--json",
	)
	if code != 0 {
		t.Fatalf("no-mode text query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) == 0 {
		t.Fatalf("default-mode paraphrase query returned 0 envelopes; expected >=1")
	}
	for i, e := range envs {
		mode, ok := e["mode"].(string)
		if !ok {
			t.Fatalf("envelope[%d].mode not a JSON string: %v (%T)", i, e["mode"], e["mode"])
		}
		if mode != "semantic" {
			t.Fatalf("envelope[%d].mode = %q, want \"semantic\" (the default)", i, mode)
		}
	}
}

// TestQueryFlags_KDefaultVsExplicit_B pins that --k with no value falls
// back to the DefaultK=25 cap (observable end-to-end via the corpus) and
// contrasts it against an explicit --k override on the SAME scope.
// eng-infra carries 15 items — below DefaultK=25 — so it can no longer
// witness the default truncation; the opt-in bulk channel (110 items,
// testkit.ChannelBulkNoiseFanout, mirroring
// TestQueryPagination_KAbsentDefaultsToDefaultK_P) is used instead so the
// default cap is again observable. The contrast: an absent --k truncates
// the 110-item scope to exactly DefaultK results, while an explicit
// --k below DefaultK truncates to that smaller value — proving the
// default is a real product-decided cap, not the whole scope. Both
// expectations are derived with core constants so the test tracks the
// product-decided default rather than a stale literal.
func TestQueryFlags_KDefaultVsExplicit_B(t *testing.T) {
	isolate(t)
	h := testkit.Load(t, testkit.Options{
		IncludeOptionalChannels: []string{testkit.ChannelBulkNoiseFanout},
	})

	// The bulk scope must exceed DefaultK for the default cap to be
	// observable (110 > 25); otherwise this test would silently degrade
	// to "returns the whole scope" like the sub-DefaultK eng-infra case.
	wantDefault := expectedBrowseIDsB(h, testkit.ChannelBulkNoiseFanout, time.Time{}, core.DefaultK)
	if len(wantDefault) != core.DefaultK {
		t.Fatalf("test-setup: scope %q yielded %d items at the DefaultK cap, want %d "+
			"(the bulk fixture must exceed DefaultK for the default cap to be observable)",
			testkit.ChannelBulkNoiseFanout, len(wantDefault), core.DefaultK)
	}

	// Absent --k → the DefaultK cap truncates the 110-item scope.
	code, stdout, stderr := runFlagsB(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--json",
	)
	if code != 0 {
		t.Fatalf("default k query: exit %d. stderr=%q", code, stderr)
	}
	envs := unmarshalQueryPage(t, stdout)
	if len(envs) != core.DefaultK {
		t.Fatalf("default --k (%d) page size = %d, want %d", core.DefaultK, len(envs), core.DefaultK)
	}

	// Explicit --k below DefaultK → the smaller cap wins on the same
	// scope. This is the default-vs-explicit contrast the test name
	// promises: the override truncates further than the default.
	const explicitK = 4
	if explicitK >= core.DefaultK {
		t.Fatalf("test-setup: explicitK=%d must be < DefaultK=%d to prove override wins",
			explicitK, core.DefaultK)
	}
	codeX, stdoutX, stderrX := runFlagsB(t,
		"--state-dir", h.StateDir,
		"query",
		"--scope", testkit.ChannelBulkNoiseFanout,
		"--k", strconv.Itoa(explicitK),
		"--json",
	)
	if codeX != 0 {
		t.Fatalf("explicit k query: exit %d. stderr=%q", codeX, stderrX)
	}
	envsX := unmarshalQueryPage(t, stdoutX)
	if len(envsX) != explicitK {
		t.Fatalf("explicit --k %d page size = %d, want %d", explicitK, len(envsX), explicitK)
	}
}

// TestQueryFlags_IntentAccepted_B pins the --intent surface at the
// parse tier: --intent is an optional raw pass-through with no validation
// (empty, whitespace-only, and a real string all parse) — the core owns
// trim/empty⇒NULL, so the CLI must never reject any value here.
func TestQueryFlags_IntentAccepted_B(t *testing.T) {
	cases := []struct {
		name   string
		intent string
	}{
		{"natural-language question", "why did the merge fail"},
		{"empty string is absent, not an error", ""},
		{"whitespace-only is absent, not an error", "   \t "},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			code, _, stderr := runFlagsB(t,
				"--state-dir", stateDir,
				"query",
				"--intent", tc.intent,
			)
			if code != 0 {
				t.Fatalf("--intent %q must exit 0 (raw pass-through, never a parse error), got %d. stderr=%q",
					tc.intent, code, stderr)
			}
		})
	}
}

// TestQueryFlags_IntentWithCursorRejected_B pins that --intent is a
// fresh-query flag on cursorConflictFlags: combining it with --cursor
// exits non-zero with the offender-naming error shape, and when --intent
// is the SOLE conflicting flag the message names ONLY --intent (not some
// other fresh-query flag that was never passed).
func TestQueryFlags_IntentWithCursorRejected_B(t *testing.T) {
	isolate(t)
	stateDir := filepath.Join(t.TempDir(), "s")
	code, _, stderr := runFlagsB(t,
		"--state-dir", stateDir,
		"query",
		"--cursor", "some-opaque-token",
		"--intent", "why did the merge fail",
	)
	if code == 0 {
		t.Fatalf("--intent with --cursor must exit non-zero")
	}
	if !strings.Contains(stderr, "--intent") {
		t.Fatalf("stderr must name --intent as the offender, got %q", stderr)
	}
	// --intent is the only fresh-query flag passed, so no other flag name
	// may be listed as an offender.
	for _, other := range []string{"--mode", "--source", "--scope", "--after",
		"--before", "--author", "--poster", "--filter", "--k", "--max-total", "--half-life-days"} {
		if strings.Contains(stderr, other) {
			t.Fatalf("only --intent was passed, but stderr also names %s: %q", other, stderr)
		}
	}
}

// TestQueryFlags_PosterWithCursorRejected_B pins that --poster (the
// poster filter, whose resolved set is frozen in the cursor) is a
// fresh-query flag on cursorConflictFlags. Alone beside --cursor it exits
// non-zero and the offender list is exactly --poster; beside other
// fresh-query flags given in reverse argv order, the offenders are named
// in canonical cursorConflictFlags order (--author, --poster, --filter);
// with every fresh flag and [text], [text] leads and --intent ends the list,
// the order recall_query shares. The exclusivity check runs before any DB access or poster resolution, so
// a bogus cursor and an unopened state dir suffice.
func TestQueryFlags_PosterWithCursorRejected_B(t *testing.T) {
	cases := []struct {
		name      string
		fresh     []string
		offenders string
	}{
		{name: "poster_alone", fresh: []string{"--poster", testkit.ContractPosterID}, offenders: "--poster"},
		// An empty --poster is still a changed fresh-query flag: exclusivity
		// runs before the empty-value check, so it is named as an offender.
		{name: "poster_empty", fresh: []string{"--poster="}, offenders: "--poster"},
		{
			name:      "poster_between_author_and_filter_in_reverse_argv_order",
			fresh:     []string{"--filter", "k=v", "--poster", testkit.ContractPosterID, "--author", testkit.ContractPosterIDOther},
			offenders: "--author, --poster, --filter",
		},
		{
			name: "every_fresh_flag_and_text_out_of_order",
			fresh: []string{"--intent", "q", "--half-life-days", "7", "--max-total", "10", "--k", "5",
				"--filter", "k=v", "--poster", testkit.ContractPosterID, "--author", testkit.ContractPosterIDOther,
				"--before", "2026-02-01T00:00:00Z", "--after", "2026-01-01T00:00:00Z", "x",
				"--scope", "s", "--source", "src", "--mode", "lexical"},
			offenders: "[text], --mode, --source, --scope, --after, --before, --author, --poster, --filter, " +
				"--k, --max-total, --half-life-days, --intent",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "s")
			args := append([]string{"--state-dir", stateDir, "query", "--cursor", "some-opaque-token"}, tc.fresh...)
			code, _, stderr := runFlagsB(t, args...)
			if code == 0 {
				t.Fatalf("--poster with --cursor must exit non-zero")
			}
			want := "recall: --cursor is exclusive with fresh-query parameters; remove: " + tc.offenders + "\n"
			if stderr != want {
				t.Fatalf("stderr %q; want %q", stderr, want)
			}
		})
	}
}

// extractStringPairsB unmarshals metadataJSON and returns up to want
// string-valued (key,value) pairs in a deterministic (sorted) order.
// Returns an error if fewer than want string-valued keys exist.
func extractStringPairsB(metadataJSON string, want int) ([][2]string, error) {
	if metadataJSON == "" {
		return nil, fmt.Errorf("empty metadata_json")
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(metadataJSON), &m); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(m))
	for k, v := range m {
		if _, ok := v.(string); ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if len(keys) < want {
		return nil, fmt.Errorf("only %d string-valued keys, need %d", len(keys), want)
	}
	out := make([][2]string, 0, want)
	for _, k := range keys[:want] {
		out = append(out, [2]string{k, m[k].(string)})
	}
	return out, nil
}

// itemIDFromEnvelopeB extracts the item_id of the first constituent
// from a parsed JSON envelope. Panics with a helpful message on the
// shapes that would indicate an envelope-schema drift.
func itemIDFromEnvelopeB(env map[string]any) int64 {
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

// TestQueryFlags_HelpDescribesPoster_B pins the CLI half of the
// poster documentation: `recall query --help` lists --poster with a
// non-empty description, and the long text (everything before "Usage:")
// mentions --poster. Stable substrings only — no help prose is pinned, so
// rewording either description passes while dropping one fails.
func TestQueryFlags_HelpDescribesPoster_B(t *testing.T) {
	isolate(t)
	code, stdout, stderr := runFlagsB(t, "query", "--help")
	if code != 0 {
		t.Fatalf("query --help exit = %d, want 0. stderr=%q", code, stderr)
	}
	out := stdout + stderr

	usage := strings.Index(out, "Usage:")
	if usage < 0 {
		t.Fatalf("query --help has no Usage: section: %q", out)
	}
	if long := out[:usage]; !strings.Contains(long, "--poster") {
		t.Errorf("query --help long text (before Usage:) must mention --poster")
	}

	var desc string
	found := false
	for _, line := range strings.Split(out[usage:], "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "--poster" && fields[1] == "string" {
			found = true
			desc = strings.TrimSpace(strings.Join(fields[2:], " "))
			break
		}
	}
	if !found {
		t.Fatalf("query --help flag list has no `--poster string` line: %q", out[usage:])
	}
	if desc == "" {
		t.Errorf("query --help lists --poster with an empty description")
	}
}
