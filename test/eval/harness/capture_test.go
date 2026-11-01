package harness

// Table-driven tests for the argv-to-Plan capture parser. Every positive-case scope/author value comes from the SAME
// entry of the loaded corpus manifest, so ID and name cannot drift and
// no Slack literals appear in this file. All tests are hermetic — no
// binary build, no network, no subprocess — and cover the two
// mutually-distinguishable outcome classes: CaptureOK and
// CaptureParseError.

import (
	"encoding/json"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// identityExecutor returns an Executor whose ResolveChannel and
// ResolveAuthor are identity functions — verbatim scope/author values
// pass through Args unchanged. Used for round-trip assertions that
// exercise ONLY the Args rendering, not any resolver logic.
func identityExecutor() *Executor {
	return &Executor{
		BinPath:        "recall",
		StateDir:       "/dev/null/state",
		ConceptsPath:   "/dev/null/concepts.json",
		ResolveChannel: func(name string) (string, bool) { return name, true },
		ResolveAuthor:  func(name string) (string, bool) { return name, true },
	}
}

// TestCaptureFullFlagMapping — one well-formed argv exercising every
// supported mapped flag lands on a fully populated Plan.
func TestCaptureFullFlagMapping(t *testing.T) {
	m := testManifest()
	c := pickChannel(t, m)
	u := pickUser(t, m)
	cmd := "recall query \"error budget\" --mode hybrid --scope " + c.ID +
		" --author " + u.ID +
		" --after 2026-09-01T00:00:00Z --before 2026-09-30T00:00:00Z --k 12" +
		" --half-life-days 7"
	got := ParseInvocation(cmd)
	if got.Class != CaptureOK {
		t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
	}
	want := Plan{
		Mode:         "hybrid",
		Text:         "error budget",
		Channel:      c.ID,
		Author:       u.ID,
		After:        "2026-09-01T00:00:00Z",
		Before:       "2026-09-30T00:00:00Z",
		K:            12,
		HalfLifeDays: "7",
	}
	if !reflect.DeepEqual(got.Plan, want) {
		t.Fatalf("plan = %+v\nwant %+v", got.Plan, want)
	}
}

// TestCaptureFourFlagsNowMapped — regression guard. The four
// flags --filter, --source, --max-total, --cursor were once "unmapped
// by design": any invocation carrying one classified CaptureUnmappedFlag
// and was auto-F'd. They are real, registered `recall query` flags, so
// the harness now maps them to the Plan. Each lands on its Plan field
// (never a parse error) in BOTH the space-separated and `=` spellings.
// The pre-fix failing case is `recall query hello --filter x`: it used
// to be CaptureUnmappedFlag; it now MUST be CaptureOK with
// Plan.Filter == ["x"].
func TestCaptureFourFlagsNowMapped(t *testing.T) {
	cases := []struct {
		name  string
		flag  string
		value string
		check func(t *testing.T, p Plan)
	}{
		{"filter", "--filter", "starred", func(t *testing.T, p Plan) {
			if len(p.Filter) != 1 || p.Filter[0] != "starred" {
				t.Fatalf("Plan.Filter = %v, want [starred]", p.Filter)
			}
		}},
		{"source", "--source", "slack", func(t *testing.T, p Plan) {
			if p.Source != "slack" {
				t.Fatalf("Plan.Source = %q, want %q", p.Source, "slack")
			}
		}},
		{"max-total", "--max-total", "50", func(t *testing.T, p Plan) {
			if p.MaxTotal != 50 {
				t.Fatalf("Plan.MaxTotal = %d, want 50", p.MaxTotal)
			}
		}},
		{"cursor", "--cursor", "abc123", func(t *testing.T, p Plan) {
			if p.Cursor != "abc123" {
				t.Fatalf("Plan.Cursor = %q, want %q", p.Cursor, "abc123")
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name+"-space", func(t *testing.T) {
			got := ParseInvocation("recall query hello " + tc.flag + " " + tc.value)
			if got.Class != CaptureOK {
				t.Fatalf("class = %v, want CaptureOK (err=%q)", got.Class, got.Err)
			}
			tc.check(t, got.Plan)
		})
		t.Run(tc.name+"-equals", func(t *testing.T) {
			got := ParseInvocation("recall query hello " + tc.flag + "=" + tc.value)
			if got.Class != CaptureOK {
				t.Fatalf("class = %v, want CaptureOK (err=%q)", got.Class, got.Err)
			}
			tc.check(t, got.Plan)
		})
	}
}

// TestCaptureFilterRepeatable — --filter is REPEATABLE (mirrors the
// CLI's StringArrayVar): each occurrence appends one element and order
// is preserved. Mixed spellings (`--filter a --filter=b`) must produce
// Plan.Filter == ["a", "b"].
func TestCaptureFilterRepeatable(t *testing.T) {
	got := ParseInvocation("recall query hello --filter a --filter=b --filter c")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v, want CaptureOK (err=%q)", got.Class, got.Err)
	}
	want := []string{"a", "b", "c"}
	if !reflect.DeepEqual(got.Plan.Filter, want) {
		t.Fatalf("Plan.Filter = %v, want %v (order-preserving append)", got.Plan.Filter, want)
	}
}

// TestCaptureMaxTotalNonIntegerIsParseError — --max-total parses like
// --k: a non-integer value is a parse error, never CaptureOK.
func TestCaptureMaxTotalNonIntegerIsParseError(t *testing.T) {
	got := ParseInvocation("recall query hello --max-total fifty")
	if got.Class != CaptureParseError {
		t.Fatalf("class = %v, want CaptureParseError; err=%q", got.Class, got.Err)
	}
}

// TestCaptureFlagsMissingValueIsParseError — each of these mapped flags
// requires a value; a trailing occurrence with none is a parse error.
func TestCaptureFlagsMissingValueIsParseError(t *testing.T) {
	for _, flag := range []string{"--filter", "--source", "--max-total", "--cursor", "--poster"} {
		t.Run(flag, func(t *testing.T) {
			got := ParseInvocation("recall query hello " + flag)
			if got.Class != CaptureParseError {
				t.Fatalf("class = %v, want CaptureParseError; err=%q", got.Class, got.Err)
			}
		})
	}
}

// Poster filters survive capture, Plan JSON and replay verbatim. Explicit
// empty values remain present; repeated flags use the last value.
func TestCapturePosterRoundTripThroughArgs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		flags   string
		value   string
		present bool
	}{
		{"space", " --poster " + strconv.Quote(testkit.PosterFilterRenamedBotNameA), testkit.PosterFilterRenamedBotNameA, true},
		{"equals", " --poster=" + strconv.Quote(testkit.PosterFilterRenamedBotNameA), testkit.PosterFilterRenamedBotNameA, true},
		{"id", " --poster " + testkit.PosterFilterRenamedBotID, testkit.PosterFilterRenamedBotID, true},
		{"empty-space", " --poster " + strconv.Quote(testkit.PosterFilterQueryEmpty), testkit.PosterFilterQueryEmpty, true},
		{"empty-equals", " --poster=" + testkit.PosterFilterQueryEmpty, testkit.PosterFilterQueryEmpty, true},
		{"repeated-last-empty", " --poster " + testkit.PosterFilterRenamedBotID + " --poster=" + testkit.PosterFilterQueryEmpty, testkit.PosterFilterQueryEmpty, true},
		{"absent", "", testkit.PosterFilterQueryEmpty, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A later flag must not overwrite the captured poster value.
			got := ParseInvocation("recall query hello" + tc.flags + " --k 12")
			if got.Class != CaptureOK {
				t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
			}
			encoded, err := json.Marshal(got.Plan)
			if err != nil {
				t.Fatalf("Marshal Plan: %v", err)
			}
			var fields map[string]any
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatalf("Unmarshal Plan: %v", err)
			}
			if value, present := fields["poster"]; present != tc.present || (present && value != tc.value) {
				t.Errorf("Plan JSON poster = %#v, present=%v; want %q, present=%v", value, present, tc.value, tc.present)
			}
			executor := identityExecutor()
			argv, err := executor.Args(got.Plan)
			if err != nil {
				t.Fatalf("Args: %v", err)
			}
			want := []string{"--state-dir", executor.StateDir, "query", "hello"}
			if tc.present {
				want = append(want, "--poster", tc.value)
			}
			want = append(want, "--k", "12", "--json")
			if !reflect.DeepEqual(argv, want) {
				t.Fatalf("Args = %q, want %q", argv, want)
			}
		})
	}
}

// TestCaptureFourFlagsRoundTripThroughArgs — a Plan carrying all four
// flags re-renders through Executor.Args: one `--filter <v>` per element
// in order, --source, --max-total, and --cursor. This mirrors the
// --half-life-days / --intent Args precedent. --max-total at 0 is
// omitted (asserted in a subtest).
func TestCaptureFourFlagsRoundTripThroughArgs(t *testing.T) {
	t.Run("all-four-rendered", func(t *testing.T) {
		cmd := "recall query hello --filter a --filter b --source slack" +
			" --max-total 25 --cursor pg2"
		got := ParseInvocation(cmd)
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		// Repeated --filter re-emitted once per element, in order.
		var filters []string
		for i := 0; i+1 < len(argv); i++ {
			if argv[i] == "--filter" {
				filters = append(filters, argv[i+1])
			}
		}
		if !reflect.DeepEqual(filters, []string{"a", "b"}) {
			t.Fatalf("Args --filter emissions = %v, want [a b]", filters)
		}
		joined := strings.Join(argv, " ")
		for _, want := range []string{"--source slack", "--max-total 25", "--cursor pg2"} {
			if !strings.Contains(joined, want) {
				t.Fatalf("Args missing %q: %v", want, argv)
			}
		}
	})
	t.Run("max-total-negative-rendered", func(t *testing.T) {
		// A negative authored value re-renders so it reaches the CLI and
		// fails there (must be >= 1), rather than being silently dropped
		// and graded on results the real invocation would never produce.
		got := ParseInvocation("recall query hello --max-total -5")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.MaxTotal != -5 {
			t.Fatalf("Plan.MaxTotal = %d, want -5", got.Plan.MaxTotal)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		if joined := strings.Join(argv, " "); !strings.Contains(joined, "--max-total -5") {
			t.Fatalf("Args missing %q: %v", "--max-total -5", argv)
		}
	})
	t.Run("max-total-zero-omitted", func(t *testing.T) {
		got := ParseInvocation("recall query hello --source slack")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.MaxTotal != 0 {
			t.Fatalf("Plan.MaxTotal = %d, want 0", got.Plan.MaxTotal)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		for _, a := range argv {
			if a == "--max-total" {
				t.Fatalf("Args emitted --max-total for MaxTotal==0: %v", argv)
			}
		}
	})
}

// TestCaptureJSONStripped — `--json` present is silently dropped; the
// invocation still parses cleanly and Plan is unaffected.
func TestCaptureJSONStripped(t *testing.T) {
	got := ParseInvocation("recall query hello --mode lexical --json")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v want CaptureOK; err=%q", got.Class, got.Err)
	}
	if got.Plan.Mode != "lexical" || got.Plan.Text != "hello" {
		t.Fatalf("plan = %+v", got.Plan)
	}
}

// TestCaptureJSONValueRejected — `--json=X` is a parse error.
func TestCaptureJSONValueRejected(t *testing.T) {
	got := ParseInvocation("recall query hello --json=true")
	if got.Class != CaptureParseError {
		t.Fatalf("class = %v want CaptureParseError; err=%q", got.Class, got.Err)
	}
}

// TestCaptureScopeAndAuthorVerbatim — --scope and --author values pass
// through untouched in BOTH domains (ID and Name) drawn from the SAME
// loaded manifest entry.
func TestCaptureScopeAndAuthorVerbatim(t *testing.T) {
	m := testManifest()
	c := pickChannel(t, m)
	u := pickUser(t, m)

	t.Run("scope-by-id", func(t *testing.T) {
		got := ParseInvocation("recall query hello --scope " + c.ID)
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.Channel != c.ID {
			t.Fatalf("Channel = %q, want %q", got.Plan.Channel, c.ID)
		}
	})
	t.Run("scope-by-name", func(t *testing.T) {
		got := ParseInvocation("recall query hello --scope " + c.Name)
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.Channel != c.Name {
			t.Fatalf("Channel = %q, want %q", got.Plan.Channel, c.Name)
		}
	})
	t.Run("author-by-id", func(t *testing.T) {
		got := ParseInvocation("recall query hello --author " + u.ID)
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.Author != u.ID {
			t.Fatalf("Author = %q, want %q", got.Plan.Author, u.ID)
		}
	})
	t.Run("author-by-name", func(t *testing.T) {
		got := ParseInvocation("recall query hello --author " + u.Name)
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.Author != u.Name {
			t.Fatalf("Author = %q, want %q", got.Plan.Author, u.Name)
		}
	})
}

// TestCaptureAbsentModeWithText — no `--mode` and text present leaves
// Plan.Mode empty. Round-tripping the Plan through
// Executor.Args must NOT emit `--mode`, since the executor treats
// empty and "browse" identically.
func TestCaptureAbsentModeWithText(t *testing.T) {
	got := ParseInvocation("recall query hello")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.Mode != "" {
		t.Fatalf("Plan.Mode = %q, want empty", got.Plan.Mode)
	}
	if got.Plan.Text != "hello" {
		t.Fatalf("Plan.Text = %q, want %q", got.Plan.Text, "hello")
	}
	argv, err := identityExecutor().Args(got.Plan)
	if err != nil {
		t.Fatalf("Args: %v", err)
	}
	for _, a := range argv {
		if a == "--mode" {
			t.Fatalf("Args emitted --mode for empty-mode plan: %v", argv)
		}
	}
}

// TestCaptureAbsentModeNoText — no `--mode` and no text (browse
// default). Plan.Mode stays empty; Args round-trips without --mode.
func TestCaptureAbsentModeNoText(t *testing.T) {
	got := ParseInvocation("recall query")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.Mode != "" || got.Plan.Text != "" {
		t.Fatalf("Plan = %+v want empty Mode+Text", got.Plan)
	}
	argv, err := identityExecutor().Args(got.Plan)
	if err != nil {
		t.Fatalf("Args: %v", err)
	}
	for _, a := range argv {
		if a == "--mode" {
			t.Fatalf("Args emitted --mode for empty-mode plan: %v", argv)
		}
	}
}

// TestCaptureExplicitInvalidModePassesVerbatim — the parser does no
// enum-check; a bogus --mode value lands on Plan.Mode verbatim.
func TestCaptureExplicitInvalidModePassesVerbatim(t *testing.T) {
	got := ParseInvocation("recall query hello --mode telepathy")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.Mode != "telepathy" {
		t.Fatalf("Plan.Mode = %q, want %q", got.Plan.Mode, "telepathy")
	}
}

// TestCaptureHalfLifeDays — --half-life-days is a mapped flag
// (2026-09-20, follow-up): a numeric value lands on
// Plan.HalfLifeDays verbatim (fractional accepted; range checks are
// the CLI's job, mirroring --k), and it round-trips through
// Executor.Args. A non-numeric value is a parse error.
func TestCaptureHalfLifeDays(t *testing.T) {
	t.Run("numeric-verbatim", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --half-life-days 7")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
		}
		if got.Plan.HalfLifeDays != "7" {
			t.Fatalf("Plan.HalfLifeDays = %q, want %q", got.Plan.HalfLifeDays, "7")
		}
	})
	t.Run("fractional-equals-spelling", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --half-life-days=0.5")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
		}
		if got.Plan.HalfLifeDays != "0.5" {
			t.Fatalf("Plan.HalfLifeDays = %q, want %q", got.Plan.HalfLifeDays, "0.5")
		}
	})
	t.Run("round-trips-through-args", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --half-life-days 7")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		joined := strings.Join(argv, " ")
		if !strings.Contains(joined, "--half-life-days 7") {
			t.Fatalf("Args did not render --half-life-days: %v", argv)
		}
	})
	t.Run("non-numeric-is-parse-error", func(t *testing.T) {
		got := ParseInvocation("recall query hello --half-life-days soon")
		if got.Class != CaptureParseError {
			t.Fatalf("class = %v, want CaptureParseError; err=%q", got.Class, got.Err)
		}
	})
}

// TestCaptureIntent — --intent is a mapped flag: a free-form
// value (spaces included) lands on Plan.Intent verbatim with no
// validation, mirroring --mode/--author. Both spellings parse, it
// round-trips through Executor.Args verbatim, and it is never a
// CaptureParseError. Absent --intent leaves Plan.Intent empty and
// re-renders argv without the flag.
func TestCaptureIntent(t *testing.T) {
	const phrase = "find the on-call rotation policy"

	t.Run("value-with-spaces-verbatim", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --intent \"" + phrase + "\"")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
		}
		if got.Plan.Intent != phrase {
			t.Fatalf("Plan.Intent = %q, want %q", got.Plan.Intent, phrase)
		}
	})
	t.Run("equals-spelling", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --intent=" + "rotate")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v, want CaptureOK; err=%q", got.Class, got.Err)
		}
		if got.Plan.Intent != "rotate" {
			t.Fatalf("Plan.Intent = %q, want %q", got.Plan.Intent, "rotate")
		}
	})
	t.Run("round-trips-through-args", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid --intent \"" + phrase + "\"")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		// The flag re-renders as its own token immediately followed by the
		// value verbatim (Executor.Args does not re-quote; the batch seam
		// joins argv for the report but exec passes the slice directly).
		found := false
		for i := 0; i+1 < len(argv); i++ {
			if argv[i] == "--intent" && argv[i+1] == phrase {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("Args did not render --intent %q verbatim: %v", phrase, argv)
		}
	})
	t.Run("absent-leaves-empty-and-unrendered", func(t *testing.T) {
		got := ParseInvocation("recall query hello --mode hybrid")
		if got.Class != CaptureOK {
			t.Fatalf("class = %v err=%q", got.Class, got.Err)
		}
		if got.Plan.Intent != "" {
			t.Fatalf("Plan.Intent = %q, want empty", got.Plan.Intent)
		}
		argv, err := identityExecutor().Args(got.Plan)
		if err != nil {
			t.Fatalf("Args: %v", err)
		}
		for _, a := range argv {
			if a == "--intent" {
				t.Fatalf("Args rendered --intent for a plan without it: %v", argv)
			}
		}
	})
	t.Run("never-parse-error", func(t *testing.T) {
		got := ParseInvocation("recall query hello --intent \"" + phrase + "\"")
		if got.Class == CaptureParseError {
			t.Fatalf("--intent classified CaptureParseError: %q", got.Err)
		}
	})
	t.Run("missing-value-is-parse-error", func(t *testing.T) {
		got := ParseInvocation("recall query hello --intent")
		if got.Class != CaptureParseError {
			t.Fatalf("class = %v, want CaptureParseError; err=%q", got.Class, got.Err)
		}
	})
}

// TestCaptureKOutOfRangeStillIntegerParses — --k 80 exceeds the
// documented ceiling but is a valid integer; the parser accepts it.
func TestCaptureKOutOfRangeStillIntegerParses(t *testing.T) {
	got := ParseInvocation("recall query hello --k 80")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.K != 80 {
		t.Fatalf("Plan.K = %d, want 80", got.Plan.K)
	}
}

// TestCaptureKNonIntegerIsParseError — non-integer --k is rejected.
func TestCaptureKNonIntegerIsParseError(t *testing.T) {
	got := ParseInvocation("recall query hello --k eight")
	if got.Class != CaptureParseError {
		t.Fatalf("class = %v want CaptureParseError; err=%q", got.Class, got.Err)
	}
}

// TestCaptureUnknownFlagIsParseError — a flag the parser does not know
// is a parse error.
func TestCaptureUnknownFlagIsParseError(t *testing.T) {
	got := ParseInvocation("recall query hello --nope")
	if got.Class != CaptureParseError {
		t.Fatalf("class = %v want CaptureParseError; err=%q", got.Class, got.Err)
	}
	if !strings.Contains(got.Err, "unknown flag") {
		t.Fatalf("Err = %q, want mention of \"unknown flag\"", got.Err)
	}
}

// TestCaptureStrayStateDirIsParseError — the --state-dir flag belongs
// on the outer `recall` command, not inside a query invocation.
func TestCaptureStrayStateDirIsParseError(t *testing.T) {
	got := ParseInvocation("recall query hello --state-dir /tmp")
	if got.Class != CaptureParseError {
		t.Fatalf("class = %v want CaptureParseError; err=%q", got.Class, got.Err)
	}
}

// TestCaptureTokenizerRejections — one case each for the shell
// constructs the tokenizer refuses, plus the argv-level parse errors
// (missing flag value, second positional, non-`recall query`
// command). All must land on CaptureParseError.
func TestCaptureTokenizerRejections(t *testing.T) {
	cases := []struct {
		name string
		cmd  string
	}{
		{"pipe", "recall query hello | wc"},
		{"redirection", "recall query hello > out.json"},
		{"logical-and", "recall query hello && echo ok"},
		{"command-substitution", "recall query $(whoami)"},
		{"env-assignment-prefix", "FOO=bar recall query hello"},
		{"unbalanced-quote", "recall query \"hello"},
		{"non-recall-query-command", "grep query hello"},
		{"flag-missing-value", "recall query hello --mode"},
		{"second-positional", "recall query hello world"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParseInvocation(tc.cmd)
			if got.Class != CaptureParseError {
				t.Fatalf("class = %v want CaptureParseError; err=%q; plan=%+v",
					got.Class, got.Err, got.Plan)
			}
		})
	}
}

// TestCaptureQuotedMultiWordPositional — a quoted multi-word
// positional tokenizes to a single Plan.Text with spaces preserved.
func TestCaptureQuotedMultiWordPositional(t *testing.T) {
	got := ParseInvocation("recall query \"error budget policy\" --mode lexical")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.Text != "error budget policy" {
		t.Fatalf("Plan.Text = %q, want %q", got.Plan.Text, "error budget policy")
	}
}

// TestCaptureNonBrowseEmptyTextParsesButErrorsInArgs — the
// PARSER accepts a non-browse mode with no text; Executor.Args is the
// layer that catches it. Together with the browse case above this
// proves the boundary between the two responsibilities.
func TestCaptureNonBrowseEmptyTextParsesButErrorsInArgs(t *testing.T) {
	got := ParseInvocation("recall query --mode lexical")
	if got.Class != CaptureOK {
		t.Fatalf("class = %v err=%q", got.Class, got.Err)
	}
	if got.Plan.Mode != "lexical" || got.Plan.Text != "" {
		t.Fatalf("Plan = %+v", got.Plan)
	}
	_, err := identityExecutor().Args(got.Plan)
	if err == nil {
		t.Fatal("Args accepted lexical mode with empty text; want error")
	}
	if !strings.Contains(err.Error(), "lexical") {
		t.Fatalf("Args error %q does not mention the mode", err)
	}
}

// TestCaptureTwoClassesMutuallyDistinguishable — one representative per
// class must arrive with a different Class discriminator, so downstream
// callers can branch on Class alone. Since there are exactly two
// classes: CaptureOK and CaptureParseError. The former `--filter` case
// (once CaptureUnmappedFlag) is now CaptureOK.
func TestCaptureTwoClassesMutuallyDistinguishable(t *testing.T) {
	ok := ParseInvocation("recall query hello --filter x")
	parseErr := ParseInvocation("recall query hello --nope")

	if ok.Class != CaptureOK {
		t.Fatalf("ok class = %v", ok.Class)
	}
	if len(ok.Plan.Filter) != 1 || ok.Plan.Filter[0] != "x" {
		t.Fatalf("ok Plan.Filter = %v, want [x]", ok.Plan.Filter)
	}
	if parseErr.Class != CaptureParseError {
		t.Fatalf("parseErr class = %v", parseErr.Class)
	}
	if ok.Class == parseErr.Class {
		t.Fatalf("classes collide: ok=%v parseErr=%v", ok.Class, parseErr.Class)
	}
	// The parse-error result carries a non-empty Err; the OK result
	// carries none.
	if parseErr.Err == "" {
		t.Fatal("parse-error result missing Err")
	}
	if ok.Err != "" {
		t.Fatalf("ok result has stray Err: %+v", ok)
	}
}
