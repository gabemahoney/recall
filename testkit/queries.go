package testkit

// Query-entry file format and loader (SR-10.1, SR-10.2).
//
// The seed query set lives at testkit/testdata/queries/<category>/*.jsonl,
// embedded into the package binary via //go:embed. Each *.jsonl file
// contains one entry per non-blank, non-comment line — the same on-disk
// shape as the corpus files so a reader familiar with one is immediately
// at home in the other. Comments (lines whose first non-whitespace rune
// is '#') and blank lines are ignored so entry files can carry
// authoring notes without a separate documentation file.
//
// # Entry shape
//
// One entry, written on one JSONL line, looks like this:
//
//	{
//	  "name":   "exact-token-positive",
//	  "mode":   "lexical",                 // "browse" | "lexical" | "semantic" | "hybrid"
//	                                       //   or OMITTED entirely (E3 default-mode: text+omitted
//	                                       //   resolves to semantic in core.Query.resolveMode).
//	  "text":   "topaz",                   // optional (browse omits it)
//	  "k":      10,                        // optional; 0 or missing == core.DefaultK
//	  "filter": {                          // all fields optional
//	    "source": "slackfake",
//	    "scope":  "eng-infra-emberwatch",
//	    "author": "mira.okafor",
//	    "after":  "2027-01-01T00:00:00Z",  // RFC3339
//	    "before": "2027-03-01T00:00:00Z",
//	    "pairs":  [{"key":"severity","value":"sev3"}]
//	  },
//	  "expected": {
//	    "ordering": "exact"  |  "set"  |  "empty",
//	    "items":    ["corp-infra-canary-flag", "corp-infra-oncall-boot"]
//	  },
//	  "fake_tier_only": false,             // optional; opts out of the
//	                                       //   tier-portability rule for
//	                                       //   semantic entries (see below).
//	  "setup_annotations": [               // optional; E9 extension.
//	    {
//	      "item": "corp-...",              //   corpus external ID (any
//	                                       //   loaded corpus item; the
//	                                       //   runner resolves it via
//	                                       //   (SourceSlackfake, external-id)
//	                                       //   through the REAL core.Annotate
//	                                       //   entry point).
//	      "tags":    ["annot-fixture-..."],
//	      "entries": [{"key":"...","value":"..."}]
//	    }
//	  ]
//	}
//
// Field semantics (loud validation names entry+field for every violation):
//
//   - name       — required, unique per file. Used verbatim in runner
//                  failure messages and t.Run subtest names.
//   - mode       — required. Enforced against the coretype.RetrievalMode
//                  enum here at load time so a typo can never reach core.
//   - text       — optional. Browse entries omit it; text modes require
//                  it (missing text on a lexical entry is a load error).
//   - k          — optional. Zero (or omitted) means "use core.DefaultK".
//                  A negative k or k>core.MaxK fails at load, naming k.
//   - filter     — optional; every sub-field is optional. RFC3339
//                  timestamps parse loudly (bad string names the field).
//   - setup_annotations — OPTIONAL (E9). List of setup steps the runner
//                  applies BEFORE executing the query, one core.Annotate
//                  call per step, via the (source, external-id) reference
//                  form using SourceSlackfake as the source. Loader
//                  validation rejects a dangling item reference (item
//                  not present in the loaded corpus) naming entry+field;
//                  a step with zero tags AND zero entries is rejected
//                  the same way core.Annotate would reject it (zero-
//                  payload). The runner threads any core.Annotate error
//                  into the entry's failure message — a setup failure
//                  is a hard fail for that entry, not a silently skipped
//                  precondition. Per-entry temp-state isolation follows
//                  the existing convention (idempotency + entry-scoped
//                  tag/key names in constants.go make shared-harness
//                  re-runs safe).
//   - expected   — required. `ordering` chooses how the runner interprets
//                  `items`:
//                    * "exact" — the first len(items) envelopes must have
//                      exactly these external IDs, in this order. Extra
//                      trailing envelopes are permitted (a lexical query
//                      may return additional less-relevant matches below
//                      the pinned prefix); asserting the full result set
//                      belongs on a per-test opt-in, not the default.
//                    * "set"   — every listed external ID must appear
//                      somewhere in the returned top-k. Order among them
//                      is unconstrained. This is the PRD's "required IDs
//                      within top-k, order unconstrained" flavor.
//                    * "empty" — the result must be an empty envelope
//                      slice. `items` is required to be empty for
//                      "empty" so a stray ID next to ordering="empty"
//                      fails at load rather than being silently ignored.
//
// # Tier-portability rule (E3, semantic mode)
//
// Semantic entries default to a tier-portable posture: set-membership
// (ordering=set) or expected-empty (ordering=empty). A semantic entry
// with ordering=exact is REJECTED at load unless it opts in by
// setting fake_tier_only=true. The reason: the concept-basis fake
// embedder produces a deterministic rank order that a real embedding
// model (e.g. Qwen3 via TEI) need not preserve, and a fake-tier-only
// exact-order expectation quietly breaks the E16 real-model gate.
// Non-semantic modes (browse / lexical / hybrid) are unaffected.
//
// # Forward compatibility
//
// Fields are additive: E3–E6 (semantic, hybrid, recency, ...) grow the
// entry by adding fields to this struct; renaming or removing a field
// is a breaking change to every entry file. The Unmarshal path uses
// json.Decoder with DisallowUnknownFields so a typo in an entry file
// fails at load with a clear "unknown field" error rather than a
// mysteriously-passing empty expectation.
//
// # Reference resolution
//
// Every expected external ID is resolved against the corpus Handle at
// load time — a dangling reference (external ID not present in the
// loaded corpus) fails the load naming the entry and the offending ID.
// The resolved coretype.Item.ID is stored on the loaded entry so the
// runner does not touch the Handle again while comparing.

import (
	"bufio"
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
)

// queriesFS embeds every *.jsonl entry file under testdata/queries/
// (recursive, so each category subdirectory is picked up automatically).
// The choice mirrors corpusFS: //go:embed resolves at compile time and
// leaves LoadQueries callable from any working directory.
//
//go:embed testdata/queries
var queriesFS embed.FS

// queriesDir is the embed sub-path where entry files live. Kept
// alongside corpusDir as the single edit point if the layout ever moves.
const queriesDir = "testdata/queries"

// QueryOrdering pins how the runner compares expected item IDs against
// the returned envelopes. See the file-format doc-comment above for
// exact semantics.
type QueryOrdering string

const (
	// OrderingExact — the first N envelopes (N = len(expected.items))
	// must have exactly the expected IDs in this order.
	OrderingExact QueryOrdering = "exact"

	// OrderingSet — every expected ID must appear somewhere in the
	// returned top-k; relative order is unconstrained.
	OrderingSet QueryOrdering = "set"

	// OrderingEmpty — the query must return no envelopes.
	OrderingEmpty QueryOrdering = "empty"

	// OrderingRecencyDelta — the entry must be re-run with and without
	// its half_life_days knob; every expected.items ID must appear in
	// BOTH result sets AND its ordinal rank in the biased run must be
	// strictly less than in the unbiased run (SR-10.4 "≥1 doc changes
	// ordinal rank, recent moves up"). Requires half_life_days > 0 at
	// load time — the runner has nothing to compare against otherwise.
	OrderingRecencyDelta QueryOrdering = "recency_delta"

	// OrderingRecencyNoop — the entry must be re-run with and without
	// its half_life_days knob; the two envelope sequences (by item ID)
	// must be identical (SR-10.4 no-op equality for time-range and
	// browse). Requires half_life_days > 0 at load time — a no-op
	// assertion with the parameter absent from both sides would prove
	// nothing about the SR-5.3 guard actually firing. expected.items is
	// unused for this ordering; the loader requires it to be empty so a
	// stray ID next to recency_noop fails at load rather than being
	// silently ignored.
	OrderingRecencyNoop QueryOrdering = "recency_noop"
)

// QueryEntry is one loaded, validated entry. External IDs on
// Expected.Items have been resolved to internal store IDs at load time
// (Expected.ItemIDs) so the runner does not need the Handle to compare.
type QueryEntry struct {
	// File is the embedded path this entry was loaded from (relative
	// to queriesDir), included in every runner diagnostic so a failure
	// points back at the offending line.
	File string
	// Line is the 1-based line number within File.
	Line int
	// Category is File's first path segment (subdirectory name). Empty
	// when the entry file sits directly under queriesDir.
	Category string

	// Name — see file-format doc-comment.
	Name string
	// Mode — validated against coretype.RetrievalMode. A missing mode
	// field on-disk parses as RetrievalModeUnspecified — a semantic
	// entry can lock the sentinel-removal default-mode behavior by
	// omitting the field entirely.
	Mode coretype.RetrievalMode
	// Text — optional query payload.
	Text string
	// K — 0 means "use core.DefaultK".
	K int
	// FilterSpec — assembled into a core.Filter by the runner via
	// core.NewFilter (which owns the last-mile validation). We keep the
	// spec form so a future entry field maps into FilterSpec without a
	// second construction site.
	FilterSpec core.FilterSpec
	// Expected — the acceptance predicate for this entry.
	Expected ExpectedResult

	// SetupAnnotations is the ordered list of setup steps the runner
	// applies (through the REAL core.Annotate entry point) BEFORE
	// executing the query. Nil / empty means "no setup" and is the
	// pre-E9 default (existing entry files load unmodified).
	SetupAnnotations []SetupAnnotation

	// FakeTierOnly opts an entry out of the tier-portability rule that
	// forbids strict-order (ordering=exact) expectations on semantic
	// entries. Fake-tier-only entries are executed only against the
	// deterministic concept-basis fake embedder; a real TEI model may
	// not preserve their exact rank order. Default false — a semantic
	// entry with ordering=exact and this flag unset fails at load.
	FakeTierOnly bool

	// Paginate flips the runner into two-page-walk mode (SR-10.4). A
	// paginated entry asserts:
	//   * page 1 returns HasMore=true with a non-nil cursor;
	//   * page 2 (resumed via that cursor) returns HasMore=false with
	//     NextCursor==nil (the design pin "cursor field ABSENT on the
	//     final page");
	//   * the concatenation of the two pages has no overlapping item
	//     IDs (SR-5.4 no-double-delivery);
	//   * the union of the two pages equals Expected.ItemIDs EXACTLY —
	//     no omission and no extra rows — so a store regression that
	//     silently loses a row or a codec regression that walks past
	//     the requested filter both surface here.
	//
	// Loader constraints (fail loud at load):
	//   * K must be > 0 so the page-size arithmetic is deterministic —
	//     a paginated entry cannot rely on the DefaultK sentinel.
	//   * Ordering must be "set" — pagination's contract is union
	//     membership; per-page order is exercised by the pipeline's
	//     own ordering tests and this entry deliberately does not
	//     re-pin it.
	//   * SetupAnnotations must be empty — pagination entries are a
	//     pure browse/rank walk over the seed corpus today; a future
	//     paginated-with-annotations entry can lift this by extending
	//     both the loader validation and the runner's setup step to
	//     be idempotent across pages.
	Paginate bool

	// ExpectedChunks pins one-or-more CHUNK envelopes in the returned
	// result set (E7). Each entry names the constituent external IDs in
	// their canonical (chronological) order plus the matched-constituent
	// subset in constituent order. Populated by the loader from the
	// on-disk `expected_chunks` optional field.
	//
	// Runner-side semantics (see queryrunner.go):
	//   - Every ChunkExpectation must map to some envelope in the result
	//     set whose Constituents ItemID sequence == ConstituentIDs AND
	//     whose MatchedConstituents ItemID sequence == MatchedIDs.
	//   - The matched envelope must carry a non-nil TimestampRange
	//     (SR-5.5 chunk-vs-singleton discriminator).
	//   - No constituent of a matched chunk may co-occur as the first
	//     constituent of ANY OTHER envelope in the result set (SR-5.4
	//     within-page pin).
	ExpectedChunks []ChunkExpectation

	// HalfLifeDays > 0 arms the SR-5.3 recency-bias decay stage when
	// the runner dispatches through core.QueryPage (E6). 0 is the
	// disabled sentinel — the field was omitted from the entry file and
	// the runner takes the un-decayed path. Loader-time validation
	// rejects <=0, ±Inf, and NaN when the field is present, mirroring
	// the CLI guard in cmd/recall/query.go so a mis-authored entry
	// never reaches the runner (the presence-vs-omission distinction
	// is carried by the rawEntry pointer field — an on-disk explicit
	// `"half_life_days":0` is a load error, whereas OMISSION defaults
	// to disabled and imposes no validation).
	HalfLifeDays float64
}

// ChunkExpectation pins one chunk envelope's constituent order and
// matched-constituent list. External IDs (Constituents / Matched) are
// resolved against the corpus Handle at load time to internal
// coretype.Item.ID values (ConstituentIDs / MatchedIDs) so the runner
// can compare against Envelope.Constituents / MatchedConstituents
// without a Handle round-trip.
//
// Matched MUST be a subset of Constituents (loader-enforced) and
// appear in the SAME order — SR-5.2's "in constituent order" rule.
type ChunkExpectation struct {
	// Constituents is the ordered list of external IDs the chunk
	// envelope is expected to carry, in chronological order (chunker
	// write-time order).
	Constituents []string
	// ConstituentIDs is Constituents resolved to internal IDs.
	ConstituentIDs []int64
	// Matched is the subset of Constituents whose text is expected to
	// have passed the query filter (SR-5.2's MatchedConstituents),
	// preserved in constituent order.
	Matched []string
	// MatchedIDs is Matched resolved to internal IDs.
	MatchedIDs []int64
	// TopicSummary optionally pins the chunk envelope's TopicSummary
	// field (E8 Task 3). Empty (default) — no comparison. Non-empty —
	// the runner asserts envelope.TopicSummary == TopicSummary exactly.
	// See rawChunkExpect doc-comment for authoring guidance.
	TopicSummary string
}

// SetupAnnotation is one loaded, validated setup step. Item is the
// corpus external ID as authored on-disk; ItemID is that external ID
// resolved against the Handle at load time so the runner does not need
// the Handle to build the core.Annotate reference (the runner still
// uses the external form on the annotate call so the loader-level
// validation matches the runtime resolution path).
type SetupAnnotation struct {
	// Item is the corpus external ID naming the target of the annotate
	// step. Guaranteed to resolve against the loaded corpus at load
	// time (dangling references fail the load).
	Item string
	// ItemID is the resolved coretype.Item.ID. Retained for
	// diagnostics; the runner still calls core.Annotate through the
	// (source, external-id) form so the write path proves the reference
	// resolves end-to-end.
	ItemID int64
	// Tags is the bare-tag payload for this step.
	Tags []string
	// Entries is the kv-entry payload for this step. Value may be the
	// empty string (SR-1.6 key-exists marker).
	Entries []SetupAnnotationEntry
}

// SetupAnnotationEntry mirrors core.AnnotateEntry on the loader side;
// separate type keeps the on-disk shape independent of the internal/core
// import graph (loaded QueryEntry can be inspected without importing
// internal/core from a caller that only reads entries).
type SetupAnnotationEntry struct {
	Key   string
	Value string
}

// ExpectedResult carries both the file-authored expectation (Ordering,
// Items as external IDs — good for logs) AND the resolved internal
// item IDs the runner compares against.
type ExpectedResult struct {
	Ordering QueryOrdering
	// Items is the ordered list of external IDs as written in the file.
	// The runner uses it only for human-readable diagnostics; ID
	// comparison uses ItemIDs.
	Items []string
	// ItemIDs is Items resolved to internal coretype.Item.ID values via
	// the corpus Handle at load time. Positionally aligned with Items.
	ItemIDs []int64
}

// ------------------------------------------------------------------
// On-disk shapes. Separate from QueryEntry because entry files carry
// external IDs while the loaded entry carries resolved internal IDs.
// ------------------------------------------------------------------

type rawEntry struct {
	Name             string             `json:"name"`
	Mode             string             `json:"mode,omitempty"`
	Text             string             `json:"text,omitempty"`
	K                int                `json:"k,omitempty"`
	Filter           *rawFilter         `json:"filter,omitempty"`
	Expected         rawExpected        `json:"expected"`
	FakeTierOnly     bool               `json:"fake_tier_only,omitempty"`
	HalfLifeDays     *float64           `json:"half_life_days,omitempty"`
	Paginate         bool               `json:"paginate,omitempty"`
	SetupAnnotations []rawSetupAnnotate `json:"setup_annotations,omitempty"`
	ExpectedChunks   []rawChunkExpect   `json:"expected_chunks,omitempty"`
}

// rawChunkExpect is the on-disk shape of one chunk-envelope pin.
// External IDs are authored verbatim; the loader resolves them and
// verifies matched ⊆ constituents in constituent order.
//
// TopicSummary (optional, E8 Task 3) pins the chunk envelope's
// TopicSummary field byte-exactly. Empty (default / field omitted) —
// the runner skips the summary comparison so pre-E8 entries load and
// pass unchanged. Non-empty — the loaded envelope's TopicSummary MUST
// equal this string exactly. The value is expected to be the
// deterministic fake-LLM output (e.g. a canned WithSummaryFunc string);
// the acceptance test that authored the entry is responsible for
// wiring the fake so the persisted summary matches.
type rawChunkExpect struct {
	Constituents []string `json:"constituents"`
	Matched      []string `json:"matched"`
	TopicSummary string   `json:"topic_summary,omitempty"`
}

// rawSetupAnnotate is the on-disk shape of one setup-annotate step.
// External ID naming aligns with the corpus / core.Annotate boundary
// (source is not authored — the runner supplies SourceSlackfake, the
// only source in the seed corpus).
type rawSetupAnnotate struct {
	Item    string            `json:"item"`
	Tags    []string          `json:"tags,omitempty"`
	Entries []rawSetupKVEntry `json:"entries,omitempty"`
}

type rawSetupKVEntry struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type rawFilter struct {
	Source string  `json:"source,omitempty"`
	Scope  string  `json:"scope,omitempty"`
	Author string  `json:"author,omitempty"`
	After  string  `json:"after,omitempty"`
	Before string  `json:"before,omitempty"`
	Pairs  []rawKV `json:"pairs,omitempty"`
}

// rawKV mirrors the C1 wire shape {key, value?}: an ABSENT value means
// any-value key-exists (core.KV{ValueSet:false}); a present value —
// including the empty string — means strict equality.
type rawKV struct {
	Key   string  `json:"key"`
	Value *string `json:"value,omitempty"`
}

type rawExpected struct {
	Ordering string   `json:"ordering"`
	Items    []string `json:"items"`
}

// LoadQueries parses every entry file under testkit/testdata/queries/
// (all categories/subdirectories) and returns the validated entries in
// stable file-then-line order. Every expected external ID is resolved
// against h.Items — a dangling reference fatals via tb.
//
// LoadQueries fatals via tb on ANY error; a broken entry file must
// never silently degrade a test suite into "passed because it ran
// nothing".
func LoadQueries(tb testing.TB, h *Handle) []QueryEntry {
	tb.Helper()
	return loadQueries(tb, h, "")
}

// LoadQueriesInCategory returns only entries whose category (top-level
// subdirectory under queriesDir) matches. Callers use this to scope a
// suite to e.g. lexical entries without importing entry names.
func LoadQueriesInCategory(tb testing.TB, h *Handle, category string) []QueryEntry {
	tb.Helper()
	if category == "" {
		tb.Fatalf("testkit.LoadQueriesInCategory: empty category")
	}
	return loadQueries(tb, h, category)
}

func loadQueries(tb testing.TB, h *Handle, category string) []QueryEntry {
	tb.Helper()
	entries, err := loadQueriesFromFS(queriesFS, queriesDir, h, category)
	if err != nil {
		tb.Fatalf("testkit.LoadQueries: %v", err)
	}
	return entries
}

// loadQueriesFromFS is the fs.FS-parameterized core of LoadQueries. It
// exists as an unexported seam so testkit self-tests can drive the
// loader over synthetic bad JSONL via fstest.MapFS without editing the
// embedded fixture set.
func loadQueriesFromFS(fsys fs.FS, dir string, h *Handle, category string) ([]QueryEntry, error) {
	var files []string
	if err := fs.WalkDir(fsys, dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".jsonl") {
			return nil
		}
		files = append(files, p)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("walk queries dir: %w", err)
	}
	sort.Strings(files)

	var out []QueryEntry
	for _, f := range files {
		rel := strings.TrimPrefix(f, dir+"/")
		cat := ""
		if i := strings.Index(rel, "/"); i > 0 {
			cat = rel[:i]
		}
		if category != "" && cat != category {
			continue
		}

		data, err := fs.ReadFile(fsys, f)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", rel, err)
		}
		es, err := parseEntryFile(rel, cat, data, h)
		if err != nil {
			return nil, err
		}
		out = append(out, es...)
	}
	return out, nil
}

// parseEntryFile handles line-by-line comment/blank stripping and per-
// entry validation. It returns entries in source-order; a broken entry
// aborts the whole file so no partially-valid subset ever slips
// through.
func parseEntryFile(relPath, category string, data []byte, h *Handle) ([]QueryEntry, error) {
	var out []QueryEntry
	seenNames := map[string]int{}

	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := sc.Bytes()
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 {
			continue
		}
		if trimmed[0] == '#' {
			continue
		}

		var raw rawEntry
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("%s:%d: parse entry: %w", relPath, lineNo, err)
		}
		entry, err := validateAndResolve(raw, h)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", relPath, lineNo, err)
		}
		if prev, dup := seenNames[entry.Name]; dup {
			return nil, fmt.Errorf("%s:%d: duplicate entry name %q (first seen at line %d)",
				relPath, lineNo, entry.Name, prev)
		}
		seenNames[entry.Name] = lineNo
		entry.File = relPath
		entry.Line = lineNo
		entry.Category = category
		out = append(out, entry)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%s: scan: %w", relPath, err)
	}
	return out, nil
}

// validateAndResolve enforces every field-level rule and turns the
// on-disk shape into a QueryEntry with resolved internal item IDs.
func validateAndResolve(raw rawEntry, h *Handle) (QueryEntry, error) {
	if strings.TrimSpace(raw.Name) == "" {
		return QueryEntry{}, fmt.Errorf("entry.name: empty")
	}

	mode := coretype.RetrievalMode(raw.Mode)
	switch mode {
	case coretype.RetrievalModeUnspecified,
		coretype.RetrievalModeBrowse,
		coretype.RetrievalModeLexical,
		coretype.RetrievalModeSemantic,
		coretype.RetrievalModeHybrid:
	default:
		return QueryEntry{}, fmt.Errorf("entry %q: mode: unknown mode %q "+
			"(want one of browse/lexical/semantic/hybrid, or omit for default-mode)", raw.Name, raw.Mode)
	}

	// Text is required for every text-carrying mode and forbidden for
	// browse — a lexical entry with no text would silently degenerate
	// to browse inside core.Query.resolveMode, which is exactly the
	// kind of "passing because it changed shape" failure this loader
	// exists to prevent. Unspecified (mode omitted) is the E3
	// default-mode sentinel-removal case: core resolves text+Unspecified
	// to semantic, so we still require text.
	textPresent := strings.TrimSpace(raw.Text) != ""
	if mode == coretype.RetrievalModeBrowse && textPresent {
		return QueryEntry{}, fmt.Errorf("entry %q: text: browse mode must omit text", raw.Name)
	}
	if mode != coretype.RetrievalModeBrowse && !textPresent {
		modeLabel := string(mode)
		if modeLabel == "" {
			modeLabel = "default (unspecified)"
		}
		return QueryEntry{}, fmt.Errorf("entry %q: text: %s mode requires non-empty text",
			raw.Name, modeLabel)
	}

	if raw.K < 0 {
		return QueryEntry{}, fmt.Errorf("entry %q: k: negative (%d)", raw.Name, raw.K)
	}
	if raw.K > core.MaxK {
		return QueryEntry{}, fmt.Errorf("entry %q: k: %d exceeds MaxK=%d", raw.Name, raw.K, core.MaxK)
	}

	spec, err := buildFilterSpec(raw.Filter)
	if err != nil {
		return QueryEntry{}, fmt.Errorf("entry %q: filter: %w", raw.Name, err)
	}
	// Round-trip through NewFilter so the on-disk filter is subject to
	// the same validation the CLI applies (empty pair key rejected).
	if _, err := core.NewFilter(spec); err != nil {
		return QueryEntry{}, fmt.Errorf("entry %q: filter: %w", raw.Name, err)
	}

	expected, err := resolveExpected(raw.Name, raw.Expected, h)
	if err != nil {
		return QueryEntry{}, err
	}

	// Tier-portability rule (E3): a real embedding model may not
	// preserve the fake's exact rank order, so semantic entries default
	// to set-membership / expected-empty. An entry that genuinely needs
	// to pin fake-tier rank order must opt in with fake_tier_only=true
	// — an audit knob, not a workaround. Non-semantic modes are
	// unaffected.
	effectiveSemantic := mode == coretype.RetrievalModeSemantic ||
		(mode == coretype.RetrievalModeUnspecified && textPresent)
	if effectiveSemantic && expected.Ordering == OrderingExact && !raw.FakeTierOnly {
		return QueryEntry{}, fmt.Errorf(
			"entry %q: expected.ordering: semantic entries reject strict-order "+
				"expectations (tier-portability rule — a real embedding model may "+
				"not preserve the fake's rank order); use ordering=set for "+
				"top-k set membership, or set fake_tier_only=true to opt in to "+
				"fake-tier-only rank-order pinning",
			raw.Name)
	}

	setup, err := resolveSetupAnnotations(raw.Name, raw.SetupAnnotations, h)
	if err != nil {
		return QueryEntry{}, err
	}

	// Paginated-entry constraints (SR-10.4). Each is a loader-time
	// invariant, not a runtime assertion — a paginated entry that
	// slipped through with k=0 would silently take DefaultK inside
	// core.QueryPage, hiding schema drift under a "works today" alibi.
	if raw.Paginate {
		if raw.K <= 0 {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: paginate: k must be > 0 on a paginated entry "+
					"(got %d) — the page-size must be pinned so the "+
					"two-page-walk assertion is deterministic",
				raw.Name, raw.K)
		}
		if expected.Ordering != OrderingSet {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: paginate: expected.ordering must be %q on a "+
					"paginated entry (got %q) — pagination's contract is "+
					"union membership across pages, not per-page order",
				raw.Name, OrderingSet, expected.Ordering)
		}
		if len(setup) > 0 {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: paginate: setup_annotations must be empty on a "+
					"paginated entry (got %d step(s)) — no shipped "+
					"paginated entry uses setup today; lift this when the "+
					"runner learns idempotent-across-pages setup",
				raw.Name, len(setup))
		}
	}

	// Half-life validation (SR-5.3 surface parity at the testkit
	// schema layer, mirroring the CLI guard in cmd/recall/query.go).
	// The pointer-vs-value distinction on rawEntry.HalfLifeDays keeps
	// "field omitted" (nil → disabled) separate from an explicit
	// on-disk `"half_life_days":0` (rejected as a mis-authored
	// disabled sentinel that would silently no-op the decay stage the
	// entry claims to exercise). ±Inf and NaN are rejected here so
	// they can never reach core.QueryPage's HalfLifeDays field — the
	// CLI rejects them at parse time; the entry-file surface must
	// reject them at load time for the same reason.
	var halfLifeDays float64
	if raw.HalfLifeDays != nil {
		v := *raw.HalfLifeDays
		switch {
		case math.IsNaN(v):
			return QueryEntry{}, fmt.Errorf(
				"entry %q: half_life_days: must be a positive finite number (got NaN)",
				raw.Name)
		case math.IsInf(v, 0):
			return QueryEntry{}, fmt.Errorf(
				"entry %q: half_life_days: must be a positive finite number (got %v)",
				raw.Name, v)
		case v <= 0:
			return QueryEntry{}, fmt.Errorf(
				"entry %q: half_life_days: must be > 0 (got %v)", raw.Name, v)
		}
		halfLifeDays = v
	}

	// Recency-ordering entries require half_life_days > 0 on-disk —
	// a recency assertion with the parameter absent from both the
	// biased and unbiased side would prove nothing about the SR-5.3
	// guard actually firing. Non-recency orderings ignore the field
	// and are unaffected.
	if expected.Ordering == OrderingRecencyDelta || expected.Ordering == OrderingRecencyNoop {
		if halfLifeDays <= 0 {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: half_life_days: %s ordering requires an explicit "+
					"positive half_life_days field (the runner needs a value to "+
					"pass into the biased leg of the on/off comparison)",
				raw.Name, expected.Ordering)
		}
	}
	// Recency-noop expects biased/unbiased byte-identity on the item-ID
	// sequence, not a top-k membership check — expected.items is unused
	// and must be empty so a stray ID next to recency_noop can never
	// silently pass. Recency-delta REQUIRES expected.items (the risers)
	// — enforced via resolveExpected's "non-empty for non-empty
	// orderings" path.
	if expected.Ordering == OrderingRecencyNoop && len(expected.Items) > 0 {
		return QueryEntry{}, fmt.Errorf(
			"entry %q: expected.items: must be empty when ordering=%s (got %d) — "+
				"the assertion is biased-vs-unbiased envelope-order identity, "+
				"not a membership check",
			raw.Name, OrderingRecencyNoop, len(expected.Items))
	}

	chunks, err := resolveChunkExpectations(raw.Name, raw.ExpectedChunks, h)
	if err != nil {
		return QueryEntry{}, err
	}

	return QueryEntry{
		Name:             raw.Name,
		Mode:             mode,
		Text:             raw.Text,
		K:                raw.K,
		FilterSpec:       spec,
		Expected:         expected,
		FakeTierOnly:     raw.FakeTierOnly,
		Paginate:         raw.Paginate,
		SetupAnnotations: setup,
		HalfLifeDays:     halfLifeDays,
		ExpectedChunks:   chunks,
	}, nil
}

// resolveChunkExpectations validates the on-disk chunk-envelope pins
// and resolves their external IDs against the corpus Handle.
// A dangling ID, an empty constituent list, or a Matched entry not
// present in Constituents (or out of constituent order) fails at load
// naming entry+field.
func resolveChunkExpectations(entryName string, raw []rawChunkExpect, h *Handle) ([]ChunkExpectation, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]ChunkExpectation, 0, len(raw))
	for i, r := range raw {
		if len(r.Constituents) < 2 {
			return nil, fmt.Errorf(
				"entry %q: expected_chunks[%d].constituents: need >=2 (got %d) — "+
					"a chunk envelope wraps a multi-item span",
				entryName, i, len(r.Constituents))
		}
		conIDs := make([]int64, 0, len(r.Constituents))
		conSet := map[string]int{} // ext -> position in Constituents
		for j, ext := range r.Constituents {
			it, ok := h.Items[ext]
			if !ok {
				return nil, fmt.Errorf(
					"entry %q: expected_chunks[%d].constituents[%d]: unknown external ID %q",
					entryName, i, j, ext)
			}
			conIDs = append(conIDs, it.ID)
			conSet[ext] = j
		}
		if len(r.Matched) == 0 {
			return nil, fmt.Errorf(
				"entry %q: expected_chunks[%d].matched: empty (must list ≥1 constituent that passed the filter)",
				entryName, i)
		}
		matchedIDs := make([]int64, 0, len(r.Matched))
		lastPos := -1
		for j, ext := range r.Matched {
			pos, in := conSet[ext]
			if !in {
				return nil, fmt.Errorf(
					"entry %q: expected_chunks[%d].matched[%d]: %q is not one of the listed constituents",
					entryName, i, j, ext)
			}
			if pos <= lastPos {
				return nil, fmt.Errorf(
					"entry %q: expected_chunks[%d].matched: entries must appear in constituent order (SR-5.2)",
					entryName, i)
			}
			lastPos = pos
			matchedIDs = append(matchedIDs, h.Items[ext].ID)
		}
		out = append(out, ChunkExpectation{
			Constituents:   append([]string(nil), r.Constituents...),
			ConstituentIDs: conIDs,
			Matched:        append([]string(nil), r.Matched...),
			MatchedIDs:     matchedIDs,
			TopicSummary:   r.TopicSummary,
		})
	}
	return out, nil
}

// resolveSetupAnnotations validates each raw setup-annotate step and
// resolves its item reference against the corpus Handle. A dangling
// item reference, an empty item field, an empty tag, an empty entry
// key, or a zero-payload step (no tags AND no entries) is a load
// error naming entry+field per the loader's fail-loud convention.
func resolveSetupAnnotations(entryName string, raw []rawSetupAnnotate, h *Handle) ([]SetupAnnotation, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]SetupAnnotation, 0, len(raw))
	for i, r := range raw {
		if strings.TrimSpace(r.Item) == "" {
			return nil, fmt.Errorf(
				"entry %q: setup_annotations[%d].item: empty", entryName, i)
		}
		it, ok := h.Items[r.Item]
		if !ok {
			return nil, fmt.Errorf(
				"entry %q: setup_annotations[%d].item: unknown external ID %q "+
					"(not in loaded corpus)", entryName, i, r.Item)
		}
		for j, t := range r.Tags {
			if strings.TrimSpace(t) == "" {
				return nil, fmt.Errorf(
					"entry %q: setup_annotations[%d].tags[%d]: empty or whitespace-only",
					entryName, i, j)
			}
		}
		entries := make([]SetupAnnotationEntry, 0, len(r.Entries))
		for j, e := range r.Entries {
			if e.Key == "" {
				return nil, fmt.Errorf(
					"entry %q: setup_annotations[%d].entries[%d].key: empty",
					entryName, i, j)
			}
			entries = append(entries, SetupAnnotationEntry{Key: e.Key, Value: e.Value})
		}
		if len(r.Tags) == 0 && len(entries) == 0 {
			return nil, fmt.Errorf(
				"entry %q: setup_annotations[%d]: at least one tag or entry is required "+
					"(zero-payload step would be rejected by core.Annotate at runtime)",
				entryName, i)
		}
		out = append(out, SetupAnnotation{
			Item:    r.Item,
			ItemID:  it.ID,
			Tags:    append([]string(nil), r.Tags...),
			Entries: entries,
		})
	}
	return out, nil
}

func buildFilterSpec(rf *rawFilter) (core.FilterSpec, error) {
	if rf == nil {
		return core.FilterSpec{}, nil
	}
	spec := core.FilterSpec{
		Source: rf.Source,
		Scope:  rf.Scope,
		Author: rf.Author,
	}
	if rf.After != "" {
		t, err := time.Parse(time.RFC3339, rf.After)
		if err != nil {
			return core.FilterSpec{}, fmt.Errorf("after: %w", err)
		}
		spec.After = t
	}
	if rf.Before != "" {
		t, err := time.Parse(time.RFC3339, rf.Before)
		if err != nil {
			return core.FilterSpec{}, fmt.Errorf("before: %w", err)
		}
		spec.Before = t
	}
	for i, p := range rf.Pairs {
		if p.Key == "" {
			return core.FilterSpec{}, fmt.Errorf("pairs[%d].key: empty", i)
		}
		kv := core.KV{Key: p.Key}
		if p.Value != nil {
			kv.Value = *p.Value
			kv.ValueSet = true
		}
		spec.Pairs = append(spec.Pairs, kv)
	}
	return spec, nil
}

func resolveExpected(name string, raw rawExpected, h *Handle) (ExpectedResult, error) {
	ordering := QueryOrdering(raw.Ordering)
	switch ordering {
	case OrderingExact, OrderingSet, OrderingEmpty,
		OrderingRecencyDelta, OrderingRecencyNoop:
	default:
		return ExpectedResult{}, fmt.Errorf("entry %q: expected.ordering: unknown %q "+
			"(want exact | set | empty | recency_delta | recency_noop)", name, raw.Ordering)
	}
	if ordering == OrderingEmpty && len(raw.Items) > 0 {
		return ExpectedResult{}, fmt.Errorf("entry %q: expected.items: must be empty when ordering=empty (got %d)",
			name, len(raw.Items))
	}
	// Non-empty orderings: exact | set | recency_delta each require at
	// least one expected item. recency_noop's items-must-be-empty rule
	// is enforced in validateAndResolve so this branch never sees it.
	if ordering != OrderingEmpty && ordering != OrderingRecencyNoop && len(raw.Items) == 0 {
		return ExpectedResult{}, fmt.Errorf("entry %q: expected.items: empty (use ordering=empty for a no-result assertion)",
			name)
	}

	ids := make([]int64, 0, len(raw.Items))
	for _, ext := range raw.Items {
		it, ok := h.Items[ext]
		if !ok {
			return ExpectedResult{}, fmt.Errorf("entry %q: expected.items: unknown external ID %q "+
				"(not in loaded corpus)", name, ext)
		}
		ids = append(ids, it.ID)
	}
	return ExpectedResult{
		Ordering: ordering,
		Items:    append([]string(nil), raw.Items...),
		ItemIDs:  ids,
	}, nil
}

// entriesJoin exists so runner failure messages can render an []string
// as `a, b, c` without pulling strings into that file's imports. Kept
// here because the loader is the only current caller besides the
// runner, and hiding it inside a printf format would obscure intent.
func entriesJoin(ss []string) string { return strings.Join(ss, ", ") }
