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

	// OrderingMaxTotalCap — the runner walks core.QueryPage pages until
	// HasMore=false and asserts total delivered envelopes ==
	// ExpectedTotal (last page must have HasMore=false and NextCursor
	// nil). Used for the SR-5.4 default cap (ExpectedTotal=100 against
	// the opt-in ChannelBulkNoiseFanout 110-item pool) and per-request
	// max_total override (entry sets MaxTotal, smaller ExpectedTotal).
	// expected.items MUST be empty — the assertion is a count and a
	// stray ID would be silently ignored. Requires k>0 at load time.
	OrderingMaxTotalCap QueryOrdering = "max_total_cap"

	// OrderingCursorRejection — the runner dispatches core.QueryPage
	// with a hand-crafted cursor token from entry.InvalidCursor and
	// asserts the returned error is a *core.CursorError whose Kind
	// matches ExpectedCursorErrorKind. expected.items MUST be empty.
	OrderingCursorRejection QueryOrdering = "cursor_rejection"

	// OrderingErrorCase — the runner builds a core.PageRequest that
	// forwards entry.RawHalfLifeDays verbatim (bypassing the loader's
	// half-life sanitiser) and asserts core.QueryPage returns a
	// non-nil error whose message contains ExpectedErrorSubstring.
	OrderingErrorCase QueryOrdering = "error_case"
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

	// ExpectedPages / ExpectedPageIDs (E16 t3.o7w.yr.sc.fb) pin the
	// per-page external-ID sequence for a paginated entry beyond the
	// baseline union pin. Length == 2 when set (two-page walk);
	// length == 0 preserves the pre-fb runner behaviour (union +
	// no-overlap only).
	ExpectedPages   [][]string
	ExpectedPageIDs [][]int64

	// ExpectedUnbiasedOrder / ExpectedBiasedOrder (E16 t3.o7w.yr.sc.g1)
	// pin the full per-leg envelope-ID rank order on a recency_delta
	// entry. Non-nil (and length-equal) on strengthened entries; nil
	// on baseline entries (runner keeps the pre-g1 ordinal-rank riser
	// check).
	ExpectedUnbiasedOrder    []string
	ExpectedBiasedOrder      []string
	ExpectedUnbiasedOrderIDs []int64
	ExpectedBiasedOrderIDs   []int64

	// SR-8 failure-matrix extension (t3.o7w.yr.sc.wu). Fault names the
	// fault mode the runner injects (via a testkit FaultMode constant);
	// ExpectedStatus pins the SR-8 status triple asserted across CLI,
	// MCP, and REST after injection; ExpectedQueryError is the reason
	// substring the runner must find in a refused-query error (empty
	// when the query path stays operational, in which case the entry's
	// Expected block describes a successful query). All three are the
	// zero value on non-failure-matrix entries — see
	// queries_failure_matrix.go for the full contract.
	Fault              FaultMode
	ExpectedStatus     *ExpectedStatusTriple
	ExpectedQueryError string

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

	// MaxTotal, when > 0, flows into core.PageRequest.MaxTotal on both
	// pagination and max-total-cap walks. Zero means the entry omitted
	// the field; the runner then leaves the field zero and core
	// applies its DefaultMaxTotal. Used by SR-5.4 override entries.
	MaxTotal int

	// ExpectedTotal is the delivery count OrderingMaxTotalCap asserts.
	// Required (>0) for max_total_cap; forbidden otherwise. Loader-
	// enforced.
	ExpectedTotal int

	// InvalidCursor is the hand-crafted cursor token an
	// OrderingCursorRejection entry submits to core.QueryPage. Loader
	// preserves it verbatim (empty string is a valid value — it maps
	// to CursorErrorKindEmpty).
	InvalidCursor string

	// ExpectedCursorErrorKind is the CursorErrorKind* label the runner
	// asserts on the returned *core.CursorError. Required for
	// OrderingCursorRejection; forbidden otherwise.
	ExpectedCursorErrorKind string

	// RawHalfLifeDays carries an on-disk half_life_days value that the
	// loader deliberately does NOT sanitise, so an OrderingErrorCase
	// entry can drive core.QueryPage down its runtime rejection path.
	// Pointer preserves absent-vs-explicit-zero: nil means the entry
	// omitted the field; *v is used verbatim.
	RawHalfLifeDays *float64

	// ExpectedErrorSubstring is the substring the runner requires the
	// returned error's Error() string to contain. Required for
	// OrderingErrorCase.
	ExpectedErrorSubstring string

	// IssuingSurface / ResumingSurface annotate paginated round-trip
	// entries with the surface names cross-surface acceptance tests
	// resume through (SR-10.4 CLI→REST and REST→CLI). At the unit tier
	// both legs execute via core.QueryPage — the acceptance-tier
	// cross_surface_cursor_test.go pins byte-parity across surfaces
	// independently. Loader validates against AllSurfaceLabels.
	IssuingSurface  string
	ResumingSurface string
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

	// TopicSummaryContains is a list of substrings ALL of which must
	// appear in the envelope's TopicSummary. Only consulted when
	// TopicSummary is empty (see rawChunkExpect for the precedence
	// rule). Empty (default) — no comparison.
	TopicSummaryContains []string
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

	// ExpectedPages (optional, E16 t3.o7w.yr.sc.fb) pins the per-page
	// external-ID sequences on a paginated entry beyond the loader's
	// baseline union-membership check. When present, must be exactly
	// two sub-arrays (the two-page walk that Paginate authors); each
	// sub-array is the exact expected external-ID sequence for that
	// page's envelopes (order preserved, one entry per envelope). The
	// runner asserts page 1's returned IDs == ExpectedPages[0] and page
	// 2's returned IDs == ExpectedPages[1] in exact order — stronger
	// than the union pin, so an SR-5.4 regression that shuffled which
	// envelope landed on which page is caught here even though the
	// union still matches.
	//
	// Loader validation (fail loud):
	//   - Only valid when Paginate is true.
	//   - Exactly 2 sub-arrays.
	//   - Every ID resolves against the corpus (dangling → load error).
	//   - Union of the two sub-arrays must equal expected.items as a
	//     set — belt-and-braces against a stale per-page pin drifting
	//     out of sync with the union pin.
	//   - No duplicate IDs across the two pages (SR-5.4 no-overlap
	//     invariant at the schema layer).
	ExpectedPages [][]string `json:"expected_pages,omitempty"`

	// ExpectedUnbiasedOrder / ExpectedBiasedOrder (optional, E16
	// t3.o7w.yr.sc.g1) strengthen a recency_delta entry from the
	// baseline "expected riser moves up in ordinal rank" into a full
	// per-leg exact-order pin. When present, the runner asserts:
	//   - unbiased envelope-ID sequence == ExpectedUnbiasedOrder exactly
	//   - biased envelope-ID sequence == ExpectedBiasedOrder exactly
	// so both ranked lists are recorded and mechanically checked
	// (SR-10.4: "recency on/off with recorded ranking delta").
	//
	// Loader validation (fail loud):
	//   - Only valid on recency_delta entries. recency_noop is byte-
	//     identity biased vs unbiased; per-leg exact pins would be
	//     redundant there.
	//   - Both fields must be either both empty (baseline behavior —
	//     just the ordinal-rank riser check) or both non-empty; a
	//     one-sided pin would leave the counterparty unchecked.
	//   - Every ID resolves against the corpus.
	//   - The two lists must have the same length (comparing two rank
	//     orders of different depth is meaningless).
	//   - Every expected.items riser (the "moves up" set) must appear
	//     in BOTH lists; belt-and-braces so a stale expected.items
	//     drift is caught at load rather than at run time.
	//   - The lists must actually DIFFER in position of at least one
	//     ID — a delta entry pinning identical orders on both legs
	//     is authoring nonsense that the loader must reject.
	ExpectedUnbiasedOrder []string `json:"expected_unbiased_order,omitempty"`
	ExpectedBiasedOrder   []string `json:"expected_biased_order,omitempty"`

	// SR-8 failure-matrix extension (t3.o7w.yr.sc.wu). All three fields
	// are optional and pre-existing entry files continue to load
	// unchanged. Validation semantics live in
	// queries_failure_matrix.go::validateFailureMatrixFields, which is
	// invoked from validateAndResolve only when Fault is non-empty.
	Fault              string             `json:"fault,omitempty"`
	ExpectedStatus     *rawExpectedStatus `json:"expected_status,omitempty"`
	ExpectedQueryError string             `json:"expected_query_error,omitempty"`

	// SR-10.4 contract-entry extensions (t3.o7w.yr.sc.bw). Each field
	// is optional; loader validation pairs them with the ordering
	// that requires them and rejects them on orderings that would
	// silently ignore them. See QueryEntry doc-comments for semantics.
	MaxTotal                int      `json:"max_total,omitempty"`
	RawHalfLifeDays         *float64 `json:"raw_half_life_days,omitempty"`
	InvalidCursor           *string  `json:"invalid_cursor,omitempty"`
	IssuingSurface          string   `json:"issuing_surface,omitempty"`
	ResumingSurface         string   `json:"resuming_surface,omitempty"`
	ExpectedTotal           int      `json:"expected_total,omitempty"`
	ExpectedCursorErrorKind string   `json:"expected_cursor_error_kind,omitempty"`
	ExpectedErrorSubstring  string   `json:"expected_error_substring,omitempty"`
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
//
// TopicSummaryContains (optional, E16 release-tier) is a list of
// substrings ALL of which must appear in the envelope's TopicSummary.
// Unlike TopicSummary (exact match), this allows cross-tier entries
// where the fake LLM and a real LLM at temperature 0 produce
// structurally different but semantically equivalent summaries. When
// both TopicSummary and TopicSummaryContains are set, TopicSummary is
// checked first; a TopicSummaryContains check runs only when
// TopicSummary is empty.
type rawChunkExpect struct {
	Constituents          []string `json:"constituents"`
	Matched               []string `json:"matched"`
	TopicSummary          string   `json:"topic_summary,omitempty"`
	TopicSummaryContains  []string `json:"topic_summary_contains,omitempty"`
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

	expectedPages, expectedPageIDs, err := resolveExpectedPages(raw.Name, raw.Paginate, raw.ExpectedPages, expected, h)
	if err != nil {
		return QueryEntry{}, err
	}

	unbiasedOrder, unbiasedOrderIDs, biasedOrder, biasedOrderIDs, err := resolveRecencyOrders(
		raw.Name, expected, raw.ExpectedUnbiasedOrder, raw.ExpectedBiasedOrder, h)
	if err != nil {
		return QueryEntry{}, err
	}

	// SR-8 failure-matrix extension (t3.o7w.yr.sc.wu). Fault-bearing
	// entries carry the schema-side pins for the row (fault mode +
	// per-surface status triple + query-behavior contract). Non-fault
	// entries skip the validator so every pre-existing entry loads
	// unaffected.
	var (
		faultMode          FaultMode
		expectedStatus     *ExpectedStatusTriple
		expectedQueryError string
	)
	if strings.TrimSpace(raw.Fault) != "" {
		faultMode, expectedStatus, expectedQueryError, err = validateFailureMatrixFields(raw.Name, raw, expected)
		if err != nil {
			return QueryEntry{}, err
		}
	} else {
		// A stray expected_status or expected_query_error without a
		// fault field is authoring nonsense — the runner would have no
		// injection to wrap around. Fail loud so a typo (missing
		// "fault") does not silently degrade a matrix entry into a
		// pre-existing query entry.
		if raw.ExpectedStatus != nil {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: expected_status: present without a fault field "+
					"(failure-matrix entries require both)", raw.Name)
		}
		if strings.TrimSpace(raw.ExpectedQueryError) != "" {
			return QueryEntry{}, fmt.Errorf(
				"entry %q: expected_query_error: present without a fault field "+
					"(only failure-matrix entries drive query refusal by reason)",
				raw.Name)
		}
	}

	// SR-10.4 contract-entry field validation (t3.o7w.yr.sc.bw).
	// Each block validates the ordering/field pairing exhaustively so
	// a mistyped entry surfaces at load rather than as a misleading
	// runner failure.
	if err := validateContractFields(raw, expected); err != nil {
		return QueryEntry{}, err
	}
	invalidCursor := ""
	if raw.InvalidCursor != nil {
		invalidCursor = *raw.InvalidCursor
	}

	return QueryEntry{
		Name:                     raw.Name,
		Mode:                     mode,
		Text:                     raw.Text,
		K:                        raw.K,
		FilterSpec:               spec,
		Expected:                 expected,
		FakeTierOnly:             raw.FakeTierOnly,
		Paginate:                 raw.Paginate,
		SetupAnnotations:         setup,
		HalfLifeDays:             halfLifeDays,
		ExpectedChunks:           chunks,
		ExpectedPages:            expectedPages,
		ExpectedPageIDs:          expectedPageIDs,
		ExpectedUnbiasedOrder:    unbiasedOrder,
		ExpectedUnbiasedOrderIDs: unbiasedOrderIDs,
		ExpectedBiasedOrder:      biasedOrder,
		ExpectedBiasedOrderIDs:   biasedOrderIDs,
		Fault:                    faultMode,
		ExpectedStatus:           expectedStatus,
		ExpectedQueryError:       expectedQueryError,

		MaxTotal:                raw.MaxTotal,
		ExpectedTotal:           raw.ExpectedTotal,
		InvalidCursor:           invalidCursor,
		ExpectedCursorErrorKind: raw.ExpectedCursorErrorKind,
		RawHalfLifeDays:         raw.RawHalfLifeDays,
		ExpectedErrorSubstring:  raw.ExpectedErrorSubstring,
		IssuingSurface:          raw.IssuingSurface,
		ResumingSurface:         raw.ResumingSurface,
	}, nil
}

// validateContractFields enforces the SR-10.4 contract-entry rules:
// each new ordering (max_total_cap / cursor_rejection / error_case)
// requires and forbids a specific set of on-disk fields, and each new
// field is only meaningful in the paired ordering. Loader rejects any
// combination that would leave a runtime assertion silently unchecked.
func validateContractFields(raw rawEntry, expected ExpectedResult) error {
	name := raw.Name
	ord := expected.Ordering

	// max_total: only meaningful on paginated / max-total-cap entries.
	if raw.MaxTotal < 0 {
		return fmt.Errorf("entry %q: max_total: negative (%d)", name, raw.MaxTotal)
	}
	if raw.MaxTotal > 0 && ord != OrderingMaxTotalCap && !raw.Paginate {
		return fmt.Errorf(
			"entry %q: max_total: only meaningful on max_total_cap ordering or "+
				"paginated entries (got ordering=%s, paginate=%v)",
			name, ord, raw.Paginate)
	}

	// max_total_cap ordering-specific rules.
	if ord == OrderingMaxTotalCap {
		if raw.K <= 0 {
			return fmt.Errorf(
				"entry %q: max_total_cap: k must be > 0 (got %d) — the walk's "+
					"page size must be pinned so the cap arithmetic is deterministic",
				name, raw.K)
		}
		if raw.ExpectedTotal <= 0 {
			return fmt.Errorf(
				"entry %q: expected_total: must be > 0 on max_total_cap ordering (got %d)",
				name, raw.ExpectedTotal)
		}
		if len(expected.Items) > 0 {
			return fmt.Errorf(
				"entry %q: expected.items: must be empty on max_total_cap ordering "+
					"(the assertion is a count, not a membership check)", name)
		}
	} else if raw.ExpectedTotal != 0 {
		return fmt.Errorf(
			"entry %q: expected_total: only meaningful on max_total_cap ordering "+
				"(got ordering=%s)", name, ord)
	}

	// cursor_rejection rules.
	if ord == OrderingCursorRejection {
		if raw.InvalidCursor == nil {
			return fmt.Errorf(
				"entry %q: invalid_cursor: required on cursor_rejection ordering "+
					"(field is a *string so the empty-cursor case is authored as "+
					`"invalid_cursor":""`+")", name)
		}
		switch raw.ExpectedCursorErrorKind {
		case CursorErrorKindEmpty, CursorErrorKindMalformed, CursorErrorKindVersion:
		case "":
			return fmt.Errorf(
				"entry %q: expected_cursor_error_kind: required on cursor_rejection "+
					"ordering (want one of %s/%s/%s)", name,
				CursorErrorKindEmpty, CursorErrorKindMalformed, CursorErrorKindVersion)
		default:
			return fmt.Errorf(
				"entry %q: expected_cursor_error_kind: unknown %q (want one of %s/%s/%s)",
				name, raw.ExpectedCursorErrorKind,
				CursorErrorKindEmpty, CursorErrorKindMalformed, CursorErrorKindVersion)
		}
		if len(expected.Items) > 0 {
			return fmt.Errorf(
				"entry %q: expected.items: must be empty on cursor_rejection ordering",
				name)
		}
		if raw.Paginate {
			return fmt.Errorf(
				"entry %q: cursor_rejection: paginate:true is incompatible "+
					"(the runner does not walk a rejected cursor)", name)
		}
	} else {
		if raw.InvalidCursor != nil {
			return fmt.Errorf(
				"entry %q: invalid_cursor: only meaningful on cursor_rejection ordering "+
					"(got ordering=%s)", name, ord)
		}
		if raw.ExpectedCursorErrorKind != "" {
			return fmt.Errorf(
				"entry %q: expected_cursor_error_kind: only meaningful on cursor_rejection "+
					"ordering (got ordering=%s)", name, ord)
		}
	}

	// error_case rules — runtime rejection of an invalid raw_half_life_days.
	if ord == OrderingErrorCase {
		if raw.RawHalfLifeDays == nil {
			return fmt.Errorf(
				"entry %q: raw_half_life_days: required on error_case ordering "+
					"(the field is what steers core.QueryPage into its runtime "+
					"rejection path — the loader deliberately does not sanitise it)",
				name)
		}
		if strings.TrimSpace(raw.ExpectedErrorSubstring) == "" {
			return fmt.Errorf(
				"entry %q: expected_error_substring: required on error_case ordering "+
					"(the runner asserts this substring appears in the returned error)",
				name)
		}
		if len(expected.Items) > 0 {
			return fmt.Errorf(
				"entry %q: expected.items: must be empty on error_case ordering", name)
		}
	} else {
		if raw.RawHalfLifeDays != nil {
			return fmt.Errorf(
				"entry %q: raw_half_life_days: only meaningful on error_case ordering "+
					"(got ordering=%s) — use the sanitised half_life_days field on "+
					"other orderings", name, ord)
		}
		if raw.ExpectedErrorSubstring != "" {
			return fmt.Errorf(
				"entry %q: expected_error_substring: only meaningful on error_case "+
					"ordering (got ordering=%s)", name, ord)
		}
	}

	// Issuing / resuming surface labels: valid only on paginated
	// entries. Documentation-tier field — the unit-tier runner executes
	// both legs via core.QueryPage; cross-surface parity is asserted by
	// test/acceptance/cross_surface_cursor_test.go independently.
	validateSurface := func(field, val string) error {
		if val == "" {
			return nil
		}
		for _, s := range AllSurfaceLabels {
			if val == s {
				return nil
			}
		}
		return fmt.Errorf("entry %q: %s: unknown surface %q (want one of %s)",
			name, field, val, strings.Join(AllSurfaceLabels, "/"))
	}
	if err := validateSurface("issuing_surface", raw.IssuingSurface); err != nil {
		return err
	}
	if err := validateSurface("resuming_surface", raw.ResumingSurface); err != nil {
		return err
	}
	if (raw.IssuingSurface != "" || raw.ResumingSurface != "") && !raw.Paginate {
		return fmt.Errorf(
			"entry %q: issuing_surface/resuming_surface: only meaningful on "+
				"paginated entries (paginate:true)", name)
	}
	if raw.IssuingSurface != "" && raw.IssuingSurface == raw.ResumingSurface {
		return fmt.Errorf(
			"entry %q: issuing_surface == resuming_surface (%q); the SR-10.4 "+
				"cross-surface round-trip requires DIFFERENT surfaces",
			name, raw.IssuingSurface)
	}
	if (raw.IssuingSurface != "") != (raw.ResumingSurface != "") {
		return fmt.Errorf(
			"entry %q: issuing_surface/resuming_surface: one set without the other",
			name)
	}
	return nil
}

// resolveExpectedPages validates and resolves the optional
// `expected_pages` per-page pin against the corpus (SR-10.4
// t3.o7w.yr.sc.fb). Enforced invariants (fail-loud at load):
//
//   - Only permitted on paginated entries — a per-page pin on a
//     non-paginated entry is a schema misuse.
//   - Exactly two sub-arrays (the paginated runner walks two pages).
//   - Each external ID resolves against the loaded corpus.
//   - Union of the two sub-arrays == expected.items as a set, so a
//     stale per-page pin cannot silently drift from the baseline
//     union pin the runner already asserts.
//   - No item ID appears in both sub-arrays (SR-5.4 no-overlap at
//     the schema layer, mirroring the runner's own no-overlap check).
func resolveExpectedPages(entryName string, paginate bool, raw [][]string, expected ExpectedResult, h *Handle) ([][]string, [][]int64, error) {
	if len(raw) == 0 {
		return nil, nil, nil
	}
	if !paginate {
		return nil, nil, fmt.Errorf(
			"entry %q: expected_pages: only valid on paginated entries "+
				"(set paginate:true if you meant to author a two-page walk)",
			entryName)
	}
	if len(raw) != 2 {
		return nil, nil, fmt.Errorf(
			"entry %q: expected_pages: must be exactly 2 sub-arrays "+
				"(the paginated runner walks 2 pages; got %d)",
			entryName, len(raw))
	}

	pages := make([][]string, 2)
	pageIDs := make([][]int64, 2)
	unionSet := map[string]struct{}{}
	seen := map[string]int{} // ext -> page index it first appeared on
	for pIdx, page := range raw {
		if len(page) == 0 {
			return nil, nil, fmt.Errorf(
				"entry %q: expected_pages[%d]: empty page — a paginated entry's "+
					"per-page pin must list at least one envelope ID per page",
				entryName, pIdx)
		}
		pages[pIdx] = append([]string(nil), page...)
		pageIDs[pIdx] = make([]int64, 0, len(page))
		for jIdx, ext := range page {
			it, ok := h.Items[ext]
			if !ok {
				return nil, nil, fmt.Errorf(
					"entry %q: expected_pages[%d][%d]: unknown external ID %q "+
						"(not in loaded corpus)",
					entryName, pIdx, jIdx, ext)
			}
			if prevPage, dup := seen[ext]; dup {
				return nil, nil, fmt.Errorf(
					"entry %q: expected_pages: item %q appears on both pages "+
						"(first seen on page %d, again on page %d) — SR-5.4 "+
						"forbids the paginated engine from re-delivering an item, "+
						"so the schema enforces no-overlap at load time",
					entryName, ext, prevPage, pIdx)
			}
			seen[ext] = pIdx
			pageIDs[pIdx] = append(pageIDs[pIdx], it.ID)
			unionSet[ext] = struct{}{}
		}
	}

	// Union == expected.items (set).
	wantSet := map[string]struct{}{}
	for _, ext := range expected.Items {
		wantSet[ext] = struct{}{}
	}
	var missing, extra []string
	for ext := range wantSet {
		if _, ok := unionSet[ext]; !ok {
			missing = append(missing, ext)
		}
	}
	for ext := range unionSet {
		if _, ok := wantSet[ext]; !ok {
			extra = append(extra, ext)
		}
	}
	if len(missing) > 0 || len(extra) > 0 {
		return nil, nil, fmt.Errorf(
			"entry %q: expected_pages: union of the two pages must equal "+
				"expected.items as a set (missing from expected_pages: [%s]; "+
				"extra in expected_pages: [%s]) — the per-page pin and the "+
				"baseline union pin must agree",
			entryName, entriesJoin(missing), entriesJoin(extra))
	}
	return pages, pageIDs, nil
}

// resolveRecencyOrders validates and resolves the optional
// `expected_unbiased_order` / `expected_biased_order` per-leg exact-
// order pins for a recency_delta entry (SR-10.4 t3.o7w.yr.sc.g1).
// Both fields must be either both empty (baseline riser-rank check
// only) or both non-empty; a one-sided pin is a schema misuse. The
// two lists must have equal length, each expected.items riser must
// appear on BOTH lists (belt-and-braces against expected.items drift),
// and the two lists must actually differ in at least one position
// (a delta entry pinning identical orders is authoring nonsense).
func resolveRecencyOrders(entryName string, expected ExpectedResult, rawUnbiased, rawBiased []string, h *Handle) ([]string, []int64, []string, []int64, error) {
	if len(rawUnbiased) == 0 && len(rawBiased) == 0 {
		return nil, nil, nil, nil, nil
	}
	if expected.Ordering != OrderingRecencyDelta {
		return nil, nil, nil, nil, fmt.Errorf(
			"entry %q: expected_(un)biased_order: only valid on recency_delta "+
				"entries (got ordering=%q) — the per-leg exact-order pin has "+
				"no meaning outside the biased-vs-unbiased comparison",
			entryName, expected.Ordering)
	}
	if len(rawUnbiased) == 0 || len(rawBiased) == 0 {
		return nil, nil, nil, nil, fmt.Errorf(
			"entry %q: expected_unbiased_order + expected_biased_order: both "+
				"must be present (or both omitted) — a one-sided pin leaves "+
				"the counterparty leg unchecked",
			entryName)
	}
	if len(rawUnbiased) != len(rawBiased) {
		return nil, nil, nil, nil, fmt.Errorf(
			"entry %q: expected_unbiased_order (len=%d) and expected_biased_order "+
				"(len=%d) must have equal length — comparing two rank orders of "+
				"different depth is undefined",
			entryName, len(rawUnbiased), len(rawBiased))
	}
	resolve := func(field string, list []string) ([]int64, error) {
		ids := make([]int64, 0, len(list))
		for i, ext := range list {
			it, ok := h.Items[ext]
			if !ok {
				return nil, fmt.Errorf(
					"entry %q: %s[%d]: unknown external ID %q (not in loaded corpus)",
					entryName, field, i, ext)
			}
			ids = append(ids, it.ID)
		}
		return ids, nil
	}
	unbiasedIDs, err := resolve("expected_unbiased_order", rawUnbiased)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	biasedIDs, err := resolve("expected_biased_order", rawBiased)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	// Every riser (expected.items) must appear on both legs.
	inList := func(want string, list []string) bool {
		for _, s := range list {
			if s == want {
				return true
			}
		}
		return false
	}
	for _, riser := range expected.Items {
		if !inList(riser, rawUnbiased) {
			return nil, nil, nil, nil, fmt.Errorf(
				"entry %q: expected_unbiased_order: does not contain declared "+
					"riser %q — every expected.items entry must appear on both "+
					"per-leg lists so the ordinal-rank check has something to "+
					"compare against",
				entryName, riser)
		}
		if !inList(riser, rawBiased) {
			return nil, nil, nil, nil, fmt.Errorf(
				"entry %q: expected_biased_order: does not contain declared "+
					"riser %q — every expected.items entry must appear on both "+
					"per-leg lists so the ordinal-rank check has something to "+
					"compare against",
				entryName, riser)
		}
	}
	// The two lists must differ at at least one position — otherwise
	// there's no delta to record.
	differs := false
	for i := range rawUnbiased {
		if rawUnbiased[i] != rawBiased[i] {
			differs = true
			break
		}
	}
	if !differs {
		return nil, nil, nil, nil, fmt.Errorf(
			"entry %q: expected_unbiased_order and expected_biased_order are "+
				"byte-identical — a recency_delta entry must record a delta "+
				"(at least one position must differ); use ordering=recency_noop "+
				"for a true no-op assertion",
			entryName)
	}
	return append([]string(nil), rawUnbiased...), unbiasedIDs,
		append([]string(nil), rawBiased...), biasedIDs, nil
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
		var containsCopy []string
		if len(r.TopicSummaryContains) > 0 {
			containsCopy = append([]string(nil), r.TopicSummaryContains...)
		}
		out = append(out, ChunkExpectation{
			Constituents:         append([]string(nil), r.Constituents...),
			ConstituentIDs:       conIDs,
			Matched:              append([]string(nil), r.Matched...),
			MatchedIDs:           matchedIDs,
			TopicSummary:         r.TopicSummary,
			TopicSummaryContains: containsCopy,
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
		OrderingRecencyDelta, OrderingRecencyNoop,
		OrderingMaxTotalCap, OrderingCursorRejection, OrderingErrorCase:
	default:
		return ExpectedResult{}, fmt.Errorf("entry %q: expected.ordering: unknown %q "+
			"(want exact | set | empty | recency_delta | recency_noop | "+
			"max_total_cap | cursor_rejection | error_case)", name, raw.Ordering)
	}
	if ordering == OrderingEmpty && len(raw.Items) > 0 {
		return ExpectedResult{}, fmt.Errorf("entry %q: expected.items: must be empty when ordering=empty (got %d)",
			name, len(raw.Items))
	}
	// Non-empty orderings: exact | set | recency_delta each require at
	// least one expected item. recency_noop / max_total_cap /
	// cursor_rejection / error_case are count/identity/error-shape
	// assertions with items empty; validateContractFields enforces that.
	itemsUnused := ordering == OrderingEmpty || ordering == OrderingRecencyNoop ||
		ordering == OrderingMaxTotalCap || ordering == OrderingCursorRejection ||
		ordering == OrderingErrorCase
	if !itemsUnused && len(raw.Items) == 0 {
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
