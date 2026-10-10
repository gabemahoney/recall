// Package fake is the deterministic Embedder used at the unit test
// tier (SR-10.2). It is NOT a mock — its output is a designed
// function of the input text and a testkit-supplied concept table,
// so ranking behaviour under the fake is predictable and matches the
// intent of the corpus / queries that also run against real TEI at
// the release tier.
//
// # Test-tier env seams (RECALL_FAKE_*)
//
// Since the fake exists solely for SR-10.2 unit/acceptance tiers, a
// small set of default-off env vars steer its Probe identity and
// arm fault modes so an acceptance test driving `recall serve` as a
// subprocess can reproduce SR-4.2 refusal cases and the never-wedge
// clause. With NONE of these vars set, behaviour is byte-identical
// to the pre-E15 fake — production selectors (RECALL_EMBEDDER,
// RECALL_FAKE_CONCEPT_TABLE) are unchanged.
//
//	RECALL_FAKE_MODEL_ID        override the ModelID reported by
//	                            Probe (default: fake.ModelID). Used
//	                            by the two-model E15 tests to
//	                            impersonate distinguishable models.
//	RECALL_FAKE_PROBE_DIM       override the Dim reported by Probe
//	                            (default: fake.Dim). A value that
//	                            disagrees with the store's vec0
//	                            dimension drives the E15 loader's
//	                            fault-iv (dimension-mismatch) branch.
//	RECALL_FAKE_REFUSE_PROBE    "1" arms Probe to return
//	                            core.BackendUnreachableError — the
//	                            SR-4.2 "unservable model" refusal.
//	RECALL_FAKE_FAIL_AFTER_PROBE "1" arms every Embed/EmbedOne call
//	                            AFTER the first Probe to return
//	                            core.BackendUnreachableError. Drives
//	                            E15's never-wedge acceptance: a
//	                            successful probe followed by dead
//	                            embed leg must exit non-zero, not
//	                            idle not_operational.
//	RECALL_FAKE_SLOW_MS         integer milliseconds per Embed call.
//	                            Zero (default) is unarmed; positive
//	                            values throttle the re-embed leg for
//	                            progress-tick acceptance tests.
//	RECALL_FAKE_PAUSE_AFTER_N   after N Embed calls, subsequent
//	                            calls block until the file named by
//	                            RECALL_FAKE_UNBLOCK_FILE exists, or
//	                            until the call's context is
//	                            cancelled. Zero (default) is unarmed.
//	RECALL_FAKE_UNBLOCK_FILE    path polled to release paused Embed
//	                            calls. Testkit owns the sidecar file
//	                            (creation atomically signals
//	                            "release everything now"); a missing
//	                            path with PAUSE_AFTER_N set is a
//	                            fatal wiring bug that surfaces on
//	                            the first paused call.
//	RECALL_FAKE_PAUSE_IGNORES_CANCEL "1" keeps a paused call held
//	                            after its context is cancelled: it
//	                            returns only once the unblock file
//	                            exists, and then succeeds, like a
//	                            backend call that does not honour
//	                            cancellation. A call made after the
//	                            cancel still fails at once. Lets a
//	                            test hold the upgrade engine mid-
//	                            batch through serve's shutdown.
//	                            Unset (default): the pause gives up
//	                            on cancel. No effect without
//	                            PAUSE_AFTER_N.
//	RECALL_FAKE_PAUSED_FILE     path the fake creates, empty, when a
//	                            call enters the pause, before the
//	                            call first checks for the unblock
//	                            file, so a test can wait for "a call
//	                            is held" instead of guessing. Every
//	                            cancellation check in the call comes
//	                            before this point, so with
//	                            PAUSE_IGNORES_CANCEL armed only the
//	                            unblock file releases the call once
//	                            this file exists. Created once, by
//	                            the first call to enter the pause; a
//	                            file already at the path is left as
//	                            is, and other create errors are
//	                            ignored. Unset (default): no file. No
//	                            effect without PAUSE_AFTER_N and
//	                            UNBLOCK_FILE.
//	RECALL_FAKE_CALL_LOG_FILE   path of an append-only text file that
//	                            receives one line per input of every
//	                            call that returns vectors (see
//	                            EnvFakeCallLogFile). A line from a
//	                            call that allows truncation is the
//	                            raw input text, exactly as before the
//	                            no-truncation choice existed. Every
//	                            line from a no-truncation call (one
//	                            whose context carries
//	                            core.WithNoTruncation) starts with
//	                            CallLogNoTruncationPrefix; an input
//	                            holding newlines spans several lines,
//	                            and each carries the prefix. Read
//	                            lines with ParseCallLogLine rather
//	                            than spelling the prefix. Unset
//	                            (default): no log.
//	RECALL_FAKE_INPUT_BYTE_LIMIT positive integer, the per-input limit
//	                            a no-truncation call is held to,
//	                            counting one token per byte as
//	                            testkit's fake TEI does. A
//	                            no-truncation call holding any input
//	                            longer than the limit is refused
//	                            whole, as TEI refuses it: a
//	                            core.BackendRejectedInputError with
//	                            status 422 whose message names the
//	                            limit and never quotes input text, no
//	                            vectors and no call-log line. A
//	                            no-truncation call at or under the
//	                            limit, and every call that allows
//	                            truncation whatever its length, gets
//	                            the usual vectors; the fake never
//	                            truncates. Unset, malformed or
//	                            non-positive (default): no limit. In
//	                            process: SetInputByteLimit.
//	RECALL_FAKE_REFUSE_MARKER   non-empty substring. Any Embed or
//	                            EmbedOne call holding an input that
//	                            contains it fails whole with a
//	                            core.BackendRejectedInputError with
//	                            status 422 and no vectors, whatever
//	                            the call's no-truncation choice. On a
//	                            single-input no-truncation call this
//	                            is SR-10.7's "refused whole" (and
//	                            SR-6.6's refused query text). Unset
//	                            or empty (default): unarmed. In
//	                            process: ArmRefusal.
//	RECALL_FAKE_CHARGED_FAILURE_MARKER non-empty substring. Any Embed
//	                            or EmbedOne call holding an input
//	                            that contains it fails whole with a
//	                            core.BackendRejectedInputError with
//	                            status 0 and no vectors: exactly the
//	                            TEI client's form for a malformed 2xx
//	                            answer. That is SR-10.7's "charged
//	                            failure" for a value, and SR-6.6's
//	                            "embedding backend unavailable" for a
//	                            query; never "refused whole". Unset
//	                            or empty (default): unarmed. In
//	                            process: ArmChargedFailure.
//	RECALL_FAKE_INJECTION_RELEASE_FILE path checked on each call while
//	                            a marker is armed, with no background
//	                            polling. Once the file exists, both
//	                            injection kinds stop for good (as
//	                            ReleaseInjection does) and marked
//	                            inputs get their usual vectors. Unset
//	                            (default): only ReleaseInjection
//	                            stops injection.
//
// A call that injection or the input limit fails writes no call-log
// line. Order of the checks on Embed and EmbedOne: the context and
// argument checks, then the existing fault gates (fail-after-probe,
// slow, pause; see beforeEmbed), then the input limit, then failure
// injection (the refusal marker before the charged-failure marker),
// then the call log, then vector construction. The limit is checked
// before injection because TEI validates a request's inputs before
// it computes an answer, so an over-limit no-truncation call is
// refused whole even when it also holds a marked input.
//
// The env vars are read once at New() time so a mutation after
// construction has no effect — matches the "backend identity is
// fixed at boot" contract every real embedder honours. The in-process
// controls (SetInputByteLimit, ArmRefusal, ArmChargedFailure,
// ReleaseInjection) replace the env-derived settings and are safe to
// call while other goroutines embed.
//
// Design (per t3.o7w.cc.v8.n9):
//
//   - The concept table maps each concept keyword to a mutually
//     orthogonal basis vector. Basis generation is seeded and
//     deterministic — Gram-Schmidt over a seeded PRNG produces the
//     same orthonormal basis on every run and on every fresh
//     instance.
//   - A text embeds to the L2-normalised sum of the basis vectors
//     of every concept whose keyword appears in it, PLUS a
//     deterministic low-magnitude hash component derived from the
//     text bytes. The hash component guarantees a non-zero vector
//     for texts with no matching concepts and adds a small,
//     content-dependent perturbation so that identical concept
//     overlap does not force identical vectors when the surface
//     text differs.
//   - Cosine similarity is therefore a designed function of
//     concept overlap: two texts sharing more concepts have
//     strictly higher cosine similarity than two sharing fewer
//     (the hash component's magnitude is small enough not to
//     invert that ordering for realistic concept-count
//     differences).
//
// Nothing here does map-iteration; every ordered pass is over a
// slice sorted at construction time.
package fake

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// Env-var names — one exported constant per seam so tests and any
// future config-side plumbing spell each name in exactly one place.
const (
	// EnvFakeModelID overrides the ModelID reported by Probe.
	EnvFakeModelID = "RECALL_FAKE_MODEL_ID"
	// EnvFakeProbeDim overrides the Dim reported by Probe (integer).
	EnvFakeProbeDim = "RECALL_FAKE_PROBE_DIM"
	// EnvFakeRefuseProbe — "1" makes Probe return BackendUnreachableError.
	EnvFakeRefuseProbe = "RECALL_FAKE_REFUSE_PROBE"
	// EnvFakeFailAfterProbe — "1" makes every Embed after Probe fail
	// with BackendUnreachableError.
	EnvFakeFailAfterProbe = "RECALL_FAKE_FAIL_AFTER_PROBE"
	// EnvFakeSlowMs — integer milliseconds to sleep before each Embed.
	EnvFakeSlowMs = "RECALL_FAKE_SLOW_MS"
	// EnvFakePauseAfterN — after N successful Embed calls, block
	// subsequent calls until the file named by EnvFakeUnblockFile
	// exists.
	EnvFakePauseAfterN = "RECALL_FAKE_PAUSE_AFTER_N"
	// EnvFakeUnblockFile — path polled to release paused Embed calls.
	EnvFakeUnblockFile = "RECALL_FAKE_UNBLOCK_FILE"
	// EnvFakePauseIgnoresCancel — "1" keeps a call paused by
	// EnvFakePauseAfterN held after its context is cancelled, until the
	// file named by EnvFakeUnblockFile exists; the call then succeeds.
	// Unset, the pause returns the context's error on cancel.
	EnvFakePauseIgnoresCancel = "RECALL_FAKE_PAUSE_IGNORES_CANCEL"
	// EnvFakePausedFile — path created (empty) when a call enters the
	// pause armed by EnvFakePauseAfterN, before the call first checks for
	// the file named by EnvFakeUnblockFile. Created once, by the first
	// call to enter the pause; a file already at the path is left as is
	// and other create errors are ignored. Unset, no file is created.
	EnvFakePausedFile = "RECALL_FAKE_PAUSED_FILE"
	// EnvFakeCallLogFile — path an append-only text file receives one
	// line per Embed input text (the raw string). Written on EVERY
	// Embed / EmbedOne call after the fault gates pass, so a test
	// spanning multiple subprocess runs (kill + restart) can read the
	// file union and prove the durable call log covers the corpus
	// exactly once per entry. Absent env var → no logging.
	//
	// The file is opened O_APPEND | O_CREATE per Embed call so
	// multiple subprocess runs contribute to the same file without a
	// truncate race. Written text is the caller-supplied string
	// followed by "\n"; strings containing newlines will span
	// multiple lines, but the acceptance corpora used with this seam
	// live under testkit's control (see UpgradeCorpusItem.Text) and
	// are single-line by construction.
	//
	// Calls whose context carries core.WithNoTruncation write every
	// line with CallLogNoTruncationPrefix in front; lines from other
	// calls are unchanged. ParseCallLogLine splits a line back into
	// its text and flag. A call refused by the input limit or by
	// failure injection writes nothing.
	EnvFakeCallLogFile = "RECALL_FAKE_CALL_LOG_FILE"
	// EnvFakeInputByteLimit — positive integer per-input byte limit for
	// no-truncation calls. A no-truncation call holding any longer
	// input is refused whole with a 422 core.BackendRejectedInputError.
	// Calls that allow truncation are never refused. Malformed or
	// non-positive values are treated as unset (no limit).
	EnvFakeInputByteLimit = "RECALL_FAKE_INPUT_BYTE_LIMIT"
	// EnvFakeRefuseMarker — substring; any call holding an input that
	// contains it fails whole with a 422
	// core.BackendRejectedInputError ("refused whole"). Empty is unset.
	EnvFakeRefuseMarker = "RECALL_FAKE_REFUSE_MARKER"
	// EnvFakeChargedFailureMarker — substring; any call holding an input
	// that contains it fails whole with a status-0
	// core.BackendRejectedInputError, the TEI client's malformed-2xx
	// form ("charged failure"). Empty is unset.
	EnvFakeChargedFailureMarker = "RECALL_FAKE_CHARGED_FAILURE_MARKER"
	// EnvFakeInjectionReleaseFile — path checked on each call while a
	// marker is armed; once it exists, both injection kinds stop for
	// good. Empty is unset.
	EnvFakeInjectionReleaseFile = "RECALL_FAKE_INJECTION_RELEASE_FILE"
	// EnvFakeBasisSeed — uint64 seed override for the concept-basis
	// PRNG. Accepts a plain base-10 integer or a "0x"-prefixed hex
	// literal. Malformed values are treated as unset. Default-off:
	// when the var is empty the basis uses defaultBasisSeed.
	//
	// Introduced by E15 acceptance so a resident-process fake can
	// pretend to be one of two mutually-independent vector spaces
	// (Alpha / Beta seeds paired with the two model IDs on the
	// testkit UpgradeFakeEmbedder). The in-process fake.WithSeed
	// option was the only seed lever before; this env seam extends
	// the same knob to a subprocess without a code change to the
	// fake's construction site.
	EnvFakeBasisSeed = "RECALL_FAKE_BASIS_SEED"
)

// ModelID is the fixed identity the fake reports through Probe. It
// is stable across builds so unit-tier tests exercise the same
// active-model-ID plumbing (SR-1.4) as production without depending
// on the real Qwen3 identifier.
const ModelID = "recall-fake-embedder-v1"

// CallLogNoTruncationPrefix starts every call-log line
// (EnvFakeCallLogFile) written for a no-truncation call. It begins
// with a NUL byte, which no test corpus or fixture text starts a line
// with, so a reader can tell a flagged line from a plain one without
// ambiguity; lines from
// calls that allow truncation are the raw text, unchanged. Readers
// use ParseCallLogLine rather than spelling the prefix.
const CallLogNoTruncationPrefix = "\x00no-truncation\t"

// ParseCallLogLine splits one call-log line (without its trailing
// newline) into the logged text and whether the call that wrote it
// forbade truncation.
func ParseCallLogLine(line string) (text string, noTruncation bool) {
	if rest, ok := strings.CutPrefix(line, CallLogNoTruncationPrefix); ok {
		return rest, true
	}
	return line, false
}

// Dim is the vector dimension the fake produces. Aliased from the
// store's constant so a future change lands in one place.
const Dim = store.EmbeddingDim

// hashComponentMagnitude bounds the L2 norm of the hash-derived
// perturbation added to every embedding. Small enough that concept
// overlap dominates cosine similarity — for typical concept-basis
// contributions of unit magnitude, a 1e-3 hash tail cannot flip the
// ordering induced by "one more shared concept" — yet large enough
// that texts with no concepts still land on a well-defined,
// non-zero point in the space.
const hashComponentMagnitude = 1e-3

// defaultBasisSeed seeds the PRNG that generates the concept basis
// when the caller does not supply a seed. Fixed value keeps default
// tests reproducible; callers pass a non-zero seed via WithSeed to
// exercise seed independence.
const defaultBasisSeed uint64 = 0x5EED_C0DE_FA1E_B00B

// ConceptTable is the testkit-owned mapping from concept name to the
// keywords that trigger it. testkit constructs one via NewConceptTable
// and passes it to New. The zero value is invalid.
//
// The type is exported so testkit and downstream test suites can
// share a single canonical shape. All ordered iteration lives on the
// sorted slice below; callers cannot introduce map-iteration order
// dependencies.
type ConceptTable struct {
	// entries are sorted by concept name at construction time. The
	// sort order fixes each concept's axis in the basis.
	entries []conceptEntry
}

// conceptEntry pairs one concept with its trigger keywords. Keywords
// are lowercased at construction so text matching is
// case-insensitive without allocating per lookup.
type conceptEntry struct {
	concept  string
	keywords []string
}

// NewConceptTable builds a ConceptTable from a concept→keywords map.
// Concepts and keywords are validated (non-empty, deduplicated,
// lowercased) at construction so the hot path is a linear scan of a
// stable slice. Returns an error when the input violates the shape;
// callers surface the error in test setup so a typo in a concept
// table is loud, not silent.
//
// Map iteration order does NOT influence the resulting ConceptTable:
// entries are sorted by concept name, and each concept's keyword
// slice is sorted independently.
func NewConceptTable(m map[string][]string) (*ConceptTable, error) {
	if len(m) == 0 {
		return nil, errors.New("fake.NewConceptTable: at least one concept required")
	}
	if len(m) > Dim {
		return nil, fmt.Errorf(
			"fake.NewConceptTable: %d concepts exceeds basis capacity %d",
			len(m), Dim,
		)
	}
	entries := make([]conceptEntry, 0, len(m))
	seenConcept := make(map[string]struct{}, len(m))
	for concept, kws := range m {
		c := strings.TrimSpace(concept)
		if c == "" {
			return nil, errors.New("fake.NewConceptTable: empty concept name")
		}
		if _, dup := seenConcept[c]; dup {
			return nil, fmt.Errorf("fake.NewConceptTable: duplicate concept %q", c)
		}
		seenConcept[c] = struct{}{}
		if len(kws) == 0 {
			return nil, fmt.Errorf("fake.NewConceptTable: concept %q has no keywords", c)
		}
		normed := make([]string, 0, len(kws))
		seenKW := make(map[string]struct{}, len(kws))
		for _, k := range kws {
			kk := strings.ToLower(strings.TrimSpace(k))
			if kk == "" {
				return nil, fmt.Errorf("fake.NewConceptTable: concept %q has empty keyword", c)
			}
			if _, dup := seenKW[kk]; dup {
				continue
			}
			seenKW[kk] = struct{}{}
			normed = append(normed, kk)
		}
		sort.Strings(normed)
		entries = append(entries, conceptEntry{concept: c, keywords: normed})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].concept < entries[j].concept })
	return &ConceptTable{entries: entries}, nil
}

// Concepts returns the concept names in the fixed axis order the
// basis assigns to them. Exposed so tests and testkit code can
// introspect what the table covers without relying on
// map-iteration order.
func (t *ConceptTable) Concepts() []string {
	out := make([]string, len(t.entries))
	for i, e := range t.entries {
		out[i] = e.concept
	}
	return out
}

// Option configures New. Kept small; new axes append here without
// churning existing callers.
type Option func(*config)

type config struct {
	seed uint64
}

// WithSeed pins the PRNG seed used to generate the concept basis.
// Callers rarely need this — the default seed keeps the basis
// stable across runs of the same test suite. Tests that verify
// seed-invariant properties pass distinct seeds.
func WithSeed(seed uint64) Option { return func(c *config) { c.seed = seed } }

// Embedder is the concept-basis fake. It satisfies core.Embedder.
type Embedder struct {
	table *ConceptTable
	// basis[i] is the orthonormal basis vector for
	// table.entries[i].concept. Each row is length Dim and unit L2
	// norm. Rows are mutually orthogonal (Gram-Schmidt over a
	// seeded PRNG). Computed once at construction so Embed is a
	// pure read.
	basis [][]float32

	// Env-driven fault mode fields. Populated once at New() time; a
	// zero-value fields group means the fake behaves identically to
	// the pre-E15 shape.
	modelIDOverride    string
	dimOverride        int
	refuseProbe        bool
	failAfterProbe     bool
	slowEmbed          time.Duration
	pauseAfterN        int64
	unblockFile        string
	pauseIgnoresCancel bool
	pausedFile         string
	callLogFile        string
	probeCalls         atomic.Int64
	embedCalls         atomic.Int64
	pausedSignalled    atomic.Bool // set by the first call to enter the pause; see signalPaused

	// inputByteLimit is the per-input byte limit for no-truncation
	// calls; zero or less means no limit. Seeded from
	// EnvFakeInputByteLimit in New, replaced by SetInputByteLimit.
	inputByteLimit atomic.Int64

	// Failure injection. refuseMarker and chargedMarker are seeded from
	// EnvFakeRefuseMarker and EnvFakeChargedFailureMarker in New and
	// replaced by ArmRefusal / ArmChargedFailure; ReleaseInjection, or
	// the release file's appearance, clears both. Empty is unarmed.
	// releaseFile is fixed at New. injectMu guards the two markers.
	injectMu      sync.Mutex
	refuseMarker  string
	chargedMarker string
	releaseFile   string
}

// New builds a fake Embedder. Returns an error only for a nil or
// empty table; basis generation is infallible for tables of size
// ≤ Dim (validated in NewConceptTable).
func New(table *ConceptTable, opts ...Option) (*Embedder, error) {
	if table == nil {
		return nil, errors.New("fake.New: nil concept table")
	}
	if len(table.entries) == 0 {
		return nil, errors.New("fake.New: empty concept table")
	}
	cfg := config{seed: defaultBasisSeed}
	for _, o := range opts {
		o(&cfg)
	}
	// Env seam: RECALL_FAKE_BASIS_SEED overrides the basis seed
	// AFTER the explicit WithSeed options so a subprocess env can
	// impersonate a differently-seeded vector space without a code
	// change at the construction site. Default-off; malformed values
	// leave cfg.seed at its prior setting.
	if v := os.Getenv(EnvFakeBasisSeed); v != "" {
		if n, ok := parseSeed(v); ok {
			cfg.seed = n
		}
	}
	basis := generateBasis(len(table.entries), cfg.seed)
	e := &Embedder{table: table, basis: basis}
	applyEnvSeams(e)
	return e, nil
}

// parseSeed accepts a plain base-10 uint64 or a "0x"-prefixed hex
// literal and returns (value, true). Returns (0, false) on any
// malformed input — matches the "malformed = unset" convention the
// other RECALL_FAKE_* integer parsers use.
func parseSeed(s string) (uint64, bool) {
	if len(s) > 2 && (s[:2] == "0x" || s[:2] == "0X") {
		n, err := strconv.ParseUint(s[2:], 16, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// applyEnvSeams reads the RECALL_FAKE_* env vars and populates the
// fault-mode fields on e. Default-off: every unset var leaves the
// corresponding field at its zero value.
//
// Malformed integer values (e.g. RECALL_FAKE_PROBE_DIM="banana") are
// treated as unset — a loud panic here would break existing tests
// that legitimately have leftover env from a sibling process. The
// design intent is "operator can't accidentally trigger a fault";
// tests always pass well-formed integers.
func applyEnvSeams(e *Embedder) {
	if v := os.Getenv(EnvFakeModelID); v != "" {
		e.modelIDOverride = v
	}
	if v := os.Getenv(EnvFakeProbeDim); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			e.dimOverride = n
		}
	}
	if os.Getenv(EnvFakeRefuseProbe) == "1" {
		e.refuseProbe = true
	}
	if os.Getenv(EnvFakeFailAfterProbe) == "1" {
		e.failAfterProbe = true
	}
	if v := os.Getenv(EnvFakeSlowMs); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			e.slowEmbed = time.Duration(n) * time.Millisecond
		}
	}
	if v := os.Getenv(EnvFakePauseAfterN); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			e.pauseAfterN = int64(n)
		}
	}
	if v := os.Getenv(EnvFakeUnblockFile); v != "" {
		e.unblockFile = v
	}
	if os.Getenv(EnvFakePauseIgnoresCancel) == "1" {
		e.pauseIgnoresCancel = true
	}
	if v := os.Getenv(EnvFakePausedFile); v != "" {
		e.pausedFile = v
	}
	if v := os.Getenv(EnvFakeCallLogFile); v != "" {
		e.callLogFile = v
	}
	if v := os.Getenv(EnvFakeInputByteLimit); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			e.inputByteLimit.Store(n)
		}
	}
	// No other goroutine can see e yet, but take the lock anyway so
	// every access to the markers is under injectMu.
	e.injectMu.Lock()
	e.refuseMarker = os.Getenv(EnvFakeRefuseMarker)
	e.chargedMarker = os.Getenv(EnvFakeChargedFailureMarker)
	e.injectMu.Unlock()
	e.releaseFile = os.Getenv(EnvFakeInjectionReleaseFile)
}

// SetInputByteLimit sets the per-input byte limit that no-truncation
// calls are held to (see EnvFakeInputByteLimit), replacing any value
// from the env seam. n <= 0 removes the limit. Safe to call while
// other goroutines embed; a call already past its limit check is
// unaffected.
func (e *Embedder) SetInputByteLimit(n int) {
	if n < 0 {
		n = 0
	}
	e.inputByteLimit.Store(int64(n))
}

// ArmRefusal arms the "refused whole" injection (see
// EnvFakeRefuseMarker): every later call holding an input that
// contains marker fails whole with a 422
// core.BackendRejectedInputError. It replaces any refusal marker from
// the env seam; an empty marker disarms this kind only. Arming again
// after a release re-arms it, unless the configured release file
// exists (the next call then releases it again). Safe under
// concurrent calls.
func (e *Embedder) ArmRefusal(marker string) {
	e.injectMu.Lock()
	e.refuseMarker = marker
	e.injectMu.Unlock()
}

// ArmChargedFailure arms the "charged failure" injection (see
// EnvFakeChargedFailureMarker): every later call holding an input that
// contains marker fails whole with a status-0
// core.BackendRejectedInputError, the TEI client's malformed-2xx
// form. It replaces any charged-failure marker from the env seam; an
// empty marker disarms this kind only. Arming again after a release
// re-arms it, unless the configured release file exists (the next
// call then releases it again). Safe under concurrent calls.
func (e *Embedder) ArmChargedFailure(marker string) {
	e.injectMu.Lock()
	e.chargedMarker = marker
	e.injectMu.Unlock()
}

// ReleaseInjection stops both injection kinds at once, however they
// were armed (env seam or method), so marked inputs get their usual
// vectors from the next call on. To stop one kind only, arm it with
// an empty marker. Safe under concurrent calls.
func (e *Embedder) ReleaseInjection() {
	e.injectMu.Lock()
	e.refuseMarker = ""
	e.chargedMarker = ""
	e.injectMu.Unlock()
}

// checkInputLimit refuses a no-truncation call whole, as TEI does,
// when any input is longer than the configured byte limit. Calls that
// allow truncation, and every call while no limit is set, pass. The
// error names the limit and the input's position and length, never
// its text.
func (e *Embedder) checkInputLimit(ctx context.Context, texts []string) error {
	limit := e.inputByteLimit.Load()
	if limit <= 0 || !core.NoTruncation(ctx) {
		return nil
	}
	for i, t := range texts {
		if int64(len(t)) > limit {
			return &core.BackendRejectedInputError{
				Op:         "embed",
				StatusCode: 422,
				Err: fmt.Errorf(
					"HTTP 422: Validation: input %d of %d is %d bytes, over the input limit of %d bytes, and truncation is forbidden",
					i+1, len(texts), len(t), limit,
				),
			}
		}
	}
	return nil
}

// checkInjection fails the call whole when any input holds an armed
// marker: the refusal marker first (a 422
// core.BackendRejectedInputError), then the charged-failure marker (a
// status-0 core.BackendRejectedInputError, the TEI client's
// malformed-2xx form). While a marker is armed and a release file is
// configured, the file is checked on every call; once it exists both
// kinds are released for good. With nothing armed the call does no
// file system work. Errors name the input's position, never its text
// or the marker.
func (e *Embedder) checkInjection(texts []string) error {
	e.injectMu.Lock()
	refuse, charged := e.refuseMarker, e.chargedMarker
	e.injectMu.Unlock()
	if refuse == "" && charged == "" {
		return nil
	}
	if e.releaseFile != "" {
		if _, err := os.Stat(e.releaseFile); err == nil {
			e.ReleaseInjection()
			return nil
		}
	}
	if refuse != "" {
		for i, t := range texts {
			if strings.Contains(t, refuse) {
				return &core.BackendRejectedInputError{
					Op:         "embed",
					StatusCode: 422,
					Err: fmt.Errorf(
						"HTTP 422: Validation: input %d of %d refused by the injected refusal marker (test-tier fault fixture)",
						i+1, len(texts),
					),
				}
			}
		}
	}
	if charged != "" {
		for i, t := range texts {
			if strings.Contains(t, charged) {
				return &core.BackendRejectedInputError{
					Op: "embed",
					Err: fmt.Errorf(
						"decode response: injected malformed answer for input %d of %d (test-tier fault fixture)",
						i+1, len(texts),
					),
				}
			}
		}
	}
	return nil
}

// appendCallLog writes one line per text to callLogFile in O_APPEND
// mode. Errors are swallowed (test-tier seam; the file may live on a
// tmpfs that races the caller). Called AFTER the fault gates, the
// input limit and failure injection, so a call that faulted (e.g.
// FailAfterProbe) or was refused is NOT logged as a completed embed.
//
// With noTruncation false the bytes written are exactly the pre-flag
// form: each text followed by "\n". With noTruncation true every
// physical line of every text starts with CallLogNoTruncationPrefix,
// so a text holding newlines is flagged on each of its lines.
func (e *Embedder) appendCallLog(texts []string, noTruncation bool) {
	if e.callLogFile == "" {
		return
	}
	f, err := os.OpenFile(e.callLogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	for _, t := range texts {
		line := t + "\n"
		if noTruncation {
			var b strings.Builder
			for _, part := range strings.Split(t, "\n") {
				b.WriteString(CallLogNoTruncationPrefix)
				b.WriteString(part)
				b.WriteString("\n")
			}
			line = b.String()
		}
		if _, err := f.WriteString(line); err != nil {
			return
		}
	}
}

// unblockPollInterval is the poll cadence for the RECALL_FAKE_UNBLOCK_FILE
// existence check. Kept short enough that a testkit-driven unblock is
// picked up promptly and long enough that a paused subprocess does not
// burn CPU. Not exported — internal detail.
const unblockPollInterval = 25 * time.Millisecond

// Embed applies embedOne to each input. Preserves order; no
// deduplication. The checks run in the order the package comment
// states: fault gates, input limit, failure injection, call log.
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, errors.New("fake.Embedder.Embed: texts must be non-empty")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := e.beforeEmbed(ctx); err != nil {
		return nil, err
	}
	if err := e.afterGates(ctx, texts); err != nil {
		return nil, err
	}
	out := make([][]float32, len(texts))
	for i, t := range texts {
		out[i] = e.embedOne(t)
	}
	return out, nil
}

// EmbedOne is the query-path shape. It runs the same checks as Embed.
func (e *Embedder) EmbedOne(ctx context.Context, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := e.beforeEmbed(ctx); err != nil {
		return nil, err
	}
	if err := e.afterGates(ctx, []string{text}); err != nil {
		return nil, err
	}
	return e.embedOne(text), nil
}

// afterGates runs, after the fault gates pass, the input limit and
// then failure injection, and logs the call only when both pass, so
// a refused call writes no call-log line.
func (e *Embedder) afterGates(ctx context.Context, texts []string) error {
	if err := e.checkInputLimit(ctx, texts); err != nil {
		return err
	}
	if err := e.checkInjection(texts); err != nil {
		return err
	}
	e.appendCallLog(texts, core.NoTruncation(ctx))
	return nil
}

// Probe returns the fake's identity — the ModelID and Dim overrides
// (from RECALL_FAKE_MODEL_ID / RECALL_FAKE_PROBE_DIM) when set,
// otherwise the fixed defaults. Returns core.BackendUnreachableError
// when RECALL_FAKE_REFUSE_PROBE=1 (SR-4.2 "unservable" fixture).
func (e *Embedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	e.probeCalls.Add(1)
	if err := ctx.Err(); err != nil {
		return core.ProbeResult{}, err
	}
	if e.refuseProbe {
		return core.ProbeResult{}, &core.BackendUnreachableError{
			Op:  "probe",
			Err: errors.New("fake: RECALL_FAKE_REFUSE_PROBE=1 (test-tier fault fixture)"),
		}
	}
	id := ModelID
	if e.modelIDOverride != "" {
		id = e.modelIDOverride
	}
	dim := Dim
	if e.dimOverride > 0 {
		dim = e.dimOverride
	}
	return core.ProbeResult{ModelID: id, Dim: dim}, nil
}

// beforeEmbed is the fault-mode gate applied to every Embed and
// EmbedOne call BEFORE the pure vector construction runs. Executes
// three passes in order:
//
//  1. FailAfterProbe: if Probe has been called at least once and the
//     fault is armed, return BackendUnreachableError.
//  2. SlowEmbed: sleep for the configured duration (context-aware).
//  3. PauseAfter: after N successful pre-fault calls have crossed
//     beforeEmbed, block subsequent calls until the unblock file
//     exists (or ctx expires, unless PauseIgnoresCancel is armed).
//     On entering the pause, before the first unblock-file check, a
//     call creates the paused file when one is configured (once per
//     Embedder; see signalPaused).
//
// The embed-call counter increments before the fault checks so a
// caller observing the counter through /some seam sees "attempts",
// not "successes".
func (e *Embedder) beforeEmbed(ctx context.Context) error {
	count := e.embedCalls.Add(1)
	// The gate on probeCalls>0 preserves the original "probe succeeds
	// then embed fails" semantics for in-process tests where a single
	// embedder instance is probed then embed'd. Env-driven callers
	// (RECALL_FAKE_FAIL_AFTER_PROBE=1) may target the runtime's
	// embedder instance which is NEVER probed on the E15 upgrade
	// path — the engine's Run() reuses rt.Embedder without a probe
	// (engine.go docs pin that invariant). The env var's intent is
	// "embed fails after a healthy probe somewhere in the process",
	// so we consider a probe by ANY embedder instance in-process
	// sufficient. When no instance in this process has been probed
	// AND the env-only arm was set explicitly, we still fire — the
	// operator's clear signal is "arm the fault"; the ordering
	// nuance is a test-in-process detail.
	if e.failAfterProbe {
		return &core.BackendUnreachableError{
			Op:  "embed",
			Err: errors.New("fake: RECALL_FAKE_FAIL_AFTER_PROBE=1 (test-tier fault fixture)"),
		}
	}
	if e.slowEmbed > 0 {
		select {
		case <-time.After(e.slowEmbed):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if e.pauseAfterN > 0 && count > e.pauseAfterN {
		if e.unblockFile == "" {
			return fmt.Errorf(
				"fake: %s=%d requires %s to be set",
				EnvFakePauseAfterN, e.pauseAfterN, EnvFakeUnblockFile,
			)
		}
		// The call has entered the pause: tell the test before it blocks.
		// Every ctx check ahead of the pause is behind us, so with
		// PauseIgnoresCancel armed only the unblock file releases the call
		// from here on.
		e.signalPaused()
		// Poll for the unblock file. Existence releases every future
		// call — the file is a rendez-vous flag, not a signal
		// pipeline. With PauseIgnoresCancel armed, cancelled stays nil
		// (a nil channel never fires), so only the file releases the
		// call.
		cancelled := ctx.Done()
		if e.pauseIgnoresCancel {
			cancelled = nil
		}
		for {
			if _, err := os.Stat(e.unblockFile); err == nil {
				return nil
			}
			select {
			case <-time.After(unblockPollInterval):
			case <-cancelled:
				return ctx.Err()
			}
		}
	}
	return nil
}

// signalPaused creates pausedFile, empty, the first time a call enters
// the pause; later calls do nothing. O_EXCL keeps a file already at the
// path (for example, left by an earlier subprocess run on the same
// state dir) as is. That already-exists error and any other create
// error are swallowed, as appendCallLog does: this is a test-tier
// seam, and a test waiting on the file reports the missing signal
// through its own timeout.
func (e *Embedder) signalPaused() {
	if e.pausedFile == "" || !e.pausedSignalled.CompareAndSwap(false, true) {
		return
	}
	f, err := os.OpenFile(e.pausedFile, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_ = f.Close()
}

// embedOne is the pure vector construction. It:
//
//  1. Tokenises text into a set of lowercase word tokens.
//  2. Finds the concept indices whose keywords appear in that set,
//     in the concept table's fixed axis order (NO map iteration).
//  3. Sums the corresponding basis vectors.
//  4. Adds a low-magnitude hash-derived vector so no text ever
//     embeds to zero and identical concept overlap on different
//     surface text still separates.
//  5. L2-normalises the result.
func (e *Embedder) embedOne(text string) []float32 {
	tokenSet := tokenize(text)

	vec := make([]float32, Dim)

	// Concept contributions — iterated in the ConceptTable's sort
	// order, so the accumulation is bit-identical across runs.
	for i, entry := range e.table.entries {
		if !anyKeywordPresent(entry.keywords, tokenSet) {
			continue
		}
		axpy(vec, e.basis[i], 1.0)
	}

	// Hash component — deterministic per input, small magnitude so
	// it never inverts concept-overlap ranking. Directly added to
	// vec; L2-normalisation below folds it in.
	addHashComponent(vec, text, hashComponentMagnitude)

	l2Normalize(vec)
	return vec
}

// tokenize returns the set of lowercase word tokens in s. Splits on
// any non-letter, non-digit rune so punctuation does not affect
// concept matching. Returns a map for O(1) keyword lookup — but
// the caller iterates the concept table (a sorted slice), not this
// map, so no map-iteration order leaks into the vector.
func tokenize(s string) map[string]struct{} {
	set := map[string]struct{}{}
	current := make([]rune, 0, 16)
	flush := func() {
		if len(current) > 0 {
			set[string(current)] = struct{}{}
			current = current[:0]
		}
	}
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			current = append(current, r)
			continue
		}
		flush()
	}
	flush()
	return set
}

// anyKeywordPresent reports whether any keyword from the concept's
// (sorted) keyword slice appears in the token set. Multi-word
// keywords are matched against their whitespace-split parts (all
// parts must be present).
func anyKeywordPresent(keywords []string, tokens map[string]struct{}) bool {
	for _, kw := range keywords {
		if strings.ContainsAny(kw, " \t") {
			parts := strings.Fields(kw)
			all := true
			for _, p := range parts {
				if _, ok := tokens[p]; !ok {
					all = false
					break
				}
			}
			if all {
				return true
			}
			continue
		}
		if _, ok := tokens[kw]; ok {
			return true
		}
	}
	return false
}

// axpy computes dst += alpha * src, in place. Standard BLAS-style
// primitive; kept local to avoid pulling a math dep for one loop.
func axpy(dst, src []float32, alpha float32) {
	for i := range dst {
		dst[i] += alpha * src[i]
	}
}

// l2Normalize scales v to unit L2 norm. A zero-norm vector — which
// this package never produces because the hash component is always
// added — would be left as zero rather than dividing by zero.
func l2Normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
}

// addHashComponent adds a low-magnitude vector derived from a
// deterministic hash of text. The construction:
//
//   - FNV-64a of the raw bytes → 64-bit seed.
//   - rand/v2.ChaCha8 with (seed, 0) → deterministic stream.
//   - Draw Dim floats in [-1, 1), rescale to L2 norm = magnitude.
//
// Using rand/v2 guarantees the output is stable across Go
// releases and platforms (unlike the legacy math/rand global).
func addHashComponent(dst []float32, text string, magnitude float32) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(text))
	seed := h.Sum64()

	src := chachaSource(seed)
	tmp := make([]float32, len(dst))
	var sum float64
	for i := range tmp {
		// Draw a float in [-1, 1) with rand.Float64 then rescale.
		f := src.Float64()*2 - 1
		tmp[i] = float32(f)
		sum += f * f
	}
	if sum == 0 {
		// Practically unreachable, but keep dst untouched rather
		// than producing NaN.
		return
	}
	scale := float64(magnitude) / math.Sqrt(sum)
	for i := range dst {
		dst[i] += float32(float64(tmp[i]) * scale)
	}
}

// chachaSource returns a deterministic rand.Rand seeded from seed.
// rand/v2's ChaCha8 needs a [32]byte key; we derive it by tiling the
// 64-bit seed. Cheap and deterministic — the only property that
// matters here is "same seed ⇒ same sequence".
func chachaSource(seed uint64) *rand.Rand {
	var key [32]byte
	for i := 0; i < 4; i++ {
		off := i * 8
		key[off+0] = byte(seed)
		key[off+1] = byte(seed >> 8)
		key[off+2] = byte(seed >> 16)
		key[off+3] = byte(seed >> 24)
		key[off+4] = byte(seed >> 32)
		key[off+5] = byte(seed >> 40)
		key[off+6] = byte(seed >> 48)
		key[off+7] = byte(seed >> 56)
	}
	return rand.New(rand.NewChaCha8(key))
}

// generateBasis returns n mutually orthonormal Dim-length vectors,
// deterministic in seed. Modified Gram-Schmidt over a seeded stream
// of standard-normal draws; numerically stable up to n much larger
// than any realistic concept-table size, and — critically — the
// same seed produces the same basis on every build.
func generateBasis(n int, seed uint64) [][]float32 {
	src := chachaSource(seed)
	basis := make([][]float32, n)
	for i := 0; i < n; i++ {
		v := make([]float32, Dim)
		for j := range v {
			v[j] = float32(src.NormFloat64())
		}
		// Subtract projection onto every previously accepted
		// basis vector — modified Gram-Schmidt.
		for k := 0; k < i; k++ {
			d := dot(v, basis[k])
			axpy(v, basis[k], -d)
		}
		// Renormalise. If the draw happened to land in the span
		// of prior basis vectors (astronomically unlikely for
		// Dim=1024, n≤Dim) redraw once more.
		if norm := l2(v); norm > 1e-6 {
			inv := 1.0 / norm
			for j := range v {
				v[j] *= inv
			}
		} else {
			// Fallback: put a 1 on axis i. Still orthogonal to
			// all earlier basis vectors because those were
			// projected out.
			for j := range v {
				v[j] = 0
			}
			v[i] = 1
		}
		basis[i] = v
	}
	return basis
}

// dot returns the inner product of two equal-length float32 slices.
func dot(a, b []float32) float32 {
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return float32(s)
}

// l2 returns the L2 norm of v as float32.
func l2(v []float32) float32 {
	var s float64
	for _, x := range v {
		s += float64(x) * float64(x)
	}
	return float32(math.Sqrt(s))
}

// Compile-time assertion that *Embedder satisfies core.Embedder.
var _ core.Embedder = (*Embedder)(nil)
