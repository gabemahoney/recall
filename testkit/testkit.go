package testkit

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/testingester"
	llmfake "github.com/gabemahoney/recall/internal/llm/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// DrainMode selects how much of the embed queue Load should drain
// before returning the Handle. The SR-9 race-tier tests need the
// partially-drained state on purpose, hence the explicit enumeration
// rather than a bool.
type DrainMode int

const (
	// DrainNone leaves the embed queue exactly as ingest wrote it —
	// every embed pending row still 'pending', no embeddings written.
	// The pre-drain fixture; the default when DrainOptions is unset.
	DrainNone DrainMode = iota

	// DrainPartial drains exactly DrainOptions.N embed rows and
	// leaves the remainder pending. Used by tests that assert the
	// mid-flight state (a crash between embed and complete, an
	// operator interrupting a drain).
	DrainPartial

	// DrainFull drains until no claimable embed row remains.
	// Terminates cleanly on non-embed kinds — the corpus enqueues
	// both chunk and embed rows per new item, so the full-drain
	// state still has the chunk rows pending.
	DrainFull
)

// DrainOptions carries the Load-side drain knobs. Zero value plus
// DrainMode=DrainNone is a no-op; the field is safe to leave unset
// when the suite does not need an embedder-driven state.
type DrainOptions struct {
	// Mode selects the target state (see DrainMode).
	Mode DrainMode

	// N is the row count for DrainPartial. Ignored for other modes.
	// Zero with DrainPartial is a Fatalf on the tb (a silent no-op
	// would masquerade as DrainNone and mislead the caller).
	N int
}

// EmbedderKind selects which Embedder implementation the harness
// wires up. The unit-tier default is the deterministic fake; the
// release tier flips to a real TEI endpoint (SR-10.2).
type EmbedderKind int

const (
	// EmbedderFake is the deterministic concept-basis fake. Requires
	// a non-nil EmbedderOptions.ConceptTable.
	EmbedderFake EmbedderKind = iota
	// EmbedderTEI is a real loopback TEI HTTP client. Requires
	// EmbedderOptions.TEIBaseURL.
	EmbedderTEI
)

// EmbedderOptions bundles the harness's embedder-selection knobs.
// It hangs off Options.Embedder so callers who do not need an
// Embedder can leave the whole struct zero. Load synthesises an
// Embedder only when this is set — the store-only path stays
// unchanged.
type EmbedderOptions struct {
	// Kind selects the backend. Zero value is EmbedderFake.
	Kind EmbedderKind

	// ConceptTable is required for EmbedderFake. testkit does NOT
	// hardcode a concept table — the caller (or a downstream
	// testkit helper such as testkit's paraphrase-corpus fixture)
	// supplies it, matching t3.o7w.cc.v8.n9's "the concept table is
	// supplied by testkit, not hardcoded" contract at the API
	// boundary between fake and its consumers.
	ConceptTable *fake.ConceptTable

	// FakeSeed pins the fake's PRNG seed. Zero uses the fake's
	// default seed.
	FakeSeed uint64

	// TEIBaseURL is required for EmbedderTEI. Must be a loopback
	// URL; the TEI client constructor enforces that structurally.
	TEIBaseURL string
}

// corpusFS embeds every *.jsonl file under testdata/corpus/ into the
// package binary. Chosen over runtime.Caller-based lookup because
// //go:embed resolves at compile time and needs no relative path from
// the caller — Load works identically from any test in the module.
//
//go:embed testdata/corpus/*.jsonl
var corpusFS embed.FS

// corpusDir is the embed sub-path where corpus files live. The one
// place path knowledge lives; a future move touches this line only.
const corpusDir = "testdata/corpus"

// corpusOptionalFS embeds the opt-in bulk fixture files. Kept in a
// dedicated FS (not just a subdirectory of corpusFS) so the default
// Load path never touches them — a caller who does not opt in via
// Options.IncludeOptionalChannels sees the pre-E16 corpus population
// byte-identically. See COVERAGE.md's "Deferred corpus fill" section
// and the ChannelBulkNoiseFanout doc-comment in constants.go for the
// rationale.
//
//go:embed testdata/corpus_optional/*.jsonl
var corpusOptionalFS embed.FS

// corpusOptionalDir is corpusOptionalFS's sub-path.
const corpusOptionalDir = "testdata/corpus_optional"

// loadIngestTimeout bounds ingest of the seed corpus. Generous because
// the WASM SQLite host's first Open can be slow under -race; still
// tight enough to catch a wedged sink.
const loadIngestTimeout = 60 * time.Second

// Options controls Load. The zero value is valid and loads the full
// corpus into a fresh testing.TB.TempDir().
//
// Fields are additive: expanding the shape here is safe; renaming or
// removing is not, because later Epics (SR-10.2 harness factory) will
// grow around this struct.
type Options struct {
	// StateDir, when non-empty, overrides the auto-generated temp dir.
	// Callers use this to pin a stable DB path across a suite; leave
	// empty (the default) to get testing.TB.TempDir cleanup semantics.
	StateDir string

	// Channels, when non-nil, filters the corpus to the named channels.
	// nil (the default) loads every channel. Drift enforcement then
	// runs on the filtered subset — a constant belonging to an omitted
	// channel is skipped rather than treated as missing.
	Channels []string

	// Embedder, when non-nil, tells Load to build an Embedder and
	// expose it on Handle.Embedder. Leave nil (the default) for
	// suites that do not need vectors — the existing store-only
	// path is unaffected.
	Embedder *EmbedderOptions

	// Drain, when non-nil AND Embedder is also non-nil, tells Load
	// to construct an embed worker and drain some or all of the
	// embed pending queue before returning. See DrainMode. When
	// Drain is set but Embedder is nil, Load Fatalf's — a drain
	// without an embedder is a caller bug.
	Drain *DrainOptions

	// Chunker, when non-nil, tells Load to prepare a tier-2 seam for
	// the chunker path — currently a worker.Resolver backed by the
	// deterministic fake llm.Client. The Resolver is exposed on the
	// Handle for DrainChunkQueue (and Task 3's future
	// DrainSummaryQueue) to pick up. Leaving this nil preserves the
	// pre-E8 behaviour: the chunker runs with no Resolver (tier-1
	// heuristics only, unresolved boundaries drop split).
	//
	// The type mirrors EmbedderOptions in spirit: one struct with
	// backend-selection knobs, extended additively.
	Chunker *ChunkerOptions

	// IncludeOptionalChannels, when non-nil, opts the caller into one
	// or more channels stored under testkit/testdata/corpus_optional/.
	// Each entry must be a member of AllOptionalChannels — an unknown
	// name Fatalf's at load time. The default (nil) leaves the
	// pre-E16 corpus untouched.
	//
	// Callers who want to exercise SR-5.4's default-max-total-cap
	// contract opt into ChannelBulkNoiseFanout. The bulk items land
	// alongside the default corpus in the same store; drift enforcement
	// extends AllChannels/AllItemExternalIDs with the opt-in set so a
	// missing constant OR a missing corpus row still Fatalf's.
	IncludeOptionalChannels []string

	// JSONL, when non-nil, loads a JSONL connector fixture instead of
	// the corpus: Load copies the fixture into a test-owned temp
	// directory and runs connector cycles in-process through the cycle
	// runner and the real core sink (jsonl_harness.go). Handle.JSONL
	// then drives further cycles, appends, restarts and queue draining.
	// Channels and IncludeOptionalChannels must be unset. Embedder,
	// Drain and Chunker apply as for the corpus; with Embedder unset
	// the deterministic fake embedder is used. nil (the default) leaves
	// the corpus path unchanged.
	JSONL *JSONLOptions

	// Slack, when non-nil, loads no corpus: Load builds one slack
	// connector instance over the fake Slack Web API and runs its cycles
	// in-process through the cycle runner and the real core sink
	// (slack_harness.go). Handle.Slack then drives further cycles,
	// restarts, token rotation and queue draining. JSONL, Channels and
	// IncludeOptionalChannels must be unset. Embedder, Drain and Chunker
	// apply as for JSONL. nil (the default) leaves the other paths
	// unchanged.
	Slack *SlackOptions

	// Visibility, when non-nil, is the visibility.yaml fixture (see
	// visibility_config_fixture.go) Load writes into the state
	// directory, on the corpus and the JSONL path alike, before it opens
	// the store, so a prepared state directory can then be served with
	// StartServe or read by the CLI. An Absent fixture removes any file
	// there. nil (the default) leaves the state directory's
	// visibility.yaml untouched. Load itself resolves no deployment, so
	// the file changes nothing in-process.
	Visibility *VisibilityFixture

	// TopicsConfig, when non-nil, is the topics.yaml fixture (see
	// topics_config_fixture.go) Load writes into the state directory, on
	// every path (corpus, JSONL and Slack), before it opens the store, so
	// a prepared state directory can then be served with StartServe. An
	// Absent fixture removes any file there. nil (the default) leaves the
	// state directory's topics.yaml untouched. Serve and an in-process
	// `topic usage` read the file; no other in-process command does, so it
	// changes nothing for them.
	TopicsConfig *TopicsConfigFixture

	// AdminOnly lists the admin-only populations (jsonl_admin_only.go)
	// Load adds beside the loaded data, before it drains any queue:
	// each one through AddAdminOnlyPopulation, so a prepared state
	// directory can then be served. AdminOnlyNeverSnapshotted needs
	// Options.JSONL. nil (the default) adds none.
	AdminOnly []AdminOnlyPopulation
}

// LLMKind selects which llm.Client implementation the harness wires
// up for the chunker's tier-2 seam. The unit-tier default is the
// deterministic fake; the release tier flips to a real llama-server
// HTTP client (SR-10.2).
type LLMKind int

const (
	// LLMFake is the deterministic fake in internal/llm/fake. Zero
	// HTTP, zero GPU; canned boundary verdicts and canned summary
	// strings from schema-shape dispatch. See llmfake.Client.
	LLMFake LLMKind = iota
)

// ChunkerOptions bundles the harness's chunker-tier-2 selection knobs.
// Hangs off Options.Chunker so callers who do not need a Resolver can
// leave the whole struct zero — the tier-1 heuristics path stays
// untouched.
//
// Deliberate non-symmetry with EmbedderOptions: no "real llama-server
// HTTP" kind is exposed yet. When the release tier grows one it lands
// here additively; unit-tier tests do not care.
type ChunkerOptions struct {
	// Kind selects the backend. Zero value is LLMFake — the only
	// backend the unit tier knows.
	Kind LLMKind

	// FakeOptions are forwarded to llmfake.New. Callers pass
	// WithBoundaryVerdicts / WithSummaryFunc / WithMalformedResponse
	// here to shape the canned responses. The zero-value (no
	// options) is the happy-path all-split-decider + prompt-derived
	// summary.
	//
	// Kept as a slice of the fake's Option type (not a testkit-side
	// wrapper) so a new fake option is usable from tests the day it
	// lands, no testkit churn.
	FakeOptions []llmfake.Option
}

// Handle is what Load returns: an open store, the core sink that fed
// it, and a lookup table from external ID to the fully-populated
// coretype.Item. Every key in Items corresponds to an Item* constant
// (subject to any Channels filter).
type Handle struct {
	// Store is the opened *store.Store. Test code queries it directly
	// via ListItems / LookupItemByExternalID; browse-level helpers
	// land in a later Epic.
	Store *store.Store

	// Sink is the core-side dispatch used to ingest the corpus. Exposed
	// so tests that want to append additional events (rare — the corpus
	// should cover most cases) can reuse it.
	Sink *core.IngestSink

	// StateDir is the resolved SQLite state directory. Useful for
	// assertions that inspect the underlying file layout.
	StateDir string

	// Items is external-ID → item. Populated by Load from a fresh
	// store lookup after ingest, so every field (ID assigned by the
	// store, timestamps re-round-tripped through SQLite) reflects the
	// state test code will observe when it queries the store directly.
	Items map[string]coretype.Item

	// Embedder is the Embedder that Load built when Options.Embedder
	// was set; nil otherwise. Suites that need to embed queries or
	// verify ranking pull vectors through this handle rather than
	// constructing a backend themselves.
	Embedder core.Embedder

	// Availability, when non-nil, is threaded into every core.Query
	// call via core.WithAvailability so the query-refusal gate fires
	// for release-tier entries whose fault state lives in the shared
	// state dir (e.g. the upgrade-in-progress row). Leave nil (the
	// default for Load-constructed handles) to preserve the pre-gate
	// behaviour that unit-tier suites depend on.
	Availability core.AvailabilityChecker

	// Worker is the embed worker Load built when Options.Drain was
	// set; nil otherwise. Exposed so tests can drive additional
	// ProcessOne / DrainN steps after Load returns (e.g. simulate
	// recovery from a partial drain).
	Worker *worker.Worker

	// DrainStats is the (Processed, Failed) counts reported by the
	// pre-return drain. Zero-valued when Options.Drain is nil or
	// DrainMode is DrainNone.
	DrainStats worker.Stats

	// LLMClient is the fake llm.Client the harness built when
	// Options.Chunker was set; nil otherwise. Exposed so tests can
	// inspect Recorded() calls and toggle failure-injection between
	// sub-cases without re-loading the harness. This is the SAME
	// instance backing Resolver, so a test can force an error on
	// LLMClient and see DrainChunkQueue observe it.
	LLMClient *llmfake.Client

	// Resolver is the worker.Resolver the harness built when
	// Options.Chunker was set; nil otherwise. DrainChunkQueue picks
	// this up automatically so ordinary callers pass no extra
	// argument.
	Resolver worker.Resolver

	// JSONL is the JSONL connector harness when Load was given
	// Options.JSONL; nil otherwise.
	JSONL *JSONLHarness

	// Slack is the Slack connector harness when Load was given
	// Options.Slack; nil otherwise.
	Slack *SlackHarness

	// AdminOnly holds the stored items of each admin-only population
	// added (Options.AdminOnly, AddAdminOnlyPopulation); nil when none
	// was.
	AdminOnly map[AdminOnlyPopulation][]coretype.Item

	closeOnce sync.Once
	closeErr  error
}

// Item returns the loaded item for the given external ID or panics if
// there is no such item. Since IDs are compile-time constants the
// panic can only mean a lookup was made with a non-corpus ID, which
// is a programming error.
func (h *Handle) Item(externalID string) coretype.Item {
	it, ok := h.Items[externalID]
	if !ok {
		panic(fmt.Sprintf("testkit: no corpus item with external ID %q", externalID))
	}
	return it
}

// BulkNoiseItemIDs returns the store IDs of the ChannelBulkNoiseFanout
// items, sorted ascending, resolved from Items by scope. It fails tb
// unless it finds exactly BulkNoiseItemCount of them, so a Handle loaded
// without opting into the bulk channel fails here rather than yielding an
// empty want-set.
func (h *Handle) BulkNoiseItemIDs(tb testing.TB) []int64 {
	tb.Helper()
	ids := make([]int64, 0, BulkNoiseItemCount)
	for _, it := range h.Items {
		if it.Scope == ChannelBulkNoiseFanout {
			ids = append(ids, it.ID)
		}
	}
	if len(ids) != BulkNoiseItemCount {
		tb.Fatalf("testkit: found %d %s items in the fixture, want %d", len(ids), ChannelBulkNoiseFanout, BulkNoiseItemCount)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Close closes the store. Load already registers this with
// testing.TB.Cleanup, so ordinary callers do not need to call it.
// Idempotent.
func (h *Handle) Close() error {
	h.closeOnce.Do(func() {
		if h.Store != nil {
			h.closeErr = h.Store.Close()
		}
	})
	return h.closeErr
}

// Load parses the embedded corpus, opens a fresh store at a per-call
// temp state directory, ingests the corpus through core.IngestSink,
// verifies constants match the corpus in both directions, and returns
// a ready-to-query Handle.
//
// Load fatals via tb on ANY error — a broken corpus or drifted
// constants must not silently produce partial state. Cleanup of both
// the store handle and the temp dir is wired into tb.Cleanup, so
// parallel subtests get isolated databases automatically.
func Load(tb testing.TB, opts ...Options) *Handle {
	tb.Helper()
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	opt = writeLoadTopicsConfig(tb, opt)
	if opt.Slack != nil {
		return loadSlack(tb, opt)
	}
	if opt.JSONL != nil {
		return loadJSONL(tb, opt)
	}

	// Validate the opt-in list up front so a misspelled channel name
	// fails loudly rather than silently loading nothing.
	if err := validateOptionalChannels(opt.IncludeOptionalChannels); err != nil {
		tb.Fatalf("testkit.Load: %v", err)
	}

	events, seenChannels, seenIDs, err := loadCorpus(opt.Channels)
	if err != nil {
		tb.Fatalf("testkit.Load: parse corpus: %v", err)
	}
	if err := verifyChannels(seenChannels, opt.Channels); err != nil {
		tb.Fatalf("testkit.Load: %v", err)
	}
	if err := verifyItemIDs(seenIDs, opt.Channels); err != nil {
		tb.Fatalf("testkit.Load: %v", err)
	}
	// Append opt-in corpus events. The optional corpus is validated
	// against AllOptionalChannels / AllOptionalItemExternalIDs on the
	// SAME bidirectional-drift principle as the default corpus — a
	// missing constant or a missing row is a hard fail.
	if len(opt.IncludeOptionalChannels) > 0 {
		optEvents, optChannels, optIDs, oerr := loadOptionalCorpus(opt.IncludeOptionalChannels)
		if oerr != nil {
			tb.Fatalf("testkit.Load: parse optional corpus: %v", oerr)
		}
		if oerr := verifyOptionalChannels(optChannels, opt.IncludeOptionalChannels); oerr != nil {
			tb.Fatalf("testkit.Load: %v", oerr)
		}
		if oerr := verifyOptionalItemIDs(optIDs, opt.IncludeOptionalChannels); oerr != nil {
			tb.Fatalf("testkit.Load: %v", oerr)
		}
		events = append(events, optEvents...)
		for c := range optChannels {
			seenChannels[c] = struct{}{}
		}
		for id := range optIDs {
			seenIDs[id] = struct{}{}
		}
	}

	stateDir := opt.StateDir
	if stateDir == "" {
		stateDir = tb.TempDir()
	}
	writeLoadVisibility(tb, stateDir, opt.Visibility)
	// E15 t3.o7w.zn.3b.fy: `recall serve` refuses on a missing
	// model_config.yaml. Every test that later runs the resident
	// process against Load's state dir would need to spell the file
	// itself — cross-cutting cost that testkit.Load absorbs. A
	// default valid config naming the fake tier's model ID is
	// written UNLESS one already exists (a caller that seeded a
	// specific fault via WithMissingConfig / WithUnparsableConfig /
	// WithConfigModel before Load keeps their shape).
	ensureDefaultFakeModelConfig(tb, stateDir)
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.Load: open store at %q: %v", stateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	sink := core.NewIngestSink(s)
	ig := testingester.New(events)
	ctx, cancel := context.WithTimeout(context.Background(), loadIngestTimeout)
	defer cancel()
	if err := ig.Run(ctx, sink); err != nil {
		tb.Fatalf("testkit.Load: run ingester: %v", err)
	}

	items := make(map[string]coretype.Item, len(seenIDs))
	for id := range seenIDs {
		it, err := s.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			tb.Fatalf("testkit.Load: lookup %q after ingest: %v", id, err)
		}
		items[id] = it
	}

	h := &Handle{
		Store:    s,
		Sink:     sink,
		StateDir: stateDir,
		Items:    items,
	}
	addAdminOnlyPopulations(tb, h, opt.AdminOnly)

	b := buildLoadBackends(tb, ctx, s, opt)
	h.Embedder, h.Worker, h.DrainStats = b.embedder, b.worker, b.stats
	h.LLMClient, h.Resolver = b.llmClient, b.resolver
	return h
}

// writeLoadVisibility writes Options.Visibility into stateDir, when one
// is given, failing tb on an error.
func writeLoadVisibility(tb testing.TB, stateDir string, f *VisibilityFixture) {
	tb.Helper()
	if f == nil {
		return
	}
	if err := f.WriteTo(stateDir); err != nil {
		tb.Fatalf("testkit.Load: visibility fixture %q: %v", f.Name, err)
	}
}

// writeLoadTopicsConfig writes Options.TopicsConfig, when one is given,
// into the state directory Load prepares, failing tb on an error, and
// returns opt with that directory in StateDir (a new tb.TempDir() when
// opt left it empty), so the corpus, JSONL and Slack paths all open
// their store there. With no fixture it returns opt unchanged.
func writeLoadTopicsConfig(tb testing.TB, opt Options) Options {
	tb.Helper()
	if opt.TopicsConfig == nil {
		return opt
	}
	if opt.StateDir == "" {
		opt.StateDir = tb.TempDir()
	}
	if err := opt.TopicsConfig.WriteTo(opt.StateDir); err != nil {
		tb.Fatalf("testkit.Load: topics config fixture %q: %v", opt.TopicsConfig.Name, err)
	}
	return opt
}

// withMembershipMaxAge returns s with MembershipMaxAge filled in as serve
// fills it (serve.WithConnectorMembershipMaxAge), when s leaves it zero:
// the membership_max_age of stateDir's visibility.yaml, or
// config.DefaultMembershipMaxAge when the file is absent, leaves it
// unset or is invalid (serve would not start then; the in-process
// harnesses still run cycles). Call it after writeLoadVisibility. Shared
// by the JSONL and Slack paths.
func withMembershipMaxAge(s connector.Settings, stateDir string) connector.Settings {
	if s.MembershipMaxAge != 0 {
		return s
	}
	s.MembershipMaxAge = config.DefaultMembershipMaxAge
	if vis, err := config.ReadVisibilityConfig(stateDir); err == nil && vis.MembershipMaxAge > 0 {
		s.MembershipMaxAge = vis.MembershipMaxAge
	}
	return s
}

// loadBackends are the embedder, embed worker and chunker seam Load
// builds from Options.
type loadBackends struct {
	embedder  core.Embedder
	worker    *worker.Worker
	stats     worker.Stats
	llmClient *llmfake.Client
	resolver  worker.Resolver
}

// buildLoadBackends builds Load's backends over the ingested store s:
// the embedder (bootstrapping the active model ID), the embed worker
// and its drain, and the chunker seam. Shared by the corpus and JSONL
// paths.
func buildLoadBackends(tb testing.TB, ctx context.Context, s *store.Store, opt Options) loadBackends {
	tb.Helper()
	var err error
	var emb core.Embedder
	if opt.Embedder != nil {
		emb, err = buildEmbedder(opt.Embedder)
		if err != nil {
			tb.Fatalf("testkit.Load: build embedder: %v", err)
		}
		// E15 t3.o7w.zn.3b.9m removed the embed worker's auto-
		// bootstrap of the DB's active model ID — the config-driven
		// startup routing owns that lifecycle in production. In the
		// unit-tier harness the config-loader path does not run, so
		// Load bootstraps the row here on the caller's behalf: probe
		// the constructed embedder for its identity and, when the
		// caller has not already pinned an active model (via
		// WithActiveModelInDB before Load), record it. This preserves
		// the pre-E15 harness contract "Load + EmbedderOptions =
		// ready-to-drain".
		if existing, ok, gerr := s.GetActiveModelID(ctx); gerr != nil {
			tb.Fatalf("testkit.Load: read active model ID: %v", gerr)
		} else if !ok {
			probe, perr := emb.Probe(ctx)
			if perr != nil {
				tb.Fatalf("testkit.Load: probe embedder for bootstrap: %v", perr)
			}
			if err := s.SetActiveModelID(ctx, probe.ModelID); err != nil {
				tb.Fatalf("testkit.Load: bootstrap SetActiveModelID: %v", err)
			}
			_ = existing // silence "declared and not used" on the ok branch
		}
	}

	var (
		wrk   *worker.Worker
		stats worker.Stats
	)
	if opt.Drain != nil {
		if emb == nil {
			tb.Fatalf("testkit.Load: Drain requires Embedder (a drain without an embedder is a caller bug)")
		}
		wrk, err = worker.New(worker.Options{Store: s, Embedder: emb})
		if err != nil {
			tb.Fatalf("testkit.Load: build worker: %v", err)
		}
		switch opt.Drain.Mode {
		case DrainNone:
			// no-op — worker built but not driven
		case DrainPartial:
			if opt.Drain.N <= 0 {
				tb.Fatalf("testkit.Load: DrainPartial requires DrainOptions.N > 0")
			}
			stats, err = wrk.DrainN(ctx, opt.Drain.N)
			if err != nil {
				tb.Fatalf("testkit.Load: partial drain: %v", err)
			}
		case DrainFull:
			stats, err = wrk.Drain(ctx)
			if err != nil {
				tb.Fatalf("testkit.Load: full drain: %v", err)
			}
		default:
			tb.Fatalf("testkit.Load: unknown DrainMode %d", opt.Drain.Mode)
		}
	}

	var (
		llmClient *llmfake.Client
		resolver  worker.Resolver
	)
	if opt.Chunker != nil {
		llmClient, resolver, err = buildChunkerSeam(opt.Chunker)
		if err != nil {
			tb.Fatalf("testkit.Load: build chunker seam: %v", err)
		}
	}
	return loadBackends{embedder: emb, worker: wrk, stats: stats, llmClient: llmClient, resolver: resolver}
}

// buildChunkerSeam maps ChunkerOptions to a concrete llm.Client + the
// LLMBoundaryResolver that wraps it. Kept next to buildEmbedder so
// the harness's backend selection lives in one region of the file.
func buildChunkerSeam(opts *ChunkerOptions) (*llmfake.Client, worker.Resolver, error) {
	switch opts.Kind {
	case LLMFake:
		c := llmfake.New(opts.FakeOptions...)
		r, err := worker.NewLLMBoundaryResolver(c)
		if err != nil {
			return nil, nil, fmt.Errorf("LLMBoundaryResolver: %w", err)
		}
		return c, r, nil
	default:
		return nil, nil, fmt.Errorf("unknown LLMKind %d", opts.Kind)
	}
}

// buildEmbedder maps EmbedderOptions to a concrete Embedder. Kept
// separate from Load so the branching stays legible; each case is
// small and only touches one implementation package.
func buildEmbedder(opts *EmbedderOptions) (core.Embedder, error) {
	switch opts.Kind {
	case EmbedderFake:
		if opts.ConceptTable == nil {
			return nil, fmt.Errorf("EmbedderFake requires ConceptTable")
		}
		var fakeOpts []fake.Option
		if opts.FakeSeed != 0 {
			fakeOpts = append(fakeOpts, fake.WithSeed(opts.FakeSeed))
		}
		return fake.New(opts.ConceptTable, fakeOpts...)
	case EmbedderTEI:
		if opts.TEIBaseURL == "" {
			return nil, fmt.Errorf("EmbedderTEI requires TEIBaseURL")
		}
		return tei.New(tei.Options{BaseURL: opts.TEIBaseURL})
	default:
		return nil, fmt.Errorf("unknown EmbedderKind %d", opts.Kind)
	}
}

// loadCorpus reads every embedded corpus file (or the subset selected
// by filter) and returns the merged event slice plus the sets of
// channels and external IDs seen. Files are consumed in filename order
// so ingest is deterministic across runs.
func loadCorpus(filter []string) (events []ingest.Event, seenChannels, seenIDs map[string]struct{}, err error) {
	return loadCorpusFromFS(corpusFS, corpusDir, filter)
}

// loadCorpusFromFS is the fs.FS-parameterized core of loadCorpus. It
// exists as an unexported seam so package-internal tests can drive the
// loader over synthetic bad JSONL via fstest.MapFS without mutating
// the embedded corpus. Error wrapping is stable ("parse %s: %w",
// "read %s: %w") so callers can assert filename appearance.
func loadCorpusFromFS(fsys fs.FS, dir string, filter []string) (events []ingest.Event, seenChannels, seenIDs map[string]struct{}, err error) {
	seenChannels = map[string]struct{}{}
	seenIDs = map[string]struct{}{}

	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read corpus dir: %w", err)
	}

	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)

	filterSet := map[string]struct{}{}
	for _, c := range filter {
		filterSet[c] = struct{}{}
	}

	for _, name := range names {
		channel := strings.TrimSuffix(name, ".jsonl")
		if len(filterSet) > 0 {
			if _, ok := filterSet[channel]; !ok {
				continue
			}
		}
		data, err := fs.ReadFile(fsys, path.Join(dir, name))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read %s: %w", name, err)
		}
		evs, err := testingester.ReadJSONL(bytes.NewReader(data))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("parse %s: %w", name, err)
		}
		for _, ev := range evs {
			if ev.Kind != ingest.KindNewItem || ev.NewItem == nil {
				continue
			}
			if ev.NewItem.Scope != channel {
				return nil, nil, nil, fmt.Errorf("%s: item %q has scope %q, expected %q (filename must match scope)",
					name, ev.NewItem.ExternalID, ev.NewItem.Scope, channel)
			}
			if ev.NewItem.Source != SourceSlackfake {
				return nil, nil, nil, fmt.Errorf("%s: item %q has source %q, expected %q",
					name, ev.NewItem.ExternalID, ev.NewItem.Source, SourceSlackfake)
			}
			seenChannels[channel] = struct{}{}
			if _, dup := seenIDs[ev.NewItem.ExternalID]; dup {
				return nil, nil, nil, fmt.Errorf("%s: duplicate external ID %q", name, ev.NewItem.ExternalID)
			}
			seenIDs[ev.NewItem.ExternalID] = struct{}{}
		}
		events = append(events, evs...)
	}
	return events, seenChannels, seenIDs, nil
}

// verifyChannels enforces bidirectional drift between AllChannels (or
// the caller's filter) and the set of channels seen in the corpus.
func verifyChannels(seen map[string]struct{}, filter []string) error {
	expected := AllChannels
	if len(filter) > 0 {
		expected = filter
	}
	expectedSet := map[string]struct{}{}
	for _, c := range expected {
		expectedSet[c] = struct{}{}
	}
	for _, c := range expected {
		if _, ok := seen[c]; !ok {
			return fmt.Errorf("channel constant %q has no corpus file", c)
		}
	}
	for c := range seen {
		if _, ok := expectedSet[c]; !ok {
			return fmt.Errorf("corpus file %q.jsonl has no channel constant", c)
		}
	}
	return nil
}

// verifyItemIDs enforces bidirectional drift between AllItemExternalIDs
// (or the caller-filtered subset) and the set of external IDs seen in
// the corpus.
func verifyItemIDs(seen map[string]struct{}, filter []string) error {
	var expected []string
	if len(filter) == 0 {
		expected = AllItemExternalIDs
	} else {
		keep := map[string]struct{}{}
		for _, c := range filter {
			keep[c] = struct{}{}
		}
		expected = itemIDsForChannels(keep)
	}
	expectedSet := map[string]struct{}{}
	for _, id := range expected {
		expectedSet[id] = struct{}{}
	}
	for _, id := range expected {
		if _, ok := seen[id]; !ok {
			return fmt.Errorf("item constant %q has no corpus row", id)
		}
	}
	for id := range seen {
		if _, ok := expectedSet[id]; !ok {
			return fmt.Errorf("corpus row %q has no item constant", id)
		}
	}
	return nil
}

// validateOptionalChannels rejects any opt-in name not in
// AllOptionalChannels. Callers get a clear error on typos rather than a
// silent "no rows loaded" surprise.
func validateOptionalChannels(names []string) error {
	if len(names) == 0 {
		return nil
	}
	known := map[string]struct{}{}
	for _, c := range AllOptionalChannels {
		known[c] = struct{}{}
	}
	for _, n := range names {
		if _, ok := known[n]; !ok {
			return fmt.Errorf("IncludeOptionalChannels: %q is not in AllOptionalChannels", n)
		}
	}
	return nil
}

// loadOptionalCorpus mirrors loadCorpus for corpus_optional/. Same
// filename == scope invariant, same source-check, same duplicate-ID
// guard.
func loadOptionalCorpus(filter []string) ([]ingest.Event, map[string]struct{}, map[string]struct{}, error) {
	return loadCorpusFromFS(corpusOptionalFS, corpusOptionalDir, filter)
}

// verifyOptionalChannels enforces bidirectional drift for the opt-in
// set the caller requested.
func verifyOptionalChannels(seen map[string]struct{}, filter []string) error {
	expectedSet := map[string]struct{}{}
	for _, c := range filter {
		expectedSet[c] = struct{}{}
	}
	for _, c := range filter {
		if _, ok := seen[c]; !ok {
			return fmt.Errorf("optional channel constant %q has no corpus_optional file", c)
		}
	}
	for c := range seen {
		if _, ok := expectedSet[c]; !ok {
			return fmt.Errorf("corpus_optional file %q.jsonl has no channel constant in filter", c)
		}
	}
	return nil
}

// verifyOptionalItemIDs enforces bidirectional drift between the opt-in
// AllOptionalItemExternalIDs subset (filtered by the caller's opt-in
// channel list) and the seen IDs.
func verifyOptionalItemIDs(seen map[string]struct{}, filter []string) error {
	keep := map[string]struct{}{}
	for _, c := range filter {
		keep[c] = struct{}{}
	}
	// Route each optional ID through the itemChannelPrefix table.
	var expected []string
	for _, id := range AllOptionalItemExternalIDs {
		for _, m := range itemChannelPrefix {
			if !strings.HasPrefix(id, m.Prefix) {
				continue
			}
			if _, ok := keep[m.Channel]; ok {
				expected = append(expected, id)
			}
			break
		}
	}
	expectedSet := map[string]struct{}{}
	for _, id := range expected {
		expectedSet[id] = struct{}{}
	}
	for _, id := range expected {
		if _, ok := seen[id]; !ok {
			return fmt.Errorf("optional item constant %q has no corpus_optional row", id)
		}
	}
	for id := range seen {
		if _, ok := expectedSet[id]; !ok {
			return fmt.Errorf("corpus_optional row %q has no item constant in opt-in set", id)
		}
	}
	return nil
}

// itemIDsForChannels returns the constants whose ID prefix maps to
// one of the named channels. Prefix routing is safe because the
// prefix→channel mapping is exhaustive over AllItemExternalIDs (see
// itemChannelPrefix in constants.go); a constant whose prefix isn't in
// the table is a programmer error and is skipped rather than silently
// paired with the wrong channel.
func itemIDsForChannels(channels map[string]struct{}) []string {
	var out []string
	for _, id := range AllItemExternalIDs {
		for _, m := range itemChannelPrefix {
			if !strings.HasPrefix(id, m.Prefix) {
				continue
			}
			if _, ok := channels[m.Channel]; ok {
				out = append(out, id)
			}
			break
		}
	}
	return out
}
