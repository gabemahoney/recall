//go:build release

package testkit

// OpenReleaseQueryHandle (Epic E16 / t3.o7w.yr.qt.3y) returns a
// *Handle suitable for LoadQueries's external-ID resolution against a
// state dir the release harness already populated via
// LoadAndDrainCorpus. It does NOT re-ingest — that would trip UNIQUE
// constraints. It opens a fresh store reader (WAL journal mode lets it
// coexist with the resident subprocess's writer), iterates every
// known corpus external ID, and records the coretype.Item the store
// returns for each so the query loader can resolve expected external
// IDs to internal store IDs without another Handle round-trip.
//
// The optional bulk channel (AllOptionalItemExternalIDs) is included
// because LoadAndDrainCorpus opts in to AllOptionalChannels — the
// SR-5.4 contract entries reference those items.
//
// The returned Handle is release-tier enriched:
//
//   - Embedder: a real TEI client pointed at harness.TEIEndpoint so
//     semantic/hybrid query entries do not need WithRunEmbedder.
//   - Availability: an upgradeOnlyChecker so core.Query refuses with
//     the upgrade-in-progress reason when a fault-matrix entry injects
//     the durable upgrade_state row; all other states allow queries
//     through without the full Probes fan-out (which would falsely
//     report chunker/tail/DB unavailable for the read-only handle).

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/tei"
	"github.com/gabemahoney/recall/internal/store"
)

// releaseQueryAvailability is the release-tier core.AvailabilityChecker
// used by RunEntry via Handle.Availability. It applies the same SR-8
// precedence as the full availability.Probes fan-out for the two fault
// signals that fault-matrix RunEntry calls must see:
//
//  1. Upgrade in progress (durable DB row) — refuses with the standard
//     FormatUpgradeReason string, HIGHEST precedence.
//  2. Embedder down (TEI health probe via the proxy URL) — refuses with
//     ReasonEmbedderDown, reporting the embedder-only fact. Tested at
//     the point where RunEntry dispatches core.Query, which passes no
//     deployment kind, so the query is open mode's: mode=browse queries
//     that hit the embedder_down fault are correctly refused (SR-8
//     no-partial-degradation, which SR-14.4 keeps for open mode; a
//     connector deployment would still serve browse and lexical).
//
// Chunker and tail are NOT checked: chunker-down leaves the query path
// up (SR-8 D5 ingest-only signal), and tail-down is the NATURAL state
// of the release harness (no Slack tail), so checking it would refuse
// every query unconditionally.
//
// DB and chunker probes are also omitted because the Handle's store
// connection is a read-only reader opened for query purposes only; the
// running serve subprocess's DB connection is the canonical write path.
//
// The TEI health check runs under releaseQueryProbeTimeout, not serve's
// deadline, so a query's verdict never depends on host speed.
type releaseQueryAvailability struct {
	upgradeReader *availability.UpgradeStateReader
	teiHealth     availability.HealthChecker
}

// releaseQueryProbeTimeout is the deadline of QueryVerdict's TEI health
// check. Serve's own deadline (availability.DefaultProbeTimeout, 500ms)
// is product behaviour for a live process; the check here is the test's
// own, an /info and an /embed round trip to a real TEI, and on a loaded
// host a slow but healthy TEI can miss 500ms, so a query would be
// refused as embedder down on host speed (b.eft). A minute is a backstop
// far beyond what the check needs (docs/guides/test-writing-guide.md);
// the TEI client's own per-request timeout still ends a hung round trip
// sooner. The embedder_down fault does not wait on it: the blocked
// TCPFaultProxy closes each connection at once, so the check fails at
// once.
const releaseQueryProbeTimeout = time.Minute

// QueryVerdict implements core.AvailabilityChecker following SR-8
// precedence (upgrade > embedder) for the signals this checker covers.
func (c *releaseQueryAvailability) QueryVerdict(ctx context.Context) availability.QueryVerdict {
	// 1. Upgrade in progress — highest precedence.
	if c.upgradeReader != nil {
		row, err := c.upgradeReader.Read(ctx)
		if err == nil && row.InProgress {
			return availability.QueryVerdict{Reason: availability.FormatUpgradeReason(row.AsProgress()), Refuse: true}
		}
	}
	// 2. Embedder down — next precedence for the query path.
	if c.teiHealth != nil {
		probeCtx, cancel := context.WithTimeout(ctx, releaseQueryProbeTimeout)
		defer cancel()
		if err := c.teiHealth.Health(probeCtx); err != nil {
			return availability.QueryVerdict{Reason: availability.ReasonEmbedderDown, Refuse: true, EmbedderOnlyOutage: true}
		}
	}
	return availability.QueryVerdict{}
}

// OpenReleaseQueryHandle opens a read-only store handle against
// harness.StateDir and returns a *Handle whose Items map covers every
// item enumerated by AllItemExternalIDs + AllOptionalItemExternalIDs.
// Cleanup on tb closes the store.
//
// The returned handle is release-tier enriched with a real TEI
// embedder (harness.TEIEndpoint) and an upgrade-only availability
// checker so semantic queries and upgrade_in_progress fault entries
// both work without callers supplying per-entry options.
func OpenReleaseQueryHandle(tb testing.TB, harness *ReleaseHarness) *Handle {
	tb.Helper()
	if harness == nil {
		tb.Fatalf("OpenReleaseQueryHandle: nil harness")
	}
	s, err := store.Open(harness.StateDir)
	if err != nil {
		tb.Fatalf("OpenReleaseQueryHandle: store.Open(%q): %v", harness.StateDir, err)
	}
	tb.Cleanup(func() { _ = s.Close() })

	// Build the TEI client for both embedding and health checks. A
	// single client instance is shared between the Embedder field and
	// the availability checker — the tei.Client is concurrency-safe
	// and reusing it avoids opening two HTTP transports.
	teiClient, err := tei.New(tei.Options{BaseURL: harness.TEIEndpoint})
	if err != nil {
		tb.Fatalf("OpenReleaseQueryHandle: build TEI client: %v", err)
	}

	// Release-tier availability checker. Covers the two fault signals
	// that RunEntry must see: upgrade_in_progress (DB row) and
	// embedder_down (TEI health probe). Uses the same TEI client as
	// the Embedder field so a TCP-proxy block (fault injection) affects
	// both the embed path and the availability check symmetrically.
	avail := &releaseQueryAvailability{
		upgradeReader: availability.NewUpgradeStateReader(s.DB()),
		teiHealth: availability.HealthCheckFunc(func(ctx context.Context) error {
			_, err := teiClient.Probe(ctx)
			return err
		}),
	}

	ctx := context.Background()
	items := make(map[string]coretype.Item, len(AllItemExternalIDs)+len(AllOptionalItemExternalIDs))
	for _, id := range AllItemExternalIDs {
		it, err := s.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			tb.Fatalf("OpenReleaseQueryHandle: lookup %q: %v", id, err)
		}
		items[id] = it
	}
	for _, id := range AllOptionalItemExternalIDs {
		it, err := s.LookupItemByExternalID(ctx, SourceSlackfake, id)
		if err != nil {
			tb.Fatalf("OpenReleaseQueryHandle: lookup optional %q: %v", id, err)
		}
		items[id] = it
	}
	return &Handle{
		Store:        s,
		StateDir:     harness.StateDir,
		Items:        items,
		Embedder:     teiClient,
		Availability: avail,
	}
}
