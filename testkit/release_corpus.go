//go:build release

package testkit

// Release-tier corpus load-and-drain (Epic E16 / t3.o7w.yr.qt.kf).
//
// # Contract
//
// Every release-tier acceptance run starts from a known corpus state:
// the full curated corpus PLUS every AllOptionalChannels channel is
// ingested into the harness's state dir, and the resident process's
// background workers have finished draining every pending_work row
// (chunk, embed, summary) — no in-flight or queued work at return.
//
// The load path reuses testkit.Load pointed at the RUNNING harness's
// state dir. Load's store handle opens a SECOND connection against the
// same SQLite file — WAL journal mode lets the two openers coexist. The
// caller's handle is closed after ingest so the resident process's
// workers own the DB freely during the drain poll.
//
// # Determinism
//
// Item IDs are assigned by the store's autoincrement PK. Because
// testkit.Load ingests corpus events in filename order and every
// filename is a stable channel name, IDs are identical across fresh-
// state runs — the "deterministic item-ID assignment across runs"
// contract is inherited from the existing Load path; this file adds
// nothing on top.
//
// # Optional channels
//
// The COVERAGE.md hand-off contract requires the release load to pass
// AllOptionalChannels through Options.IncludeOptionalChannels so the
// SR-5.4 max-total-cap entries have their 110-item candidate pool.
// LoadAndDrainCorpus enforces this — a caller who wants a narrower load
// belongs in a per-test helper, not on the release path.
//
// # Poll semantics
//
// Drainable pending kinds are chunk, embed, and summary — the three
// kinds a fresh corpus load enqueues. Propagation kinds (edit-propagate,
// delete-propagate) are only produced by edit/delete tests; a fresh
// corpus load never enqueues them, so polling them would be a no-op.
// The poll returns when EVERY kind reports zero pending AND zero
// in_progress rows; a done or failed row is terminal and does not block
// return.

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
)

// DefaultReleaseDrainTimeout bounds the whole load-and-drain step. Sized
// for a CPU-backed sidecar deployment — the pipeline is:
//
//   - chunker: llama-server boundary decisions cost ~1s each on CPU,
//     and each pending chunk row can trigger a handful of decisions
//     plus a TEI embed of the joined span text;
//   - embed worker: single-goroutine tei client per DefaultPoolSize=1,
//     serialized against the chunker's TEI usage.
//
// A GPU-backed deployment finishes in ~1 minute; the default here trades
// a fast happy-path for a robust CPU-box floor. Callers with a proven
// budget pass LoadAndDrainOptions.DrainTimeout or set the env override
// ReleaseDrainTimeoutEnvVar to shorten it.
const DefaultReleaseDrainTimeout = 45 * time.Minute

// ReleaseDrainTimeoutEnvVar overrides DefaultReleaseDrainTimeout at
// process scope. Value is any Go time.ParseDuration string (e.g. "1h",
// "45m", "90s"). An unparseable value is a hard error at drain time —
// no silent fall-through to the default — because a misconfigured
// release run is a wiring bug the operator wants to see loudly.
//
// Precedence: LoadAndDrainOptions.DrainTimeout (explicit) >
// ReleaseDrainTimeoutEnvVar (env) > DefaultReleaseDrainTimeout.
const ReleaseDrainTimeoutEnvVar = "RECALL_RELEASE_DRAIN_TIMEOUT"

// releaseDrainPollInterval is the sleep between pending-work polls. Fast
// enough that a completed drain returns promptly; slow enough that a
// long real-embedder pass does not spam the DB with queries.
const releaseDrainPollInterval = 500 * time.Millisecond

// releaseDrainPendingKinds are the pending-work kinds a fresh corpus
// load enqueues. Poll drives every one of these to zero before return.
var releaseDrainPendingKinds = []coretype.PendingKind{
	coretype.PendingChunk,
	coretype.PendingEmbed,
	coretype.PendingSummary,
}

// resolveReleaseDrainTimeout implements the precedence rule:
// explicit LoadAndDrainOptions.DrainTimeout > ReleaseDrainTimeoutEnvVar >
// DefaultReleaseDrainTimeout. An unparseable env value is a hard error —
// misconfigured release runs should fail loudly at the entry point rather
// than dial into the default and hide the operator's typo.
func resolveReleaseDrainTimeout(explicit time.Duration) (time.Duration, error) {
	if explicit > 0 {
		return explicit, nil
	}
	if raw := os.Getenv(ReleaseDrainTimeoutEnvVar); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return 0, fmt.Errorf("LoadAndDrainCorpus: %s=%q is not a valid duration: %w",
				ReleaseDrainTimeoutEnvVar, raw, err)
		}
		if d <= 0 {
			return 0, fmt.Errorf("LoadAndDrainCorpus: %s=%q resolves to non-positive duration",
				ReleaseDrainTimeoutEnvVar, raw)
		}
		return d, nil
	}
	return DefaultReleaseDrainTimeout, nil
}

// LoadAndDrainOptions tunes LoadAndDrainCorpus. The zero value is valid;
// callers set DrainTimeout when the default is too tight for a slow
// backend.
type LoadAndDrainOptions struct {
	// DrainTimeout overrides DefaultReleaseDrainTimeout when non-zero.
	// Applied to the pending-work poll only — the corpus ingest itself
	// runs under Load's own loadIngestTimeout ceiling.
	DrainTimeout time.Duration
}

// LoadAndDrainCorpus ingests the full curated corpus (INCLUDING every
// AllOptionalChannels channel per the COVERAGE.md hand-off contract)
// into the release harness's state dir and blocks until the resident
// process's background workers have drained every relevant pending_work
// row.
//
// On timeout the returned error names the remaining depth per kind and
// the timeout limit — an actionable diagnostic the release runner
// surfaces to the operator. tb is used only for Load's own tb.Fatalf on
// ingest failures; LoadAndDrainCorpus itself returns errors so callers
// can wrap the diagnostic with per-suite context.
func LoadAndDrainCorpus(ctx context.Context, tb testing.TB, h *ReleaseHarness, opts LoadAndDrainOptions) error {
	tb.Helper()
	if h == nil {
		return fmt.Errorf("LoadAndDrainCorpus: nil harness")
	}
	if h.StateDir == "" {
		return fmt.Errorf("LoadAndDrainCorpus: harness has empty StateDir")
	}
	timeout, err := resolveReleaseDrainTimeout(opts.DrainTimeout)
	if err != nil {
		return err
	}

	// Ingest the corpus + optional channels through a second store
	// handle on the same SQLite file. Load fatals via tb on any ingest
	// failure — a broken corpus or drift here is not a caller-recoverable
	// signal in the release pipeline.
	lh := Load(tb, Options{
		StateDir:                h.StateDir,
		IncludeOptionalChannels: AllOptionalChannels,
	})
	// Close the load-side store immediately: the resident process's
	// workers own the DB during the drain. WAL tolerates the concurrent
	// open we held during ingest, but there is no reason to keep it.
	if err := lh.Close(); err != nil {
		return fmt.Errorf("LoadAndDrainCorpus: close load handle: %w", err)
	}

	// Open a read-only inspection handle for the poll. Same second-
	// opener discipline testkit.OpenStateForInspection uses; kept
	// package-local so we can tb.Cleanup its Close alongside the
	// harness's own lifetime.
	insp, err := store.Open(h.StateDir)
	if err != nil {
		return fmt.Errorf("LoadAndDrainCorpus: reopen for poll: %w", err)
	}
	defer func() { _ = insp.Close() }()

	deadline := time.Now().Add(timeout)
	for {
		remaining, drained, err := releaseDrainSnapshot(ctx, insp)
		if err != nil {
			return fmt.Errorf("LoadAndDrainCorpus: poll pending_work: %w", err)
		}
		if drained {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf(
				"LoadAndDrainCorpus: drain did not complete within %s (remaining: %s)",
				timeout, formatRemainingDrain(remaining),
			)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("LoadAndDrainCorpus: context canceled during drain: %w", ctx.Err())
		case <-time.After(releaseDrainPollInterval):
		}
	}
}

// releaseDrainSnapshot reads store.CountPending for every drainable
// kind and returns a per-kind (pending+in_progress) map plus a boolean
// that is true iff every kind reports zero.
func releaseDrainSnapshot(ctx context.Context, s *store.Store) (map[coretype.PendingKind]int, bool, error) {
	out := make(map[coretype.PendingKind]int, len(releaseDrainPendingKinds))
	drained := true
	for _, k := range releaseDrainPendingKinds {
		c, err := s.CountPending(ctx, k)
		if err != nil {
			return nil, false, fmt.Errorf("kind %q: %w", k, err)
		}
		depth := c.Pending + c.InProgress
		out[k] = depth
		if depth > 0 {
			drained = false
		}
	}
	return out, drained, nil
}

// formatRemainingDrain renders the per-kind depths deterministically
// (the order matches releaseDrainPendingKinds) so the timeout error
// message is stable across runs.
func formatRemainingDrain(depths map[coretype.PendingKind]int) string {
	out := ""
	for i, k := range releaseDrainPendingKinds {
		if i > 0 {
			out += ", "
		}
		out += fmt.Sprintf("%s=%d", k, depths[k])
	}
	return out
}
