package serve

// Cold-start backfill hook (E1 subtask t3.o7w.ve.cf.2m).
//
// # Why this lives here and not in cmd/recall
//
// cmd/recall/main.go's file-header rule forbids importing internal/store
// or internal/worker from any package under cmd/. The cold-start check
// asks "does the store hold any items with source=<X>?"; that answer
// requires the store handle. Putting the check on Runtime keeps
// cmd/recall doing pure closure wiring (the buildQueryClosure pattern):
// cmd/recall constructs the Coordinator (backfill package imports are
// fine at that layer — they never touch the store) and hands the
// coordinator-run closure into Runtime.MaybeColdStartBackfill. Runtime
// consults the store and decides whether to call the closure.
//
// # Ingest sink construction
//
// The Coordinator needs an ingest.Sink, and NewIngestSink lives in
// internal/core because it takes a *store.Store. cmd/recall may not
// import internal/store, so it cannot call core.NewIngestSink directly
// with the runtime's store. Runtime.NewIngestSink is the exposed
// factory: it returns an ingest.Sink interface value, cmd/recall
// captures it into the closure it hands to MaybeColdStartBackfill, and
// no *store.Store type ever crosses the cmd/recall boundary.

import (
	"context"
	"fmt"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
)

// NewIngestSink returns a core-side ingest.Sink bound to the Runtime's
// store. Exposed so cmd/recall can wire the backfill coordinator (which
// takes an ingest.Sink) without importing internal/store.
//
// The returned sink is safe to reuse for the lifetime of the Runtime —
// it retains only the store pointer.
//
// When Runtime.Availability has been set (cmd/recall/serve.go binds it
// after the tail composite is assembled), the sink inherits the SR-8
// ingest-refusal gate (E15 D4) so tail dispatch, cold-start backfill,
// and gap repair all refuse ingest events during an upgrade window
// with byte-identical text. A nil Availability preserves the pre-E14
// behaviour.
func (rt *Runtime) NewIngestSink() ingest.Sink {
	if rt == nil || rt.Store == nil {
		return nil
	}
	if rt.ingestSink == nil {
		rt.ingestSink = core.NewIngestSink(rt.Store)
	}
	if rt.Availability != nil {
		rt.ingestSink.SetIngestAvailability(rt.Availability)
	}
	return rt.ingestSink
}

// SetSinkAvailability late-binds the SR-8 ingest-refusal gate on the
// runtime's canonical ingest sink (E15 D4). cmd/recall/serve.go calls
// this immediately after assigning rt.Availability so the tail
// dispatcher's sink — constructed inside startSlackTail before the
// availability composite was known — gains the gate for every
// subsequent Emit. Safe to call before or after NewIngestSink; a nil
// gate clears the previous binding.
func (rt *Runtime) SetSinkAvailability(g core.IngestChecker) {
	if rt == nil {
		return
	}
	if rt.ingestSink == nil {
		if rt.Store == nil {
			return
		}
		rt.ingestSink = core.NewIngestSink(rt.Store)
	}
	rt.ingestSink.SetIngestAvailability(g)
	// StartConnectors refuses to start before the gate is bound.
	rt.sinkGateBound = g != nil
}

// MaybeColdStartBackfill runs `backfill` exactly once on a fresh state
// directory for the given source. The invariant:
//
//   - If the store holds ZERO items with source == source, call
//     backfill and return whatever it returns.
//   - Otherwise, skip (the source has been ingested before; the tail /
//     incremental backfill discipline owns further updates).
//
// The check is the ONLY reachable trigger for backfill in the resident
// process. No CLI subcommand and no MCP tool re-enters this
// path — the ticket's acceptance criterion is explicit that a runtime
// backfill API MUST NOT exist. Keeping the trigger method-shaped
// (rather than a public package function) means the closure has to
// receive a Runtime to fire, which the resident process only builds
// once per `recall serve` invocation.
//
// A nil backfill closure is treated as "no backfill wired" and returns
// nil — a deployment can choose not to configure Slack at all without
// this call becoming a hard error.
func (rt *Runtime) MaybeColdStartBackfill(
	ctx context.Context,
	source string,
	backfill func(ctx context.Context, sink ingest.Sink) error,
) error {
	if rt == nil || rt.Store == nil {
		return fmt.Errorf("serve.Runtime.MaybeColdStartBackfill: runtime not initialised")
	}
	if source == "" {
		return fmt.Errorf("serve.Runtime.MaybeColdStartBackfill: source is required")
	}
	if backfill == nil {
		return nil
	}
	has, err := rt.Store.HasItemsBySource(ctx, source)
	if err != nil {
		return fmt.Errorf("serve.Runtime.MaybeColdStartBackfill: probe %s: %w", source, err)
	}
	if has {
		// Not cold — a prior run already brought this source's history
		// in. Do not re-run: repeated backfill would be legal (the
		// HWMs would skip everything old) but wasteful, and the ticket
		// pins "run backfill before steady state; otherwise skip".
		return nil
	}
	return backfill(ctx, rt.NewIngestSink())
}
