package slack

// Downtime edit/delete/new reconciler for Slack gap repair
// (E13 t3.o7w.jy.it.8y).
//
// # What this file owns
//
// Given a channel's refetched window (from gapfetch.GapFetcher) and
// the store's current view of that channel (external ID → verbatim
// text, provided by a StoredItemsLister the caller injects at the
// serve wiring layer so this package never touches internal/store),
// the reconciler emits exactly the events needed to catch the store
// up to Slack's post-downtime truth:
//
//   - Fetched message whose external ID is UNKNOWN to the store →
//     ClassNew, dispatched via Dispatcher.DispatchClassified so the
//     tail's mapping / disallow / permalink / sink pipeline runs
//     the same as for a live event.
//   - Fetched message whose external ID is KNOWN but whose text
//     hash differs from the stored text's hash → ClassEdit, likewise
//     dispatched through DispatchClassified.
//   - Fetched message whose external ID is KNOWN and whose text hash
//     MATCHES → nothing (no event).
//   - Stored external ID within the fetched window that is ABSENT
//     from the fetched set → ClassDelete via DispatchClassified.
//
// # Hashes
//
// Hashes are computed on the fly at reconciliation time from stored
// verbatim text (SHA-256). They are NEVER persisted — no schema
// change, no hash column, no MetadataJSON field. This is a hard
// requirement from the ticket ("hashes computed at reconciliation
// time from stored verbatim text — no schema change, no persisted
// hash"). The ~32-byte transient cost per stored item per repair is
// negligible next to the network round trips gapfetch is already
// paying.
//
// # Window discipline
//
// The reconciler only considers stored items for deletion if their
// ts falls within [windowStart, windowEnd] — the closed range
// covered by the fetched slice. Items outside the window are not
// delete candidates: their absence from the fetched slice is a
// property of the paginator's oldest / latest bounds, not of a
// Slack deletion. Getting this wrong would nuke half the channel
// on every repair, which is exactly the "reconciler must never race
// live edits/deletes" invariant the D4 buffering rule protects.
//
// For the initial-fetch case (no prior HWM), windowStart is derived
// from the fetcher's LowerBound (or the oldest fetched ts, whichever
// is available); the store almost certainly has zero items in the
// channel yet, so the delete pass is a no-op — but we exercise the
// same code path so a partial cold-start (some items pre-existed
// from a manual import) does not delete rows the operator wants.
//
// # Seams
//
//   - StoredItemsLister: caller-injected interface. cmd/recall wires
//     the *store.Store handle behind it; this package never imports
//     internal/store. Same pattern as internal/serve/forget.go and
//     internal/serve/backfill.go — the store-touching helper lives
//     in serve; this package sees only the interface.
//   - Dispatcher: the existing dispatch.go entry point. The
//     reconciler builds Classified values and calls
//     DispatchClassified — the disallow list, resolver, permalinker,
//     and mapping run the same as for a live event.
//   - LogSink: per-channel diagnostic lines.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"time"

	slackgo "github.com/slack-go/slack"
)

// StoredItem is the minimal view of a stored recall item the
// reconciler needs. ExternalID is the mapping.ExternalID composition
// (channelID + ":" + ts); Text is the verbatim message text as
// stored; Timestamp is the item's Slack ts as a time.Time so the
// reconciler can apply window discipline without re-parsing.
//
// The reconciler never mutates a StoredItem — it computes hashes and
// looks IDs up.
type StoredItem struct {
	ExternalID string
	Text       string
	Timestamp  time.Time
}

// StoredItemsLister is the seam through which the reconciler learns
// what the store already holds for a channel. Callers (typically
// internal/serve) inject a store-backed implementation; tests inject
// a slice-backed fake.
//
// List returns every stored item for the given (source, channelID)
// whose Timestamp falls within [windowStart, windowEnd] inclusive.
// An empty result is legal and means "no stored items in the
// window" — the reconciler then treats every fetched message as a
// new-item candidate.
//
// The reconciler always passes Source=slack.Source; the parameter is
// still on the signature so a future multi-source reconciler can
// share the interface.
type StoredItemsLister interface {
	List(ctx context.Context, source, channelID string, windowStart, windowEnd time.Time) ([]StoredItem, error)
}

// Reconciler diffs a refetched window against the store and dispatches
// new/edit/delete events. Construct with NewReconciler; Reconcile is
// safe to call concurrently for different channels — it holds no
// per-channel state.
type Reconciler struct {
	dispatcher *Dispatcher
	lister     StoredItemsLister
	permalink  Permalinker
	logSink    io.Writer
}

// ReconcilerConfig bundles the reconciler's seams.
type ReconcilerConfig struct {
	// Dispatcher is the emit path. Required — the reconciler builds
	// Classified values and calls DispatchClassified so disallow,
	// resolver, and permalinker all run.
	Dispatcher *Dispatcher
	// Lister is the store view. Required.
	Lister StoredItemsLister
	// Permalink builds the canonical Slack permalink for a
	// (channelID, ts) pair. Gap-repair-recovered ClassNew items
	// would otherwise store an empty SourceRef (messageFromSlackGo
	// drops the field and mapping.MapNewMessage records whatever
	// Message.Permalink carries) — that would produce items with no
	// deep-link back to Slack, which the sink treats as legal but
	// which loses the "click here" affordance E11's UI depends on.
	// Wire the SAME Permalinker instance the Dispatcher uses so a
	// gap-recovered message and a live-tail message land with byte-
	// identical SourceRefs. Nil is legal — an empty permalink still
	// ingests, matching mapping.go's graceful-absence rule for
	// optional fields.
	Permalink Permalinker
	// LogSink receives per-channel diagnostic lines. Nil → io.Discard.
	LogSink io.Writer
}

// NewReconciler validates the config and returns a Reconciler.
func NewReconciler(cfg ReconcilerConfig) (*Reconciler, error) {
	if cfg.Dispatcher == nil {
		return nil, errors.New("slack: ReconcilerConfig.Dispatcher is required")
	}
	if cfg.Lister == nil {
		return nil, errors.New("slack: ReconcilerConfig.Lister is required")
	}
	log := cfg.LogSink
	if log == nil {
		log = io.Discard
	}
	return &Reconciler{
		dispatcher: cfg.Dispatcher,
		lister:     cfg.Lister,
		permalink:  cfg.Permalink,
		logSink:    log,
	}, nil
}

// ReconcileStats summarises what Reconcile emitted. The orchestrator
// uses this to log an operator-facing per-channel summary line;
// tests assert against the counts.
type ReconcileStats struct {
	New     int
	Edit    int
	Delete  int
	Skipped int // fetched messages the reconciler skipped (subtype, no-content, etc.)
}

// Reconcile diffs the fetched window against the store for ch and
// dispatches new/edit/delete events via the injected Dispatcher.
//
// windowStart / windowEnd bound the delete pass: stored items outside
// this range are not considered deletion candidates. Callers pass
// the fetcher's (LowerBound, Newest) — for a bounded initial fetch
// with no HWM, windowStart may be a synthetic time (now - window);
// that is fine because the store's channel view is typically empty
// in that case anyway.
//
// A non-nil error is a per-channel error: the orchestrator should
// log it and NOT advance the channel's HWM. Errors mid-pass abort
// the pass — a partial reconcile that emits half the events would
// break the "advance HWM only on success" invariant.
func (r *Reconciler) Reconcile(
	ctx context.Context,
	ch Channel,
	fetched []slackgo.Message,
	windowStart, windowEnd time.Time,
) (ReconcileStats, error) {
	if ch.ID == "" {
		return ReconcileStats{}, errors.New("slack: Reconciler.Reconcile: empty channel ID")
	}
	if ch.Kind.IsDM() {
		// Belt-and-suspenders: gap repair is not supposed to be run on
		// DM containers (the app manifest omits im:history), but if a
		// misconfigured caller reaches us with one we refuse the pass.
		return ReconcileStats{}, nil
	}

	stored, err := r.lister.List(ctx, Source, ch.ID, windowStart, windowEnd)
	if err != nil {
		return ReconcileStats{}, fmt.Errorf("slack: Reconciler.Reconcile %s: list stored: %w", ch.ID, err)
	}

	// Index stored items by external ID for O(1) hash / presence lookup.
	// hashByExtID is only populated for items whose text we might need to
	// hash-compare against a fetched message; a stored item that never
	// gets a matching fetched message never has its hash computed
	// (small optimisation — the hash cost is trivial per item, but this
	// keeps the code shape "compare on demand").
	storedByExtID := make(map[string]StoredItem, len(stored))
	for _, it := range stored {
		if it.ExternalID == "" {
			continue
		}
		storedByExtID[it.ExternalID] = it
	}
	fetchedExtIDs := make(map[string]struct{}, len(fetched))

	var stats ReconcileStats
	for i := range fetched {
		if err := ctx.Err(); err != nil {
			return stats, fmt.Errorf("slack: Reconciler.Reconcile %s: %w", ch.ID, err)
		}
		msg := &fetched[i]
		// Slack-go's Message embeds Msg by anonymous field; the ts,
		// user, text, subtype, blocks and bot fields all live under
		// .Msg. Convert to our internal Message shape for reuse of
		// the classifier / mapping / dispatch pipeline.
		if msg.Timestamp == "" {
			// Defensive: an entry without a ts is unusable.
			stats.Skipped++
			continue
		}
		internal := messageFromSlackGo(msg)
		// The classifier already knows how to build a Classified value
		// from a raw slackevents.MessageEvent, but the gap-repair
		// path receives slack.Message (Web API shape). Build the
		// Classified value directly, matching the fields
		// DispatchClassified reads.
		extID := ExternalID(ch.ID, msg.Timestamp)
		fetchedExtIDs[extID] = struct{}{}

		// Skip the same subtypes and empty-content messages the
		// classifier would drop. Reuse mapping.go's authoritative
		// filters so tail and reconciler agree.
		if IsSkippedSubtype(msg.SubType) {
			stats.Skipped++
			continue
		}
		if !internal.hasContent() {
			stats.Skipped++
			continue
		}

		prior, existed := storedByExtID[extID]
		if !existed {
			// Fill in the permalink so gap-recovered new items get the
			// same SourceRef a live-tail ingest would produce. Classify
			// applies the Permalinker on the live path; the reconciler
			// bypasses Classify (it consumes Web-API Message values),
			// so we apply it here in the equivalent spot. Nil
			// Permalinker leaves the field empty, matching mapping.go's
			// graceful-absence contract.
			if r.permalink != nil {
				internal.Permalink = r.permalink(ch.ID, internal.Ts)
			}
			// Unknown external ID → new item. Kind is inherited from
			// the channel context (KindDefinite=true because we came
			// through conversations.info via the orchestrator, but we
			// mark it definite here so DispatchClassified's DM guard
			// trusts the non-DM Kind).
			c := Classified{
				Class:        ClassNew,
				Channel:      ch,
				Message:      internal,
				KindDefinite: ch.Kind != "",
			}
			if err := r.dispatcher.DispatchClassified(ctx, c); err != nil {
				return stats, fmt.Errorf("slack: Reconciler.Reconcile %s: dispatch new %s: %w", ch.ID, extID, err)
			}
			stats.New++
			continue
		}

		// Known external ID → edit iff hashes differ. Hash from the
		// STORED text (this call) and compare against the fetched
		// text's hash. Identical text → no event.
		if hashText(prior.Text) == hashText(internal.Text) {
			continue
		}
		c := Classified{
			Class:        ClassEdit,
			Channel:      ch,
			Message:      internal,
			KindDefinite: ch.Kind != "",
		}
		if err := r.dispatcher.DispatchClassified(ctx, c); err != nil {
			return stats, fmt.Errorf("slack: Reconciler.Reconcile %s: dispatch edit %s: %w", ch.ID, extID, err)
		}
		stats.Edit++
	}

	// Delete pass: stored items within the window that the fetched
	// set does not contain. Window discipline: only items whose
	// Timestamp falls in [windowStart, windowEnd] are eligible. The
	// lister is expected to have applied the window already, but we
	// re-check here so a slack-loose lister implementation cannot
	// introduce spurious deletes.
	for _, it := range stored {
		if err := ctx.Err(); err != nil {
			return stats, fmt.Errorf("slack: Reconciler.Reconcile %s: %w", ch.ID, err)
		}
		if _, present := fetchedExtIDs[it.ExternalID]; present {
			continue
		}
		if !inWindow(it.Timestamp, windowStart, windowEnd) {
			continue
		}
		// Extract the deleted ts from the composed external ID. The
		// stored ExternalID is "<channelID>:<ts>"; the tail of that is
		// exactly what MapDeletedMessage wants for a delete.
		deletedTs := tsFromExternalID(it.ExternalID, ch.ID)
		if deletedTs == "" {
			// Malformed stored external ID — skip and log rather than
			// abort; the operator sees the anomaly and can investigate.
			fmt.Fprintf(r.logSink,
				"slack reconcile: channel %s: stored external ID %q lacks ts suffix; skipping delete\n",
				ch.ID, it.ExternalID)
			continue
		}
		c := Classified{
			Class:        ClassDelete,
			Channel:      ch,
			DeletedTs:    deletedTs,
			KindDefinite: ch.Kind != "",
		}
		if err := r.dispatcher.DispatchClassified(ctx, c); err != nil {
			return stats, fmt.Errorf("slack: Reconciler.Reconcile %s: dispatch delete %s: %w", ch.ID, it.ExternalID, err)
		}
		stats.Delete++
	}

	return stats, nil
}

// messageFromSlackGo converts a slack-go Web API Message into the
// transport-free Message shape mapping.go / classify use. Only the
// fields the dispatch pipeline reads are copied; unknown-to-us fields
// are dropped silently (same posture as classify's tolerant read).
func messageFromSlackGo(m *slackgo.Message) Message {
	if m == nil {
		return Message{}
	}
	return Message{
		Type:    m.Type,
		Subtype: m.SubType,
		User:    m.User,
		BotID:   m.BotID,
		Text:    m.Text,
		Ts:      m.Timestamp,
		// Blocks / Permalink deliberately omitted:
		// - Blocks: slack-go's Blocks is a typed slice; mapping.MapNewMessage
		//   reads json.RawMessage. A future encoder pass could round-trip
		//   through JSON, but the classifier's hasContent() check only
		//   needs Text OR Blocks to be non-empty, and reconciler-emitted
		//   items always have Text (Slack does not surface a text-empty
		//   history message the tail did not also see live).
		// - Permalink: mapping code builds it from the workspace URL via
		//   the dispatcher's Permalinker; not our concern here.
	}
}

// hashText returns a stable content hash for verbatim message text.
// SHA-256 is overkill for the collision-avoidance requirement (an
// FNV-64 would suffice) but sha256 is in the standard library, hardware-
// accelerated on every server CPU that will ever run recall, and
// makes the "content changed" comparison unambiguously unforgeable —
// a Slack message that produces a hash collision under sha256 is a
// research-paper event, not an operational concern.
func hashText(text string) [sha256.Size]byte {
	return sha256.Sum256([]byte(text))
}

// inWindow reports whether ts falls in the closed interval
// [start, end]. A zero start or end means "no bound on that side" so
// callers can pass a partial window (e.g. windowStart=hwm, windowEnd=zero
// for an unbounded upper edge). Only both-zero (no window at all) is
// treated as "no items in window" — a totally-unbounded delete pass
// is exactly the "nuke half the channel" mistake the discipline forbids.
func inWindow(ts, start, end time.Time) bool {
	if start.IsZero() && end.IsZero() {
		return false
	}
	if !start.IsZero() && ts.Before(start) {
		return false
	}
	if !end.IsZero() && ts.After(end) {
		return false
	}
	return true
}

// tsFromExternalID extracts the "<ts>" tail from a stored external ID
// composed as ExternalID(channelID, ts) → "<channelID>:<ts>". The
// prefix check makes a mismatched channelID a soft skip (returns "")
// rather than a wrong-channel delete — the caller already logged the
// anomaly.
func tsFromExternalID(externalID, channelID string) string {
	prefix := channelID + ":"
	if len(externalID) <= len(prefix) || externalID[:len(prefix)] != prefix {
		return ""
	}
	return externalID[len(prefix):]
}
