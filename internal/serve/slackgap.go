package serve

// Slack gap-repair store bridges.
//
// # Why this lives in internal/serve
//
// The reconciler in internal/ingest/slack needs to know which items
// the store already holds for a given (source=slack, channel, ts
// window) so it can compare each fetched history message against the
// stored verbatim text and decide new/edit/delete/no-op per the
// downtime reconciliation rules. The ingest packages MUST NOT import
// internal/store (a grep-audited invariant of the ingest architecture);
// this file is the store-touching adapter that satisfies
// slack.StoredItemsLister with rt.Store.ListItems calls. It lives in
// internal/serve because internal/serve is allowed to import both
// internal/store AND internal/ingest/slack (same posture forget.go
// and backfill.go already use).
//
// cmd/recall/serve.go calls Runtime.NewSlackStoredItemsLister() to
// obtain an interface value it hands into the gap-repair wiring, so
// the *store.Store type never crosses the cmd/recall boundary.

import (
	"context"
	"time"

	"github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
)

// slackStoredItemsLister adapts *store.Store to
// slack.StoredItemsLister. Reads with a bounded window (source, scope,
// timestamp) via store.ListItems, then reshapes coretype.Item into the
// tiny slack.StoredItem shape the reconciler wants.
type slackStoredItemsLister struct {
	store *store.Store
}

// NewSlackStoredItemsLister returns an interface value the gap-repair
// wiring in cmd/recall can pass into ReconcilerConfig.Lister. A nil
// Runtime or nil Store returns nil so the caller sees an obvious wiring
// failure rather than a silent no-op reconciler.
func (rt *Runtime) NewSlackStoredItemsLister() slack.StoredItemsLister {
	if rt == nil || rt.Store == nil {
		return nil
	}
	return &slackStoredItemsLister{store: rt.Store}
}

// List satisfies slack.StoredItemsLister. Delegates to store.ListItems
// with the (source, scope) pair and the [windowStart, windowEnd] time
// range. Limit is a soft-large value — the reconciler's window is
// bounded by the fetcher's page count, and a channel with more than
// 100k items inside one downtime window is a research-paper event.
// The 0 limit path would return everything anyway; the explicit large
// bound is a defensive "surprise operator" cap.
func (l *slackStoredItemsLister) List(
	ctx context.Context,
	source, channelID string,
	windowStart, windowEnd time.Time,
) ([]slack.StoredItem, error) {
	items, err := l.store.ListItems(ctx, store.ListFilter{
		Source: source,
		Scope:  channelID,
		After:  windowStart,
		Before: windowEnd,
		Limit:  100000,
	})
	if err != nil {
		return nil, err
	}
	out := make([]slack.StoredItem, 0, len(items))
	for _, it := range items {
		out = append(out, slack.StoredItem{
			ExternalID: it.ExternalID,
			Text:       it.Text,
			Timestamp:  it.Timestamp,
		})
	}
	return out, nil
}
