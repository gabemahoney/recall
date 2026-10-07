package core

// The selection view (SR-5.3) for connectors that decide what to
// include from recall's own membership data (ingest.ConversationSelector).
// Core builds it from the store's per-instance fresh-member read
// (store.InstanceFreshMembers), which applies the one freshness predicate
// the read path's caller resolution uses (store.FreshCurrentMemberships),
// and the cycle runner hands it to the connector once per cycle.

import (
	"context"
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// DefaultMembershipMaxAge is membership_max_age when visibility.yaml
// leaves it unset or is absent (config.DefaultMembershipMaxAge), named
// here for the cycle runner, which does not import internal/config.
const DefaultMembershipMaxAge = config.DefaultMembershipMaxAge

// SelectionView builds the instance's selection view at the core
// clock's now under maxAge (ingest.SelectionView): every conversation of
// the instance with a fresh current member, each with its fresh current
// members (native IDs) and their stored bot flags. maxAge must be
// positive. It reads only; a store failure is returned as an error
// (ClassInternal to the runner).
func (ci *ConnectorInstance) SelectionView(ctx context.Context, maxAge time.Duration) (ingest.SelectionView, error) {
	now := ci.cc.clock.Now()
	rows, err := ci.store().InstanceFreshMembers(ctx, ci.name, now, maxAge)
	if err != nil {
		return ingest.SelectionView{}, fmt.Errorf("core: read selection view: %w", err)
	}
	view := ingest.SelectionView{
		At:            now,
		MaxAge:        maxAge,
		Conversations: make([]ingest.SelectionConversation, 0, len(rows)),
	}
	for _, c := range rows {
		sc := ingest.SelectionConversation{ID: c.NativeID, Members: make([]ingest.SelectionMember, 0, len(c.Members))}
		for _, m := range c.Members {
			p, err := ident.ParsePosterID(m.PosterID)
			if err != nil || p.Instance != ci.name {
				// Membership writes validate every poster ID against the
				// conversation's instance, so this is a damaged row.
				return ingest.SelectionView{}, fmt.Errorf("core: read selection view: stored member is not a poster of instance %q", ci.name)
			}
			flag := ingest.FlagUnknown
			if m.IsBot != nil {
				flag = ingest.FlagOf(*m.IsBot)
			}
			sc.Members = append(sc.Members, ingest.SelectionMember{ID: p.Native, IsBot: flag})
		}
		view.Conversations = append(view.Conversations, sc)
	}
	return view, nil
}
