package slackconn

// The token owner's 1:1 DMs with bots (SR-5.3 DMs, SR-5.5, SR-7.1).
// See the package comment's "DMs" section for the rule; this file holds
// the discovery, the selection and the DM membership.

import (
	"context"
	"net/url"
	"sort"
	"strconv"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// imsPageLimit is the page size the connector asks users.conversations
// for (Slack recommends at most 200).
const imsPageLimit = 200

// typeIM is users.conversations' `types` value for 1:1 DMs. Group DMs
// (mpim) are never requested.
const typeIM = "im"

// IMInfo is the part of a users.conversations conversation object the
// DM discovery reads.
type IMInfo struct {
	ID     string `json:"id"`
	IsIM   bool   `json:"is_im"`
	IsMPIM bool   `json:"is_mpim"`
	// User is a 1:1 DM's other party, seen from the token owner.
	User string `json:"user"`
}

// OwnerIMs lists the token owner's 1:1 DMs with users.conversations,
// asking for the 1:1 DM type only and following its paging cursor to
// the last page (the cursor is used only within this call, never
// stored). Every page must succeed: a failure, or a cursor that repeats,
// returns nothing with the failure.
func (c *Client) OwnerIMs(ctx context.Context) ([]IMInfo, error) {
	params := url.Values{
		"types": {typeIM},
		"limit": {strconv.Itoa(imsPageLimit)},
	}
	var out []IMInfo
	cursors := map[string]bool{}
	for {
		var ans struct {
			Channels         []IMInfo `json:"channels"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := c.Call(ctx, MethodUsersConversations, params, &ans); err != nil {
			return nil, err
		}
		out = append(out, ans.Channels...)
		next := ans.ResponseMetadata.NextCursor
		if next == "" {
			return out, nil
		}
		if cursors[next] {
			return nil, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodUsersConversations + ": paging cursor repeats"}
		}
		cursors[next] = true
		params.Set("cursor", next)
	}
}

// selectionLookup is DM selection's last users.info attempt about one
// partner: the bot flag it settled on (unknown when no answer carried
// one) and the poster-refresh epoch it was made in.
type selectionLookup struct {
	isBot ingest.Flag
	epoch int
}

// UseSelectionView implements ingest.ConversationSelector: view is
// recall's own membership data, which the next Conversations reads for
// the DM rule's membership condition and stored bot flags.
func (c *Connector) UseSelectionView(view ingest.SelectionView) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.view = view
}

// DMBotsOnlyExcluded returns the native user IDs, sorted, of the DM
// partners the last successful Conversations left out only because of
// dm_bots_only: each met the membership condition and has a true bot
// flag, so its DM would otherwise be included. Empty when dm_bots_only
// is unset, when DMs are not included, and before the first listing.
func (c *Connector) DMBotsOnlyExcluded() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.onlyExcluded...)
}

// ListExcluded implements ingest.ListExclusionReporter with
// DMBotsOnlyExcluded: the bots dm_bots_only leaves out whose DM with the
// token owner would otherwise be included. The runner asks only after a
// successful Conversations, so the set is that listing's.
func (c *Connector) ListExcluded() []string {
	return c.DMBotsOnlyExcluded()
}

// selectDMs applies the DM rule (SR-5.3) to the token owner's 1:1 DMs
// and returns the included ones as dm descriptors, with no name, in
// users.conversations' order. skip holds conversation IDs already
// listed (the allowlisted channels), which are never listed twice.
// channels holds the allowlisted IDs described as channels this cycle
// or earlier: the only conversations whose membership counts for the
// membership condition. On success it records the included DMs'
// partners (Membership) and the set DMBotsOnlyExcluded reports; on
// failure it records nothing.
func (c *Connector) selectDMs(ctx context.Context, skip, channels map[string]bool) ([]ingest.Conversation, error) {
	owner := c.client.Owner()
	if owner == "" {
		// Not authenticated: no DM can be told to be the owner's.
		c.setDMs(map[string]string{}, nil)
		return nil, nil
	}
	ims, err := c.client.OwnerIMs(ctx)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	view := c.view
	c.mu.Unlock()

	// Condition 1's channel members, and every stored bot flag the view
	// knows. Only allowlisted channel conversations count for
	// membership, never a DM's own membership; a poster's stored flag is
	// the poster's, wherever the view lists it.
	inChannel := map[string]bool{}
	stored := map[string]ingest.Flag{}
	for _, conv := range view.Conversations {
		countable := channels[conv.ID]
		for _, m := range conv.Members {
			if countable {
				inChannel[m.ID] = true
			}
			if m.IsBot.Known() {
				stored[m.ID] = m.IsBot
			}
		}
	}

	var out []ingest.Conversation
	partners := map[string]string{}
	excluded := map[string]bool{}
	seen := map[string]bool{}
	for _, im := range ims {
		p := im.User
		switch {
		case !im.IsIM || im.IsMPIM:
			continue // not a 1:1 DM
		case skip[im.ID] || seen[im.ID]:
			continue
		case ident.ValidateComposableNative(im.ID) != nil || ident.ValidateComposableNative(p) != nil:
			continue // no usable DM or partner ID
		case p == owner:
			continue // the owner's self-DM
		}
		seen[im.ID] = true

		// 1. Membership, from recall's own data and config, before any
		// lookup about P.
		if !inChannel[p] && !c.dmBotsAdd[p] {
			continue
		}
		// The bot flag: the stored one when known, else a selection
		// lookup. Asked for every P past condition 1, whatever
		// condition 2 says, so an otherwise-qualifying bot that
		// dm_bots_only excludes is known.
		flag, ok := stored[p]
		if !ok {
			if flag, err = c.selectionBotFlag(ctx, p); err != nil {
				return nil, err
			}
		}
		// 2. dm_bots_only: unset, or P on it (an empty list admits no
		// one).
		if c.dmBotsOnly != nil && !c.dmBotsOnly[p] {
			if flag == ingest.FlagTrue {
				excluded[p] = true
			}
			continue
		}
		// 3. A true bot flag; unknown is not a bot.
		if flag != ingest.FlagTrue {
			continue
		}
		partners[im.ID] = p
		out = append(out, ingest.Conversation{ID: im.ID, Kind: ingest.ConversationDM})
	}

	only := make([]string, 0, len(excluded))
	for id := range excluded {
		only = append(only, id)
	}
	sort.Strings(only)
	c.setDMs(partners, only)
	return out, nil
}

// setDMs records the included DMs' partners and the dm_bots_only
// exclusions.
func (c *Connector) setDMs(partners map[string]string, onlyExcluded []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dms = partners
	c.onlyExcluded = onlyExcluded
}

// selectionBotFlag returns a DM partner's bot flag, asking users.info
// when DM selection has made no attempt about the partner in the current
// poster-refresh epoch: so selection asks about a partner once after
// each full poster refresh. The answer goes through the directory
// of names (Connector.user, forced), so one users.info answer serves
// selection and the cycle's later observed poster refresh and mention
// lookups alike; a poster report is still made only for an ID the
// runner requests (Posters), never because selection asked. A lookup
// that fails about the partner keeps the last known flag until the next
// epoch: the directory's last good answer when it carries a flag (it
// holds every successful answer, selection's and the poster refresh's,
// so it is never older than selection's own), else selection's own last
// answer, else unknown. A lookup that fails in a way that says nothing
// about the partner (abortsLookup) returns its error.
func (c *Connector) selectionBotFlag(ctx context.Context, id string) (ingest.Flag, error) {
	c.mu.Lock()
	prev, ok := c.lookups[id]
	epoch := c.epoch
	c.mu.Unlock()
	if ok && prev.epoch >= epoch {
		return prev.isBot, nil
	}
	flag := prev.isBot // FlagUnknown when there is none
	u, found, err := c.user(ctx, id, true)
	if err != nil {
		return ingest.FlagUnknown, err
	}
	// On a failed lookup u is the directory's last good answer (the zero
	// UserInfo, whose flag is unknown, when there is none).
	if dirFlag := u.BotFlag(); found || dirFlag.Known() {
		flag = dirFlag
	}
	c.mu.Lock()
	c.lookups[id] = selectionLookup{isBot: flag, epoch: epoch}
	c.mu.Unlock()
	return flag, nil
}

// dmMembership returns the membership of an included DM: exactly its two
// parties, complete. ok is false for any other conversation.
func (c *Connector) dmMembership(conversationID string) (ingest.MembershipReport, bool) {
	c.mu.Lock()
	partner, ok := c.dms[conversationID]
	c.mu.Unlock()
	if !ok {
		return ingest.MembershipReport{}, false
	}
	return ingest.MembershipReport{Members: []string{c.client.Owner(), partner}, Complete: true}, true
}
