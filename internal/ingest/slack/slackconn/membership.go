package slackconn

// Membership uses conversations.members for channels and group DMs only.

import (
	"context"
	"net/url"
	"strconv"

	"github.com/gabemahoney/recall/internal/ingest"
)

// membersPageLimit is the page size the connector asks
// conversations.members for (Slack recommends at most 200; the server
// may return fewer).
const membersPageLimit = 200

// Membership reads channel and group-DM members with conversations.members,
// following its paging cursor to the last page, and reports them as the
// complete current set (anyone not listed is not a member). Slack's
// paging cursor stays with its Reader. Permitted failover discards partial
// members and starts the next Reader at page one; cursors are never stored.
//
// Every page must succeed: an unrecoverable failure on any page, or a cursor that
// repeats, returns the zero report with the failure (its class, for
// example conversation_unavailable for a channel Slack no longer lets
// the token read), so the runner records a failed snapshot attempt and
// leaves the membership rows unchanged. A partial member list is never
// reported, complete or not. Each member is reported once, in Slack's
// order.
//
// For the 1:1 DM rule, see Discovery and routing in the package documentation.
func (c *Connector) Membership(ctx context.Context, conversationID string) (ingest.MembershipReport, error) {
	r, err := c.selectReader(ctx, conversationID, true, "", nil, nil, false)
	if err != nil {
		return ingest.MembershipReport{}, err
	}
	c.mu.Lock()
	info, identity := r.listing[conversationID], r.identity
	c.mu.Unlock()
	if info.IsIM {
		members := []string{identity}
		if info.User != identity {
			members = append(members, info.User)
		}
		return ingest.MembershipReport{Members: members, Complete: true}, nil
	}
	route := &conversationRoute{subject: conversationID, current: r}
	var report ingest.MembershipReport
	err = c.exchange(ctx, route, MethodConversationsMembers, func(r *reader) error {
		var err error
		report, err = c.memberListing(ctx, r, conversationID)
		return err
	})
	if err != nil {
		return ingest.MembershipReport{}, err
	}
	return report, nil
}

func (c *Connector) memberListing(ctx context.Context, r *reader, conversationID string) (ingest.MembershipReport, error) {
	params := url.Values{
		"channel": {conversationID},
		"limit":   {strconv.Itoa(membersPageLimit)},
	}
	var members []string
	seen := map[string]bool{}
	cursors := map[string]bool{}
	for {
		var ans struct {
			Members          []string `json:"members"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := c.callReader(ctx, r, MethodConversationsMembers, params, &ans); err != nil {
			return ingest.MembershipReport{}, err
		}
		for _, id := range ans.Members {
			if id != "" && !seen[id] {
				seen[id] = true
				members = append(members, id)
			}
		}
		next := ans.ResponseMetadata.NextCursor
		if next == "" {
			break
		}
		if cursors[next] {
			return ingest.MembershipReport{}, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodConversationsMembers + ": paging cursor repeats"}
		}
		cursors[next] = true
		params.Set("cursor", next)
	}
	return ingest.MembershipReport{Members: members, Complete: true}, nil
}
