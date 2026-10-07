package slackconn

// Membership from conversations.members (SR-5.5).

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

// Membership reads one conversation's members with conversations.members,
// following its paging cursor to the last page, and reports them as the
// complete current set (anyone not listed is not a member). Slack's
// paging cursor is used only within this one call, never stored.
//
// Every page must succeed: a failure on any page, or a cursor that
// repeats, returns the zero report with the failure (its class, for
// example conversation_unavailable for a channel Slack no longer lets
// the token read), so the runner records a failed snapshot attempt and
// leaves the membership rows unchanged. A partial member list is never
// reported, complete or not. Each member is reported once, in Slack's
// order.
//
// An included DM (dms.go) is not read: its members are exactly its two
// parties, the token owner and the partner, reported complete.
func (c *Connector) Membership(ctx context.Context, conversationID string) (ingest.MembershipReport, error) {
	if rep, ok := c.dmMembership(conversationID); ok {
		return rep, nil
	}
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
		if err := c.client.Call(ctx, MethodConversationsMembers, params, &ans); err != nil {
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
