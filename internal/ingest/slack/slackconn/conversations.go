package slackconn

import (
	"context"
	"net/url"
	"strconv"
	"time"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// ConversationInfo is a Reader Listing descriptor with caller-relative DM
// partner metadata and Slack kind flags.
type ConversationInfo struct {
	ID        string `json:"id"`
	User      string `json:"user"`
	Name      string `json:"name"`
	IsChannel bool   `json:"is_channel"`
	IsGroup   bool   `json:"is_group"`
	IsIM      bool   `json:"is_im"`
	IsMPIM    bool   `json:"is_mpim"`
	IsPrivate bool   `json:"is_private"`
}

// Kind classifies the conversation from its kind flags alone, never
// from its ID prefix (a legacy private channel has a G ID, and a group
// DM may have a C ID): is_im is a 1:1 DM; is_mpim a group DM; otherwise
// is_private, or is_group (a legacy private channel), a private
// channel; otherwise is_channel a public channel. ok is false when no
// flag says which.
func (ci ConversationInfo) Kind() (kind ingest.ConversationKind, ok bool) {
	switch {
	case ci.IsIM:
		return ingest.ConversationDM, true
	case ci.IsMPIM:
		return ingest.ConversationGroupDM, true
	case ci.IsPrivate || ci.IsGroup:
		return ingest.ConversationPrivateChannel, true
	case ci.IsChannel:
		return ingest.ConversationPublicChannel, true
	}
	return "", false
}

// ReaderListing returns all joined conversation types, atomically over pages.
func (c *Client) ReaderListing(ctx context.Context) ([]ConversationInfo, error) {
	params := url.Values{
		"types":            {"public_channel,private_channel,mpim,im"},
		"exclude_archived": {"false"}, "limit": {strconv.Itoa(200)},
	}
	var out []ConversationInfo
	cursors := map[string]bool{}
	for {
		var ans struct {
			Channels         []ConversationInfo `json:"channels"`
			ResponseMetadata struct {
				NextCursor string `json:"next_cursor"`
			} `json:"response_metadata"`
		}
		if err := c.Call(ctx, MethodUsersConversations, params, &ans); err != nil {
			return nil, err
		}
		for _, info := range ans.Channels {
			kind, ok := info.Kind()
			if !ok || ident.ValidateComposableNative(info.ID) != nil || kind == ingest.ConversationDM && ident.ValidateComposableNative(info.User) != nil {
				return nil, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodUsersConversations + ": invalid conversation descriptor"}
			}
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

// Conversations forms the union of complete Reader Listings. Partial pages
// contribute no evidence; descriptor priority follows configuration order.
func (c *Connector) Conversations(ctx context.Context) ([]ingest.Conversation, error) {
	c.mu.Lock()
	c.exhaustive = false
	if c.failure != nil {
		err := c.failure
		c.mu.Unlock()
		return nil, err
	}
	for _, r := range c.readers {
		r.listing = nil
	}
	c.mu.Unlock()
	// Store completed exchanges separately from their completion order. The
	// union below always takes descriptors in configuration order.
	complete := map[*reader][]ConversationInfo{}
	for {
		if err := c.ensureUsable(ctx); err != nil {
			return nil, err
		}
		var earliest time.Time
		haveDeadline := false
		for _, r := range c.readers {
			if err := ctx.Err(); err != nil {
				return nil, r.client.contextError(MethodUsersConversations, err)
			}
			c.mu.Lock()
			usable := r.usable
			c.mu.Unlock()
			if !usable {
				continue
			}
			if until := r.client.HoldUntil(MethodUsersConversations); !until.IsZero() {
				if !haveDeadline || until.Before(earliest) {
					earliest = until
					haveDeadline = true
				}
				continue
			}
			listing, err := r.client.ReaderListing(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil, err
				}
				c.readerOutcome(r, MethodUsersConversations, "", err, true)
				if ingest.ClassOf(err) == ingest.ClassRateLimited {
					until := r.client.HoldUntil(MethodUsersConversations)
					if until.IsZero() {
						until = c.clock.Now()
					}
					if !haveDeadline || until.Before(earliest) {
						earliest = until
						haveDeadline = true
					}
				}
				continue
			}
			provenance := make(map[string]ConversationInfo, len(listing))
			for _, info := range listing {
				if _, exists := provenance[info.ID]; !exists {
					provenance[info.ID] = info
				}
			}
			c.mu.Lock()
			r.listing = provenance
			c.mu.Unlock()
			complete[r] = listing
		}
		if len(complete) != 0 {
			break
		}
		// Authentication recovery can make a new Reader available. A held
		// partial listing is then retried from page one with empty state.
		if err := c.ensureUsable(ctx); err != nil {
			return nil, err
		}
		if err := c.waitHold(ctx, MethodUsersConversations, earliest); err != nil {
			return nil, err
		}
	}
	out := []ingest.Conversation{}
	seen := map[string]bool{}
	for _, r := range c.readers {
		for _, info := range complete[r] {
			if seen[info.ID] {
				continue
			}
			seen[info.ID] = true
			kind, _ := info.Kind() // validated by ReaderListing
			name := info.Name
			if kind == ingest.ConversationDM || kind == ingest.ConversationGroupDM {
				name = ""
			}
			out = append(out, ingest.Conversation{ID: info.ID, Name: name, Kind: kind})
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, c.readers[0].client.contextError(MethodUsersConversations, err)
	}
	c.mu.Lock()
	c.exhaustive = true
	for _, r := range c.readers {
		if r.state != ingest.CredentialStateDuplicate && (!r.usable || r.listing == nil) {
			c.exhaustive = false
			break
		}
	}
	c.mu.Unlock()
	return out, nil
}
