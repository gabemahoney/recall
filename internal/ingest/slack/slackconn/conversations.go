package slackconn

import (
	"context"
	"net/url"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ConversationInfo is the part of a conversations.info answer the
// connector reads: the ID, the current name and Slack's kind flags.
type ConversationInfo struct {
	ID        string `json:"id"`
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

// ConversationInfo calls conversations.info for one conversation.
func (c *Client) ConversationInfo(ctx context.Context, id string) (ConversationInfo, error) {
	var out struct {
		Channel ConversationInfo `json:"channel"`
	}
	if err := c.Call(ctx, MethodConversationsInfo, url.Values{"channel": {id}}, &out); err != nil {
		return ConversationInfo{}, err
	}
	if out.Channel.ID != id {
		return ConversationInfo{}, &ingest.Error{Class: ingest.ClassMalformedSource, Detail: MethodConversationsInfo + ": answer names another conversation"}
	}
	return out.Channel, nil
}
