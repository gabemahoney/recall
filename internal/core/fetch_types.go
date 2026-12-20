package core

import "time"

// MaxFetchIDs bounds the supplied fresh ID list and a cursor's pending queue.
const MaxFetchIDs = 1000

// PosterParamIDs names fetch's ID list: ids on MCP, <item-id> on the CLI.
const PosterParamIDs PosterParam = "ids"

// FetchRequest either starts a chain with IDs or continues one with Cursor.
// A nil IDs pointer means absent; an empty supplied list is still present.
// Caller is environment, never a fresh parameter or part of a cursor.
type FetchRequest struct {
	IDs    *[]int64
	Cursor string
	Caller CallerDeclaration
}

// FetchResponse contains full messages or consecutive pieces of their text.
// Every array is non-nil, and a cursor is present exactly while IDs remain.
type FetchResponse struct {
	Messages   []FetchMessage `json:"messages"`
	NotFound   []int64        `json:"not_found"`
	Changed    []int64        `json:"changed"`
	HasMore    bool           `json:"has_more"`
	NextCursor *string        `json:"cursor,omitempty"`
}

// FetchMessage is a stored message's current public fields. Pieces carry both
// text pointers, including an offset of zero and the final suffix of a chain.
// A whole message has neither pointer.
type FetchMessage struct {
	ItemID           int64     `json:"item_id"`
	SourceRef        string    `json:"source_ref,omitempty"`
	Source           string    `json:"source"`
	Scope            string    `json:"scope,omitempty"`
	ConversationName string    `json:"conversation_name,omitempty"`
	ConversationKind string    `json:"conversation_kind,omitempty"`
	Author           string    `json:"author,omitempty"`
	Timestamp        time.Time `json:"timestamp"`
	Text             string    `json:"text"`
	TextOffset       *int      `json:"text_offset,omitempty"`
	TextFullLength   *int      `json:"text_full_length,omitempty"`
}
