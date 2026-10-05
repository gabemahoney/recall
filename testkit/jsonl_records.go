package testkit

// JSONL connector record rendering (SR-18.2: no inline JSONL in test
// files). Tests build records as JSONLRecord values from the constants
// in jsonl_fixtures.go and render them here; the embedded fixtures
// under testdata/jsonl/ are checked against the same rendering (see
// jsonl_harness.go). Rendering is deterministic: fields appear in a
// fixed order per kind, then any Extra fields in key order.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// JSONLRecord is one JSONL connector record (format v1). Kind selects
// which fields render; the zero record (Kind "") renders as a blank
// line. Empty optional fields are left out, except as noted.
type JSONLRecord struct {
	// Kind is the record kind: one of the jsonl.Kind* values, or any
	// other string for an unknown-kind case. "" is a blank line.
	Kind jsonl.RecordKind

	// ID is the poster, conversation or message ID.
	ID string
	// Conversation is the conversation ID of a message, edit or delete.
	Conversation string
	// Author is a message's author ID.
	Author string
	// TS is a message's timestamp, rendered in RFC 3339; zero leaves it
	// out.
	TS time.Time
	// Text is a message's or edit's text; it always renders for those
	// kinds, even when empty.
	Text string
	// ThreadRoot is a reply's root message ID.
	ThreadRoot string
	// Mentions are mentioned poster IDs; nil leaves the field out.
	Mentions []string
	// AuthorName is a message's author name at ingest.
	AuthorName string

	// Name is a poster's or conversation's name.
	Name string
	// IsBot and Gone are a poster's flags; nil leaves them out.
	IsBot *bool
	Gone  *bool
	// Members is a conversation's full member set; it always renders
	// for a conversation (nil renders as an empty set).
	Members []string
	// ConversationKind is a conversation's kind.
	ConversationKind string

	// Omit leaves the named fields out of the rendering (a missing
	// required field).
	Omit []string
	// Extra adds fields after the standard ones, in key order, or
	// replaces the value of a standard field of the same name (an
	// unknown field, or a value of the wrong type).
	Extra map[string]any
}

// JSONLBool returns a pointer to v, for JSONLRecord flags.
func JSONLBool(v bool) *bool { return &v }

type jsonlField struct {
	key string
	val any
}

// fields returns the record's fields in render order.
func (r JSONLRecord) fields() []jsonlField {
	fs := []jsonlField{{"kind", string(r.Kind)}}
	add := func(key string, val any, present bool) {
		if present {
			fs = append(fs, jsonlField{key, val})
		}
	}
	switch r.Kind {
	case jsonl.KindPoster:
		add("id", r.ID, true)
		add("name", r.Name, r.Name != "")
		add("is_bot", r.IsBot, r.IsBot != nil)
		add("gone", r.Gone, r.Gone != nil)
	case jsonl.KindConversation:
		add("id", r.ID, true)
		add("name", r.Name, r.Name != "")
		add("conversation_kind", r.ConversationKind, r.ConversationKind != "")
		members := r.Members
		if members == nil {
			members = []string{}
		}
		add("members", members, true)
	case jsonl.KindMessage:
		add("conversation", r.Conversation, true)
		add("id", r.ID, true)
		add("author", r.Author, true)
		add("ts", r.TS.UTC().Format(time.RFC3339), !r.TS.IsZero())
		add("text", r.Text, true)
		add("thread_root", r.ThreadRoot, r.ThreadRoot != "")
		add("mentions", r.Mentions, r.Mentions != nil)
		add("author_name", r.AuthorName, r.AuthorName != "")
	case jsonl.KindEdit:
		add("conversation", r.Conversation, true)
		add("id", r.ID, true)
		add("text", r.Text, true)
	case jsonl.KindDelete:
		add("conversation", r.Conversation, true)
		add("id", r.ID, true)
	default:
		add("id", r.ID, r.ID != "")
	}
	omit := make(map[string]bool, len(r.Omit))
	for _, k := range r.Omit {
		omit[k] = true
	}
	out := fs[:0]
	for _, f := range fs {
		if v, ok := r.Extra[f.key]; ok {
			f.val = v
		}
		if !omit[f.key] {
			out = append(out, f)
		}
	}
	keys := make([]string, 0, len(r.Extra))
	for k := range r.Extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		standard := false
		for _, f := range fs {
			if f.key == k {
				standard = true
				break
			}
		}
		if !standard && !omit[k] {
			out = append(out, jsonlField{k, r.Extra[k]})
		}
	}
	return out
}

// Line renders the record as one JSONL line, without the newline.
func (r JSONLRecord) Line() string {
	if r.Kind == "" {
		return ""
	}
	return renderJSONLObject(r.fields())
}

func renderJSONLObject(fs []jsonlField) string {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, f := range fs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.Write(mustJSONLValue(f.key))
		b.WriteByte(':')
		b.Write(mustJSONLValue(f.val))
	}
	b.WriteByte('}')
	return b.String()
}

func mustJSONLValue(v any) []byte {
	out, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("testkit: render JSONL value: %v", err))
	}
	return out
}

// JSONLHeaderLine renders the format header naming version (the valid
// header is version jsonl.FormatVersion).
func JSONLHeaderLine(version int) string {
	return renderJSONLObject([]jsonlField{
		{"kind", string(jsonl.KindHeader)},
		{"format", jsonl.FormatName},
		{"version", version},
	})
}

// RenderJSONLRecords renders records as JSONL lines, each ending in a
// newline, with no header: the bytes an append writes.
func RenderJSONLRecords(recs ...JSONLRecord) []byte {
	var b bytes.Buffer
	for _, r := range recs {
		b.WriteString(r.Line())
		b.WriteByte('\n')
	}
	return b.Bytes()
}

// RenderJSONLFile renders a whole format v1 file: the version 1 header,
// then records.
func RenderJSONLFile(recs ...JSONLRecord) []byte {
	return JSONLFixtureSpec{Version: jsonl.FormatVersion, Records: recs}.Render()
}
