package jsonl

// Format v1 parsing (SR-6.2). The parser is strict: every rule below
// that a line breaks is a ClassMalformedSource *ingest.Error carrying
// the line's 1-based physical line number and one of the fixed Reason
// texts. Error details never echo a value from the file: the wrapped
// cause, when there is one, names only a field of the format (never a
// field name read from the file) and an ident validation error, both
// fixed texts.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
)

// FormatName and FormatVersion identify format v1. The first non-blank
// line of a file is the header
// {"kind":"header","format":"recall-jsonl","version":1}.
const (
	FormatName    = "recall-jsonl"
	FormatVersion = 1
)

// RecordKind is a record's "kind".
type RecordKind string

// The record kinds of format v1. KindHeader is valid only as the first
// non-blank line.
const (
	KindHeader       RecordKind = "header"
	KindPoster       RecordKind = "poster"
	KindConversation RecordKind = "conversation"
	KindMessage      RecordKind = "message"
	KindEdit         RecordKind = "edit"
	KindDelete       RecordKind = "delete"
)

// Reasons are the fixed detail texts of malformed_source errors
// (ingest.Error.Detail). The health detail of a malformed line is
// "line N; <reason>".
const (
	// ReasonUnknownFormat: the first non-blank line is not a format v1
	// header (for example a testingester corpus line).
	ReasonUnknownFormat = "unknown format"
	// ReasonUnsupportedVersion: the header names a version other than 1.
	ReasonUnsupportedVersion = "unsupported version"
	// ReasonMissingHeader: the file holds no complete non-blank line.
	ReasonMissingHeader = "missing header"
	// ReasonInvalidUTF8: the line is not valid UTF-8.
	ReasonInvalidUTF8 = "invalid UTF-8"
	// ReasonNotJSONObject: the line is not one JSON object.
	ReasonNotJSONObject = "not a JSON object"
	// ReasonUnknownKind: the record's kind is not one of the five.
	ReasonUnknownKind = "unknown record kind"
	// ReasonUnknownField: the record has a field its kind does not define.
	ReasonUnknownField = "unknown field"
	// ReasonMissingField: a required field is absent or null.
	ReasonMissingField = "missing required field"
	// ReasonInvalidValue: a field has the wrong JSON type.
	ReasonInvalidValue = "invalid field value"
	// ReasonInvalidID: an ID is empty or has whitespace, control or
	// invisible format characters.
	ReasonInvalidID = "invalid ID"
	// ReasonColonInID: a conversation ID or message ID contains ':'.
	ReasonColonInID = "conversation or message ID contains ':'"
	// ReasonMissingConversationKind: a conversation's first record has
	// no conversation_kind.
	ReasonMissingConversationKind = "missing conversation_kind"
	// ReasonUnknownConversationKind: conversation_kind is not one of the
	// four kinds.
	ReasonUnknownConversationKind = "unknown conversation_kind"
	// ReasonUndeclaredConversation: a message, edit or delete names a
	// conversation no earlier conversation record declared.
	ReasonUndeclaredConversation = "undeclared conversation"
	// ReasonInvalidTimestamp: ts is not an RFC 3339 timestamp.
	ReasonInvalidTimestamp = "invalid timestamp"
)

// Record is one parsed record. Exactly the field matching Kind is set.
type Record struct {
	// Line is the record's 1-based physical line number.
	Line         int
	Kind         RecordKind
	Poster       *PosterRecord
	Conversation *ConversationRecord
	Message      *MessageRecord
	Edit         *EditRecord
	Delete       *DeleteRecord
}

// PosterRecord restates a poster. A nil field is not restated.
type PosterRecord struct {
	ID    string
	Name  *string
	IsBot *bool
	Gone  *bool
}

// ConversationRecord declares or restates a conversation. Members is
// always the full current set.
type ConversationRecord struct {
	ID      string
	Members []string
	// Name is nil when not restated.
	Name *string
	// Kind is empty when not restated; required on the first record.
	Kind ingest.ConversationKind
}

// MessageRecord is a message as posted.
type MessageRecord struct {
	ConversationID string
	ID             string
	AuthorID       string
	Timestamp      time.Time
	Text           string
	ThreadRootID   string
	MentionIDs     []string
	// AuthorName is nil when the record has no author_name.
	AuthorName *string
}

// EditRecord carries a message's new text.
type EditRecord struct {
	ConversationID string
	ID             string
	Text           string
}

// DeleteRecord says a message is gone.
type DeleteRecord struct {
	ConversationID string
	ID             string
}

// fieldsByKind are the fields each kind defines; any other is
// malformed.
var fieldsByKind = map[RecordKind]map[string]bool{
	KindHeader:       set("kind", "format", "version"),
	KindPoster:       set("kind", "id", "name", "is_bot", "gone"),
	KindConversation: set("kind", "id", "members", "name", "conversation_kind"),
	KindMessage:      set("kind", "conversation", "id", "author", "ts", "text", "thread_root", "mentions", "author_name"),
	KindEdit:         set("kind", "conversation", "id", "text"),
	KindDelete:       set("kind", "conversation", "id"),
}

func set(keys ...string) map[string]bool {
	m := make(map[string]bool, len(keys))
	for _, k := range keys {
		m[k] = true
	}
	return m
}

// Parser parses a file line by line, keeping what the rules need
// across lines: the line count, whether the header was read, and the
// conversations declared so far. Construct with NewParser. A line that
// fails changes nothing, so parsing the same line again reports the
// same line number.
type Parser struct {
	line       int
	headerSeen bool
	declared   map[string]bool
}

// NewParser returns a parser at the start of a file.
func NewParser() *Parser {
	return &Parser{declared: make(map[string]bool)}
}

// Lines returns the number of physical lines consumed so far.
func (p *Parser) Lines() int { return p.line }

// HeaderSeen reports whether the header line was read.
func (p *Parser) HeaderSeen() bool { return p.headerSeen }

// Next parses the next physical line (a trailing "\n" or "\r\n" is
// ignored). ok is false for a blank line and for the header, which
// produce no record. A malformed line returns a ClassMalformedSource
// *ingest.Error with Line set, and the parser is unchanged.
func (p *Parser) Next(raw []byte) (rec Record, ok bool, err error) {
	lineNo := p.line + 1
	b := trimEOL(raw)
	if len(bytes.TrimSpace(b)) == 0 {
		p.line = lineNo
		return Record{}, false, nil
	}
	if !p.headerSeen {
		if err := parseHeader(b); err != nil {
			return Record{}, false, withLine(err, lineNo)
		}
		p.line = lineNo
		p.headerSeen = true
		return Record{}, false, nil
	}
	rec, err = decodeRecord(b)
	if err == nil {
		err = p.checkDeclared(rec)
	}
	if err != nil {
		return Record{}, false, withLine(err, lineNo)
	}
	rec.Line = lineNo
	p.line = lineNo
	if rec.Kind == KindConversation {
		p.declared[rec.Conversation.ID] = true
	}
	return rec, true, nil
}

// checkDeclared applies the rules that depend on earlier records.
func (p *Parser) checkDeclared(rec Record) error {
	switch rec.Kind {
	case KindConversation:
		if !p.declared[rec.Conversation.ID] && rec.Conversation.Kind == "" {
			return malformed(ReasonMissingConversationKind, nil)
		}
	case KindMessage:
		return p.requireDeclared(rec.Message.ConversationID)
	case KindEdit:
		return p.requireDeclared(rec.Edit.ConversationID)
	case KindDelete:
		return p.requireDeclared(rec.Delete.ConversationID)
	}
	return nil
}

func (p *Parser) requireDeclared(conversationID string) error {
	if !p.declared[conversationID] {
		return malformed(ReasonUndeclaredConversation, nil)
	}
	return nil
}

// Parse reads a whole file and returns its records in order. On the
// first malformed line it returns the records before that line and the
// line's error. A file with no header is malformed (ReasonMissingHeader,
// line 0). Unlike the connector, Parse reads a final line that has no
// newline as a complete line.
func Parse(r io.Reader) ([]Record, error) {
	p := NewParser()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("jsonl.Parse: read: %w", err)
	}
	var out []Record
	for len(data) > 0 {
		i := bytes.IndexByte(data, '\n')
		var line []byte
		if i < 0 {
			line, data = data, nil
		} else {
			line, data = data[:i+1], data[i+1:]
		}
		rec, ok, err := p.Next(line)
		if err != nil {
			return out, err
		}
		if ok {
			out = append(out, rec)
		}
	}
	if !p.HeaderSeen() {
		return nil, missingHeader()
	}
	return out, nil
}

func trimEOL(b []byte) []byte {
	b = bytes.TrimSuffix(b, []byte("\n"))
	return bytes.TrimSuffix(b, []byte("\r"))
}

// parseHeader checks the first non-blank line.
func parseHeader(b []byte) error {
	if !utf8.Valid(b) {
		return malformed(ReasonUnknownFormat, nil)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil || obj == nil {
		return malformed(ReasonUnknownFormat, nil)
	}
	var kind, format string
	if json.Unmarshal(obj["kind"], &kind) != nil || RecordKind(kind) != KindHeader {
		return malformed(ReasonUnknownFormat, nil)
	}
	if json.Unmarshal(obj["format"], &format) != nil || format != FormatName {
		return malformed(ReasonUnknownFormat, nil)
	}
	if string(bytes.TrimSpace(obj["version"])) != fmt.Sprint(FormatVersion) {
		return malformed(ReasonUnsupportedVersion, nil)
	}
	for k := range obj {
		if !fieldsByKind[KindHeader][k] {
			return malformed(ReasonUnknownField, nil)
		}
	}
	return nil
}

// decodeRecord decodes one non-blank, non-header line, applying every
// rule that needs no earlier record.
func decodeRecord(b []byte) (Record, error) {
	if !utf8.Valid(b) {
		return Record{}, malformed(ReasonInvalidUTF8, nil)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(b, &obj); err != nil || obj == nil {
		return Record{}, malformed(ReasonNotJSONObject, nil)
	}
	f := fields(obj)
	kindStr, err := f.str("kind", true)
	if err != nil {
		return Record{}, err
	}
	kind := RecordKind(kindStr)
	allowed, known := fieldsByKind[kind]
	if !known || kind == KindHeader {
		return Record{}, malformed(ReasonUnknownKind, nil)
	}
	for k := range obj {
		if !allowed[k] {
			return Record{}, malformed(ReasonUnknownField, nil)
		}
	}
	rec := Record{Kind: kind}
	switch kind {
	case KindPoster:
		rec.Poster, err = decodePoster(f)
	case KindConversation:
		rec.Conversation, err = decodeConversation(f)
	case KindMessage:
		rec.Message, err = decodeMessage(f)
	case KindEdit:
		rec.Edit, err = decodeEdit(f)
	default: // KindDelete
		rec.Delete, err = decodeDelete(f)
	}
	if err != nil {
		return Record{}, err
	}
	return rec, nil
}

func decodePoster(f fields) (*PosterRecord, error) {
	id, err := f.posterID("id")
	if err != nil {
		return nil, err
	}
	r := &PosterRecord{ID: id}
	if r.Name, err = f.optStr("name"); err != nil {
		return nil, err
	}
	if r.IsBot, err = f.optBool("is_bot"); err != nil {
		return nil, err
	}
	if r.Gone, err = f.optBool("gone"); err != nil {
		return nil, err
	}
	return r, nil
}

func decodeConversation(f fields) (*ConversationRecord, error) {
	id, err := f.composableID("id", true)
	if err != nil {
		return nil, err
	}
	members, present, err := f.posterIDs("members")
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, missing("members")
	}
	r := &ConversationRecord{ID: id, Members: members}
	if r.Name, err = f.optStr("name"); err != nil {
		return nil, err
	}
	kind, err := f.optStr("conversation_kind")
	if err != nil {
		return nil, err
	}
	if kind != nil {
		r.Kind = ingest.ConversationKind(*kind)
		if !r.Kind.Valid() {
			return nil, malformed(ReasonUnknownConversationKind, nil)
		}
	}
	return r, nil
}

func decodeMessage(f fields) (*MessageRecord, error) {
	conv, err := f.composableID("conversation", true)
	if err != nil {
		return nil, err
	}
	id, err := f.composableID("id", true)
	if err != nil {
		return nil, err
	}
	root, err := f.composableID("thread_root", false)
	if err != nil {
		return nil, err
	}
	author, err := f.posterID("author")
	if err != nil {
		return nil, err
	}
	mentions, _, err := f.posterIDs("mentions")
	if err != nil {
		return nil, err
	}
	tsStr, err := f.str("ts", true)
	if err != nil {
		return nil, err
	}
	ts, err := time.Parse(time.RFC3339, tsStr)
	if err != nil {
		return nil, malformed(ReasonInvalidTimestamp, fieldCause("ts", nil))
	}
	text, err := f.str("text", true)
	if err != nil {
		return nil, err
	}
	name, err := f.optStr("author_name")
	if err != nil {
		return nil, err
	}
	return &MessageRecord{
		ConversationID: conv,
		ID:             id,
		AuthorID:       author,
		Timestamp:      ts.UTC(),
		Text:           text,
		ThreadRootID:   root,
		MentionIDs:     mentions,
		AuthorName:     name,
	}, nil
}

func decodeEdit(f fields) (*EditRecord, error) {
	conv, err := f.composableID("conversation", true)
	if err != nil {
		return nil, err
	}
	id, err := f.composableID("id", true)
	if err != nil {
		return nil, err
	}
	text, err := f.str("text", true)
	if err != nil {
		return nil, err
	}
	return &EditRecord{ConversationID: conv, ID: id, Text: text}, nil
}

func decodeDelete(f fields) (*DeleteRecord, error) {
	conv, err := f.composableID("conversation", true)
	if err != nil {
		return nil, err
	}
	id, err := f.composableID("id", true)
	if err != nil {
		return nil, err
	}
	return &DeleteRecord{ConversationID: conv, ID: id}, nil
}

// fields reads typed values out of a decoded object. A field that is
// absent or JSON null is "not present".
type fields map[string]json.RawMessage

func (f fields) raw(key string) (json.RawMessage, bool) {
	v, ok := f[key]
	if !ok || string(bytes.TrimSpace(v)) == "null" {
		return nil, false
	}
	return v, true
}

func missing(key string) error {
	return malformed(ReasonMissingField, fieldCause(key, nil))
}

// invalid is the error of a field whose JSON value has the wrong type.
// The decoding error is dropped: its text may quote the value.
func invalid(key string) error {
	return malformed(ReasonInvalidValue, fieldCause(key, nil))
}

// fieldCause is a value-free cause naming a field of the format. key is
// always a field name from this file's code, never one read from the
// file; err, when not nil, is an ident sentinel error (a fixed text).
func fieldCause(key string, err error) error {
	if err == nil {
		return errors.New("field " + strconv.Quote(key))
	}
	return fmt.Errorf("field %s: %w", strconv.Quote(key), err)
}

// str returns a string field; a required one that is not present is
// ReasonMissingField.
func (f fields) str(key string, required bool) (string, error) {
	v, ok := f.raw(key)
	if !ok {
		if required {
			return "", missing(key)
		}
		return "", nil
	}
	var s string
	if err := json.Unmarshal(v, &s); err != nil {
		return "", invalid(key)
	}
	return s, nil
}

func (f fields) optStr(key string) (*string, error) {
	if _, ok := f.raw(key); !ok {
		return nil, nil
	}
	s, err := f.str(key, true)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func (f fields) optBool(key string) (*bool, error) {
	v, ok := f.raw(key)
	if !ok {
		return nil, nil
	}
	var b bool
	if err := json.Unmarshal(v, &b); err != nil {
		return nil, invalid(key)
	}
	return &b, nil
}

// posterID returns a required poster native ID (SR-1.2: it may contain
// ':').
func (f fields) posterID(key string) (string, error) {
	id, err := f.str(key, true)
	if err != nil {
		return "", err
	}
	if err := ident.ValidateNative(id); err != nil {
		return "", malformed(ReasonInvalidID, fieldCause(key, err))
	}
	return id, nil
}

// posterIDs returns a list of poster native IDs, without duplicates,
// in first-listed order.
func (f fields) posterIDs(key string) (ids []string, present bool, err error) {
	v, ok := f.raw(key)
	if !ok {
		return nil, false, nil
	}
	var raw []string
	if err := json.Unmarshal(v, &raw); err != nil {
		return nil, true, invalid(key)
	}
	seen := make(map[string]bool, len(raw))
	ids = make([]string, 0, len(raw))
	for _, id := range raw {
		if err := ident.ValidateNative(id); err != nil {
			return nil, true, malformed(ReasonInvalidID, fieldCause(key, err))
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids, true, nil
}

// composableID returns a conversation or message ID, which must not
// contain ':' (SR-6.2, ident.ValidateComposableNative). An optional
// field that is not present returns "".
func (f fields) composableID(key string, required bool) (string, error) {
	id, err := f.str(key, required)
	if err != nil {
		return "", err
	}
	if id == "" && !required {
		if _, ok := f.raw(key); !ok {
			return "", nil
		}
	}
	if err := ident.ValidateComposableNative(id); err != nil {
		if errors.Is(err, ident.ErrNativeColon) {
			return "", malformed(ReasonColonInID, fieldCause(key, nil))
		}
		return "", malformed(ReasonInvalidID, fieldCause(key, err))
	}
	return id, nil
}

// malformed builds a ClassMalformedSource error with a fixed reason.
// cause is nil or a fieldCause: never text that may hold file bytes.
func malformed(reason string, cause error) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassMalformedSource, Detail: reason, Err: cause}
}

// missingHeader is the error of a file with no header line.
func missingHeader() *ingest.Error { return malformed(ReasonMissingHeader, nil) }

// withLine sets the line on a parser error. Any other error is not
// wrapped, since its text may hold file bytes.
func withLine(err error, line int) error {
	var ce *ingest.Error
	if errors.As(err, &ce) {
		cp := *ce
		cp.Line = line
		return &cp
	}
	return &ingest.Error{Class: ingest.ClassMalformedSource, Line: line}
}

// trimmedNonEmpty reports whether s holds more than whitespace.
func trimmedNonEmpty(s *string) bool {
	return s != nil && strings.TrimSpace(*s) != ""
}
