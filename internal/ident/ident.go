// Package ident holds the connector identifier rules: instance
// names, Credential names, poster IDs, conversation references, JSONL external IDs and
// the mapping of a connector item onto the items table's source,
// scope and author columns.
//
// It is a leaf: it imports only the standard library, so the core
// cycle, every connector, internal/config and the CLI and MCP bindings
// can all share one implementation of each rule.
//
// Error texts never echo the rejected value. A caller that may show
// the value (for example a poster-get validation error) adds it
// itself; config loading must not.
package ident

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Separator joins an instance name to a native ID in poster IDs and
// conversation references, and a conversation ID to a message ID in
// JSONL external IDs.
const Separator = ":"

// MaxInstanceNameLen is the longest valid instance name, in bytes
// (every valid character is one byte).
const MaxInstanceNameLen = 32

// ReservedInstanceName is the name kept for the legacy Slack source.
// It is never a valid connector instance name.
const ReservedInstanceName = "slack"

// Sentinel errors. Every validation error returned by this package
// wraps exactly one of them, so callers branch with errors.Is.
var (
	// ErrInstanceEmpty: the instance name is empty.
	ErrInstanceEmpty = errors.New("instance name is empty")
	// ErrInstanceTooLong: the instance name is longer than MaxInstanceNameLen.
	ErrInstanceTooLong = errors.New("instance name is longer than 32 characters")
	// ErrInstanceChar: the instance name has a character outside [a-z0-9_-].
	ErrInstanceChar = errors.New("instance name contains a character outside lowercase letters, digits, '-' and '_'")
	// ErrInstanceReserved: the instance name is the reserved name. The
	// text does not quote that name: the rejected value equals it, so
	// quoting it would echo the rejected value.
	ErrInstanceReserved = errors.New("instance name is reserved for the legacy source")

	// ErrMissingSeparator: a poster ID or conversation reference has no ':'.
	ErrMissingSeparator = errors.New("missing ':' between instance and native ID")
	// ErrNativeEmpty: a native ID is empty.
	ErrNativeEmpty = errors.New("native ID is empty")
	// ErrNativeChar: a native ID is not valid UTF-8, or contains
	// whitespace, a control character or an invisible format character
	// (Unicode category Cf).
	ErrNativeChar = errors.New("native ID contains invalid UTF-8, whitespace, or a control or format character")
	// ErrNativeColon: a native ID that must compose into an external ID contains ':'.
	ErrNativeColon = errors.New("native ID contains ':'")
)

// ValidCredentialName reports whether name is a valid Credential name:
// an ASCII letter or '_' followed by ASCII letters, digits and '_'.
// Credentials use secrets-file key names, never their values.
func ValidCredentialName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c == '_', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// ValidateInstanceName reports whether name is a valid connector
// instance name: 1 to 32 characters from lowercase ASCII
// letters, digits, '-' and '_', and not the reserved name.
func ValidateInstanceName(name string) error {
	if name == "" {
		return ErrInstanceEmpty
	}
	if len(name) > MaxInstanceNameLen {
		return ErrInstanceTooLong
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
			return ErrInstanceChar
		}
	}
	if name == ReservedInstanceName {
		return ErrInstanceReserved
	}
	return nil
}

// ValidateNative reports whether native is a well-formed native part
// of a poster ID or conversation reference: non-empty, valid
// UTF-8, with no whitespace, no control characters and no invisible
// format characters (Unicode category Cf, such as U+200B, U+2060 and
// U+FEFF). It may contain ':'.
func ValidateNative(native string) error {
	if native == "" {
		return ErrNativeEmpty
	}
	if !utf8.ValidString(native) {
		return ErrNativeChar
	}
	for _, r := range native {
		if !nativeRuneOK(r) {
			return ErrNativeChar
		}
	}
	return nil
}

// nativeRuneOK reports whether r may appear in a native ID. Whitespace,
// control characters (Cc) and format characters (Cf) are excluded:
// each is invisible or ambiguous when shown, so two IDs that differ
// only by one would look identical.
func nativeRuneOK(r rune) bool {
	return !unicode.IsSpace(r) && !unicode.IsControl(r) && !unicode.Is(unicode.Cf, r)
}

// ValidateComposableNative reports whether native is usable as a
// component of a composed external ID: a well-formed
// native part that also contains no ':'. JSONL conversation and
// message IDs must satisfy it.
func ValidateComposableNative(native string) error {
	if err := ValidateNative(native); err != nil {
		return err
	}
	if strings.Contains(native, Separator) {
		return ErrNativeColon
	}
	return nil
}

// Ref is a parsed instance-qualified identifier: a poster ID or a
// conversation reference. Both share one form, `<instance>:<native>`.
type Ref struct {
	Instance string
	Native   string
}

// String composes the reference. It does not validate; use NewRef or
// a Parse function to obtain a Ref known to be well-formed.
func (r Ref) String() string {
	return r.Instance + Separator + r.Native
}

// NewRef validates both parts and returns the reference.
func NewRef(instance, native string) (Ref, error) {
	if err := ValidateInstanceName(instance); err != nil {
		return Ref{}, err
	}
	if err := ValidateNative(native); err != nil {
		return Ref{}, err
	}
	return Ref{Instance: instance, Native: native}, nil
}

// ParseRef splits s at its first ':' and validates both parts. The
// native part may itself contain ':'.
func ParseRef(s string) (Ref, error) {
	instance, native, ok := strings.Cut(s, Separator)
	if !ok {
		return Ref{}, ErrMissingSeparator
	}
	return NewRef(instance, native)
}

// ParsePosterID parses a poster ID `<instance>:<native-id>`.
func ParsePosterID(s string) (Ref, error) {
	return ParseRef(s)
}

// ParseConversationRef parses a conversation reference
// `<instance>:<native-conversation-id>`.
func ParseConversationRef(s string) (Ref, error) {
	return ParseRef(s)
}

// PosterID composes and validates a poster ID.
func PosterID(instance, native string) (string, error) {
	r, err := NewRef(instance, native)
	if err != nil {
		return "", err
	}
	return r.String(), nil
}

// ConversationRef composes and validates a conversation reference.
func ConversationRef(instance, nativeConversationID string) (string, error) {
	r, err := NewRef(instance, nativeConversationID)
	if err != nil {
		return "", err
	}
	return r.String(), nil
}

// Compare orders poster IDs and conversation references bytewise. It applies no
// normalization of any kind.
func Compare(a, b string) int {
	return strings.Compare(a, b)
}

// ExternalID composes a JSONL item's external ID
// `<conversation-id>:<message-id>`. Both parts must satisfy
// ValidateComposableNative, which makes the composition unambiguous.
func ExternalID(conversationID, messageID string) (string, error) {
	if err := ValidateComposableNative(conversationID); err != nil {
		return "", err
	}
	if err := ValidateComposableNative(messageID); err != nil {
		return "", err
	}
	return conversationID + Separator + messageID, nil
}

// ItemFields are the items-table columns a connector item's identity
// maps onto.
type ItemFields struct {
	// Source is the instance name.
	Source string
	// Scope is the conversation's native ID.
	Scope string
	// Author is the author's poster ID.
	Author string
}

// MapItem returns the source, scope and author of a connector item
// from its instance, its conversation's native ID and its author's
// native ID. Every part is validated.
func MapItem(instance, conversationNative, authorNative string) (ItemFields, error) {
	if _, err := NewRef(instance, conversationNative); err != nil {
		return ItemFields{}, err
	}
	author, err := PosterID(instance, authorNative)
	if err != nil {
		return ItemFields{}, err
	}
	return ItemFields{Source: instance, Scope: conversationNative, Author: author}, nil
}
