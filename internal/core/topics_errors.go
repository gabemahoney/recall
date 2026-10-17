package core

// The Topic error catalogue and its tiers (SR-7.1 to SR-7.4, SR-1.2,
// SR-1.4). Design: docs/architecture/topics.md §3.
//
// # One error per call, the earliest tier
//
// A refused Topic call reports exactly one error: the one of the earliest
// tier that applies. Within a tier, parameters are checked in their
// documented order (SR-5.1) and items by position, lowest first. The nine
// tiers, in order:
//
//  1. parse and decode: CLI parsing (cobra and pflag, positional counts,
//     the caller-flag rules, an empty --state-dir) and MCP argument decode
//     and schema. These texts belong to the bindings and are not in this
//     catalogue. On a one-shot CLI call three more errors follow tier 1
//     and come before tier 2, in this order: an invalid topics.yaml, an
//     invalid RECALL_QUERY_LOG, an unreadable --values-file or
//     --aliases-file (SR-7.1). Their texts belong to the binding too;
//  2. database unavailable (TopicTextDatabaseUnavailable);
//  3. caller identity: the one caller-identity refusal (SR-1.2,
//     RefusalAcceptedCallerIdentityRequired);
//  4. admin targeting: admin-only use by a non-admin
//     (TopicTextAdminCallerRequired) and an admin call that names no
//     owner (TopicTextOwnerRequired) (SR-1.4); a non-admin presenting an
//     admin-issued cursor joins with cursors (SR-9.4);
//  5. argument validation, each operation's parameters in its documented
//     order: cursor exclusivity first where a cursor is taken (SR-9.4),
//     and the well-formed owner check (TopicTextOwnerMalformed) at
//     `owner`'s position (for usage, the only rule);
//  6. embedding backend unavailable (semantic and hybrid search only);
//  7. the per-call limit, then the key and value (or alias) size caps by
//     position, then the embedding bound (SR-4.4, SR-4.5);
//  8. the key conflict and the last-key refusal (SR-5.6, SR-5.7);
//  9. the caps: Topic, then value, then storage (SR-4.3).
//
// # Rendering
//
// Every text from tier 2 down is one constant here, identical on both
// surfaces. A TopicError's Error() is exactly its text: no prefix, no
// request id, no wrapping prose. MCP returns it bare as an isError tool
// result; the CLI prints `recall: <text>` on stderr, exits 1 and writes
// nothing to stdout. A TopicError carries no rejection class, so neither
// the CLI funnel nor the MCP recorder writes an invocation_log row for it
// (default-deny, rejectionclass.go, SR-13.3).
//
// Parameter names in texts are MCP property names (`owner`, `values`,
// `max_total`), never CLI flag spellings; positions are written
// `values[<i>]` and `aliases[<i>]`, 0-based.
//
// # What a text never holds
//
// No text holds submitted text: never an owner, key, alias, value, query
// or cursor, never the caller's declaration, never another argv token.
// So no text is formatted from caller-supplied text, and the catalogue's
// texts here are constants. A refusal of the owner `work:U0EXAMPLE01`
// reads the same as a refusal of any other value. The only formatted
// parts are numbers recall writes itself: positions and figures such as a
// `k` value (SR-7.3).
//
// # Operation texts
//
// This catalogue holds the shared caller and owner refusals; add's key,
// value, per-call limit, size, bound and cap texts; get, list and owners'
// paging and cursor texts; search's text, mode and tier-6 texts; alias add
// and alias remove's alias, key-conflict and last-key texts; and merge's
// into_key, from_key and bound texts. Key-rule texts reference
// internal/topickey's constants. Each text is defined once, here, and every
// description quoting it (topics_describe.go) uses the constant.

import (
	"errors"
	"strconv"
	"strings"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicTier is a Topic error's tier, 1 to 9 (SR-7.2). A lower tier is
// reported first.
type TopicTier int

// The nine Topic error tiers, in report order.
const (
	// TopicTierParse: CLI parse and MCP decode and schema (bindings
	// only; no catalogue text).
	TopicTierParse TopicTier = 1

	// TopicTierDatabase: database unavailable.
	TopicTierDatabase TopicTier = 2

	// TopicTierIdentity: the caller-identity refusal.
	TopicTierIdentity TopicTier = 3

	// TopicTierAdmin: admin-only use by a non-admin, an admin call with no
	// owner, an admin-issued cursor presented by a non-admin.
	TopicTierAdmin TopicTier = 4

	// TopicTierValidation: argument validation.
	TopicTierValidation TopicTier = 5

	// TopicTierEmbedder: embedding backend unavailable (semantic and
	// hybrid search).
	TopicTierEmbedder TopicTier = 6

	// TopicTierLimit: the per-call limit, the key and value (or alias)
	// size caps, the embedding bound.
	TopicTierLimit TopicTier = 7

	// TopicTierConflict: the key conflict and the last-key refusal.
	TopicTierConflict TopicTier = 8

	// TopicTierCap: the Topic, value and storage caps.
	TopicTierCap TopicTier = 9
)

// Shared Topic error texts of tiers 2 to 5.
// Later operation Epics append theirs (see the file comment).
const (
	// TopicTextDatabaseUnavailable (tier 2): the database cannot be
	// opened or read, or a database operation of the call failed. Exactly
	// the availability reason text, with no timeout suffix.
	TopicTextDatabaseUnavailable = availability.ReasonDatabaseUnavailable

	// TopicTextAdminCallerRequired (tier 4): a non-admin call supplied the
	// admin-only `owner` parameter, whatever its value (the empty string
	// and the caller's own identity included). The operator-command
	// refusal text, reused.
	TopicTextAdminCallerRequired = RefusalAdminCallerRequired

	// TopicTextOwnerRequired (tier 4): an admin call that names no owner.
	TopicTextOwnerRequired = "owner required: name the bot whose Topics this admin call acts on"

	// TopicTextOwnerMalformed (tier 5): an admin's `owner` is not a
	// well-formed poster ID (ident.ParsePosterID), the empty string and
	// the admin secret included. The value is never echoed.
	TopicTextOwnerMalformed = "owner: not a well-formed caller identity"
)

// The tier-3 text is RefusalAcceptedCallerIdentityRequired, beside the
// personas refusal texts (access.go).

// TopicError is a refused Topic call's one error: a tier and a fixed
// catalogue text. Error() is exactly the text. Only this package builds
// one, from the catalogue, so no TopicError ever holds submitted text.
type TopicError struct {
	tier TopicTier
	text string
}

// Error returns the catalogue text, exactly.
func (e *TopicError) Error() string { return e.text }

// Tier returns the error's tier.
func (e *TopicError) Tier() TopicTier { return e.tier }

// Text returns the catalogue text (the same as Error()).
func (e *TopicError) Text() string { return e.text }

// Is reports whether target is a TopicError with the same tier and text,
// so errors.Is matches a catalogue entry (ErrTopicDatabaseUnavailable and
// the others) by value, through any wrapping.
func (e *TopicError) Is(target error) bool {
	var t *TopicError
	if !errors.As(target, &t) || t == nil {
		return false
	}
	return e.tier == t.tier && e.text == t.text
}

// Unwrap returns ErrTopicRefused, so errors.Is(err, ErrTopicRefused)
// holds for every Topic error.
func (e *TopicError) Unwrap() error { return ErrTopicRefused }

// ErrTopicRefused is the sentinel every TopicError unwraps to. Its text
// is never rendered: surfaces render the TopicError's own text.
var ErrTopicRefused = errors.New("recall: Topic call refused")

// newTopicError is the one constructor: tier and a catalogue text.
func newTopicError(tier TopicTier, text string) *TopicError {
	return &TopicError{tier: tier, text: text}
}

// The catalogue's errors. Each call site returns these values (or an
// equal one from newTopicError); errors.Is compares by tier and text.
var (
	// ErrTopicDatabaseUnavailable is the tier-2 error.
	ErrTopicDatabaseUnavailable = newTopicError(TopicTierDatabase, TopicTextDatabaseUnavailable)

	// ErrTopicCallerIdentityRequired is the tier-3 error.
	ErrTopicCallerIdentityRequired = newTopicError(TopicTierIdentity, RefusalAcceptedCallerIdentityRequired)

	// ErrTopicAdminCallerRequired is the tier-4 admin-only refusal.
	ErrTopicAdminCallerRequired = newTopicError(TopicTierAdmin, TopicTextAdminCallerRequired)

	// ErrTopicOwnerRequired is the tier-4 missing-owner refusal.
	ErrTopicOwnerRequired = newTopicError(TopicTierAdmin, TopicTextOwnerRequired)

	// ErrTopicOwnerMalformed is the tier-5 well-formedness error.
	ErrTopicOwnerMalformed = newTopicError(TopicTierValidation, TopicTextOwnerMalformed)
)

// TopicErrorTier returns the tier of the TopicError err is or wraps, and
// false when err holds none or is the tier-less whole-query refusal.
func TopicErrorTier(err error) (TopicTier, bool) {
	var te *TopicError
	if !errors.As(err, &te) || te == nil || te.tier == 0 {
		return 0, false
	}
	return te.tier, true
}

// Add's texts (SR-3.1, SR-3.4, SR-4.3 to SR-4.5, SR-5.1). Numbers in a
// text are figures recall writes itself: the call's own counts and sizes,
// the configured limits, B and the per-call limit. Positions are 0-based.
// A text never holds a submitted byte.
//
// Tier 5, in add's documented parameter order (key, values, owner, intent).
const (
	// TopicTextKeyRequired: the key was not supplied.
	TopicTextKeyRequired = topickey.ParamKey + ": required"

	// The three key rule texts, under the label `key`, in check order. The
	// rule texts are internal/topickey's constants: never copied.
	TopicTextKeyEmpty           = topickey.ParamKey + ": " + topickey.RuleTextEmpty
	TopicTextKeyInvalidUTF8     = topickey.ParamKey + ": " + topickey.RuleTextInvalidUTF8
	TopicTextKeyControlOrFormat = topickey.ParamKey + ": " + topickey.RuleTextControlOrFormat

	// TopicTextValuesNoneGiven: an add with no value items.
	TopicTextValuesNoneGiven = "values: none given"
)

// TopicValueRule is a value rule a tier-5 value error names (SR-3.4), in
// check order: empty, then not valid UTF-8, then contains U+0000.
type TopicValueRule int

// The value rules.
const (
	TopicValueEmpty TopicValueRule = iota + 1
	TopicValueInvalidUTF8
	TopicValueHasNUL
)

// The value rule texts: the part after "values[<i>]: ".
const (
	TopicValueRuleTextEmpty       = "empty"
	TopicValueRuleTextInvalidUTF8 = "not valid UTF-8"
	TopicValueRuleTextHasNUL      = "contains U+0000"
)

// Text returns the rule's text, "" for an unknown rule.
func (r TopicValueRule) Text() string {
	switch r {
	case TopicValueEmpty:
		return TopicValueRuleTextEmpty
	case TopicValueInvalidUTF8:
		return TopicValueRuleTextInvalidUTF8
	case TopicValueHasNUL:
		return TopicValueRuleTextHasNUL
	}
	return ""
}

// The tier-5 errors with a fixed text.
var (
	ErrTopicKeyRequired        = newTopicError(TopicTierValidation, TopicTextKeyRequired)
	ErrTopicKeyEmpty           = newTopicError(TopicTierValidation, TopicTextKeyEmpty)
	ErrTopicKeyInvalidUTF8     = newTopicError(TopicTierValidation, TopicTextKeyInvalidUTF8)
	ErrTopicKeyControlOrFormat = newTopicError(TopicTierValidation, TopicTextKeyControlOrFormat)
	ErrTopicValuesNoneGiven    = newTopicError(TopicTierValidation, TopicTextValuesNoneGiven)
)

// TopicKeyError returns the tier-5 error of a key that broke rule r under
// the label `key`: `key: <rule text>`. An unknown rule returns nil.
func TopicKeyError(r topickey.Rule) *TopicError {
	switch r {
	case topickey.RuleEmpty:
		return ErrTopicKeyEmpty
	case topickey.RuleInvalidUTF8:
		return ErrTopicKeyInvalidUTF8
	case topickey.RuleControlOrFormat:
		return ErrTopicKeyControlOrFormat
	}
	return nil
}

// TopicValueError returns the tier-5 error of the value at position i that
// broke rule r: `values[<i>]: <rule text>`.
func TopicValueError(i int64, r TopicValueRule) *TopicError {
	return newTopicError(TopicTierValidation, topicValuePos(i)+": "+r.Text())
}

// topicValuePos is `values[<i>]`.
func topicValuePos(i int64) string { return "values[" + strconv.FormatInt(i, 10) + "]" }

// TopicValuesOverCallLimitError returns the tier-7 error of a call whose
// values total n bytes: `values: <n> bytes in this call exceeds the
// 1048576-byte per-call limit`.
func TopicValuesOverCallLimitError(n int64) *TopicError {
	return topicOverCallLimitError("values", n)
}

// topicOverCallLimitError is the tier-7 per-call-limit error of the item
// list label (`values` or `aliases`) whose items total n bytes.
func topicOverCallLimitError(label string, n int64) *TopicError {
	return newTopicError(TopicTierLimit, label+": "+strconv.FormatInt(n, 10)+
		" bytes in this call exceeds the "+strconv.Itoa(TopicPerCallLimit)+"-byte per-call limit")
}

// TopicValuesOverItemLimitError returns the tier-7 refusal for more than
// TopicPerCallItemLimit supplied values, with guidance to split the call.
func TopicValuesOverItemLimitError(n int64) *TopicError {
	return topicOverItemLimitError("values", n)
}

// TopicAliasesOverItemLimitError is the same refusal for supplied aliases.
func TopicAliasesOverItemLimitError(n int64) *TopicError {
	return topicOverItemLimitError(TopicAliasesParam, n)
}

func topicOverItemLimitError(label string, n int64) *TopicError {
	return newTopicError(TopicTierLimit, topicOverItemLimitText(label, strconv.FormatInt(n, 10)))
}

// topicOverItemLimitText also supplies the placeholder form quoted in help.
func topicOverItemLimitText(label, n string) string {
	return label + ": " + n +
		" items in this call exceeds the " + strconv.Itoa(TopicPerCallItemLimit) +
		"-item per-call limit; split into separate calls"
}

// TopicKeyTooLargeError returns the tier-7 error of a created Topic's key
// of n bytes over the key-size cap limit: `key: <n> bytes exceeds the
// <limit>-byte key limit`.
func TopicKeyTooLargeError(n, limit int64) *TopicError {
	return newTopicError(TopicTierLimit, "key: "+strconv.FormatInt(n, 10)+
		" bytes exceeds the "+strconv.FormatInt(limit, 10)+"-byte key limit")
}

// TopicValueTooLargeError returns the tier-7 error of the value at position
// i, n bytes over the value-size cap limit: `values[<i>]: <n> bytes exceeds
// the <limit>-byte value limit`.
func TopicValueTooLargeError(i, n, limit int64) *TopicError {
	return newTopicError(TopicTierLimit, topicValuePos(i)+": "+strconv.FormatInt(n, 10)+
		" bytes exceeds the "+strconv.FormatInt(limit, 10)+"-byte value limit")
}

// TopicValueBoundError returns the tier-7 error of the value at position i
// whose size (its bytes plus the Topic's key size plus
// TopicEmbeddingOverhead) is over TopicEmbeddingBound: `values[<i>]:
// <size> bytes with the Topic's keys exceeds the 8000-byte embedding bound`.
func TopicValueBoundError(i, size int64) *TopicError {
	return newTopicError(TopicTierLimit, topicValuePos(i)+": "+strconv.FormatInt(size, 10)+
		" bytes with the Topic's keys exceeds the "+strconv.Itoa(TopicEmbeddingBound)+"-byte embedding bound")
}

// The tier-9 caps (SR-4.3), each reporting current usage and the limit,
// in check order.

// TopicCapTopicsError returns `Topic cap reached: <n> of <limit> Topics;
// delete or merge Topics to make room`.
func TopicCapTopicsError(n, limit int64) *TopicError {
	return newTopicError(TopicTierCap, "Topic cap reached: "+strconv.FormatInt(n, 10)+" of "+
		strconv.FormatInt(limit, 10)+" Topics; delete or merge Topics to make room")
}

// TopicCapValuesError returns `value cap reached: <n> of <limit> values`.
func TopicCapValuesError(n, limit int64) *TopicError {
	return newTopicError(TopicTierCap, "value cap reached: "+strconv.FormatInt(n, 10)+" of "+
		strconv.FormatInt(limit, 10)+" values")
}

// TopicCapStorageError returns `storage cap reached: <n> of <limit> bytes`.
func TopicCapStorageError(n, limit int64) *TopicError {
	return newTopicError(TopicTierCap, "storage cap reached: "+strconv.FormatInt(n, 10)+" of "+
		strconv.FormatInt(limit, 10)+" bytes")
}

// The paging texts of get, list and owners (SR-7.3, SR-9.1, SR-9.4, SR-1.4),
// all tier 5. Numbers are the call's own k and max_total. A text never holds
// a cursor, an owner, a key or any submitted text.
const (
	// TopicTextCursorInvalid: every unusable Topic cursor, whatever the
	// cause (an empty or malformed one, a wrong version, an inconsistent
	// payload, another operation's tag, another bot's cursor, a bot-issued
	// or malformed cursor presented by admin), on both surfaces.
	TopicTextCursorInvalid = "cursor: not valid for this call; re-issue the call without a cursor"

	// TopicTextOwnerNotAccepted: admin supplied `owner` to owners, which
	// takes none.
	TopicTextOwnerNotAccepted = "owner: not accepted by this operation"

	// topicTextCursorExclusivePrefix starts the cursor-exclusivity text;
	// the offenders, joined with ", ", follow.
	topicTextCursorExclusivePrefix = "cursor is exclusive with fresh-query parameters; remove: "
)

// ErrTopicCursorInvalid is the one invalid-cursor error (tier 5).
var ErrTopicCursorInvalid = newTopicError(TopicTierValidation, TopicTextCursorInvalid)

// ErrTopicOwnerNotAccepted is owners' tier-5 refusal of an `owner`.
var ErrTopicOwnerNotAccepted = newTopicError(TopicTierValidation, TopicTextOwnerNotAccepted)

// TopicKTooSmallError is `k: must be >= 1 (got <n>)`.
func TopicKTooSmallError(n int64) *TopicError {
	return newTopicError(TopicTierValidation, "k: must be >= 1 (got "+strconv.FormatInt(n, 10)+")")
}

// TopicKTooLargeError is `k: must be <= 1000 (got <n>)`.
func TopicKTooLargeError(n int64) *TopicError {
	return newTopicError(TopicTierValidation, "k: must be <= "+strconv.Itoa(MaxK)+" (got "+strconv.FormatInt(n, 10)+")")
}

// TopicMaxTotalTooSmallError is `max_total: must be >= 1 (got <n>)`.
func TopicMaxTotalTooSmallError(n int64) *TopicError {
	return newTopicError(TopicTierValidation, "max_total: must be >= 1 (got "+strconv.FormatInt(n, 10)+")")
}

// TopicCursorExclusiveError is `cursor is exclusive with fresh-query
// parameters; remove: <names>`, the names (MCP spellings, in documented
// order) joined with ", " as message search joins them.
func TopicCursorExclusiveError(names []string) *TopicError {
	return newTopicError(TopicTierValidation, topicTextCursorExclusivePrefix+strings.Join(names, ", "))
}

// The documented parameter orders of get, list and owners (SR-5.1) and
// their fresh-query parameters (SR-9.1): the orders include `cursor`; the
// fresh lists are what a cursor refuses. Each call returns a new slice.

// TopicGetParams is get's parameters in documented order.
func TopicGetParams() []string {
	return []string{"key", "k", "max_total", "cursor", "owner", "intent"}
}

// TopicGetFreshParams is get's fresh-query parameters.
func TopicGetFreshParams() []string { return []string{"key", "k", "max_total", "owner", "intent"} }

// TopicListParams is list's and owners' parameters in documented order.
func TopicListParams() []string { return []string{"k", "max_total", "cursor", "owner", "intent"} }

// TopicListFreshParams is list's and owners' fresh-query parameters.
func TopicListFreshParams() []string { return []string{"k", "max_total", "owner", "intent"} }

// Search's texts (SR-5.1, SR-4.4, SR-6.1, SR-11.1). The submitted `text`
// is never echoed; the one submitted token a text quotes is a refused mode,
// Go-quoted as message search quotes its mode (SR-6.1). Search also reuses
// the paging texts above.
const (
	// TopicTextTextRequired (tier 5): `text` is missing, empty or only
	// whitespace.
	TopicTextTextRequired = "text: required; use recall topic get or recall_topic_get to retrieve a Topic in full"

	// TopicTextTextInvalidUTF8 (tier 5): `text` is not valid UTF-8.
	TopicTextTextInvalidUTF8 = "text: not valid UTF-8"

	// TopicTextEmbedderUnavailable (tier 6): semantic and hybrid search with
	// no usable Topic embedding backend. The availability reason text,
	// reused.
	TopicTextEmbedderUnavailable = availability.ReasonEmbedderDown

	// TopicTextQueryTooLong is reported only after all earlier checks pass.
	TopicTextQueryTooLong = "text: too long for the embedding backend; shorten the query"

	// topicTextModePrefix and topicTextModeSuffix wrap the Go-quoted mode.
	topicTextModePrefix = "mode "
	topicTextModeSuffix = ": not a Topic search mode (want one of: " + TopicSearchModeLexical + ", " +
		TopicSearchModeSemantic + ", " + TopicSearchModeHybrid + ")"
)

// ErrTopicEmbedderUnavailable is the tier-6 refusal for semantic and hybrid
// search when the backend inputs or current model are unavailable.
var ErrTopicEmbedderUnavailable = newTopicError(TopicTierEmbedder, TopicTextEmbedderUnavailable)

// ErrTopicQueryTooLong means the single query input was refused whole.
// Its zero tier marks the SR-6.6 tier-less refusal, reached only after all
// checks; it does not add a tenth tier to the SR-7.2 catalogue.
var ErrTopicQueryTooLong = newTopicError(0, TopicTextQueryTooLong)

// ErrTopicTextRequired is the tier-5 missing-text error.
var ErrTopicTextRequired = newTopicError(TopicTierValidation, TopicTextTextRequired)

// ErrTopicTextInvalidUTF8 is the tier-5 invalid-text error.
var ErrTopicTextInvalidUTF8 = newTopicError(TopicTierValidation, TopicTextTextInvalidUTF8)

// TopicModeError is `mode <mode>: not a Topic search mode (want one of:
// lexical, semantic, hybrid)`, with mode Go-quoted (strconv.Quote).
func TopicModeError(mode string) *TopicError {
	return newTopicError(TopicTierValidation, topicTextModePrefix+strconv.Quote(mode)+topicTextModeSuffix)
}

// TopicSearchTextTooLargeError is `text: <n> bytes exceeds the 8000-byte
// limit for semantic and hybrid search`, B from TopicEmbeddingBound.
func TopicSearchTextTooLargeError(n int64) *TopicError {
	return newTopicError(TopicTierValidation, "text: "+strconv.FormatInt(n, 10)+" bytes exceeds the "+
		strconv.Itoa(TopicEmbeddingBound)+"-byte limit for semantic and hybrid search")
}

// TopicSearchParams is search's parameters in documented order.
func TopicSearchParams() []string {
	return []string{"text", "key", "mode", "k", "max_total", "cursor", "owner", "intent"}
}

// TopicSearchFreshParams is search's fresh-query parameters.
func TopicSearchFreshParams() []string {
	return []string{"text", "key", "mode", "k", "max_total", "owner", "intent"}
}

// Alias add's and alias remove's texts (SR-3.1, SR-4.3 to SR-4.5, SR-5.1,
// SR-5.6, SR-5.7, SR-7.2). Numbers are figures recall writes itself: the
// call's own counts and sizes, the configured limits, B and the per-call
// limit. Positions are 0-based. A text never holds a submitted byte. The
// per-call-limit text is values' with the label `aliases`; the storage-cap
// text (tier 9) is the add's (TopicCapStorageError).

// TopicAliasesParam is the label of the alias list in the texts that name it
// as a whole (`aliases: none given`, the per-call limit and the bound).
const TopicAliasesParam = "aliases"

const (
	// TopicTextAliasesNoneGiven (tier 5): an alias add or alias remove with
	// no alias items.
	TopicTextAliasesNoneGiven = TopicAliasesParam + ": none given"

	// topicTextAliasConflict is the part after `aliases[<i>]: ` of the
	// tier-8 key conflict.
	topicTextAliasConflict = "already a key of another Topic; merge the two Topics instead"

	// TopicTextAliasesLastKey (tier 8): an alias remove that would leave the
	// Topic with no keys.
	TopicTextAliasesLastKey = TopicAliasesParam + ": removing every key of the Topic is not allowed; delete the Topic instead"
)

// ErrTopicAliasesNoneGiven is the tier-5 `aliases: none given` error.
var ErrTopicAliasesNoneGiven = newTopicError(TopicTierValidation, TopicTextAliasesNoneGiven)

// ErrTopicAliasesLastKey is the tier-8 last-key refusal.
var ErrTopicAliasesLastKey = newTopicError(TopicTierConflict, TopicTextAliasesLastKey)

// TopicAliasError returns the tier-5 error of the alias at position i that
// broke key rule r: `aliases[<i>]: <rule text>`, the rule texts being
// internal/topickey's. An unknown rule returns nil.
func TopicAliasError(i int64, r topickey.Rule) *TopicError {
	if r.Text() == "" {
		return nil
	}
	return newTopicError(TopicTierValidation, topickey.AliasParam(int(i))+": "+r.Text())
}

// TopicAliasesOverCallLimitError returns the tier-7 error of a call whose
// aliases total n bytes: `aliases: <n> bytes in this call exceeds the
// 1048576-byte per-call limit`.
func TopicAliasesOverCallLimitError(n int64) *TopicError {
	return topicOverCallLimitError(TopicAliasesParam, n)
}

// TopicAliasTooLargeError returns the tier-7 error of the new alias at
// position i of n bytes over the key-size cap limit: `aliases[<i>]: <n> bytes
// exceeds the <limit>-byte key limit`.
func TopicAliasTooLargeError(i, n, limit int64) *TopicError {
	return newTopicError(TopicTierLimit, topickey.AliasParam(int(i))+": "+strconv.FormatInt(n, 10)+
		" bytes exceeds the "+strconv.FormatInt(limit, 10)+"-byte key limit")
}

// TopicAliasesBoundError returns the tier-7 error of an alias add whose size
// (the Topic's largest live value plus the key size the Topic would have
// plus TopicEmbeddingOverhead) is over TopicEmbeddingBound: `aliases: <size>
// bytes with the Topic's keys exceeds the 8000-byte embedding bound`.
func TopicAliasesBoundError(size int64) *TopicError {
	return newTopicError(TopicTierLimit, TopicAliasesParam+": "+strconv.FormatInt(size, 10)+
		" bytes with the Topic's keys exceeds the "+strconv.Itoa(TopicEmbeddingBound)+"-byte embedding bound")
}

// TopicAliasConflictError returns the tier-8 error of the alias at position
// i, already a key of another Topic of the owner: `aliases[<i>]: already a
// key of another Topic; merge the two Topics instead`. Never quotes the alias.
func TopicAliasConflictError(i int64) *TopicError {
	return newTopicError(TopicTierConflict, topickey.AliasParam(int(i))+": "+topicTextAliasConflict)
}

// TopicAliasParams is alias add's and alias remove's parameters in documented
// order (SR-5.1). Each call returns a new slice.
func TopicAliasParams() []string { return []string{"key", "aliases", "owner", "intent"} }

// Merge's parameter and bound texts (SR-5.1, SR-4.4). No submitted text
// enters the catalogue; the only formatted field is the computed byte size.
const (
	TopicTextIntoKeyRequired = topickey.ParamIntoKey + ": required"
	TopicTextFromKeyRequired = topickey.ParamFromKey + ": required"
)

var (
	ErrTopicIntoKeyRequired = newTopicError(TopicTierValidation, TopicTextIntoKeyRequired)
	ErrTopicFromKeyRequired = newTopicError(TopicTierValidation, TopicTextFromKeyRequired)
)

// TopicMergeBoundError reports the merged keys and largest value's size.
func TopicMergeBoundError(size int64) *TopicError {
	return newTopicError(TopicTierLimit, topickey.ParamFromKey+": "+strconv.FormatInt(size, 10)+
		" bytes with the merged keys exceeds the "+strconv.Itoa(TopicEmbeddingBound)+"-byte embedding bound")
}

// TopicMergeKeyError labels a key-rule failure at merge's parameter.
func TopicMergeKeyError(param string, rule topickey.Rule) *TopicError {
	return newTopicError(TopicTierValidation, param+": "+rule.Text())
}

// TopicMergeParams is merge's documented parameter order.
func TopicMergeParams() []string { return []string{"into_key", "from_key", "owner", "intent"} }
