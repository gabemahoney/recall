package testkit

// This file is the exported constant surface for the connector-contract
// fixture family (SR-1 identifiers, SR-18.2 fixture IDs): placeholder
// instance names, native IDs, poster IDs and conversation references
// that connector, core, config and binding tests use instead of typing
// literals, plus the message texts, poster names and SR-8.6 lookup
// cases the connector core tests use. Every value is a host-neutral
// placeholder (REQ-0): the instance `work`, poster `work:U0EXAMPLE01`,
// conversation `C0EXAMPLE01`.
//
// The distinctive native IDs are registered in the SR-10.1 deny-set
// (AllContractIDLiterals, see lint_test.go), so a test file outside
// testkit that hand-types one fails the lint. The composed poster IDs
// and conversation references contain those native IDs, so the same
// registration covers them. The instance names are short generic words
// and are deliberately NOT registered: the lint matches substrings.
// The texts and names are registered through AllContractTextLiterals.

import (
	"fmt"
	"time"
)

// Instance names. Both are valid under SR-1.1 and neither is reserved.
const (
	// ContractInstance is the primary placeholder connector instance.
	ContractInstance = "work"
	// ContractInstanceOther is a second instance, for cross-instance
	// cases (two instances holding the same native ID).
	ContractInstanceOther = "home"
)

// Native IDs, as a source reports them. None contains ':', so each is
// also usable as a JSONL conversation or message ID (SR-1.3).
const (
	// ContractPosterNative is the primary poster's native user ID.
	ContractPosterNative = "U0EXAMPLE01"
	// ContractPosterNativeOther is a second poster's native user ID.
	ContractPosterNativeOther = "U0EXAMPLE02"
	// ContractBotNative is a bot poster's native ID.
	ContractBotNative = "B0EXAMPLE01"
	// ContractConversationNative is the primary conversation's native ID.
	ContractConversationNative = "C0EXAMPLE01"
	// ContractConversationNativeOther is a second conversation's native ID.
	ContractConversationNativeOther = "C0EXAMPLE02"
	// ContractMessageNative is a native message ID.
	ContractMessageNative = "M0EXAMPLE01"
)

// Composed identifiers (SR-1.2, SR-1.3): `<instance>:<native-id>`.
const (
	// ContractPosterID is the primary poster's ID.
	ContractPosterID = ContractInstance + ":" + ContractPosterNative
	// ContractPosterIDOther is the second poster's ID.
	ContractPosterIDOther = ContractInstance + ":" + ContractPosterNativeOther
	// ContractBotPosterID is the bot poster's ID.
	ContractBotPosterID = ContractInstance + ":" + ContractBotNative
	// ContractConversationRef is the primary conversation's reference.
	ContractConversationRef = ContractInstance + ":" + ContractConversationNative
	// ContractConversationRefOther is the second conversation's reference.
	ContractConversationRefOther = ContractInstance + ":" + ContractConversationNativeOther
)

// Further native IDs for the connector core tests: a third and fourth
// poster (members, mentions), and a conversation the fake connector
// never includes.
const (
	// ContractPosterNativeThird is a third poster's native user ID.
	ContractPosterNativeThird = "U0EXAMPLE03"
	// ContractPosterNativeFourth is a fourth poster's native user ID.
	ContractPosterNativeFourth = "U0EXAMPLE04"
	// ContractConversationNativeExcluded is a conversation the
	// connector reports but never includes.
	ContractConversationNativeExcluded = "C0EXAMPLE03"
)

// contractMessagePrefix is the shared prefix of every native message
// ID ContractMessageID builds. It is registered in the deny-set as a
// prefix, so every generated message ID is covered.
const contractMessagePrefix = "M0EXAMPLE"

// ContractMessageID returns the n-th native message ID (n >= 1):
// ContractMessageID(1) == ContractMessageNative. Tests that need many
// messages (backfill paging) take them from here.
func ContractMessageID(n int) string {
	return fmt.Sprintf("%s%02d", contractMessagePrefix, n)
}

// Raw message texts. Each carries one distinctive lexical token
// (ContractTextTokenOriginal / ContractTextTokenEdited) so a lexical
// search can tell which version of a message is searchable.
const (
	// ContractTextTokenOriginal is the searchable token of
	// ContractMessageText.
	ContractTextTokenOriginal = "quillonfirstdraft"
	// ContractTextTokenEdited is the searchable token of
	// ContractMessageTextEdited.
	ContractTextTokenEdited = "quillonsecondpass"
	// ContractMessageText is a message's original raw text.
	ContractMessageText = "contract fixture note " + ContractTextTokenOriginal
	// ContractMessageTextEdited is the same message's edited raw text.
	ContractMessageTextEdited = "contract fixture note " + ContractTextTokenEdited
	// ContractMessageTextOther is an unrelated message's raw text.
	ContractMessageTextOther = "contract fixture reply quillonthirdline"
)

// Poster names (SR-7.2 accrual cases). "Quillon" is the distinctive
// stem every name shares, so the deny-set covers them all.
const (
	// ContractNameA and ContractNameB are the two names of a rename
	// A->B->A.
	ContractNameA = "Quillon Avery"
	ContractNameB = "Quillon Blake"
	// ContractNameACaseVariant differs from ContractNameA only in
	// case: a second accrued name (case is preserved).
	ContractNameACaseVariant = "quillon avery"
	// ContractNameAPadded is ContractNameA with surrounding
	// whitespace: the same accrued name once trimmed.
	ContractNameAPadded = " \t" + ContractNameA + "  "
	// ContractNameComposed and ContractNameDecomposed are one name in
	// NFC (U+00E9) and NFD (e + U+0301) form: the same accrued name.
	ContractNameComposed   = "Quillon Ren\u00e9e"
	ContractNameDecomposed = "Quillon Rene\u0301e"
	// ContractNameAuthor is an author name at ingest that no poster
	// report carries.
	ContractNameAuthor = "Quillon Author"
	// ContractNameBlank is a whitespace-only name: unknown, never
	// accrued.
	ContractNameBlank = " \t "
	// ContractConversationName is a conversation's name (SR-4.5
	// metadata cases).
	ContractConversationName = "quillon-commons"
)

// SR-8.6 lookup-form cases: each input exercises one transformation of
// namenorm.Lookup; the expected result is the matching Lookup* const.
const (
	// ContractLookupPlain is the lookup form most cases reduce to.
	ContractLookupPlain = "quillon"
	// ContractLookupTwoTokens is the lookup form of a two-word name.
	ContractLookupTwoTokens = "quillon avery"
	// ContractLookupKeptAt is the lookup form of a double-@ input: one
	// leading '@' is removed, the second is kept.
	ContractLookupKeptAt = "@quillon"

	// ContractLookupInFullwidth is ContractLookupPlain in fullwidth
	// compatibility characters (NFKC maps them to ASCII).
	ContractLookupInFullwidth = "\uff51\uff55\uff49\uff4c\uff4c\uff4f\uff4e"
	// ContractLookupInLigature carries the U+FB01 "fi" ligature, which
	// NFKC expands.
	ContractLookupInLigature = "quillon \ufb01"
	// ContractLookupLigatureExpanded is ContractLookupInLigature's
	// lookup form.
	ContractLookupLigatureExpanded = "quillon fi"
	// ContractLookupInUpper is ContractLookupPlain in upper case.
	ContractLookupInUpper = "QUILLON"
	// ContractLookupInSharpS carries U+00DF, which full case folding
	// turns into "ss".
	ContractLookupInSharpS = "Quillon\u00df"
	// ContractLookupSharpSFolded is ContractLookupInSharpS's lookup
	// form.
	ContractLookupSharpSFolded = "quillonss"
	// ContractLookupInAccentComposed carries a precomposed accented
	// letter (U+00ED).
	ContractLookupInAccentComposed = "qu\u00edllon"
	// ContractLookupInAccentDecomposed carries a combining accent
	// (U+0308) on a base letter.
	ContractLookupInAccentDecomposed = "quillo\u0308n"
	// ContractLookupInPadded has surrounding whitespace.
	ContractLookupInPadded = " \t quillon \n"
	// ContractLookupInInnerWhitespace has a run of mixed internal
	// whitespace.
	ContractLookupInInnerWhitespace = "quillon \t\n  avery"
	// ContractLookupInAt has one leading '@'.
	ContractLookupInAt = "@quillon"
	// ContractLookupInDoubleAt has two leading '@'.
	ContractLookupInDoubleAt = "@@quillon"
	// ContractLookupInAtSpace has a space after its '@': trimming is
	// applied again after the '@' is removed.
	ContractLookupInAtSpace = "@ quillon"
	// ContractLookupInOnlyAt, ContractLookupInOnlyMarks and
	// ContractLookupInOnlyWhitespace become empty.
	ContractLookupInOnlyAt         = " @ "
	ContractLookupInOnlyMarks      = "\u0301\u0308"
	ContractLookupInOnlyWhitespace = " \t\u3000 "
)

// ContractEpoch is the fixed instant the connector fixtures start
// from: the test clock's default start and the base of message
// timestamps.
var ContractEpoch = time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)

// AllContractIDLiterals enumerates the distinctive connector-contract
// literals a test file might type verbatim. The SR-10.1 lint deny-set
// includes this set. Only distinctive IDs belong here, never a short
// generic value such as an instance name.
var AllContractIDLiterals = []string{
	ContractPosterNative,
	ContractPosterNativeOther,
	ContractPosterNativeThird,
	ContractPosterNativeFourth,
	ContractBotNative,
	ContractConversationNative,
	ContractConversationNativeOther,
	ContractConversationNativeExcluded,
	ContractMessageNative,
	contractMessagePrefix,
}

// AllContractTextLiterals enumerates the distinctive message-text and
// name literals of this file for the SR-10.1 deny-set: the shared name
// stem in each case form a test might type, the text tokens, and the
// non-ASCII lookup inputs. Plain whitespace and '@' are generic and
// deliberately not listed.
var AllContractTextLiterals = []string{
	"Quillon",
	// The lower-case stem covers the text tokens, ContractNameACaseVariant
	// and ContractConversationName (the lint matches case-sensitively).
	"quillon",
	ContractLookupPlain,
	ContractLookupInUpper,
	ContractLookupInFullwidth,
	ContractLookupInAccentComposed,
	ContractLookupInAccentDecomposed,
}
