package testkit

// The poster-filter fixture: the posters,
// rename histories, conversations and messages that the query poster
// filter (--poster / poster, matched_posters) and the posters on hits
// share, in process (core) and through a real serve (CLI, MCP, parity,
// visibility, the filter demo). Read-only for every consumer: a test
// needing another case adds it here, with its hand-derived outcome.
//
// # Identity
//
// One connector instance, PosterFilterInstance (`work`). Every native
// poster ID is "U0EXAMPLEP" and two digits, every conversation
// "C0EXAMPLEP" and one digit, every message "M0PFILTER" and two digits
// (placeholders). Every poster and conversation name shares the
// stem "Ostrevane"; the stem (in three cases), the ID prefixes and the
// conversation tokens are registered in the deny-set
// (AllPosterFilterIDLiterals, AllPosterFilterTextLiterals). Identifiers
// name roles, never a person.
//
// # Load steps
//
// LoadPosterFilter writes the fixture through the JSONL connector in
// process on a test clock, as LoadNameLookupSet does: the base file
// (PosterFilterStepBase) and one cycle, then each append script
// (PosterFilterScriptRenameAway, PosterFilterScriptRenameBack), one
// clock second and one cycle apart, then every queue drained
// (JSONLHarness.DrainQueues) so items have vectors and the thread has
// its chunk. The first read of a source is a rebuild that reports each
// poster's final state once, so the renames come from the appends; a
// message's name at ingest is its author_name, or else its author's
// current name in the poster records before it in the file, or none.
//
// # Poster roles (final state)
//
//   - the renamed bot (PosterFilterRenamedBotID): a bot, renamed A->B->A
//     (PosterFilterRenamedBotNameA, PosterFilterRenamedBotNameB) with
//     messages under each name, posting in both conversations;
//   - two bot callers: PosterFilterCallerOneID, a member of conversation
//     one only, and PosterFilterCallerTwoID, a member of conversation two
//     only; they post nothing;
//   - the shared name PosterFilterSharedName: held first by
//     PosterFilterSharedPastID (renamed away to
//     PosterFilterSharedPastNewName; conversation one), and current for
//     PosterFilterSharedCurrentID (renamed to it from
//     PosterFilterSharedCurrentOldName; conversation two). The current
//     holder has the lower ID, so the ID order differs from the order the
//     two acquired the name;
//   - PosterFilterIDNameID, whose name is the renamed bot's poster ID
//     text;
//   - PosterFilterGoneID, a gone bot;
//   - PosterFilterAuthorOnlyID, no poster record: names only from its
//     messages' author_name, no current name;
//   - PosterFilterLateNameID, whose poster record follows its first two
//     messages, which so have no name at ingest; a later message has its
//     name;
//   - PosterFilterThreadHostID, the host of the multi-author thread,
//     posting in it under PosterFilterThreadHostName, under
//     PosterFilterThreadHostAltName and under
//     PosterFilterThreadHostCaseName (the first name in another case),
//     then renamed to PosterFilterThreadHostNewName;
//   - PosterFilterThirdID, a poster the mid-chain script renames to the
//     shared name.
//
// # The thread
//
// The only multi-item chunk: six messages of conversation one in one
// thread (PosterFilterMsgThreadRoot and its replies), a minute apart,
// by the thread host, the late-name poster (no name at ingest), the
// thread host under its alternative name, the author-only poster, the
// thread host again and the thread host under the case variant. Its
// authors in first-appearance order (host, late-name, author-only)
// differ from their poster-ID order. Every other message is at least
// PosterFilterSlot apart from its conversation's neighbours, so it stays
// a singleton.
//
// # Texts
//
// Every message text holds its conversation's token, PosterFilterTokenAll
// and its own message ID, so PosterFilterTokenAll reaches every message
// lexically and a message ID reaches that message alone.
//
// # Expectations
//
// PosterFilterMessages is every message with its hand-derived name at
// ingest; PosterFilterMessagesBy selects a poster set's messages. The
// PosterFilterCase values (PosterFilterCases) pair each query value with
// the matched_posters it must resolve to after LoadPosterFilter; the
// mid-chain script's re-resolution of the shared name is
// PosterFilterSharedNameAfterMidChain.
//
// # Serving
//
// PreparePosterFilterState loads the fixture on a clock just behind the
// wall clock, closes the store and returns a connector deployment
// (Connectors, Visibility) whose source path does not exist: serve's
// cycles fail as source_unavailable and change nothing, and the
// membership snapshots stay fresh for PosterFilterMembershipMaxAge, so
// the bot callers see exactly their conversations without any wait.

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
)

// PosterFilterInstance is the fixture's connector instance.
const PosterFilterInstance = ConnectorsInstanceWork

// ID prefixes, registered in the deny-set.
const (
	posterFilterNativePrefix  = "U0EXAMPLEP"
	posterFilterConvPrefix    = "C0EXAMPLEP"
	posterFilterMessagePrefix = "M0PFILTER"
)

// Poster native IDs.
const (
	PosterFilterRenamedBotNative    = posterFilterNativePrefix + "01"
	PosterFilterCallerOneNative     = posterFilterNativePrefix + "02"
	PosterFilterCallerTwoNative     = posterFilterNativePrefix + "03"
	PosterFilterSharedCurrentNative = posterFilterNativePrefix + "04"
	PosterFilterSharedPastNative    = posterFilterNativePrefix + "05"
	PosterFilterIDNameNative        = posterFilterNativePrefix + "06"
	PosterFilterGoneNative          = posterFilterNativePrefix + "07"
	PosterFilterAuthorOnlyNative    = posterFilterNativePrefix + "08"
	PosterFilterLateNameNative      = posterFilterNativePrefix + "09"
	PosterFilterThreadHostNative    = posterFilterNativePrefix + "10"
	PosterFilterThirdNative         = posterFilterNativePrefix + "11"
	// PosterFilterUnknownNative names no poster, before or after any
	// script.
	PosterFilterUnknownNative = posterFilterNativePrefix + "99"
)

// Poster IDs `<instance>:<native-id>`.
const (
	PosterFilterRenamedBotID    = PosterFilterInstance + ident.Separator + PosterFilterRenamedBotNative
	PosterFilterCallerOneID     = PosterFilterInstance + ident.Separator + PosterFilterCallerOneNative
	PosterFilterCallerTwoID     = PosterFilterInstance + ident.Separator + PosterFilterCallerTwoNative
	PosterFilterSharedCurrentID = PosterFilterInstance + ident.Separator + PosterFilterSharedCurrentNative
	PosterFilterSharedPastID    = PosterFilterInstance + ident.Separator + PosterFilterSharedPastNative
	PosterFilterIDNameID        = PosterFilterInstance + ident.Separator + PosterFilterIDNameNative
	PosterFilterGoneID          = PosterFilterInstance + ident.Separator + PosterFilterGoneNative
	PosterFilterAuthorOnlyID    = PosterFilterInstance + ident.Separator + PosterFilterAuthorOnlyNative
	PosterFilterLateNameID      = PosterFilterInstance + ident.Separator + PosterFilterLateNameNative
	PosterFilterThreadHostID    = PosterFilterInstance + ident.Separator + PosterFilterThreadHostNative
	PosterFilterThirdID         = PosterFilterInstance + ident.Separator + PosterFilterThirdNative
	// PosterFilterUnknownID is a well-formed poster ID that names no
	// poster and equals no name.
	PosterFilterUnknownID = PosterFilterInstance + ident.Separator + PosterFilterUnknownNative
)

// Poster names. Each is in compare form, so it is stored as written.
const (
	// PosterFilterRenamedBotNameA is A in the renamed bot's A->B->A: its
	// current name.
	PosterFilterRenamedBotNameA = "Ostrevane Signal"
	// PosterFilterRenamedBotNameB is B: a past name only.
	PosterFilterRenamedBotNameB = "Ostrevane Herald"
	PosterFilterCallerOneName   = "Ostrevane Sentry"
	PosterFilterCallerTwoName   = "Ostrevane Warden"
	// PosterFilterSharedName is held first by the shared-past poster and
	// then by the shared-current poster.
	PosterFilterSharedName = "Ostrevane Lantern"
	// PosterFilterSharedCurrentOldName is the shared-current poster's
	// name before it takes the shared name.
	PosterFilterSharedCurrentOldName = "Ostrevane Taper"
	// PosterFilterSharedPastNewName is the shared-past poster's name
	// after it gives the shared name up.
	PosterFilterSharedPastNewName = "Ostrevane Wick"
	// PosterFilterIDNameName is the ID-name poster's name: the renamed
	// bot's poster ID text.
	PosterFilterIDNameName = PosterFilterRenamedBotID
	PosterFilterGoneName   = "Ostrevane Cinder"
	// PosterFilterAuthorOnlyName is the author-only poster's only name,
	// from its messages' author_name.
	PosterFilterAuthorOnlyName = "Ostrevane Visitor"
	// PosterFilterLateName is the late-name poster's poster record name.
	PosterFilterLateName = "Ostrevane Latecomer"
	// PosterFilterThreadHostName is the thread host's name while the
	// thread is ingested; PosterFilterThreadHostAltName and
	// PosterFilterThreadHostCaseName (the same name in lower case) are
	// author_name values of two of its thread messages.
	PosterFilterThreadHostName     = "Ostrevane Keeper"
	PosterFilterThreadHostAltName  = "Ostrevane K."
	PosterFilterThreadHostCaseName = "ostrevane keeper"
	// PosterFilterThreadHostNewName is the thread host's current name,
	// given after the thread is ingested.
	PosterFilterThreadHostNewName = "Ostrevane Steward"
	// PosterFilterThirdName is the third poster's name until the
	// mid-chain script renames it to PosterFilterSharedName.
	PosterFilterThirdName = "Ostrevane Drifter"
	// PosterFilterSharedCurrentMidChainName is the shared-current
	// poster's name after the mid-chain script.
	PosterFilterSharedCurrentMidChainName = "Ostrevane Beacon"
)

// Conversations.
const (
	// PosterFilterConvOne is a public channel; PosterFilterConvTwo a
	// private channel with different members.
	PosterFilterConvOne     = posterFilterConvPrefix + "1"
	PosterFilterConvOneName = "ostrevane-commons"
	PosterFilterConvTwo     = posterFilterConvPrefix + "2"
	PosterFilterConvTwoName = "ostrevane-annex"
)

// Tokens: each conversation's in every message text there, and one in
// every message text.
const (
	PosterFilterTokenConvOne = "brindlecove"
	PosterFilterTokenConvTwo = "fennelspire"
	PosterFilterTokenAll     = "halcyonreef"
)

// Member sets (native IDs). The callers are each in one conversation;
// the renamed bot and the third poster are in both. The author-only
// poster is in none.
var (
	PosterFilterConvOneMembers = []string{
		PosterFilterRenamedBotNative, PosterFilterCallerOneNative, PosterFilterSharedPastNative,
		PosterFilterIDNameNative, PosterFilterGoneNative, PosterFilterLateNameNative,
		PosterFilterThreadHostNative, PosterFilterThirdNative,
	}
	PosterFilterConvTwoMembers = []string{
		PosterFilterRenamedBotNative, PosterFilterCallerTwoNative, PosterFilterSharedCurrentNative,
		PosterFilterThirdNative,
	}
)

// Query values that are not a fixture name or ID.
const (
	// PosterFilterQuerySharedCase is the shared name in another case.
	PosterFilterQuerySharedCase = "OSTREVANE LANTERN"
	// PosterFilterQuerySharedAt is the shared name with a leading '@'.
	PosterFilterQuerySharedAt = "@" + PosterFilterSharedName
	// PosterFilterQueryUnknownName is a name no poster has ever had.
	PosterFilterQueryUnknownName = "Ostrevane Nobody"
	// PosterFilterQueryWhitespace is empty after normalization.
	PosterFilterQueryWhitespace = " \t "
	// PosterFilterQueryEmpty is the literal empty value.
	PosterFilterQueryEmpty = ""
)

// Load steps: the base file, then the two append scripts.
const (
	PosterFilterStepBase = iota
	PosterFilterStepRenameAway
	PosterFilterStepRenameBack
)

// PosterFilterSlot is the spacing of the non-thread messages: longer
// than the chunker's time-gap threshold, so each stays a singleton.
const PosterFilterSlot = 40 * time.Minute

// posterFilterTime is slot n's timestamp, plus minute minutes.
func posterFilterTime(n, minute int) time.Time {
	return ContractEpoch.Add(time.Duration(n)*PosterFilterSlot + time.Duration(minute)*time.Minute)
}

// Message native IDs, by role.
const (
	PosterFilterMsgBotAConvOne          = posterFilterMessagePrefix + "01" // renamed bot under A, conversation one
	PosterFilterMsgBotAConvTwo          = posterFilterMessagePrefix + "02" // renamed bot under A, conversation two
	PosterFilterMsgSharedPastShared     = posterFilterMessagePrefix + "03" // shared-past poster under the shared name
	PosterFilterMsgSharedCurrentOld     = posterFilterMessagePrefix + "04" // shared-current poster under its old name
	PosterFilterMsgIDName               = posterFilterMessagePrefix + "05" // ID-name poster
	PosterFilterMsgGone                 = posterFilterMessagePrefix + "06" // gone bot
	PosterFilterMsgAuthorOnly           = posterFilterMessagePrefix + "07" // author-only poster, author_name
	PosterFilterMsgLateNameNone         = posterFilterMessagePrefix + "08" // late-name poster, no name at ingest
	PosterFilterMsgLateNameNamed        = posterFilterMessagePrefix + "09" // late-name poster after its poster record
	PosterFilterMsgThirdConvTwo         = posterFilterMessagePrefix + "10" // third poster, conversation two
	PosterFilterMsgThirdConvOne         = posterFilterMessagePrefix + "11" // third poster, conversation one
	PosterFilterMsgBotBConvOne          = posterFilterMessagePrefix + "12" // renamed bot under B, conversation one
	PosterFilterMsgBotBConvTwo          = posterFilterMessagePrefix + "13" // renamed bot under B, conversation two
	PosterFilterMsgSharedCurrentShared  = posterFilterMessagePrefix + "14" // shared-current poster under the shared name
	PosterFilterMsgSharedPastNew        = posterFilterMessagePrefix + "15" // shared-past poster under its new name
	PosterFilterMsgBotABackConvOne      = posterFilterMessagePrefix + "16" // renamed bot under A again, conversation one
	PosterFilterMsgBotABackConvTwo      = posterFilterMessagePrefix + "17" // renamed bot under A again, conversation two
	PosterFilterMsgThreadRoot           = posterFilterMessagePrefix + "20" // thread host, thread root
	PosterFilterMsgThreadLateNameNone   = posterFilterMessagePrefix + "21" // late-name poster, no name at ingest
	PosterFilterMsgThreadHostAlt        = posterFilterMessagePrefix + "22" // thread host, alternative name
	PosterFilterMsgThreadAuthorOnly     = posterFilterMessagePrefix + "23" // author-only poster
	PosterFilterMsgThreadHostAgain      = posterFilterMessagePrefix + "24" // thread host, its name again
	PosterFilterMsgThreadHostCaseString = posterFilterMessagePrefix + "25" // thread host, the case variant of its name
)

// PosterFilterMessage is one message of the fixture, with its
// hand-derived name at ingest.
type PosterFilterMessage struct {
	// Step is the load step whose source holds the record.
	Step int
	// Conversation and ID are the native conversation and message IDs.
	Conversation string
	ID           string
	// Author is the author's poster ID.
	Author string
	// AuthorName is the record's author_name, "" when it has none.
	AuthorName string
	// NameAtIngest is the name recorded at ingest: AuthorName, or the
	// author's current name in the poster records before the message in
	// the file, or "" for none.
	NameAtIngest string
	// Thread is the thread root's message ID, for the root and its
	// replies; "" outside the thread.
	Thread    string
	Timestamp time.Time
	Text      string
}

// ExternalID is the message's item external ID.
func (m PosterFilterMessage) ExternalID() string {
	return JSONLExternalID(m.Conversation, m.ID)
}

// record renders the message as a JSONL record.
func (m PosterFilterMessage) record() JSONLRecord {
	r := JSONLRecord{
		Kind:         jsonl.KindMessage,
		Conversation: m.Conversation,
		ID:           m.ID,
		Author:       strings.TrimPrefix(m.Author, PosterFilterInstance+ident.Separator),
		TS:           m.Timestamp,
		Text:         m.Text,
		AuthorName:   m.AuthorName,
	}
	if m.Thread != "" && m.Thread != m.ID {
		r.ThreadRoot = m.Thread
	}
	return r
}

// posterFilterMsg builds a message in slot (minute within it), with its
// text from its conversation's token, PosterFilterTokenAll and its ID.
func posterFilterMsg(step int, conv, id, author, authorName, nameAtIngest string, slot, minute int) PosterFilterMessage {
	token := PosterFilterTokenConvOne
	if conv == PosterFilterConvTwo {
		token = PosterFilterTokenConvTwo
	}
	return PosterFilterMessage{
		Step: step, Conversation: conv, ID: id, Author: author,
		AuthorName: authorName, NameAtIngest: nameAtIngest,
		Timestamp: posterFilterTime(slot, minute),
		Text:      token + " " + PosterFilterTokenAll + " note " + id,
	}
}

// posterFilterThreadMsg is a thread message: slot 12, minute within it.
func posterFilterThreadMsg(id, author, authorName, nameAtIngest string, minute int) PosterFilterMessage {
	m := posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, id, author, authorName, nameAtIngest, 12, minute)
	m.Thread = PosterFilterMsgThreadRoot
	return m
}

// The messages, in file order within each step.
var (
	pfMsgBotAConvOne         = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgBotAConvOne, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameA, 1, 0)
	pfMsgBotAConvTwo         = posterFilterMsg(PosterFilterStepBase, PosterFilterConvTwo, PosterFilterMsgBotAConvTwo, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameA, 2, 0)
	pfMsgSharedPastShared    = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgSharedPastShared, PosterFilterSharedPastID, "", PosterFilterSharedName, 3, 0)
	pfMsgSharedCurrentOld    = posterFilterMsg(PosterFilterStepBase, PosterFilterConvTwo, PosterFilterMsgSharedCurrentOld, PosterFilterSharedCurrentID, "", PosterFilterSharedCurrentOldName, 4, 0)
	pfMsgIDName              = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgIDName, PosterFilterIDNameID, "", PosterFilterIDNameName, 5, 0)
	pfMsgGone                = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgGone, PosterFilterGoneID, "", PosterFilterGoneName, 6, 0)
	pfMsgAuthorOnly          = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgAuthorOnly, PosterFilterAuthorOnlyID, PosterFilterAuthorOnlyName, PosterFilterAuthorOnlyName, 7, 0)
	pfMsgLateNameNone        = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgLateNameNone, PosterFilterLateNameID, "", "", 8, 0)
	pfMsgThreadRoot          = posterFilterThreadMsg(PosterFilterMsgThreadRoot, PosterFilterThreadHostID, "", PosterFilterThreadHostName, 0)
	pfMsgThreadLateNameNone  = posterFilterThreadMsg(PosterFilterMsgThreadLateNameNone, PosterFilterLateNameID, "", "", 1)
	pfMsgThreadHostAlt       = posterFilterThreadMsg(PosterFilterMsgThreadHostAlt, PosterFilterThreadHostID, PosterFilterThreadHostAltName, PosterFilterThreadHostAltName, 2)
	pfMsgThreadAuthorOnly    = posterFilterThreadMsg(PosterFilterMsgThreadAuthorOnly, PosterFilterAuthorOnlyID, PosterFilterAuthorOnlyName, PosterFilterAuthorOnlyName, 3)
	pfMsgThreadHostAgain     = posterFilterThreadMsg(PosterFilterMsgThreadHostAgain, PosterFilterThreadHostID, "", PosterFilterThreadHostName, 4)
	pfMsgThreadHostCase      = posterFilterThreadMsg(PosterFilterMsgThreadHostCaseString, PosterFilterThreadHostID, PosterFilterThreadHostCaseName, PosterFilterThreadHostCaseName, 5)
	pfMsgLateNameNamed       = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgLateNameNamed, PosterFilterLateNameID, "", PosterFilterLateName, 9, 0)
	pfMsgThirdConvTwo        = posterFilterMsg(PosterFilterStepBase, PosterFilterConvTwo, PosterFilterMsgThirdConvTwo, PosterFilterThirdID, "", PosterFilterThirdName, 10, 0)
	pfMsgThirdConvOne        = posterFilterMsg(PosterFilterStepBase, PosterFilterConvOne, PosterFilterMsgThirdConvOne, PosterFilterThirdID, "", PosterFilterThirdName, 11, 0)
	pfMsgBotBConvOne         = posterFilterMsg(PosterFilterStepRenameAway, PosterFilterConvOne, PosterFilterMsgBotBConvOne, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameB, 13, 0)
	pfMsgBotBConvTwo         = posterFilterMsg(PosterFilterStepRenameAway, PosterFilterConvTwo, PosterFilterMsgBotBConvTwo, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameB, 14, 0)
	pfMsgSharedCurrentShared = posterFilterMsg(PosterFilterStepRenameAway, PosterFilterConvTwo, PosterFilterMsgSharedCurrentShared, PosterFilterSharedCurrentID, "", PosterFilterSharedName, 15, 0)
	pfMsgSharedPastNew       = posterFilterMsg(PosterFilterStepRenameAway, PosterFilterConvOne, PosterFilterMsgSharedPastNew, PosterFilterSharedPastID, "", PosterFilterSharedPastNewName, 16, 0)
	pfMsgBotABackConvOne     = posterFilterMsg(PosterFilterStepRenameBack, PosterFilterConvOne, PosterFilterMsgBotABackConvOne, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameA, 17, 0)
	pfMsgBotABackConvTwo     = posterFilterMsg(PosterFilterStepRenameBack, PosterFilterConvTwo, PosterFilterMsgBotABackConvTwo, PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameA, 18, 0)
)

// PosterFilterMessages is every message of the fixture, in file order
// across the load steps.
var PosterFilterMessages = []PosterFilterMessage{
	pfMsgBotAConvOne, pfMsgBotAConvTwo, pfMsgSharedPastShared, pfMsgSharedCurrentOld,
	pfMsgIDName, pfMsgGone, pfMsgAuthorOnly, pfMsgLateNameNone,
	pfMsgThreadRoot, pfMsgThreadLateNameNone, pfMsgThreadHostAlt, pfMsgThreadAuthorOnly,
	pfMsgThreadHostAgain, pfMsgThreadHostCase,
	pfMsgLateNameNamed, pfMsgThirdConvTwo, pfMsgThirdConvOne,
	pfMsgBotBConvOne, pfMsgBotBConvTwo, pfMsgSharedCurrentShared, pfMsgSharedPastNew,
	pfMsgBotABackConvOne, pfMsgBotABackConvTwo,
}

// PosterFilterMessageByID returns the message with native ID id. It panics
// for an unknown ID (a programming error: IDs are constants).
func PosterFilterMessageByID(id string) PosterFilterMessage {
	for _, m := range PosterFilterMessages {
		if m.ID == id {
			return m
		}
	}
	panic("testkit: unknown poster-filter message " + id)
}

// PosterFilterMessagesBy returns the messages written by any of
// posterIDs, in PosterFilterMessages order.
func PosterFilterMessagesBy(posterIDs ...string) []PosterFilterMessage {
	var out []PosterFilterMessage
	for _, m := range PosterFilterMessages {
		if slices.Contains(posterIDs, m.Author) {
			out = append(out, m)
		}
	}
	return out
}

// PosterFilterThread returns the thread's messages in constituent
// (timestamp) order.
func PosterFilterThread() []PosterFilterMessage {
	var out []PosterFilterMessage
	for _, m := range PosterFilterMessages {
		if m.Thread != "" {
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b PosterFilterMessage) int { return a.Timestamp.Compare(b.Timestamp) })
	return out
}

// ---------------------------------------------------------------------
// Records and scripts
// ---------------------------------------------------------------------

func posterFilterPoster(native, name string, isBot, gone *bool) JSONLRecord {
	return JSONLRecord{Kind: jsonl.KindPoster, ID: native, Name: name, IsBot: isBot, Gone: gone}
}

// posterFilterBaseRecords are the base file's records after the header.
// The late-name poster's record follows the thread, so its first two
// messages have no name at ingest.
var posterFilterBaseRecords = []JSONLRecord{
	posterFilterPoster(PosterFilterRenamedBotNative, PosterFilterRenamedBotNameA, JSONLBool(true), JSONLBool(false)),
	posterFilterPoster(PosterFilterCallerOneNative, PosterFilterCallerOneName, JSONLBool(true), JSONLBool(false)),
	posterFilterPoster(PosterFilterCallerTwoNative, PosterFilterCallerTwoName, JSONLBool(true), JSONLBool(false)),
	posterFilterPoster(PosterFilterSharedCurrentNative, PosterFilterSharedCurrentOldName, JSONLBool(false), nil),
	posterFilterPoster(PosterFilterSharedPastNative, PosterFilterSharedName, JSONLBool(false), nil),
	posterFilterPoster(PosterFilterIDNameNative, PosterFilterIDNameName, JSONLBool(false), nil),
	posterFilterPoster(PosterFilterGoneNative, PosterFilterGoneName, JSONLBool(true), JSONLBool(true)),
	posterFilterPoster(PosterFilterThreadHostNative, PosterFilterThreadHostName, JSONLBool(false), nil),
	posterFilterPoster(PosterFilterThirdNative, PosterFilterThirdName, JSONLBool(false), nil),
	jsonlConversation(PosterFilterConvOne, PosterFilterConvOneName, ingest.ConversationPublicChannel, PosterFilterConvOneMembers),
	jsonlConversation(PosterFilterConvTwo, PosterFilterConvTwoName, ingest.ConversationPrivateChannel, PosterFilterConvTwoMembers),
	pfMsgBotAConvOne.record(), pfMsgBotAConvTwo.record(), pfMsgSharedPastShared.record(), pfMsgSharedCurrentOld.record(),
	pfMsgIDName.record(), pfMsgGone.record(), pfMsgAuthorOnly.record(), pfMsgLateNameNone.record(),
	pfMsgThreadRoot.record(), pfMsgThreadLateNameNone.record(), pfMsgThreadHostAlt.record(), pfMsgThreadAuthorOnly.record(),
	pfMsgThreadHostAgain.record(), pfMsgThreadHostCase.record(),
	posterFilterPoster(PosterFilterLateNameNative, PosterFilterLateName, JSONLBool(false), nil),
	pfMsgLateNameNamed.record(), pfMsgThirdConvTwo.record(), pfMsgThirdConvOne.record(),
}

// PosterFilterBaseFile is the base source file's bytes.
func PosterFilterBaseFile() []byte { return RenderJSONLFile(posterFilterBaseRecords...) }

var (
	// PosterFilterScriptRenameAway renames the renamed bot A->B, gives
	// the shared name from the shared-past poster to the shared-current
	// one, renames the thread host, and adds the B messages and a message
	// of each shared-name poster under its new name.
	PosterFilterScriptRenameAway = JSONLScript{Name: "poster-filter-rename-away", Records: []JSONLRecord{
		posterFilterPoster(PosterFilterRenamedBotNative, PosterFilterRenamedBotNameB, nil, nil),
		posterFilterPoster(PosterFilterSharedPastNative, PosterFilterSharedPastNewName, nil, nil),
		posterFilterPoster(PosterFilterSharedCurrentNative, PosterFilterSharedName, nil, nil),
		posterFilterPoster(PosterFilterThreadHostNative, PosterFilterThreadHostNewName, nil, nil),
		pfMsgBotBConvOne.record(), pfMsgBotBConvTwo.record(), pfMsgSharedCurrentShared.record(), pfMsgSharedPastNew.record(),
	}}
	// PosterFilterScriptRenameBack renames the renamed bot B->A and adds
	// a message under A in each conversation.
	PosterFilterScriptRenameBack = JSONLScript{Name: "poster-filter-rename-back", Records: []JSONLRecord{
		posterFilterPoster(PosterFilterRenamedBotNative, PosterFilterRenamedBotNameA, nil, nil),
		pfMsgBotABackConvOne.record(), pfMsgBotABackConvTwo.record(),
	}}
	// PosterFilterScriptMidChain is for a chain interrupted after a page:
	// it renames the third poster to the shared name (a poster a fresh
	// resolution of the shared name would now add) and the
	// shared-current poster away from it (a current name a fresh
	// resolution would now report differently). It adds no message.
	PosterFilterScriptMidChain = JSONLScript{Name: "poster-filter-mid-chain", Records: []JSONLRecord{
		posterFilterPoster(PosterFilterThirdNative, PosterFilterSharedName, nil, nil),
		posterFilterPoster(PosterFilterSharedCurrentNative, PosterFilterSharedCurrentMidChainName, nil, nil),
	}}
)

// ---------------------------------------------------------------------
// Expected resolutions
// ---------------------------------------------------------------------

// PosterFilterCase is one query value and the matched_posters it
// resolves to after LoadPosterFilter, in poster ID order.
type PosterFilterCase struct {
	// Name names the case's role, for subtest names.
	Name  string
	Value string
	// Matched is the expected matched_posters: non-nil, empty for no
	// match.
	Matched []core.MatchedPoster
}

// PosterIDs returns the matched poster IDs, in order.
func (c PosterFilterCase) PosterIDs() []string {
	out := make([]string, len(c.Matched))
	for i, m := range c.Matched {
		out[i] = m.PosterID
	}
	return out
}

// Messages returns every message of the matched posters.
func (c PosterFilterCase) Messages() []PosterFilterMessage {
	return PosterFilterMessagesBy(c.PosterIDs()...)
}

// posterFilterMatch builds an expected entry; "" is null.
func posterFilterMatch(id, matched, current string) core.MatchedPoster {
	m := core.MatchedPoster{PosterID: id}
	if matched != "" {
		m.MatchedName = &matched
	}
	if current != "" {
		m.CurrentName = &current
	}
	return m
}

// The cases.
var (
	// PosterFilterCaseCurrentName is the renamed bot's current name A.
	PosterFilterCaseCurrentName = PosterFilterCase{Name: "renamed bot current name", Value: PosterFilterRenamedBotNameA,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterRenamedBotID, PosterFilterRenamedBotNameA, PosterFilterRenamedBotNameA)}}
	// PosterFilterCasePastName is its past name B.
	PosterFilterCasePastName = PosterFilterCase{Name: "renamed bot past name", Value: PosterFilterRenamedBotNameB,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterRenamedBotID, PosterFilterRenamedBotNameB, PosterFilterRenamedBotNameA)}}
	// PosterFilterCaseID is the renamed bot's poster ID, which the
	// ID-name poster also holds as a name: the ID alone matches.
	PosterFilterCaseID = PosterFilterCase{Name: "renamed bot poster ID", Value: PosterFilterRenamedBotID,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterRenamedBotID, "", PosterFilterRenamedBotNameA)}}
	// PosterFilterCaseShared is the shared name: both holders, the
	// matched name being the stored shared name.
	PosterFilterCaseShared = PosterFilterCase{Name: "shared name", Value: PosterFilterSharedName,
		Matched: posterFilterSharedMatches()}
	// PosterFilterCaseSharedCase is the shared name in another case.
	PosterFilterCaseSharedCase = PosterFilterCase{Name: "shared name case variant", Value: PosterFilterQuerySharedCase,
		Matched: posterFilterSharedMatches()}
	// PosterFilterCaseSharedAt is the shared name with a leading '@'.
	PosterFilterCaseSharedAt = PosterFilterCase{Name: "shared name leading at", Value: PosterFilterQuerySharedAt,
		Matched: posterFilterSharedMatches()}
	// PosterFilterCaseGone is the gone bot's name.
	PosterFilterCaseGone = PosterFilterCase{Name: "gone bot name", Value: PosterFilterGoneName,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterGoneID, PosterFilterGoneName, PosterFilterGoneName)}}
	// PosterFilterCaseAuthorOnly is the author-only poster's name: no
	// current name.
	PosterFilterCaseAuthorOnly = PosterFilterCase{Name: "author-only name", Value: PosterFilterAuthorOnlyName,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterAuthorOnlyID, PosterFilterAuthorOnlyName, "")}}
	// PosterFilterCaseAuthorOnlyID is the author-only poster's ID.
	PosterFilterCaseAuthorOnlyID = PosterFilterCase{Name: "author-only poster ID", Value: PosterFilterAuthorOnlyID,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterAuthorOnlyID, "", "")}}
	// PosterFilterCaseLateName is the late-name poster's name: all of its
	// messages, those with no name at ingest included.
	PosterFilterCaseLateName = PosterFilterCase{Name: "late-name poster name", Value: PosterFilterLateName,
		Matched: []core.MatchedPoster{posterFilterMatch(PosterFilterLateNameID, PosterFilterLateName, PosterFilterLateName)}}
	// PosterFilterCaseUnknownName matches nothing.
	PosterFilterCaseUnknownName = PosterFilterCase{Name: "unknown name", Value: PosterFilterQueryUnknownName,
		Matched: []core.MatchedPoster{}}
	// PosterFilterCaseUnknownID is a well-formed unknown ID: a name, so
	// nothing matches.
	PosterFilterCaseUnknownID = PosterFilterCase{Name: "unknown poster ID", Value: PosterFilterUnknownID,
		Matched: []core.MatchedPoster{}}
)

func posterFilterSharedMatches() []core.MatchedPoster {
	return []core.MatchedPoster{
		posterFilterMatch(PosterFilterSharedCurrentID, PosterFilterSharedName, PosterFilterSharedName),
		posterFilterMatch(PosterFilterSharedPastID, PosterFilterSharedName, PosterFilterSharedPastNewName),
	}
}

// PosterFilterCases lists every case.
var PosterFilterCases = []PosterFilterCase{
	PosterFilterCaseCurrentName,
	PosterFilterCasePastName,
	PosterFilterCaseID,
	PosterFilterCaseShared,
	PosterFilterCaseSharedCase,
	PosterFilterCaseSharedAt,
	PosterFilterCaseGone,
	PosterFilterCaseAuthorOnly,
	PosterFilterCaseAuthorOnlyID,
	PosterFilterCaseLateName,
	PosterFilterCaseUnknownName,
	PosterFilterCaseUnknownID,
}

// PosterFilterSharedNameAfterMidChain is what a fresh resolution of the
// shared name gives after PosterFilterScriptMidChain: the third poster
// added, the shared-current poster's current name changed. A chain
// frozen before the script must keep PosterFilterCaseShared.Matched.
var PosterFilterSharedNameAfterMidChain = []core.MatchedPoster{
	posterFilterMatch(PosterFilterSharedCurrentID, PosterFilterSharedName, PosterFilterSharedCurrentMidChainName),
	posterFilterMatch(PosterFilterSharedPastID, PosterFilterSharedName, PosterFilterSharedPastNewName),
	posterFilterMatch(PosterFilterThirdID, PosterFilterSharedName, PosterFilterSharedName),
}

// ---------------------------------------------------------------------
// Loading
// ---------------------------------------------------------------------

// PosterFilterOptions tunes LoadPosterFilter.
type PosterFilterOptions struct {
	// Clock is the observation clock. Nil means a new TestClock at
	// ContractEpoch.
	Clock *TestClock
}

// LoadPosterFilterQuerySize generates poster metadata for page fitting or
// the metadata-only exception. A nonempty body replaces the newest bot
// singleton's text so page fitting can shorten an already excerpted body.
func LoadPosterFilterQuerySize(tb testing.TB, nameRunes int, body string) (*Handle, string, []core.MatchedPoster) {
	tb.Helper()
	h := LoadPosterFilter(tb)
	name := strings.Repeat("界", nameRunes)
	if err := h.Store.ApplyPosterReport(tb.Context(), PosterFilterRenamedBotID, name, nil, nil, h.JSONL.Clock.Now()); err != nil {
		tb.Fatal(err)
	}
	if body != "" {
		item := h.Items[pfMsgBotABackConvTwo.ExternalID()]
		if err := h.Store.PropagateEdit(tb.Context(), store.EditPropagation{ItemID: item.ID, NewText: body, EnqueuedAt: h.JSONL.Clock.Now()}); err != nil {
			tb.Fatal(err)
		}
		item.Text = body
		h.Items[item.ExternalID] = item
	}
	return h, PosterFilterRenamedBotID, []core.MatchedPoster{{PosterID: PosterFilterRenamedBotID, CurrentName: &name}}
}

// LoadPosterFilter loads the fixture into a test-owned state directory
// (see the file comment) and returns the open Handle: Items holds every
// message's item by external ID, and Handle.JSONL drives further steps
// (PosterFilterApplyScript). Load closes it at cleanup. It fails tb on
// any error.
func LoadPosterFilter(tb testing.TB, opts ...PosterFilterOptions) *Handle {
	tb.Helper()
	var o PosterFilterOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	clk := o.Clock
	if clk == nil {
		clk = NewTestClock(ContractEpoch)
	}
	h := Load(tb, Options{JSONL: &JSONLOptions{NoFile: true, Instance: PosterFilterInstance, Clock: clk}})
	h.JSONL.RewriteSource(tb, PosterFilterBaseFile())
	posterFilterCycle(tb, h, "base file")
	for _, s := range []JSONLScript{PosterFilterScriptRenameAway, PosterFilterScriptRenameBack} {
		PosterFilterApplyScript(tb, h, s)
	}
	h.JSONL.DrainQueues(tb)
	h.Items = h.JSONL.Items(tb)
	if len(h.Items) != len(PosterFilterMessages) {
		tb.Fatalf("testkit.LoadPosterFilter: %d items stored, want %d", len(h.Items), len(PosterFilterMessages))
	}
	return h
}

// PosterFilterApplyScript advances h's clock one second, appends s to
// the source and runs one cycle, failing tb if the cycle fails. Queues
// are not drained (a script of poster records enqueues nothing).
func PosterFilterApplyScript(tb testing.TB, h *Handle, s JSONLScript) {
	tb.Helper()
	h.JSONL.Clock.Advance(time.Second)
	h.JSONL.AppendScript(tb, s)
	posterFilterCycle(tb, h, s.Name)
}

func posterFilterCycle(tb testing.TB, h *Handle, step string) {
	tb.Helper()
	if rep := h.JSONL.Cycle(tb); rep.InstanceError != nil || rep.Aborted {
		tb.Fatalf("testkit.LoadPosterFilter: %s: cycle error %v, aborted %v", step, rep.InstanceError, rep.Aborted)
	}
}

// PosterFilterItemIDs returns the stored item IDs of msgs, in order,
// read from h's store. It fails tb for a message with no item.
func PosterFilterItemIDs(tb testing.TB, h *Handle, msgs []PosterFilterMessage) []int64 {
	tb.Helper()
	out := make([]int64, 0, len(msgs))
	for _, m := range msgs {
		it, ok := h.JSONL.Item(tb, m.Conversation, m.ID)
		if !ok {
			tb.Fatalf("testkit.PosterFilterItemIDs: message %s has no item", m.ID)
		}
		out = append(out, it.ID)
	}
	return out
}

// ---------------------------------------------------------------------
// Serving
// ---------------------------------------------------------------------

// PosterFilterMembershipMaxAge is the prepared deployment's
// membership_max_age: far longer than any test, so the snapshots
// PreparePosterFilterState stamps stay fresh.
const PosterFilterMembershipMaxAge = 24 * time.Hour

// PosterFilterState is a prepared state directory holding the fixture,
// with no serve running and its store closed.
type PosterFilterState struct {
	StateDir string
	// Connectors makes StateDir a connector deployment of
	// PosterFilterInstance whose source path does not exist, so serve's
	// cycles fail as source_unavailable and change nothing.
	Connectors ConnectorsFixture
	// Visibility is enforced with PosterFilterMembershipMaxAge.
	Visibility VisibilityFixture
	// Items are the stored items by external ID.
	Items map[string]coretype.Item
}

// PosterFilterVisibility is PosterFilterState's visibility.yaml.
func PosterFilterVisibility() VisibilityFixture {
	return VisibilityPresent("poster-filter", VisibilitySpec{
		Enforce:          JSONLBool(true),
		MembershipMaxAge: PosterFilterMembershipMaxAge.String(),
	})
}

// PreparePosterFilterState loads the fixture on a clock a minute behind
// the wall clock (so serve, on the wall clock, finds every membership
// snapshot fresh) and closes the store. Pass Connectors and Visibility
// to StartServe through ServeOptions. It fails tb on any error.
func PreparePosterFilterState(tb testing.TB) PosterFilterState {
	tb.Helper()
	clk := NewTestClock(time.Now().UTC().Add(-time.Minute).Truncate(time.Second))
	h := LoadPosterFilter(tb, PosterFilterOptions{Clock: clk})
	items := h.Items
	if err := h.Close(); err != nil {
		tb.Fatalf("testkit.PreparePosterFilterState: close store: %v", err)
	}
	return PosterFilterState{
		StateDir:   h.StateDir,
		Connectors: ConnectorsSingle(filepath.Join(tb.TempDir(), PosterFilterInstance+".jsonl")),
		Visibility: PosterFilterVisibility(),
		Items:      items,
	}
}

// ItemIDs returns the item IDs of msgs, in order. It fails tb for a
// message with no item.
func (s PosterFilterState) ItemIDs(tb testing.TB, msgs []PosterFilterMessage) []int64 {
	tb.Helper()
	out := make([]int64, 0, len(msgs))
	for _, m := range msgs {
		it, ok := s.Items[m.ExternalID()]
		if !ok {
			tb.Fatalf("testkit.PosterFilterState.ItemIDs: message %s has no item", m.ID)
		}
		out = append(out, it.ID)
	}
	return out
}

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllPosterFilterIDLiterals enumerates the fixture's distinctive IDs for
// the deny-set: the poster, conversation and message ID
// prefixes, which cover every ID by substring. The instance is generic
// and not listed.
var AllPosterFilterIDLiterals = []string{
	posterFilterNativePrefix,
	posterFilterConvPrefix,
	posterFilterMessagePrefix,
}

// AllPosterFilterTextLiterals enumerates the fixture's distinctive names
// and tokens for the deny-set: the name stem in each case the fixture
// uses, and the tokens.
var AllPosterFilterTextLiterals = []string{
	"Ostrevane",
	"ostrevane",
	"OSTREVANE",
	PosterFilterTokenConvOne,
	PosterFilterTokenConvTwo,
	PosterFilterTokenAll,
}
