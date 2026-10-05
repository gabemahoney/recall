package testkit

// The JSONL connector fixture family (SR-18.4): constants for every
// ID, name, conversation, token and line number, the fixture specs the
// embedded files under testdata/jsonl/ must match (the two-way drift
// check in jsonl_harness.go), the append scripts, the expected states,
// and the malformed-record cases. Every ID is a host-neutral
// placeholder (REQ-0).
//
// Fixture roles (main fixture):
//
//   - posters: two bots, one human (the token-owner analogue), one
//     gone bot, one poster whose bot flag is unknown, and one poster
//     that appears only as a message author, with no poster record;
//   - conversations: two channels with different members, a DM between
//     bot one and the human, and a conversation no bot is in;
//   - one distinctive token per conversation, in every message text of
//     that conversation;
//   - a late-root thread (its root is in the fixture, its first reply
//     only in an append script), a thread with a reply, a mention, an
//     edit and a delete;
//   - messages with and without author_name.
//
// The distinctive literals are registered in the SR-10.1 deny-set
// (AllJSONLIDLiterals and AllJSONLTextLiterals, see lint_test.go).

import (
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// JSONLInstance is the instance the JSONL harness runs the connector
// as.
const JSONLInstance = ContractInstance

// Poster native IDs.
const (
	// JSONLBotOne is a bot: member of channel one and the DM.
	JSONLBotOne = "U0EXAMPLE11"
	// JSONLBotTwo is a bot: member of channel two.
	JSONLBotTwo = "U0EXAMPLE12"
	// JSONLHuman is the human (token-owner analogue): member of every
	// conversation.
	JSONLHuman = "U0EXAMPLE13"
	// JSONLGoneBot is a bot reported gone from the start.
	JSONLGoneBot = "U0EXAMPLE14"
	// JSONLUnknownFlagPoster has a poster record with a name but no
	// bot flag.
	JSONLUnknownFlagPoster = "U0EXAMPLE15"
	// JSONLAuthorOnlyPoster has no poster record and is no member: it
	// appears only as a message author.
	JSONLAuthorOnlyPoster = "U0EXAMPLE16"
)

// Conversation native IDs.
const (
	// JSONLChannelOne is a public channel.
	JSONLChannelOne = "C0EXAMPLE11"
	// JSONLChannelTwo is a private channel with different members.
	JSONLChannelTwo = "C0EXAMPLE12"
	// JSONLDM is the DM between bot one and the human.
	JSONLDM = "D0EXAMPLE11"
	// JSONLNoBotConversation is a group DM no bot is in.
	JSONLNoBotConversation = "C0EXAMPLE13"
)

// Conversation names. The DM and the group DM have none.
const (
	JSONLChannelOneName = "corvantine-lounge"
	JSONLChannelTwoName = "corvantine-vault"
)

// Poster names. "Corvantine" is the stem every name shares, so the
// deny-set covers them all.
const (
	// JSONLBotOneName is bot one's name: A in the rename A->B->A.
	JSONLBotOneName = "Corvantine Relay"
	// JSONLBotOneRenamed is B in the rename A->B->A.
	JSONLBotOneRenamed = "Corvantine Courier"
	JSONLBotTwoName    = "Corvantine Beacon"
	JSONLHumanName     = "Corvantine Hale"
	// JSONLHumanAltName is the author_name of one of the human's
	// messages: it accrues but never becomes the current name.
	JSONLHumanAltName       = "Corvantine H."
	JSONLGoneBotName        = "Corvantine Ember"
	JSONLUnknownFlagName    = "Corvantine Drift"
	JSONLAuthorOnlyNameSeen = "Corvantine Visitor"
)

// One distinctive token per conversation; every message text in a
// conversation contains its token.
const (
	JSONLTokenChannelOne = "pellucidfjord"
	JSONLTokenChannelTwo = "quartzmeridian"
	JSONLTokenDM         = "saffronlattice"
	JSONLTokenNoBot      = "tamarindvortex"
)

// jsonlMessagePrefix is the shared prefix of every JSONL message ID,
// registered in the deny-set as a prefix.
const jsonlMessagePrefix = "M0JSONL"

// Message native IDs of the main fixture and its append scripts.
const (
	JSONLMsgBotOneNoName     = jsonlMessagePrefix + "01" // channel one, bot one, no author_name
	JSONLMsgHumanMention     = jsonlMessagePrefix + "02" // channel one, human, alt author_name, mentions bot one
	JSONLMsgAuthorOnly       = jsonlMessagePrefix + "03" // channel one, author-only poster, author_name
	JSONLMsgEdited           = jsonlMessagePrefix + "04" // channel one, gone bot, edited later
	JSONLMsgDeleted          = jsonlMessagePrefix + "05" // channel one, unknown-flag poster, deleted later
	JSONLMsgLateRoot         = jsonlMessagePrefix + "06" // channel one, human, root before its first reply
	JSONLMsgThreadRoot       = jsonlMessagePrefix + "07" // channel two, bot two, thread root
	JSONLMsgThreadReply      = jsonlMessagePrefix + "08" // channel two, human, reply to JSONLMsgThreadRoot
	JSONLMsgDMQuestion       = jsonlMessagePrefix + "09" // DM, human
	JSONLMsgDMAnswer         = jsonlMessagePrefix + "10" // DM, bot one
	JSONLMsgNoBotFirst       = jsonlMessagePrefix + "11" // no-bot conversation, human
	JSONLMsgNoBotSecond      = jsonlMessagePrefix + "12" // no-bot conversation, unknown-flag poster
	JSONLMsgLateRootReply    = jsonlMessagePrefix + "13" // append script: first reply to JSONLMsgLateRoot
	JSONLMsgMalformedBefore  = jsonlMessagePrefix + "31" // malformed-line fixture, before the bad line
	JSONLMsgMalformedBad     = jsonlMessagePrefix + "32" // malformed-line fixture, the bad line
	JSONLMsgMalformedAfter   = jsonlMessagePrefix + "33" // malformed-line fixture, after the bad line
	JSONLMsgShrinkKept       = jsonlMessagePrefix + "41" // in every shrink/replace fixture
	JSONLMsgShrinkDropped1   = jsonlMessagePrefix + "42" // shrink-before and replace-longer only
	JSONLMsgShrinkDropped2   = jsonlMessagePrefix + "43" // shrink-before and replace-longer only
	JSONLMsgShrinkNew        = jsonlMessagePrefix + "44" // shrink-after only
	JSONLMsgReplaceNew1      = jsonlMessagePrefix + "45" // replace-longer only
	JSONLMsgReplaceNew2      = jsonlMessagePrefix + "46" // replace-longer only
	JSONLMsgColonValidBefore = jsonlMessagePrefix + "50" // colon-message fixture, before the bad line
	JSONLMsgColonValidAfter  = jsonlMessagePrefix + "51" // colon-message fixture, after the bad line
	JSONLMsgCaseBase         = jsonlMessagePrefix + "60" // malformed cases
)

// IDs containing ':' (SR-6.2): refused as malformed.
const (
	JSONLColonConversationID = "C0EXAMPLE19:EXTRA"
	JSONLColonMessageID      = jsonlMessagePrefix + "52:EXTRA"
)

// Message texts. Each carries its conversation's token.
const (
	JSONLTextBotOneNoName  = "relay status for the " + JSONLTokenChannelOne + " rollout"
	JSONLTextHumanMention  = "thanks for the " + JSONLTokenChannelOne + " update"
	JSONLTextAuthorOnly    = "visitor note about " + JSONLTokenChannelOne
	JSONLTextEdited        = "ember draft on " + JSONLTokenChannelOne
	JSONLTextEditedFinal   = "ember final on " + JSONLTokenChannelOne
	JSONLTextDeleted       = "drift aside on " + JSONLTokenChannelOne
	JSONLTextLateRoot      = JSONLTokenChannelOne + " question awaiting a reply"
	JSONLTextLateRootReply = JSONLTokenChannelOne + " answer to the waiting question"
	JSONLTextThreadRoot    = "beacon thread on " + JSONLTokenChannelTwo
	JSONLTextThreadReply   = "reply in the " + JSONLTokenChannelTwo + " thread"
	JSONLTextDMQuestion    = JSONLTokenDM + " private question"
	JSONLTextDMAnswer      = JSONLTokenDM + " private answer"
	JSONLTextNoBotFirst    = JSONLTokenNoBot + " plans for the week"
	JSONLTextNoBotSecond   = JSONLTokenNoBot + " reply about the plans"
	JSONLTextFailure       = "failure fixture note on " + JSONLTokenChannelOne
)

// JSONLMessageTime returns the n-th fixture timestamp: ContractEpoch
// plus n minutes. Every fixture message's ts is one of these.
func JSONLMessageTime(n int) time.Time {
	return ContractEpoch.Add(time.Duration(n) * time.Minute)
}

// Member sets: the full current members of each conversation in the
// main fixture, and after the join and leave scripts.
var (
	JSONLChannelOneMembers = []string{JSONLBotOne, JSONLHuman, JSONLGoneBot, JSONLUnknownFlagPoster}
	JSONLChannelTwoMembers = []string{JSONLBotTwo, JSONLHuman}
	JSONLDMMembers         = []string{JSONLBotOne, JSONLHuman}
	JSONLNoBotMembers      = []string{JSONLHuman, JSONLUnknownFlagPoster}

	// JSONLChannelTwoMembersAfterJoin: bot one joins channel two.
	JSONLChannelTwoMembersAfterJoin = []string{JSONLBotTwo, JSONLHuman, JSONLBotOne}
	// JSONLChannelOneMembersAfterLeave: bot one leaves channel one.
	JSONLChannelOneMembersAfterLeave = []string{JSONLHuman, JSONLGoneBot, JSONLUnknownFlagPoster}
)

// The poster records of the main fixture.
var (
	jsonlPosterBotOne      = JSONLRecord{Kind: jsonl.KindPoster, ID: JSONLBotOne, Name: JSONLBotOneName, IsBot: JSONLBool(true)}
	jsonlPosterBotTwo      = JSONLRecord{Kind: jsonl.KindPoster, ID: JSONLBotTwo, Name: JSONLBotTwoName, IsBot: JSONLBool(true)}
	jsonlPosterHuman       = JSONLRecord{Kind: jsonl.KindPoster, ID: JSONLHuman, Name: JSONLHumanName, IsBot: JSONLBool(false)}
	jsonlPosterGoneBot     = JSONLRecord{Kind: jsonl.KindPoster, ID: JSONLGoneBot, Name: JSONLGoneBotName, IsBot: JSONLBool(true), Gone: JSONLBool(true)}
	jsonlPosterUnknownFlag = JSONLRecord{Kind: jsonl.KindPoster, ID: JSONLUnknownFlagPoster, Name: JSONLUnknownFlagName}
)

func jsonlConversation(id, name string, kind ingest.ConversationKind, members []string) JSONLRecord {
	return JSONLRecord{Kind: jsonl.KindConversation, ID: id, Name: name, ConversationKind: string(kind), Members: members}
}

func jsonlMessage(conv, id, author string, minute int, text string) JSONLRecord {
	return JSONLRecord{Kind: jsonl.KindMessage, Conversation: conv, ID: id, Author: author, TS: JSONLMessageTime(minute), Text: text}
}

// JSONLMainRecords are the main fixture's records after the header, in
// file order (the zero record is a blank line).
var JSONLMainRecords = []JSONLRecord{
	jsonlPosterBotOne,
	jsonlPosterBotTwo,
	jsonlPosterHuman,
	jsonlPosterGoneBot,
	jsonlPosterUnknownFlag,
	{},
	jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLChannelOneMembers),
	jsonlConversation(JSONLChannelTwo, JSONLChannelTwoName, ingest.ConversationPrivateChannel, JSONLChannelTwoMembers),
	jsonlConversation(JSONLDM, "", ingest.ConversationDM, JSONLDMMembers),
	jsonlConversation(JSONLNoBotConversation, "", ingest.ConversationGroupDM, JSONLNoBotMembers),
	jsonlMessage(JSONLChannelOne, JSONLMsgBotOneNoName, JSONLBotOne, 1, JSONLTextBotOneNoName),
	func() JSONLRecord {
		r := jsonlMessage(JSONLChannelOne, JSONLMsgHumanMention, JSONLHuman, 2, JSONLTextHumanMention)
		r.AuthorName = JSONLHumanAltName
		r.Mentions = []string{JSONLBotOne}
		return r
	}(),
	func() JSONLRecord {
		r := jsonlMessage(JSONLChannelOne, JSONLMsgAuthorOnly, JSONLAuthorOnlyPoster, 3, JSONLTextAuthorOnly)
		r.AuthorName = JSONLAuthorOnlyNameSeen
		return r
	}(),
	jsonlMessage(JSONLChannelOne, JSONLMsgEdited, JSONLGoneBot, 4, JSONLTextEdited),
	jsonlMessage(JSONLChannelOne, JSONLMsgDeleted, JSONLUnknownFlagPoster, 5, JSONLTextDeleted),
	jsonlMessage(JSONLChannelOne, JSONLMsgLateRoot, JSONLHuman, 6, JSONLTextLateRoot),
	jsonlMessage(JSONLChannelTwo, JSONLMsgThreadRoot, JSONLBotTwo, 7, JSONLTextThreadRoot),
	func() JSONLRecord {
		r := jsonlMessage(JSONLChannelTwo, JSONLMsgThreadReply, JSONLHuman, 8, JSONLTextThreadReply)
		r.ThreadRoot = JSONLMsgThreadRoot
		return r
	}(),
	jsonlMessage(JSONLDM, JSONLMsgDMQuestion, JSONLHuman, 9, JSONLTextDMQuestion),
	jsonlMessage(JSONLDM, JSONLMsgDMAnswer, JSONLBotOne, 10, JSONLTextDMAnswer),
	jsonlMessage(JSONLNoBotConversation, JSONLMsgNoBotFirst, JSONLHuman, 11, JSONLTextNoBotFirst),
	jsonlMessage(JSONLNoBotConversation, JSONLMsgNoBotSecond, JSONLUnknownFlagPoster, 12, JSONLTextNoBotSecond),
	{Kind: jsonl.KindEdit, Conversation: JSONLChannelOne, ID: JSONLMsgEdited, Text: JSONLTextEditedFinal},
	{Kind: jsonl.KindDelete, Conversation: JSONLChannelOne, ID: JSONLMsgDeleted},
}

// ---------------------------------------------------------------------
// Expected state after loading the main fixture
// ---------------------------------------------------------------------

// JSONLPosterExpectation is one poster as recall should hold it.
type JSONLPosterExpectation struct {
	ID string
	// CurrentName is "" for a poster no poster record names.
	CurrentName string
	// Names are the accrued names, in first-seen order.
	Names []string
	// IsBot and Gone are nil while unknown.
	IsBot *bool
	Gone  *bool
}

// JSONLExpectedPosters are the posters after loading the main fixture
// (one cycle), ordered by native ID.
var JSONLExpectedPosters = []JSONLPosterExpectation{
	{ID: JSONLBotOne, CurrentName: JSONLBotOneName, Names: []string{JSONLBotOneName}, IsBot: JSONLBool(true)},
	{ID: JSONLBotTwo, CurrentName: JSONLBotTwoName, Names: []string{JSONLBotTwoName}, IsBot: JSONLBool(true)},
	{ID: JSONLHuman, CurrentName: JSONLHumanName, Names: []string{JSONLHumanName, JSONLHumanAltName}, IsBot: JSONLBool(false)},
	{ID: JSONLGoneBot, CurrentName: JSONLGoneBotName, Names: []string{JSONLGoneBotName}, IsBot: JSONLBool(true), Gone: JSONLBool(true)},
	{ID: JSONLUnknownFlagPoster, CurrentName: JSONLUnknownFlagName, Names: []string{JSONLUnknownFlagName}},
	{ID: JSONLAuthorOnlyPoster, Names: []string{JSONLAuthorOnlyNameSeen}},
}

// JSONLConversationExpectation is one conversation as recall should
// hold it.
type JSONLConversationExpectation struct {
	ID      string
	Name    string
	Kind    ingest.ConversationKind
	Members []string
	Token   string
}

// JSONLExpectedConversations are the main fixture's conversations, in
// declaration order, all included.
var JSONLExpectedConversations = []JSONLConversationExpectation{
	{ID: JSONLChannelOne, Name: JSONLChannelOneName, Kind: ingest.ConversationPublicChannel, Members: JSONLChannelOneMembers, Token: JSONLTokenChannelOne},
	{ID: JSONLChannelTwo, Name: JSONLChannelTwoName, Kind: ingest.ConversationPrivateChannel, Members: JSONLChannelTwoMembers, Token: JSONLTokenChannelTwo},
	{ID: JSONLDM, Kind: ingest.ConversationDM, Members: JSONLDMMembers, Token: JSONLTokenDM},
	{ID: JSONLNoBotConversation, Kind: ingest.ConversationGroupDM, Members: JSONLNoBotMembers, Token: JSONLTokenNoBot},
}

// JSONLItemExpectation is one message item as recall should hold it
// after loading the main fixture.
type JSONLItemExpectation struct {
	Conversation string
	ID           string
	Author       string
	// AuthorName is the author name at ingest: the record's
	// author_name, or the author's current name from the poster
	// records before it.
	AuthorName string
	// Text is the raw text the item was created with; the edited
	// message's final text is JSONLTextEditedFinal.
	Text       string
	ThreadRoot string
	Mentions   []string
	Timestamp  time.Time
}

// JSONLExpectedItems are the main fixture's messages, in file order.
// JSONLMsgDeleted is among them: the delete record enqueues its
// deletion, which propagation carries out.
var JSONLExpectedItems = []JSONLItemExpectation{
	{Conversation: JSONLChannelOne, ID: JSONLMsgBotOneNoName, Author: JSONLBotOne, AuthorName: JSONLBotOneName, Text: JSONLTextBotOneNoName, Timestamp: JSONLMessageTime(1)},
	{Conversation: JSONLChannelOne, ID: JSONLMsgHumanMention, Author: JSONLHuman, AuthorName: JSONLHumanAltName, Text: JSONLTextHumanMention, Mentions: []string{JSONLBotOne}, Timestamp: JSONLMessageTime(2)},
	{Conversation: JSONLChannelOne, ID: JSONLMsgAuthorOnly, Author: JSONLAuthorOnlyPoster, AuthorName: JSONLAuthorOnlyNameSeen, Text: JSONLTextAuthorOnly, Timestamp: JSONLMessageTime(3)},
	{Conversation: JSONLChannelOne, ID: JSONLMsgEdited, Author: JSONLGoneBot, AuthorName: JSONLGoneBotName, Text: JSONLTextEdited, Timestamp: JSONLMessageTime(4)},
	{Conversation: JSONLChannelOne, ID: JSONLMsgDeleted, Author: JSONLUnknownFlagPoster, AuthorName: JSONLUnknownFlagName, Text: JSONLTextDeleted, Timestamp: JSONLMessageTime(5)},
	{Conversation: JSONLChannelOne, ID: JSONLMsgLateRoot, Author: JSONLHuman, AuthorName: JSONLHumanName, Text: JSONLTextLateRoot, Timestamp: JSONLMessageTime(6)},
	{Conversation: JSONLChannelTwo, ID: JSONLMsgThreadRoot, Author: JSONLBotTwo, AuthorName: JSONLBotTwoName, Text: JSONLTextThreadRoot, Timestamp: JSONLMessageTime(7)},
	{Conversation: JSONLChannelTwo, ID: JSONLMsgThreadReply, Author: JSONLHuman, AuthorName: JSONLHumanName, Text: JSONLTextThreadReply, ThreadRoot: JSONLMsgThreadRoot, Timestamp: JSONLMessageTime(8)},
	{Conversation: JSONLDM, ID: JSONLMsgDMQuestion, Author: JSONLHuman, AuthorName: JSONLHumanName, Text: JSONLTextDMQuestion, Timestamp: JSONLMessageTime(9)},
	{Conversation: JSONLDM, ID: JSONLMsgDMAnswer, Author: JSONLBotOne, AuthorName: JSONLBotOneName, Text: JSONLTextDMAnswer, Timestamp: JSONLMessageTime(10)},
	{Conversation: JSONLNoBotConversation, ID: JSONLMsgNoBotFirst, Author: JSONLHuman, AuthorName: JSONLHumanName, Text: JSONLTextNoBotFirst, Timestamp: JSONLMessageTime(11)},
	{Conversation: JSONLNoBotConversation, ID: JSONLMsgNoBotSecond, Author: JSONLUnknownFlagPoster, AuthorName: JSONLUnknownFlagName, Text: JSONLTextNoBotSecond, Timestamp: JSONLMessageTime(12)},
}

// JSONLExternalID composes a JSONL item's external ID
// `<conversation-id>:<message-id>` (SR-1.3).
func JSONLExternalID(conversationID, messageID string) string {
	return conversationID + ":" + messageID
}

// ---------------------------------------------------------------------
// Append scripts
// ---------------------------------------------------------------------

// JSONLScript is a named run of records to append to a fixture copy
// between cycles (JSONLHarness.AppendScript).
type JSONLScript struct {
	Name    string
	Records []JSONLRecord
}

// Append scripts. Each composes with every other in any order: they
// touch different posters and conversations.
var (
	// JSONLScriptRenameAway renames bot one A->B (JSONLBotOneName to
	// JSONLBotOneRenamed). Restates the name only.
	JSONLScriptRenameAway = JSONLScript{Name: "rename-away", Records: []JSONLRecord{
		{Kind: jsonl.KindPoster, ID: JSONLBotOne, Name: JSONLBotOneRenamed},
	}}
	// JSONLScriptRenameBack renames bot one B->A.
	JSONLScriptRenameBack = JSONLScript{Name: "rename-back", Records: []JSONLRecord{
		{Kind: jsonl.KindPoster, ID: JSONLBotOne, Name: JSONLBotOneName},
	}}
	// JSONLScriptRename is A->B->A in one append: both records are
	// read, and reported in order, in one cycle.
	JSONLScriptRename = JSONLScript{Name: "rename", Records: append(
		append([]JSONLRecord(nil), JSONLScriptRenameAway.Records...),
		JSONLScriptRenameBack.Records...)}
	// JSONLScriptJoin: bot one joins channel two
	// (JSONLChannelTwoMembersAfterJoin).
	JSONLScriptJoin = JSONLScript{Name: "join", Records: []JSONLRecord{
		{Kind: jsonl.KindConversation, ID: JSONLChannelTwo, Members: JSONLChannelTwoMembersAfterJoin},
	}}
	// JSONLScriptLeave: bot one leaves channel one
	// (JSONLChannelOneMembersAfterLeave).
	JSONLScriptLeave = JSONLScript{Name: "leave", Records: []JSONLRecord{
		{Kind: jsonl.KindConversation, ID: JSONLChannelOne, Members: JSONLChannelOneMembersAfterLeave},
	}}
	// JSONLScriptGoingGone: bot two is reported gone. Restates the gone
	// flag only; its name and bot flag keep their values.
	JSONLScriptGoingGone = JSONLScript{Name: "going-gone", Records: []JSONLRecord{
		{Kind: jsonl.KindPoster, ID: JSONLBotTwo, Gone: JSONLBool(true)},
	}}
	// JSONLScriptLateRootReply is the first reply to JSONLMsgLateRoot,
	// by the unknown-flag poster, so the root can be stored and chunked
	// before its first reply arrives.
	JSONLScriptLateRootReply = JSONLScript{Name: "late-root-reply", Records: []JSONLRecord{
		func() JSONLRecord {
			r := jsonlMessage(JSONLChannelOne, JSONLMsgLateRootReply, JSONLUnknownFlagPoster, 13, JSONLTextLateRootReply)
			r.ThreadRoot = JSONLMsgLateRoot
			return r
		}(),
	}}
)

// AllJSONLScripts lists every append script.
var AllJSONLScripts = []JSONLScript{
	JSONLScriptRenameAway,
	JSONLScriptRenameBack,
	JSONLScriptRename,
	JSONLScriptJoin,
	JSONLScriptLeave,
	JSONLScriptGoingGone,
	JSONLScriptLateRootReply,
}

// ---------------------------------------------------------------------
// Failure fixtures
// ---------------------------------------------------------------------

// JSONLMalformedField is the unknown field on the malformed-line
// fixture's bad line.
const JSONLMalformedField = "colour"

// Line numbers (1-based, physical) of the failure fixtures' bad lines.
// The drift check proves each against the parser.
const (
	// JSONLMalformedLineNumber is the bad line of the malformed-line
	// fixture: an unknown field on a message.
	JSONLMalformedLineNumber = 8
	// JSONLUnknownVersionLineNumber is the header of the
	// unknown-version fixture.
	JSONLUnknownVersionLineNumber = 1
	// JSONLUnknownVersion is that header's version.
	JSONLUnknownVersion = 2
	// JSONLColonConversationLineNumber is the conversation record whose
	// ID contains ':'.
	JSONLColonConversationLineNumber = 2
	// JSONLColonMessageLineNumber is the message record whose ID
	// contains ':'.
	JSONLColonMessageLineNumber = 4
)

// Malformed-line fixture: membership before the bad line (the human
// leaves channel one on line 7), and records after it that must not
// apply.
var (
	// JSONLMalformedMembersBefore are channel one's members on line 4.
	JSONLMalformedMembersBefore = []string{JSONLBotOne, JSONLHuman}
	// JSONLMalformedMembersAtFailure are channel one's members once the
	// records before the bad line are applied (line 7).
	JSONLMalformedMembersAtFailure = []string{JSONLBotOne}
	// JSONLMalformedMembersAfter are channel one's members restated
	// after the bad line (line 11), applied once the file is fixed.
	JSONLMalformedMembersAfter = []string{JSONLBotOne, JSONLHuman, JSONLBotTwo}
)

func jsonlMalformedLineRecords(bad JSONLRecord) []JSONLRecord {
	return []JSONLRecord{
		jsonlPosterBotOne, // 2
		jsonlPosterHuman,  // 3
		jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLMalformedMembersBefore), // 4
		jsonlMessage(JSONLChannelOne, JSONLMsgMalformedBefore, JSONLBotOne, 31, JSONLTextFailure),                              // 5
		{}, // 6
		{Kind: jsonl.KindConversation, ID: JSONLChannelOne, Members: JSONLMalformedMembersAtFailure}, // 7
		bad, // 8
		jsonlMessage(JSONLChannelOne, JSONLMsgMalformedAfter, JSONLHuman, 33, JSONLTextFailure),                            // 9
		jsonlConversation(JSONLChannelTwo, JSONLChannelTwoName, ingest.ConversationPrivateChannel, JSONLChannelTwoMembers), // 10
		{Kind: jsonl.KindConversation, ID: JSONLChannelOne, Members: JSONLMalformedMembersAfter},                           // 11
		jsonlPosterBotTwo, // 12
	}
}

var jsonlMalformedGood = jsonlMessage(JSONLChannelOne, JSONLMsgMalformedBad, JSONLBotOne, 32, JSONLTextFailure)

func jsonlMalformedBad() JSONLRecord {
	r := jsonlMalformedGood
	r.Extra = map[string]any{JSONLMalformedField: "teal"}
	return r
}

// Shrink-and-rewrite pair and the not-shorter replacement.
var (
	// JSONLShrinkBeforeMembers are channel one's members in
	// shrink-before.
	JSONLShrinkBeforeMembers = []string{JSONLBotOne, JSONLHuman}
	// JSONLShrinkAfterMembers are channel one's members in shrink-after.
	JSONLShrinkAfterMembers = []string{JSONLBotOne}
	// JSONLReplaceLongerMembers are channel one's members in
	// replace-longer: bot two in place of the human, an ID of the same
	// byte length, so every line boundary of shrink-before is kept and
	// only the content fingerprint tells the in-place rewrite from an
	// append. A connector that read on from the old end would keep
	// JSONLShrinkBeforeMembers.
	JSONLReplaceLongerMembers = []string{JSONLBotOne, JSONLBotTwo}
)

// ---------------------------------------------------------------------
// Fixture registry
// ---------------------------------------------------------------------

// JSONLFixtureName names a JSONL fixture: an embedded file under
// testdata/jsonl/, or JSONLFixtureTestingesterCorpus.
type JSONLFixtureName string

// The JSONL fixtures.
const (
	// JSONLFixtureMain is the main fixture (SR-18.4).
	JSONLFixtureMain JSONLFixtureName = "main.jsonl"
	// JSONLFixtureMalformedLine has a malformed record at
	// JSONLMalformedLineNumber, with valid records before and after.
	JSONLFixtureMalformedLine JSONLFixtureName = "malformed_line.jsonl"
	// JSONLFixtureMalformedLineFixed is the malformed-line fixture with
	// the bad line fixed; every other line is byte-identical.
	JSONLFixtureMalformedLineFixed JSONLFixtureName = "malformed_line_fixed.jsonl"
	// JSONLFixtureUnknownVersion has a version JSONLUnknownVersion
	// header, then valid version 1 records.
	JSONLFixtureUnknownVersion JSONLFixtureName = "unknown_version.jsonl"
	// JSONLFixtureShrinkBefore and JSONLFixtureShrinkAfter are the
	// shrink-and-rewrite pair: after is shorter, keeps
	// JSONLMsgShrinkKept, drops two messages and adds JSONLMsgShrinkNew.
	JSONLFixtureShrinkBefore JSONLFixtureName = "shrink_before.jsonl"
	JSONLFixtureShrinkAfter  JSONLFixtureName = "shrink_after.jsonl"
	// JSONLFixtureReplaceLonger replaces shrink-before with a file that
	// is longer and differs from its first record on: a replacement
	// that is not a shrink. Its lines up to shrink-before's end have
	// shrink-before's byte lengths, but its two poster records are
	// swapped and channel one's members are JSONLReplaceLongerMembers;
	// the records after shrink-before's end add JSONLMsgReplaceNew1 and
	// JSONLMsgReplaceNew2.
	JSONLFixtureReplaceLonger JSONLFixtureName = "replace_longer.jsonl"
	// JSONLFixtureColonConversation declares a conversation whose ID
	// contains ':' (line JSONLColonConversationLineNumber).
	JSONLFixtureColonConversation JSONLFixtureName = "colon_conversation.jsonl"
	// JSONLFixtureColonMessage has a message whose ID contains ':'
	// (line JSONLColonMessageLineNumber), with valid records before and
	// after.
	JSONLFixtureColonMessage JSONLFixtureName = "colon_message.jsonl"
	// JSONLFixtureTestingesterCorpus is not a JSONL fixture: it is the
	// first testingester seed-corpus file, which the connector refuses
	// as an unknown format.
	JSONLFixtureTestingesterCorpus JSONLFixtureName = "testingester-corpus"
)

// JSONLFixtureSpec is what an embedded fixture file must hold: the
// drift check renders it and compares it with the file, line by line.
type JSONLFixtureSpec struct {
	Name JSONLFixtureName
	// LeadingBlankLines are blank lines before the header.
	LeadingBlankLines int
	// Version is the header's version.
	Version int
	// Records follow the header, in file order; the zero record is a
	// blank line.
	Records []JSONLRecord
	// FailLine and FailReason are the first malformed line and its
	// jsonl.Reason*, or 0 and "" for a fixture the parser accepts.
	FailLine   int
	FailReason string
}

// Render renders the spec as file bytes.
func (s JSONLFixtureSpec) Render() []byte {
	var b []byte
	for i := 0; i < s.LeadingBlankLines; i++ {
		b = append(b, '\n')
	}
	b = append(b, JSONLHeaderLine(s.Version)...)
	b = append(b, '\n')
	return append(b, RenderJSONLRecords(s.Records...)...)
}

// Messages returns the spec's message records, in file order.
func (s JSONLFixtureSpec) Messages() []JSONLRecord {
	var out []JSONLRecord
	for _, r := range s.Records {
		if r.Kind == jsonl.KindMessage {
			out = append(out, r)
		}
	}
	return out
}

// JSONLFixtureSpecs are every embedded JSONL fixture. The drift check
// requires exactly these files under testdata/jsonl/ (README files
// excepted) and each file to match its spec.
var JSONLFixtureSpecs = []JSONLFixtureSpec{
	{Name: JSONLFixtureMain, Version: jsonl.FormatVersion, Records: JSONLMainRecords},
	{
		Name: JSONLFixtureMalformedLine, Version: jsonl.FormatVersion,
		Records:  jsonlMalformedLineRecords(jsonlMalformedBad()),
		FailLine: JSONLMalformedLineNumber, FailReason: jsonl.ReasonUnknownField,
	},
	{Name: JSONLFixtureMalformedLineFixed, Version: jsonl.FormatVersion, Records: jsonlMalformedLineRecords(jsonlMalformedGood)},
	{
		Name: JSONLFixtureUnknownVersion, Version: JSONLUnknownVersion,
		Records: []JSONLRecord{
			jsonlPosterBotOne,
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkBeforeMembers),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkKept, JSONLBotOne, 41, JSONLTextFailure),
		},
		FailLine: JSONLUnknownVersionLineNumber, FailReason: jsonl.ReasonUnsupportedVersion,
	},
	{
		Name: JSONLFixtureShrinkBefore, Version: jsonl.FormatVersion,
		Records: []JSONLRecord{
			jsonlPosterBotOne,
			jsonlPosterHuman,
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkBeforeMembers),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkKept, JSONLBotOne, 41, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkDropped1, JSONLHuman, 42, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkDropped2, JSONLBotOne, 43, JSONLTextFailure),
		},
	},
	{
		Name: JSONLFixtureShrinkAfter, Version: jsonl.FormatVersion,
		Records: []JSONLRecord{
			jsonlPosterBotOne,
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkAfterMembers),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkKept, JSONLBotOne, 41, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkNew, JSONLBotOne, 44, JSONLTextFailure),
		},
	},
	{
		Name: JSONLFixtureReplaceLonger, Version: jsonl.FormatVersion,
		Records: []JSONLRecord{
			jsonlPosterHuman,
			jsonlPosterBotOne,
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLReplaceLongerMembers),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkKept, JSONLBotOne, 41, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkDropped1, JSONLHuman, 42, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgShrinkDropped2, JSONLBotOne, 43, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgReplaceNew1, JSONLHuman, 45, JSONLTextFailure),
			jsonlMessage(JSONLChannelOne, JSONLMsgReplaceNew2, JSONLBotOne, 46, JSONLTextFailure),
		},
	},
	{
		Name: JSONLFixtureColonConversation, Version: jsonl.FormatVersion,
		Records: []JSONLRecord{
			jsonlConversation(JSONLColonConversationID, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkBeforeMembers), // 2
			jsonlPosterBotOne, // 3
		},
		FailLine: JSONLColonConversationLineNumber, FailReason: jsonl.ReasonColonInID,
	},
	{
		Name: JSONLFixtureColonMessage, Version: jsonl.FormatVersion,
		Records: []JSONLRecord{
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkAfterMembers), // 2
			jsonlMessage(JSONLChannelOne, JSONLMsgColonValidBefore, JSONLBotOne, 50, JSONLTextFailure),                         // 3
			jsonlMessage(JSONLChannelOne, JSONLColonMessageID, JSONLBotOne, 52, JSONLTextFailure),                              // 4
			jsonlMessage(JSONLChannelOne, JSONLMsgColonValidAfter, JSONLBotOne, 51, JSONLTextFailure),                          // 5
		},
		FailLine: JSONLColonMessageLineNumber, FailReason: jsonl.ReasonColonInID,
	},
}

// JSONLFixture returns the spec of an embedded fixture. It panics for
// an unknown name (a programming error: names are constants).
func JSONLFixture(name JSONLFixtureName) JSONLFixtureSpec {
	for _, s := range JSONLFixtureSpecs {
		if s.Name == name {
			return s
		}
	}
	panic("testkit: unknown JSONL fixture " + string(name))
}

// ---------------------------------------------------------------------
// Malformed-record cases (SR-6.2), rendered from constants
// ---------------------------------------------------------------------

// JSONLMalformedCase is one whole file the parser refuses: Data, the
// expected 1-based Line (0 for a file with no header) and the
// jsonl.Reason* detail.
type JSONLMalformedCase struct {
	Name   string
	Data   []byte
	Line   int
	Reason string
}

// jsonlCaseLine is the line of the bad record in a case built by
// jsonlCase: header, poster, conversation, then the bad record.
const jsonlCaseLine = 4

// jsonlCase renders header, a poster, channel one's declaration, bad,
// then a valid message.
func jsonlCase(name, reason string, bad JSONLRecord) JSONLMalformedCase {
	return JSONLMalformedCase{
		Name: name,
		Data: RenderJSONLFile(
			jsonlPosterBotOne,
			jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkAfterMembers),
			bad,
			jsonlMessage(JSONLChannelOne, JSONLMsgCaseBase, JSONLBotOne, 60, JSONLTextFailure),
		),
		Line:   jsonlCaseLine,
		Reason: reason,
	}
}

// JSONLMalformedCases returns one case per SR-6.2 rule a record can
// break, including ':' in every conversation-ID and message-ID field of
// every record kind, and the header cases.
func JSONLMalformedCases() []JSONLMalformedCase {
	msg := func() JSONLRecord {
		return jsonlMessage(JSONLChannelOne, JSONLMsgCaseBase, JSONLBotOne, 60, JSONLTextFailure)
	}
	with := func(r JSONLRecord, f func(*JSONLRecord)) JSONLRecord { f(&r); return r }
	edit := JSONLRecord{Kind: jsonl.KindEdit, Conversation: JSONLChannelOne, ID: JSONLMsgCaseBase, Text: JSONLTextFailure}
	del := JSONLRecord{Kind: jsonl.KindDelete, Conversation: JSONLChannelOne, ID: JSONLMsgCaseBase}
	colon := JSONLColonMessageID
	colonConv := JSONLColonConversationID

	cases := []JSONLMalformedCase{
		jsonlCase("unknown field on a message", jsonl.ReasonUnknownField, with(msg(), func(r *JSONLRecord) { r.Extra = map[string]any{JSONLMalformedField: "teal"} })),
		jsonlCase("unknown field on a poster", jsonl.ReasonUnknownField, with(jsonlPosterBotTwo, func(r *JSONLRecord) { r.Extra = map[string]any{JSONLMalformedField: "teal"} })),
		jsonlCase("unknown field on a conversation", jsonl.ReasonUnknownField, with(jsonlConversation(JSONLChannelOne, "", "", JSONLShrinkAfterMembers), func(r *JSONLRecord) { r.Extra = map[string]any{JSONLMalformedField: "teal"} })),
		jsonlCase("unknown field on an edit", jsonl.ReasonUnknownField, with(edit, func(r *JSONLRecord) { r.Extra = map[string]any{JSONLMalformedField: "teal"} })),
		jsonlCase("unknown field on a delete", jsonl.ReasonUnknownField, with(del, func(r *JSONLRecord) { r.Extra = map[string]any{JSONLMalformedField: "teal"} })),
		jsonlCase("unknown kind", jsonl.ReasonUnknownKind, JSONLRecord{Kind: "reaction", ID: JSONLMsgCaseBase}),
		jsonlCase("second header", jsonl.ReasonUnknownKind, JSONLRecord{Kind: jsonl.KindHeader, Extra: map[string]any{"format": jsonl.FormatName, "version": jsonl.FormatVersion}}),
		jsonlCase("missing kind", jsonl.ReasonMissingField, with(msg(), func(r *JSONLRecord) { r.Omit = []string{"kind"} })),
		jsonlCase("missing conversation_kind on a first record", jsonl.ReasonMissingConversationKind, jsonlConversation(JSONLChannelTwo, JSONLChannelTwoName, "", JSONLChannelTwoMembers)),
		jsonlCase("unknown conversation_kind", jsonl.ReasonUnknownConversationKind, jsonlConversation(JSONLChannelTwo, JSONLChannelTwoName, "channel", JSONLChannelTwoMembers)),
		jsonlCase("message in an undeclared conversation", jsonl.ReasonUndeclaredConversation, with(msg(), func(r *JSONLRecord) { r.Conversation = JSONLChannelTwo })),
		jsonlCase("edit in an undeclared conversation", jsonl.ReasonUndeclaredConversation, with(edit, func(r *JSONLRecord) { r.Conversation = JSONLChannelTwo })),
		jsonlCase("delete in an undeclared conversation", jsonl.ReasonUndeclaredConversation, with(del, func(r *JSONLRecord) { r.Conversation = JSONLChannelTwo })),
		jsonlCase("colon in a conversation record's id", jsonl.ReasonColonInID, jsonlConversation(colonConv, "", ingest.ConversationPublicChannel, JSONLShrinkAfterMembers)),
		jsonlCase("colon in a message's conversation", jsonl.ReasonColonInID, with(msg(), func(r *JSONLRecord) { r.Conversation = colonConv })),
		jsonlCase("colon in a message's id", jsonl.ReasonColonInID, with(msg(), func(r *JSONLRecord) { r.ID = colon })),
		jsonlCase("colon in a message's thread_root", jsonl.ReasonColonInID, with(msg(), func(r *JSONLRecord) { r.ThreadRoot = colon })),
		jsonlCase("colon in an edit's conversation", jsonl.ReasonColonInID, with(edit, func(r *JSONLRecord) { r.Conversation = colonConv })),
		jsonlCase("colon in an edit's id", jsonl.ReasonColonInID, with(edit, func(r *JSONLRecord) { r.ID = colon })),
		jsonlCase("colon in a delete's conversation", jsonl.ReasonColonInID, with(del, func(r *JSONLRecord) { r.Conversation = colonConv })),
		jsonlCase("colon in a delete's id", jsonl.ReasonColonInID, with(del, func(r *JSONLRecord) { r.ID = colon })),
		jsonlCase("message without ts", jsonl.ReasonMissingField, with(msg(), func(r *JSONLRecord) { r.Omit = []string{"ts"} })),
		jsonlCase("message without text", jsonl.ReasonMissingField, with(msg(), func(r *JSONLRecord) { r.Omit = []string{"text"} })),
		jsonlCase("message without author", jsonl.ReasonMissingField, with(msg(), func(r *JSONLRecord) { r.Omit = []string{"author"} })),
		jsonlCase("conversation without members", jsonl.ReasonMissingField, with(jsonlConversation(JSONLChannelOne, "", "", nil), func(r *JSONLRecord) { r.Omit = []string{"members"} })),
		jsonlCase("poster without id", jsonl.ReasonMissingField, with(jsonlPosterBotTwo, func(r *JSONLRecord) { r.Omit = []string{"id"} })),
		jsonlCase("ts not RFC 3339", jsonl.ReasonInvalidTimestamp, with(msg(), func(r *JSONLRecord) { r.Extra = map[string]any{"ts": "yesterday"} })),
		jsonlCase("is_bot not a boolean", jsonl.ReasonInvalidValue, with(jsonlPosterBotTwo, func(r *JSONLRecord) { r.Extra = map[string]any{"is_bot": "yes"} })),
		jsonlCase("author with whitespace", jsonl.ReasonInvalidID, with(msg(), func(r *JSONLRecord) { r.Author = JSONLBotOne + " x" })),
		jsonlCase("empty message id", jsonl.ReasonInvalidID, with(msg(), func(r *JSONLRecord) { r.ID = "" })),
	}
	prelude := string(RenderJSONLFile(
		jsonlPosterBotOne,
		jsonlConversation(JSONLChannelOne, JSONLChannelOneName, ingest.ConversationPublicChannel, JSONLShrinkAfterMembers),
	))
	cases = append(cases,
		JSONLMalformedCase{Name: "not a JSON object", Data: []byte(prelude + "[1,2]\n"), Line: jsonlCaseLine, Reason: jsonl.ReasonNotJSONObject},
		JSONLMalformedCase{Name: "not JSON", Data: []byte(prelude + "kind=message\n"), Line: jsonlCaseLine, Reason: jsonl.ReasonNotJSONObject},
		JSONLMalformedCase{Name: "invalid UTF-8", Data: []byte(prelude + "{\"kind\":\"poster\",\"id\":\"" + JSONLBotTwo + "\",\"name\":\"\xff\"}\n"), Line: jsonlCaseLine, Reason: jsonl.ReasonInvalidUTF8},
		JSONLMalformedCase{Name: "unknown version", Data: JSONLFixtureSpec{Version: JSONLUnknownVersion, Records: []JSONLRecord{jsonlPosterBotOne}}.Render(), Line: 1, Reason: jsonl.ReasonUnsupportedVersion},
		JSONLMalformedCase{Name: "header after blank lines with an unknown version", Data: JSONLFixtureSpec{LeadingBlankLines: 2, Version: JSONLUnknownVersion}.Render(), Line: 3, Reason: jsonl.ReasonUnsupportedVersion},
		JSONLMalformedCase{Name: "first line is a record, not the header", Data: RenderJSONLRecords(jsonlPosterBotOne), Line: 1, Reason: jsonl.ReasonUnknownFormat},
		JSONLMalformedCase{Name: "header of another format", Data: []byte(renderJSONLObject([]jsonlField{{"kind", string(jsonl.KindHeader)}, {"format", "other"}, {"version", jsonl.FormatVersion}}) + "\n"), Line: 1, Reason: jsonl.ReasonUnknownFormat},
		JSONLMalformedCase{Name: "empty file", Data: nil, Line: 0, Reason: jsonl.ReasonMissingHeader},
		JSONLMalformedCase{Name: "blank lines only", Data: []byte("\n\n"), Line: 0, Reason: jsonl.ReasonMissingHeader},
	)
	return cases
}

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllJSONLIDLiterals enumerates the distinctive JSONL fixture IDs for
// the SR-10.1 deny-set: every poster and conversation ID and the
// message-ID prefix. The instance name is generic and not listed.
var AllJSONLIDLiterals = []string{
	JSONLBotOne,
	JSONLBotTwo,
	JSONLHuman,
	JSONLGoneBot,
	JSONLUnknownFlagPoster,
	JSONLAuthorOnlyPoster,
	JSONLChannelOne,
	JSONLChannelTwo,
	JSONLDM,
	JSONLNoBotConversation,
	JSONLColonConversationID,
	jsonlMessagePrefix,
}

// AllJSONLTextLiterals enumerates the distinctive JSONL fixture names
// and tokens for the deny-set: the shared name stem in both cases
// (poster and conversation names) and the conversation tokens, which
// every message text contains.
var AllJSONLTextLiterals = []string{
	"Corvantine",
	"corvantine",
	JSONLTokenChannelOne,
	JSONLTokenChannelTwo,
	JSONLTokenDM,
	JSONLTokenNoBot,
}
