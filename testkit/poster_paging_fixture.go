package testkit

// The poster-paging fixture (SR-8.2, SR-8.4, SR-8.5, SR-18.2): the
// JSONL records, expected records and bytewise orders, append scripts
// and bulk set that the poster record, poster list and poster get
// tests share, in-process (core) and through a real serve (CLI, MCP,
// parity, cursor binding, bridge, open records). Constants only: no
// loader lives here. Every ID is a host-neutral placeholder (REQ-0).
//
// # Deployment
//
// Two connector instances, PosterPagingInstanceWork (`work`) and
// PosterPagingInstanceHome (`home`), the two enabled instances of
// Epic 10's ConnectorsMulti. Each instance's source file holds
// RenderJSONLFile(PosterPagingWorkRecords...) or
// RenderJSONLFile(PosterPagingHomeRecords...):
//
//   - in-process, Load each instance with Options.JSONL (NoFile,
//     Instance, one shared StateDir and Clock), then RewriteSource and
//     Cycle;
//   - through serve, WriteJSONLSource each rendering and pass the
//     paths to ConnectorsMulti.
//
// # Poster roles
//
// IDs are chosen so the bytewise order (the only poster-list sort)
// differs from the case-insensitive one: the lowercase natives
// (u0example32, u0example36, u0example42) sort after every uppercase
// native of their instance bytewise, but between them case-insensitively
// (PosterPagingAllIDs against PosterPagingCaseInsensitiveIDs). Every
// home ID sorts before every work ID.
//
//   - bot flag true, false and unknown, and gone true, false and
//     unknown, each on several posters;
//   - posters with a current name, one with accrued names but no
//     current name (an author name only), and one with no name at all
//     (mentioned only);
//   - multi-name histories, all observed within one second of the
//     test clock: work:U0EXAMPLE01 (ContractPosterID) is observed as
//     A (its poster record), then B, A and a third name (the
//     author_name of three of its messages, in file order), so A's
//     first and last observations bracket B's; home:U0EXAMPLE01 is
//     observed under its current name, then another author_name.
//     The first read of a source is a rebuild that reports each
//     poster's final state once, so a history of current names
//     (renames) only comes from appends: the mid-chain scripts;
//   - messages in four conversations (two channels and a DM under
//     work, a channel under home), while some posters post nothing and
//     belong to no conversation, for the open-records checks.
//
// Every name shares the stem "Quillmere", registered in the SR-10.1
// deny-set with the IDs and the conversation tokens
// (AllPosterPagingIDLiterals, AllPosterPagingTextLiterals).

import (
	"fmt"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
)

// Instances.
const (
	// PosterPagingInstanceWork is the primary instance.
	PosterPagingInstanceWork = ConnectorsInstanceWork
	// PosterPagingInstanceHome is the second instance; every one of its
	// poster IDs sorts before every work poster ID.
	PosterPagingInstanceHome = ConnectorsInstanceHome
)

// Poster native IDs of the work instance.
const (
	// PosterPagingWorkMultiNative is ContractPosterNative: a human (bot
	// false, gone false) observed as A->B->A within one second, then
	// under a third name.
	PosterPagingWorkMultiNative = ContractPosterNative
	// PosterPagingWorkBotNative is a bot whose gone flag is unknown.
	PosterPagingWorkBotNative = "U0EXAMPLE31"
	// PosterPagingWorkGoneLowerNative has an unknown bot flag and is
	// gone; lowercase.
	PosterPagingWorkGoneLowerNative = "u0example32"
	// PosterPagingWorkGoneHumanNative is a human who is gone.
	PosterPagingWorkGoneHumanNative = "U0EXAMPLE33"
	// PosterPagingWorkActiveBotNative is a bot that is not gone.
	PosterPagingWorkActiveBotNative = "U0EXAMPLE34"
	// PosterPagingWorkAuthorOnlyNative has no poster record: only an
	// author name, so names but no current name, and unknown flags.
	PosterPagingWorkAuthorOnlyNative = "U0EXAMPLE35"
	// PosterPagingWorkMentionOnlyNative is only ever mentioned: no
	// name at all and unknown flags; lowercase.
	PosterPagingWorkMentionOnlyNative = "u0example36"
)

// Poster native IDs of the home instance.
const (
	// PosterPagingHomeMultiNative is ContractPosterNative again: the
	// same native ID as work's, a bot that is not gone, with two names.
	PosterPagingHomeMultiNative = ContractPosterNative
	// PosterPagingHomeGoneBotNative is a bot that is gone.
	PosterPagingHomeGoneBotNative = "U0EXAMPLE41"
	// PosterPagingHomeHumanNative is a human who is not gone.
	PosterPagingHomeHumanNative = "U0EXAMPLE43"
	// PosterPagingHomeUnknownBotNative has an unknown bot flag and is
	// not gone.
	PosterPagingHomeUnknownBotNative = "U0EXAMPLE45"
	// PosterPagingHomeBotLowerNative is a bot whose gone flag is
	// unknown; lowercase.
	PosterPagingHomeBotLowerNative = "u0example42"
)

// Poster IDs `<instance>:<native-id>`.
const (
	PosterPagingWorkMultiID       = PosterPagingInstanceWork + ":" + PosterPagingWorkMultiNative
	PosterPagingWorkBotID         = PosterPagingInstanceWork + ":" + PosterPagingWorkBotNative
	PosterPagingWorkGoneLowerID   = PosterPagingInstanceWork + ":" + PosterPagingWorkGoneLowerNative
	PosterPagingWorkGoneHumanID   = PosterPagingInstanceWork + ":" + PosterPagingWorkGoneHumanNative
	PosterPagingWorkActiveBotID   = PosterPagingInstanceWork + ":" + PosterPagingWorkActiveBotNative
	PosterPagingWorkAuthorOnlyID  = PosterPagingInstanceWork + ":" + PosterPagingWorkAuthorOnlyNative
	PosterPagingWorkMentionOnlyID = PosterPagingInstanceWork + ":" + PosterPagingWorkMentionOnlyNative

	PosterPagingHomeMultiID      = PosterPagingInstanceHome + ":" + PosterPagingHomeMultiNative
	PosterPagingHomeGoneBotID    = PosterPagingInstanceHome + ":" + PosterPagingHomeGoneBotNative
	PosterPagingHomeHumanID      = PosterPagingInstanceHome + ":" + PosterPagingHomeHumanNative
	PosterPagingHomeUnknownBotID = PosterPagingInstanceHome + ":" + PosterPagingHomeUnknownBotNative
	PosterPagingHomeBotLowerID   = PosterPagingInstanceHome + ":" + PosterPagingHomeBotLowerNative
)

// PosterPagingAbsentNative and PosterPagingAbsentID name no poster, in
// the base fixture or after any script: a well-formed unknown ID.
const (
	PosterPagingAbsentNative = "U0EXAMPLE38"
	PosterPagingAbsentID     = PosterPagingInstanceWork + ":" + PosterPagingAbsentNative
)

// Poster names. Each is already in compare form, so it is stored as
// written.
const (
	// PosterPagingWorkMultiNameA is work:U0EXAMPLE01's A in A->B->A:
	// its poster record's name, so its current name.
	PosterPagingWorkMultiNameA = "Quillmere Ash"
	// PosterPagingWorkMultiNameB is B in A->B->A, a message's
	// author_name: it accrues, never current.
	PosterPagingWorkMultiNameB = "Quillmere Birch"
	// PosterPagingWorkMultiAuthorName is the author_name of
	// work:U0EXAMPLE01's last message, its third name.
	PosterPagingWorkMultiAuthorName = "Quillmere A."
	PosterPagingWorkBotName         = "Quillmere Cedar"
	PosterPagingWorkGoneLowerName   = "Quillmere Dune"
	PosterPagingWorkGoneHumanName   = "Quillmere Elm"
	PosterPagingWorkActiveBotName   = "Quillmere Fern"
	// PosterPagingWorkAuthorOnlyName is the author-only poster's only
	// name.
	PosterPagingWorkAuthorOnlyName = "Quillmere Guest"
	// PosterPagingHomeMultiName is home:U0EXAMPLE01's current name;
	// PosterPagingHomeMultiAuthorName, a message's author_name, is
	// observed after it.
	PosterPagingHomeMultiName       = "Quillmere Ivy"
	PosterPagingHomeMultiAuthorName = "Quillmere Hollow"
	PosterPagingHomeGoneBotName     = "Quillmere Juniper"
	PosterPagingHomeHumanName       = "Quillmere Kestrel"
	PosterPagingHomeUnknownBotName  = "Quillmere Larch"
	PosterPagingHomeBotLowerName    = "Quillmere Moss"
)

// Conversation native IDs and names.
const (
	// PosterPagingWorkChannel is a public channel of work.
	PosterPagingWorkChannel     = "C0EXAMPLE31"
	PosterPagingWorkChannelName = "quillmere-commons"
	// PosterPagingWorkPrivate is a private channel of work.
	PosterPagingWorkPrivate     = "C0EXAMPLE32"
	PosterPagingWorkPrivateName = "quillmere-annex"
	// PosterPagingWorkDM is a DM of work.
	PosterPagingWorkDM = "D0EXAMPLE31"
	// PosterPagingHomeChannel is a public channel of home.
	PosterPagingHomeChannel     = "C0EXAMPLE41"
	PosterPagingHomeChannelName = "quillmere-harbor"
)

// One distinctive token per conversation, in every message text there.
const (
	PosterPagingTokenWorkChannel = "thistlewharf"
	PosterPagingTokenWorkPrivate = "marrowglen"
	PosterPagingTokenWorkDM      = "cobaltspindle"
	PosterPagingTokenHomeChannel = "osierreach"
)

// posterPagingMessagePrefix starts every message ID of the fixture; it
// is registered in the deny-set as a prefix.
const posterPagingMessagePrefix = "M0POSTER"

// Message native IDs.
const (
	PosterPagingMsgWorkMulti      = posterPagingMessagePrefix + "01" // work channel, work:U0EXAMPLE01, author_name B, mentions the mention-only poster
	PosterPagingMsgWorkBot        = posterPagingMessagePrefix + "02" // work channel, work bot
	PosterPagingMsgWorkMultiBack  = posterPagingMessagePrefix + "08" // work channel, work:U0EXAMPLE01, author_name A
	PosterPagingMsgWorkMultiThird = posterPagingMessagePrefix + "09" // work channel, work:U0EXAMPLE01, author_name PosterPagingWorkMultiAuthorName
	PosterPagingMsgWorkGoneHuman  = posterPagingMessagePrefix + "03" // work private channel, gone human
	PosterPagingMsgWorkAuthorOnly = posterPagingMessagePrefix + "04" // work private channel, author-only poster
	PosterPagingMsgWorkDM         = posterPagingMessagePrefix + "05" // work DM, gone lowercase poster
	PosterPagingMsgHomeMulti      = posterPagingMessagePrefix + "06" // home channel, home:U0EXAMPLE01, author_name PosterPagingHomeMultiAuthorName
	PosterPagingMsgHomeHuman      = posterPagingMessagePrefix + "07" // home channel, home human
)

// Conversation members.
var (
	PosterPagingWorkChannelMembers = []string{PosterPagingWorkMultiNative, PosterPagingWorkBotNative, PosterPagingWorkActiveBotNative}
	PosterPagingWorkPrivateMembers = []string{PosterPagingWorkGoneHumanNative, PosterPagingWorkActiveBotNative}
	PosterPagingWorkDMMembers      = []string{PosterPagingWorkMultiNative, PosterPagingWorkGoneLowerNative}
	PosterPagingHomeChannelMembers = []string{PosterPagingHomeMultiNative, PosterPagingHomeHumanNative}
)

func posterPagingPoster(native, name string, isBot, gone *bool) JSONLRecord {
	return JSONLRecord{Kind: jsonl.KindPoster, ID: native, Name: name, IsBot: isBot, Gone: gone}
}

func posterPagingMessage(conv, id, author string, minute int, text string) JSONLRecord {
	return JSONLRecord{Kind: jsonl.KindMessage, Conversation: conv, ID: id, Author: author, TS: JSONLMessageTime(minute), Text: text}
}

func posterPagingAuthored(r JSONLRecord, authorName string) JSONLRecord {
	r.AuthorName = authorName
	return r
}

// PosterPagingWorkRecords are the work instance's source records after
// the header, in file order. The poster records come first, so every
// poster's state is known before its messages; work:U0EXAMPLE01's
// messages in the work channel observe B, A and its third name, in
// that order, after its poster record's A.
var PosterPagingWorkRecords = []JSONLRecord{
	posterPagingPoster(PosterPagingWorkMultiNative, PosterPagingWorkMultiNameA, JSONLBool(false), JSONLBool(false)),
	posterPagingPoster(PosterPagingWorkBotNative, PosterPagingWorkBotName, JSONLBool(true), nil),
	posterPagingPoster(PosterPagingWorkGoneLowerNative, PosterPagingWorkGoneLowerName, nil, JSONLBool(true)),
	posterPagingPoster(PosterPagingWorkGoneHumanNative, PosterPagingWorkGoneHumanName, JSONLBool(false), JSONLBool(true)),
	posterPagingPoster(PosterPagingWorkActiveBotNative, PosterPagingWorkActiveBotName, JSONLBool(true), JSONLBool(false)),
	jsonlConversation(PosterPagingWorkChannel, PosterPagingWorkChannelName, ingest.ConversationPublicChannel, PosterPagingWorkChannelMembers),
	jsonlConversation(PosterPagingWorkPrivate, PosterPagingWorkPrivateName, ingest.ConversationPrivateChannel, PosterPagingWorkPrivateMembers),
	jsonlConversation(PosterPagingWorkDM, "", ingest.ConversationDM, PosterPagingWorkDMMembers),
	func() JSONLRecord {
		r := posterPagingMessage(PosterPagingWorkChannel, PosterPagingMsgWorkMulti, PosterPagingWorkMultiNative, 31, PosterPagingTokenWorkChannel+" kickoff notes")
		r.AuthorName = PosterPagingWorkMultiNameB
		r.Mentions = []string{PosterPagingWorkMentionOnlyNative}
		return r
	}(),
	posterPagingMessage(PosterPagingWorkChannel, PosterPagingMsgWorkBot, PosterPagingWorkBotNative, 32, PosterPagingTokenWorkChannel+" build report"),
	posterPagingAuthored(posterPagingMessage(PosterPagingWorkChannel, PosterPagingMsgWorkMultiBack, PosterPagingWorkMultiNative, 38, PosterPagingTokenWorkChannel+" follow-up"), PosterPagingWorkMultiNameA),
	posterPagingAuthored(posterPagingMessage(PosterPagingWorkChannel, PosterPagingMsgWorkMultiThird, PosterPagingWorkMultiNative, 39, PosterPagingTokenWorkChannel+" wrap-up"), PosterPagingWorkMultiAuthorName),
	posterPagingMessage(PosterPagingWorkPrivate, PosterPagingMsgWorkGoneHuman, PosterPagingWorkGoneHumanNative, 33, PosterPagingTokenWorkPrivate+" handover"),
	posterPagingAuthored(posterPagingMessage(PosterPagingWorkPrivate, PosterPagingMsgWorkAuthorOnly, PosterPagingWorkAuthorOnlyNative, 34, PosterPagingTokenWorkPrivate+" guest remark"), PosterPagingWorkAuthorOnlyName),
	posterPagingMessage(PosterPagingWorkDM, PosterPagingMsgWorkDM, PosterPagingWorkGoneLowerNative, 35, PosterPagingTokenWorkDM+" farewell"),
}

// PosterPagingHomeRecords are the home instance's source records after
// the header, in file order.
var PosterPagingHomeRecords = []JSONLRecord{
	posterPagingPoster(PosterPagingHomeMultiNative, PosterPagingHomeMultiName, JSONLBool(true), JSONLBool(false)),
	posterPagingPoster(PosterPagingHomeGoneBotNative, PosterPagingHomeGoneBotName, JSONLBool(true), JSONLBool(true)),
	posterPagingPoster(PosterPagingHomeHumanNative, PosterPagingHomeHumanName, JSONLBool(false), JSONLBool(false)),
	posterPagingPoster(PosterPagingHomeUnknownBotNative, PosterPagingHomeUnknownBotName, nil, JSONLBool(false)),
	posterPagingPoster(PosterPagingHomeBotLowerNative, PosterPagingHomeBotLowerName, JSONLBool(true), nil),
	jsonlConversation(PosterPagingHomeChannel, PosterPagingHomeChannelName, ingest.ConversationPublicChannel, PosterPagingHomeChannelMembers),
	posterPagingAuthored(posterPagingMessage(PosterPagingHomeChannel, PosterPagingMsgHomeMulti, PosterPagingHomeMultiNative, 36, PosterPagingTokenHomeChannel+" tide table"), PosterPagingHomeMultiAuthorName),
	posterPagingMessage(PosterPagingHomeChannel, PosterPagingMsgHomeHuman, PosterPagingHomeHumanNative, 37, PosterPagingTokenHomeChannel+" mooring list"),
}

// ---------------------------------------------------------------------
// Expected state after one cycle of each instance
// ---------------------------------------------------------------------

// PosterPagingPoster is one poster as the poster record (SR-8.2)
// should show it after the base fixture is loaded.
type PosterPagingPoster struct {
	// ID is the poster ID `<instance>:<native-id>`.
	ID       string
	Instance string
	// CurrentName is "" when the poster has no current name.
	CurrentName string
	// Names are the accrued names in first-seen sequence order.
	Names []string
	// IsBot and Gone are nil while unknown.
	IsBot *bool
	Gone  *bool
}

// PosterPagingExpected are every poster of the base fixture, in
// bytewise poster-ID order (PosterPagingAllIDs).
var PosterPagingExpected = []PosterPagingPoster{
	{ID: PosterPagingHomeMultiID, Instance: PosterPagingInstanceHome, CurrentName: PosterPagingHomeMultiName, Names: []string{PosterPagingHomeMultiName, PosterPagingHomeMultiAuthorName}, IsBot: JSONLBool(true), Gone: JSONLBool(false)},
	{ID: PosterPagingHomeGoneBotID, Instance: PosterPagingInstanceHome, CurrentName: PosterPagingHomeGoneBotName, Names: []string{PosterPagingHomeGoneBotName}, IsBot: JSONLBool(true), Gone: JSONLBool(true)},
	{ID: PosterPagingHomeHumanID, Instance: PosterPagingInstanceHome, CurrentName: PosterPagingHomeHumanName, Names: []string{PosterPagingHomeHumanName}, IsBot: JSONLBool(false), Gone: JSONLBool(false)},
	{ID: PosterPagingHomeUnknownBotID, Instance: PosterPagingInstanceHome, CurrentName: PosterPagingHomeUnknownBotName, Names: []string{PosterPagingHomeUnknownBotName}, Gone: JSONLBool(false)},
	{ID: PosterPagingHomeBotLowerID, Instance: PosterPagingInstanceHome, CurrentName: PosterPagingHomeBotLowerName, Names: []string{PosterPagingHomeBotLowerName}, IsBot: JSONLBool(true)},
	{ID: PosterPagingWorkMultiID, Instance: PosterPagingInstanceWork, CurrentName: PosterPagingWorkMultiNameA, Names: []string{PosterPagingWorkMultiNameA, PosterPagingWorkMultiNameB, PosterPagingWorkMultiAuthorName}, IsBot: JSONLBool(false), Gone: JSONLBool(false)},
	{ID: PosterPagingWorkBotID, Instance: PosterPagingInstanceWork, CurrentName: PosterPagingWorkBotName, Names: []string{PosterPagingWorkBotName}, IsBot: JSONLBool(true)},
	{ID: PosterPagingWorkGoneHumanID, Instance: PosterPagingInstanceWork, CurrentName: PosterPagingWorkGoneHumanName, Names: []string{PosterPagingWorkGoneHumanName}, IsBot: JSONLBool(false), Gone: JSONLBool(true)},
	{ID: PosterPagingWorkActiveBotID, Instance: PosterPagingInstanceWork, CurrentName: PosterPagingWorkActiveBotName, Names: []string{PosterPagingWorkActiveBotName}, IsBot: JSONLBool(true), Gone: JSONLBool(false)},
	{ID: PosterPagingWorkAuthorOnlyID, Instance: PosterPagingInstanceWork, Names: []string{PosterPagingWorkAuthorOnlyName}},
	{ID: PosterPagingWorkGoneLowerID, Instance: PosterPagingInstanceWork, CurrentName: PosterPagingWorkGoneLowerName, Names: []string{PosterPagingWorkGoneLowerName}, Gone: JSONLBool(true)},
	{ID: PosterPagingWorkMentionOnlyID, Instance: PosterPagingInstanceWork, Names: []string{}},
}

// Expected bytewise orders of the base fixture.
var (
	// PosterPagingAllIDs is every poster ID, ascending bytewise: the
	// unfiltered list.
	PosterPagingAllIDs = []string{
		PosterPagingHomeMultiID,
		PosterPagingHomeGoneBotID,
		PosterPagingHomeHumanID,
		PosterPagingHomeUnknownBotID,
		PosterPagingHomeBotLowerID,
		PosterPagingWorkMultiID,
		PosterPagingWorkBotID,
		PosterPagingWorkGoneHumanID,
		PosterPagingWorkActiveBotID,
		PosterPagingWorkAuthorOnlyID,
		PosterPagingWorkGoneLowerID,
		PosterPagingWorkMentionOnlyID,
	}
	// PosterPagingCaseInsensitiveIDs is the same set in case-insensitive
	// order: what a list sorted any way but bytewise would return. It
	// differs from PosterPagingAllIDs in both instances.
	PosterPagingCaseInsensitiveIDs = []string{
		PosterPagingHomeMultiID,
		PosterPagingHomeGoneBotID,
		PosterPagingHomeBotLowerID,
		PosterPagingHomeHumanID,
		PosterPagingHomeUnknownBotID,
		PosterPagingWorkMultiID,
		PosterPagingWorkBotID,
		PosterPagingWorkGoneLowerID,
		PosterPagingWorkGoneHumanID,
		PosterPagingWorkActiveBotID,
		PosterPagingWorkAuthorOnlyID,
		PosterPagingWorkMentionOnlyID,
	}
	// PosterPagingHomeIDs is the list with source home.
	PosterPagingHomeIDs = PosterPagingAllIDs[:5:5]
	// PosterPagingWorkIDs is the list with source work.
	PosterPagingWorkIDs = PosterPagingAllIDs[5:len(PosterPagingAllIDs):len(PosterPagingAllIDs)]
)

// The combined filter: bot true AND source home AND include_gone
// false. In bytewise order each filter alone excludes a poster between
// or after the two matches, so a continuation that dropped any one of
// them returns an extra poster: the gone home bot (include_gone), the
// home human and the unknown-flag home poster (bot), and the work bots
// after the last home poster (source).
const (
	PosterPagingCombinedBot         = true
	PosterPagingCombinedSource      = PosterPagingInstanceHome
	PosterPagingCombinedIncludeGone = false
)

// PosterPagingCombinedIDs is the combined filter's list.
var PosterPagingCombinedIDs = []string{PosterPagingHomeMultiID, PosterPagingHomeBotLowerID}

// ---------------------------------------------------------------------
// Mid-chain append scripts (work instance)
// ---------------------------------------------------------------------

// The mid-chain scripts are built for one interrupted chain: an
// unfiltered list at k = PosterPagingMidChainK, stopped after
// PosterPagingMidChainPages pages, whose cursor sits at
// PosterPagingMidChainAfterID. Each script is appended to the work
// source and one cycle run before the chain resumes. Each touches one
// poster already delivered and one still to come.
const (
	PosterPagingMidChainK       = 4
	PosterPagingMidChainPages   = 2
	PosterPagingMidChainAfterID = PosterPagingWorkGoneHumanID
)

// Posters the created-mid-chain script adds: one whose ID sorts before
// the mid-chain cursor (it must not appear in the resumed chain) and
// one whose ID sorts after it (it must).
const (
	PosterPagingCreatedBeforeNative = "U0EXAMPLE30"
	PosterPagingCreatedBeforeID     = PosterPagingInstanceWork + ":" + PosterPagingCreatedBeforeNative
	PosterPagingCreatedBeforeName   = "Quillmere Nettle"
	PosterPagingCreatedAfterNative  = "U0EXAMPLE37"
	PosterPagingCreatedAfterID      = PosterPagingInstanceWork + ":" + PosterPagingCreatedAfterNative
	PosterPagingCreatedAfterName    = "Quillmere Oak"
)

// Names the rename script gives.
const (
	PosterPagingRenamedBotName       = "Quillmere Cedar II"
	PosterPagingRenamedActiveBotName = "Quillmere Fern II"
)

var (
	// PosterPagingScriptRename renames the work bot (delivered) and the
	// active work bot (still to come).
	PosterPagingScriptRename = JSONLScript{Name: "poster-paging-rename", Records: []JSONLRecord{
		posterPagingPoster(PosterPagingWorkBotNative, PosterPagingRenamedBotName, nil, nil),
		posterPagingPoster(PosterPagingWorkActiveBotNative, PosterPagingRenamedActiveBotName, nil, nil),
	}}
	// PosterPagingScriptFlagChange flips the bot flag of work:U0EXAMPLE01
	// (delivered, false to true) and of the active work bot (still to
	// come, true to false).
	PosterPagingScriptFlagChange = JSONLScript{Name: "poster-paging-flag-change", Records: []JSONLRecord{
		posterPagingPoster(PosterPagingWorkMultiNative, "", JSONLBool(true), nil),
		posterPagingPoster(PosterPagingWorkActiveBotNative, "", JSONLBool(false), nil),
	}}
	// PosterPagingScriptGoneChange reports the work bot (delivered,
	// unknown to gone) and the active work bot (still to come, false to
	// gone) gone.
	PosterPagingScriptGoneChange = JSONLScript{Name: "poster-paging-gone-change", Records: []JSONLRecord{
		posterPagingPoster(PosterPagingWorkBotNative, "", nil, JSONLBool(true)),
		posterPagingPoster(PosterPagingWorkActiveBotNative, "", nil, JSONLBool(true)),
	}}
	// PosterPagingScriptCreated creates PosterPagingCreatedBeforeID and
	// PosterPagingCreatedAfterID.
	PosterPagingScriptCreated = JSONLScript{Name: "poster-paging-created", Records: []JSONLRecord{
		posterPagingPoster(PosterPagingCreatedBeforeNative, PosterPagingCreatedBeforeName, JSONLBool(false), nil),
		posterPagingPoster(PosterPagingCreatedAfterNative, PosterPagingCreatedAfterName, JSONLBool(false), nil),
	}}
)

// ---------------------------------------------------------------------
// Bulk set
// ---------------------------------------------------------------------

// The bulk set is a work source of PosterPagingBulkCount nameless human
// posters, more than the default max_total, for the k and max_total
// defaults: a default chain is four full pages of the default k and
// ends cut by the budget.
const (
	// posterPagingBulkNativePrefix starts every bulk native ID; it is
	// registered in the deny-set as a prefix.
	posterPagingBulkNativePrefix = "U0EXAMPLEB"
	// PosterPagingBulkCount is the number of bulk posters.
	PosterPagingBulkCount = 130
)

// PosterPagingBulkRecords are the bulk source's records after the
// header; PosterPagingBulkIDs are their poster IDs (instance work),
// ascending bytewise.
var PosterPagingBulkRecords, PosterPagingBulkIDs = func() ([]JSONLRecord, []string) {
	recs := make([]JSONLRecord, 0, PosterPagingBulkCount)
	ids := make([]string, 0, PosterPagingBulkCount)
	for i := 0; i < PosterPagingBulkCount; i++ {
		native := fmt.Sprintf("%s%03d", posterPagingBulkNativePrefix, i)
		recs = append(recs, posterPagingPoster(native, "", JSONLBool(false), nil))
		ids = append(ids, PosterPagingInstanceWork+":"+native)
	}
	return recs, ids
}()

// ---------------------------------------------------------------------
// Deny-set literals
// ---------------------------------------------------------------------

// AllPosterPagingIDLiterals enumerates the fixture's distinctive IDs
// for the SR-10.1 deny-set: every native poster and conversation ID
// not already registered (ContractPosterNative is, through
// AllContractIDLiterals), the message-ID prefix and the bulk prefix.
// The instance names are generic and not listed.
var AllPosterPagingIDLiterals = []string{
	PosterPagingWorkBotNative,
	PosterPagingWorkGoneLowerNative,
	PosterPagingWorkGoneHumanNative,
	PosterPagingWorkActiveBotNative,
	PosterPagingWorkAuthorOnlyNative,
	PosterPagingWorkMentionOnlyNative,
	PosterPagingHomeGoneBotNative,
	PosterPagingHomeHumanNative,
	PosterPagingHomeUnknownBotNative,
	PosterPagingHomeBotLowerNative,
	PosterPagingAbsentNative,
	PosterPagingCreatedBeforeNative,
	PosterPagingCreatedAfterNative,
	PosterPagingWorkChannel,
	PosterPagingWorkPrivate,
	PosterPagingWorkDM,
	PosterPagingHomeChannel,
	posterPagingMessagePrefix,
	posterPagingBulkNativePrefix,
}

// AllPosterPagingTextLiterals enumerates the fixture's distinctive
// names and tokens for the deny-set: the name stem in both cases
// (poster and conversation names) and the conversation tokens every
// message text carries.
var AllPosterPagingTextLiterals = []string{
	"Quillmere",
	"quillmere",
	PosterPagingTokenWorkChannel,
	PosterPagingTokenWorkPrivate,
	PosterPagingTokenWorkDM,
	PosterPagingTokenHomeChannel,
}
