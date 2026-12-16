package fakeslack

import (
	"fmt"
	"strings"
	"time"
)

// Protocol constants: methods, parameters and Slack's own codes.

// Served Web API methods.
const (
	MethodAuthTest             = "auth.test"
	MethodConversationsHistory = "conversations.history"
	MethodConversationsReplies = "conversations.replies"
	MethodConversationsMembers = "conversations.members"
	MethodUsersInfo            = "users.info"
	MethodBotsInfo             = "bots.info"
	MethodUsersConversations   = "users.conversations"
)

// MethodConversationsInfo names an unserved method for negative assertions.
const MethodConversationsInfo = "conversations.info"

// Methods lists every served method, in a fixed order.
var Methods = []string{
	MethodAuthTest,
	MethodConversationsHistory,
	MethodConversationsReplies,
	MethodConversationsMembers,
	MethodUsersInfo,
	MethodBotsInfo,
	MethodUsersConversations,
}

// APIPath is the path prefix of every method, as in Slack's
// https://slack.com/api/<method>.
const APIPath = "/api/"

// Request parameters the fake reads (form or query) and logs.
const (
	ParamToken           = "token"
	ParamChannel         = "channel"
	ParamCursor          = "cursor"
	ParamLimit           = "limit"
	ParamOldest          = "oldest"
	ParamLatest          = "latest"
	ParamInclusive       = "inclusive"
	ParamTS              = "ts"
	ParamUser            = "user"
	ParamBot             = "bot"
	ParamTypes           = "types"
	ParamExcludeArchived = "exclude_archived"
)

// users.conversations `types` values.
const (
	TypePublicChannel  = "public_channel"
	TypePrivateChannel = "private_channel"
	TypeIM             = "im"
	TypeMPIM           = "mpim"
)

// HeaderRetryAfter is the header of an HTTP 429.
const HeaderRetryAfter = "Retry-After"

// Slack error codes the fake answers.
const (
	// Auth: no token, an unknown token, a revoked token.
	ErrNotAuthed    = "not_authed"
	ErrInvalidAuth  = "invalid_auth"
	ErrTokenRevoked = "token_revoked"
	// Unknown conversation, user, bot or thread.
	ErrChannelNotFound = "channel_not_found"
	ErrNotInChannel    = "not_in_channel"
	ErrUserNotFound    = "user_not_found"
	ErrBotNotFound     = "bot_not_found"
	ErrThreadNotFound  = "thread_not_found"
	// Bad parameters.
	ErrInvalidCursor    = "invalid_cursor"
	ErrInvalidTSOldest  = "invalid_ts_oldest"
	ErrInvalidTSLatest  = "invalid_ts_latest"
	ErrInvalidTypes     = "invalid_types"
	ErrInvalidArguments = "invalid_arguments"
	// Injected responses and unknown methods.
	ErrRateLimited   = "ratelimited"
	ErrInternal      = "internal_error"
	ErrUnknownMethod = "unknown_method"
)

// Message subtypes the scenario uses.
const (
	// SubtypeSkipped is on the connector's closed skip list
	// (internal/ingest/slack/mapping.go).
	SubtypeSkipped = "channel_join"
	// SubtypeBotMessage marks a bot post.
	SubtypeBotMessage = "bot_message"
	// SubtypeThreadBroadcast marks a reply also sent to the channel.
	SubtypeThreadBroadcast = "thread_broadcast"
	// SubtypeTombstone marks a deleted parent Slack keeps for its
	// replies (Server.DeleteMessage); it is on the connector's skip
	// list.
	SubtypeTombstone = "tombstone"
)

// TombstoneText is the text Slack serves for a tombstone.
const TombstoneText = "This message was deleted."

// DefaultPageSize is the page size of every paged method unless
// Options.PageSize sets another. Small, so every list in the default
// scenario spans several pages.
const DefaultPageSize = 3

// Fixture constants. Every ID is a placeholder in the `C0EXAMPLE01`
// shape, in the 7x block this fixture family owns (5x for IDs that are
// deliberately absent from the data). Every name and text carries the
// stem Stem, so AllTextLiterals covers them by substring.

// Stem is the distinctive stem of every fixture name and text.
const Stem = "vexmoor"

// Instance is the connector instance a test configures for the fake.
const Instance = "work"

// Team.
const (
	TeamID     = "T0EXAMPLE71"
	TeamName   = "Vexmoor Workspace"
	TeamDomain = "vexmoor-example"
	// TeamURLSuffix completes auth.test's `url` after the domain; a
	// reserved name, so it never resolves.
	TeamURLSuffix = ".example.invalid/"
)

// Users. The name-precedence users each exercise one step: display
// name, real name only, username only, none.
const (
	// UserOwner is a human fixture member and DM partner.
	UserOwner = "U0EXAMPLE70"
	// UserDisplay has a display name, a real name and a username.
	UserDisplay = "U0EXAMPLE71"
	// UserRealOnly has a real name and a username, no display name.
	UserRealOnly = "U0EXAMPLE72"
	// UserUsernameOnly has only a username.
	UserUsernameOnly = "U0EXAMPLE73"
	// UserNoName has no name at all.
	UserNoName = "U0EXAMPLE74"
	// UserDeleted is deleted (gone), a member of the private channel.
	UserDeleted = "U0EXAMPLE75"
	// UserBot is a bot user, BotWithUser's user.
	UserBot = "U0EXAMPLE76"
	// UserMentionResolved is mentioned but in no conversation and the
	// author of nothing, so it is first known through users.info.
	UserMentionResolved = "U0EXAMPLE77"
	// UserMentionFailing is mentioned, and users.info fails for it
	// (ErrUserNotFound) until ClearUserLookupError.
	UserMentionFailing = "U0EXAMPLE78"
	// UserDMPartner is UserOwner's 1:1 DM partner, a human in no
	// channel (only in DMOwner and GroupDMOwner).
	UserDMPartner = "U0EXAMPLE79"
	// UserUnknown is in no scenario data: users.info answers
	// ErrUserNotFound.
	UserUnknown = "U0EXAMPLE59"
)

// User names.
const (
	OwnerUsername    = "vexmoor.owner"
	OwnerDisplayName = "Vexmoor Owner"
	OwnerRealName    = "Vexmoor Owner Real"

	DisplayUserDisplayName = "Vexmoor Display"
	DisplayUserRealName    = "Vexmoor Display Real"
	DisplayUserUsername    = "vexmoor.display"

	RealOnlyRealName = "Vexmoor Realonly"
	RealOnlyUsername = "vexmoor.realonly"

	UsernameOnlyUsername = "vexmoor.usernameonly"

	DeletedDisplayName = "Vexmoor Departed"
	DeletedUsername    = "vexmoor.departed"

	BotUserDisplayName = "Vexmoor Botuser"
	BotUserUsername    = "vexmoor.botuser"

	MentionResolvedDisplayName = "Vexmoor Mentioned"
	MentionResolvedUsername    = "vexmoor.mentioned"

	MentionFailingDisplayName = "Vexmoor Unresolved"
	MentionFailingUsername    = "vexmoor.unresolved"

	DMPartnerDisplayName = "Vexmoor Partner"
	DMPartnerUsername    = "vexmoor.partner"

	// StaleProfileName is the display name embedded in MsgStaleProfile,
	// not UserDisplay's current name.
	StaleProfileName = "Vexmoor Stalename"
	// RenamedDisplayName is the name a rename test gives a user.
	RenamedDisplayName = "Vexmoor Renamed"
	// MentionLabel is the label of MsgMentionKnownLabel's mention.
	MentionLabel = "vexmoor.oldlabel"
)

// Bots.
const (
	// BotWithUser's bots.info reports UserBot.
	BotWithUser     = "B0EXAMPLE71"
	BotWithUserName = "vexmoor-bot"
	// BotNoUser's bots.info reports no user.
	BotNoUser     = "B0EXAMPLE72"
	BotNoUserName = "vexmoor-integration"
	// BotUnknown is in no scenario data: bots.info answers
	// ErrBotNotFound.
	BotUnknown = "B0EXAMPLE59"
)

// Bots of AttributionScenario (not in DefaultScenario).
const (
	// BotDeleted is a deleted bot whose bots.info reports no user.
	BotDeleted     = "B0EXAMPLE73"
	BotDeletedName = "vexmoor-retired"
	// BotLookupFailing is a scenario bot whose bots.info answers
	// ErrBotNotFound (Scenario.BotLookupErrors) until
	// ClearBotLookupError.
	BotLookupFailing     = "B0EXAMPLE74"
	BotLookupFailingName = "vexmoor-vanished"
)

// DMListScenario's DM family (not in DefaultScenario).
// Its IDs are in the 9x block (C0EXAMPLE90 is testkit's and unused
// here). The bot DMs pair their named bot with UserOwner; DMNonBot pairs
// UserDMNonBot with UserDMBotPublic. Each holds one message whose text
// carries the DM's own lexical token.
// Every bot user's bot flag is true unless a comment says otherwise.
// UserDMPartner (DefaultScenario's human in no channel) and its DMOwner
// are the family's human DM partner and human DM: a human, never a
// member, author or mention of any conversation a connector can include.
const (
	// UserDMBotPublic is a bot in ChannelPublic, with DMBotPublic.
	UserDMBotPublic = "U0EXAMPLE91"
	// UserDMBotPrivate is a bot in ChannelPrivate, with DMBotPrivate.
	UserDMBotPrivate = "U0EXAMPLE92"
	// UserDMBotOffAllowlist is a bot only in ChannelOffAllowlist, with
	// DMBotOffAllowlist.
	UserDMBotOffAllowlist = "U0EXAMPLE93"
	// UserDMBotUnknownFlag is a bot in ChannelPublic whose users.info
	// record has no `is_bot` (User.BotFlagAbsent): its bot flag is
	// unknown. With DMBotUnknownFlag.
	UserDMBotUnknownFlag = "U0EXAMPLE94"
	// UserDMBotIntegration is an integration-style bot (an app's bot
	// user, its profile naming BotDMIntegration) in no channel, meant
	// for no list. Its DM message is bot-ID-only (subtype
	// SubtypeBotMessage). With DMBotIntegration.
	UserDMBotIntegration = "U0EXAMPLE95"
	// UserDMBotAdd authors a public-channel message but belongs to no
	// Reader-visible conversation. With DMBotAdd.
	UserDMBotAdd = "U0EXAMPLE96"
	// UserDMNonBot is a person in no channel, seen only in the public
	// Reader's DMNonBot.
	UserDMNonBot = "U0EXAMPLE97"
	// UserDMBotOnlyExcluded is a bot in ChannelPublic whose DMBotOnlyExcluded
	// is outside both Reader listings.
	UserDMBotOnlyExcluded = "U0EXAMPLE98"
	// UserDMBotRoster is a bot in ChannelPublic with no DM at all, for a
	// visibility caller roster.
	UserDMBotRoster = "U0EXAMPLE99"
)

// DMListScenario's bot record: bots.info for BotDMIntegration reports
// UserDMBotIntegration.
const (
	BotDMIntegration     = "B0EXAMPLE95"
	BotDMIntegrationName = "vexmoor-dmintegration"
)

// DMListScenario's user names, each carrying Stem.
const (
	DMBotPublicUsername       = "vexmoor.dmbotpublic"
	DMBotPublicDisplayName    = "Vexmoor Dmbotpublic"
	DMBotPrivateUsername      = "vexmoor.dmbotprivate"
	DMBotPrivateDisplayName   = "Vexmoor Dmbotprivate"
	DMBotOffAllowlistUsername = "vexmoor.dmbotofflist"
	DMBotOffAllowlistDisplay  = "Vexmoor Dmbotofflist"
	DMBotUnknownFlagUsername  = "vexmoor.dmbotunknownflag"
	DMBotUnknownFlagDisplay   = "Vexmoor Dmbotunknownflag"
	DMBotIntegrationUsername  = "vexmoor.dmbotintegration"
	DMBotIntegrationDisplay   = "Vexmoor Dmbotintegration"
	DMBotAddUsername          = "vexmoor.dmbotadd"
	DMBotAddDisplayName       = "Vexmoor Dmbotadd"
	DMNonBotUsername          = "vexmoor.dmnonbot"
	DMNonBotDisplayName       = "Vexmoor Dmnonbot"
	DMBotOnlyExcludedUsername = "vexmoor.dmbotonlyexcluded"
	DMBotOnlyExcludedDisplay  = "Vexmoor Dmbotonlyexcluded"
	DMBotRosterUsername       = "vexmoor.dmbotroster"
	DMBotRosterDisplayName    = "Vexmoor Dmbotroster"
	GroupDMBotsName           = "mpdm-vexmoor.owner--vexmoor.dmbotpublic--vexmoor.dmbotprivate-1"
)

// DMListScenario's conversations. DMBot<partner> pairs UserOwner with
// UserDMBot<partner>; DMNonBot pairs the public Reader with a human.
const (
	DMBotPublic       = "D0EXAMPLE91"
	DMBotPrivate      = "D0EXAMPLE92"
	DMBotOffAllowlist = "D0EXAMPLE93"
	DMBotUnknownFlag  = "D0EXAMPLE94"
	DMBotIntegration  = "D0EXAMPLE95"
	DMBotAdd          = "D0EXAMPLE96"
	DMNonBot          = "D0EXAMPLE97"
	DMBotOnlyExcluded = "D0EXAMPLE98"
	// DMSelf is UserOwner's self-DM: a 1:1 DM whose two parties
	// are both UserOwner (Conversation.Members lists UserOwner twice);
	// conversations.members answers UserOwner alone and the `user` of
	// its conversation object is UserOwner.
	DMSelf = "D0EXAMPLE90"
	// DMBotToBot is a 1:1 DM between UserDMBotPublic and
	// UserDMBotPrivate, visible to both Readers with caller-relative partners.
	DMBotToBot = "D0EXAMPLE99"
	// GroupDMBots is a group DM of UserOwner with both Readers,
	// UserDMBotPublic and UserDMBotPrivate.
	GroupDMBots = "G0EXAMPLE91"
)

// DMListScenario's per-conversation tokens, one per DM, each carrying
// Stem.
const (
	TokenDMBotPublic       = "vexmoordmbotpublic"
	TokenDMBotPrivate      = "vexmoordmbotprivate"
	TokenDMBotOffAllowlist = "vexmoordmbotofflist"
	TokenDMBotUnknownFlag  = "vexmoordmbotunknownflag"
	TokenDMBotIntegration  = "vexmoordmbotintegration"
	TokenDMBotAdd          = "vexmoordmbotadd"
	TokenDMNonBot          = "vexmoordmnonbot"
	TokenDMBotOnlyExcluded = "vexmoordmbotonlyexcluded"
	TokenDMSelf            = "vexmoordmself"
	TokenDMBotToBot        = "vexmoordmbottobot"
	TokenGroupDMBots       = "vexmoorgroupdmbots"
)

// LegacyPrivatePrefix is the ID prefix of a private channel created
// before March 2021. Such a channel renders `is_channel` false and
// `is_group` true; any other private channel renders `is_channel`
// true.
const LegacyPrivatePrefix = "G"

// Conversations. The ID prefixes deliberately do not follow the kind:
// the private channel is G-prefixed (legacy) and the group DM is
// C-prefixed, as real workspaces hold both, so a connector that
// classifies a conversation by its ID prefix instead of its kind flags
// (`is_private`, `is_im`, `is_mpim`) fails against the fake.
const (
	// ChannelPublic is the main public fixture channel.
	ChannelPublic     = "C0EXAMPLE71"
	ChannelPublicName = "vexmoor-public"
	// ChannelPrivate is the private fixture channel, with a member
	// set different from ChannelPublic's. A legacy private channel: a
	// G-prefixed ID, `is_channel` false, `is_group` true.
	ChannelPrivate     = "G0EXAMPLE72"
	ChannelPrivateName = "vexmoor-private"
	// ChannelOffAllowlist holds a separate fixture membership population.
	ChannelOffAllowlist     = "C0EXAMPLE73"
	ChannelOffAllowlistName = "vexmoor-offlist"
	// DMOwner is UserOwner's 1:1 DM with UserDMPartner.
	DMOwner = "D0EXAMPLE71"
	// GroupDMOwner is a group DM of UserOwner, C-prefixed.
	GroupDMOwner     = "C0EXAMPLE74"
	GroupDMOwnerName = "mpdm-vexmoor.owner--vexmoor.display--vexmoor.partner-1"
	// ChannelUnknown is in no scenario data: every channel method
	// answers ErrChannelNotFound.
	ChannelUnknown = "C0EXAMPLE59"
)

// FileOnlyFileID is the file of the file-only posts.
const FileOnlyFileID = "F0EXAMPLE71"

// Per-conversation tokens: every message text in a conversation carries
// its token, so a lexical lookup proves which conversation content
// came from.
const (
	TokenPublic       = "vexmoorpublic"
	TokenPrivate      = "vexmoorprivate"
	TokenOffAllowlist = "vexmooroffallow"
	TokenDM           = "vexmoordirect"
	TokenGroupDM      = "vexmoorgroupdirect"
)

// Thread timing. The default scenario places thread parents relative to
// these windows (D is the connector's thread_reread_window).
const (
	// Horizon is the thread-reply horizon the scenario assumes, the
	// connector's default thread_horizon.
	Horizon = 30 * 24 * time.Hour
	// ShortRereadWindow is a D shorter than Horizon, for the parent
	// between D and the horizon.
	ShortRereadWindow = 14 * 24 * time.Hour
	// RecentWindow is 7 days: MsgThreadInsideDOld is older than it.
	RecentWindow = 7 * 24 * time.Hour
	// RescanWindow is the rescan window RescanScenario assumes, the
	// connector's default rescan_window (7 days). ShortRereadWindow lies
	// between it and Horizon, so it is also the test D of the older band
	// (see RescanScenario).
	RescanWindow = 7 * 24 * time.Hour
)

// Scenario message keys. Unless a comment says otherwise a message is in
// ChannelPublic, revealed at phase 0 and authored by a human user.
const (
	// MsgStaleProfile is an old message carrying StaleProfileName in its
	// embedded profile.
	MsgStaleProfile MessageKey = "public-stale-profile"

	// Thread parents and their replies, by parent age.
	MsgThreadBeyondHorizon          MessageKey = "public-thread-beyond-horizon"
	MsgThreadBeyondHorizonReply     MessageKey = "public-thread-beyond-horizon-reply"
	MsgThreadBeyondHorizonLateReply MessageKey = "public-thread-beyond-horizon-late-reply" // phase 1
	MsgThreadBetween                MessageKey = "public-thread-between"
	MsgThreadBetweenReply           MessageKey = "public-thread-between-reply"
	MsgThreadBetweenLateReply       MessageKey = "public-thread-between-late-reply" // phase 1
	MsgThreadInsideDOld             MessageKey = "public-thread-inside-d-old"
	MsgThreadInsideDOldReply        MessageKey = "public-thread-inside-d-old-reply"
	MsgThreadInsideDOldLateReply    MessageKey = "public-thread-inside-d-old-late-reply" // phase 1
	MsgThreadRecent                 MessageKey = "public-thread-recent"
	MsgThreadRecentReply            MessageKey = "public-thread-recent-reply"
	// MsgThreadRecentSkippedReply has subtype SubtypeSkipped.
	MsgThreadRecentSkippedReply MessageKey = "public-thread-recent-skipped-reply"
	// MsgThreadRecentFileOnlyReply has a file and neither text nor
	// blocks.
	MsgThreadRecentFileOnlyReply MessageKey = "public-thread-recent-file-only-reply"
	// MsgThreadRecentBroadcast is a reply also sent to the channel; it
	// is the thread's latest reply at phase 0.
	MsgThreadRecentBroadcast MessageKey = "public-thread-recent-broadcast"
	MsgThreadRecentLateReply MessageKey = "public-thread-recent-late-reply" // phase 1

	// A recent thread whose newest replies are not content: a content
	// reply, then a file-only reply (a file, neither text nor blocks),
	// then the newest, a skip-list reply (subtype SubtypeSkipped), so
	// the root's `latest_reply` names a reply the connector does not
	// store and the newest stored reply is two back. No phase-1 reply.
	MsgThreadUnstoredLatest              MessageKey = "public-thread-unstored-latest"
	MsgThreadUnstoredLatestReply         MessageKey = "public-thread-unstored-latest-reply"
	MsgThreadUnstoredLatestFileOnlyReply MessageKey = "public-thread-unstored-latest-file-only-reply"
	MsgThreadUnstoredLatestSkippedReply  MessageKey = "public-thread-unstored-latest-skipped-reply"

	// MsgLateRoot has no reply until phase 1 reveals
	// MsgLateRootFirstReply, which makes it a thread parent.
	MsgLateRoot           MessageKey = "public-late-root"
	MsgLateRootFirstReply MessageKey = "public-late-root-first-reply" // phase 1

	// MsgPhaseTopLevel is a new top-level message revealed at phase 1.
	MsgPhaseTopLevel MessageKey = "public-phase-top-level"

	// Mentions: of a known user without and with a label, of a user
	// first resolved through users.info, of a user whose lookup fails.
	MsgMentionKnown      MessageKey = "public-mention-known"
	MsgMentionKnownLabel MessageKey = "public-mention-known-label"
	MsgMentionResolved   MessageKey = "public-mention-resolved"
	MsgMentionFailing    MessageKey = "public-mention-failing"

	// Skipped top-level messages: a skip-list subtype, and a file-only
	// post with neither text nor blocks.
	MsgSkippedSubtype MessageKey = "public-skipped-subtype"
	MsgFileOnly       MessageKey = "public-file-only"

	// Bot-ID-only messages (subtype SubtypeBotMessage): of a bot whose
	// bots.info reports a user, and of one that reports none.
	MsgBotWithUser MessageKey = "public-bot-with-user"
	MsgBotNoUser   MessageKey = "public-bot-no-user"

	// MsgUserAndBotID carries both `user` (UserDisplay, its author) and
	// `bot_id` (BotWithUser, whose bots.info reports UserBot), with no
	// subtype: a post an app made for a user. The author is the `user`;
	// a connector that prefers `bot_id` over `user` attributes it to
	// UserBot instead, and calls bots.info for it.
	MsgUserAndBotID MessageKey = "public-user-and-bot-id"

	// AttributionScenario's ChannelPublic messages (not in
	// DefaultScenario): one with neither `user` nor `bot_id`
	// (Message.Unattributed), and bot-ID-only messages (subtype
	// SubtypeBotMessage) of BotDeleted and of BotLookupFailing.
	MsgUnattributed     MessageKey = "public-unattributed"
	MsgBotDeleted       MessageKey = "public-bot-deleted"
	MsgBotLookupFailing MessageKey = "public-bot-lookup-failing"

	// ChannelPrivate.
	MsgPrivateParent      MessageKey = "private-parent"
	MsgPrivateReply       MessageKey = "private-reply"
	MsgPrivateDeletedUser MessageKey = "private-deleted-user"
	MsgPrivateOwner       MessageKey = "private-owner"
	MsgPrivateLate        MessageKey = "private-late" // phase 1

	// ChannelOffAllowlist, DMOwner and GroupDMOwner.
	MsgOffAllowlist MessageKey = "offallow-plain"
	MsgDMPartner    MessageKey = "dm-partner"
	MsgDMOwner      MessageKey = "dm-owner"
	MsgGroupDM      MessageKey = "groupdm-plain"

	// DMListScenario's messages, one per DM conversation, each authored
	// by the DM's partner (DMSelf's by UserOwner, DMBotToBot's by
	// UserDMBotPublic, GroupDMBots' by UserDMBotPublic) and carrying the
	// conversation's token. MsgDMBotIntegration is bot-ID-only
	// (BotDMIntegration, subtype SubtypeBotMessage).
	MsgDMBotPublic         MessageKey = "dmlist-bot-public"
	MsgDMBotPrivate        MessageKey = "dmlist-bot-private"
	MsgDMBotOffAllowlist   MessageKey = "dmlist-bot-offlist"
	MsgDMBotUnknownFlag    MessageKey = "dmlist-bot-unknown-flag"
	MsgDMBotIntegration    MessageKey = "dmlist-bot-integration"
	MsgDMBotAdd            MessageKey = "dmlist-bot-add"
	MsgDMNonBot            MessageKey = "dmlist-non-bot"
	MsgDMZeroVisiblePoster MessageKey = "dmlist-zero-visible-poster"
	MsgDMBotOnlyExcluded   MessageKey = "dmlist-bot-only-excluded"
	MsgDMSelf              MessageKey = "dmlist-self"
	MsgDMBotToBot          MessageKey = "dmlist-bot-to-bot"
	MsgGroupDMBots         MessageKey = "dmlist-groupdm-bots"

	// RescanScenario's ChannelPublic messages (not in
	// DefaultScenario), by age against RescanWindow. Inside the window,
	// days clear of both its start and the rescan's trailing lag:
	//
	//   - MsgRescanTop, a top-level message;
	//   - MsgRescanThread, a parent with two replies, MsgRescanThreadReply
	//     and MsgRescanThreadSecondReply;
	//   - MsgRescanGoneThread, a parent with one reply,
	//     MsgRescanGoneThreadReply, for a whole-thread delete;
	//   - MsgRescanOldParentReply, a reply under MsgRescanOldParent, a
	//     parent older than the window but inside ShortRereadWindow (and
	//     so the default D) and Horizon;
	//   - MsgRescanMention, mentioning UserMentionFailing, whose
	//     users.info fails from Start.
	//
	// Between the window and ShortRereadWindow, days clear of the
	// window's start: MsgRescanOutside, a top-level message, and
	// MsgRescanOutsideReply, MsgRescanOldParent's older reply.
	//
	// Inside the window under MsgThreadBeyondHorizon, a parent beyond
	// Horizon: MsgRescanBeyondHorizonReply and
	// MsgRescanBeyondHorizonSecondReply, stored by the backfill and never
	// rescanned.
	MsgRescanTop               MessageKey = "rescan-top"
	MsgRescanThread            MessageKey = "rescan-thread"
	MsgRescanThreadReply       MessageKey = "rescan-thread-reply"
	MsgRescanThreadSecondReply MessageKey = "rescan-thread-second-reply"
	MsgRescanGoneThread        MessageKey = "rescan-gone-thread"
	MsgRescanGoneThreadReply   MessageKey = "rescan-gone-thread-reply"
	MsgRescanOldParent         MessageKey = "rescan-old-parent"
	MsgRescanOldParentReply    MessageKey = "rescan-old-parent-reply"
	MsgRescanMention           MessageKey = "rescan-mention"
	MsgRescanOutside           MessageKey = "rescan-outside"
	MsgRescanOutsideReply      MessageKey = "rescan-outside-reply"

	MsgRescanBeyondHorizonReply       MessageKey = "rescan-beyond-horizon-reply"
	MsgRescanBeyondHorizonSecondReply MessageKey = "rescan-beyond-horizon-second-reply"
)

// FillerCount is the number of old filler messages in ChannelPublic,
// so its full history spans several pages.
const FillerCount = 12

// fillerKeyPrefix is the key prefix of the filler messages.
const fillerKeyPrefix = "public-filler-"

// FillerKey returns the key of the i-th filler message, 1 <= i <=
// FillerCount.
func FillerKey(i int) MessageKey {
	return MessageKey(fmt.Sprintf("%s%02d", fillerKeyPrefix, i))
}

// MessageToken returns key's distinctive lexical token: Stem followed
// by the key's letters and digits. Every scenario message text carries
// its own token, so a lexical lookup finds exactly that message.
func MessageToken(key MessageKey) string {
	var b strings.Builder
	b.WriteString(Stem)
	for _, r := range string(key) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// editedStem starts every EditedToken.
const editedStem = Stem + "edited"

// EditedToken returns the distinctive lexical token of key's message
// after a source edit: Stem, "edited", then the key's letters and
// digits. It never contains MessageToken(key), so after an edit that
// replaces the text with conversation token + " " + EditedToken(key), a
// lexical lookup of the new token finds the message and one of the old
// token finds nothing.
func EditedToken(key MessageKey) string {
	return editedStem + strings.TrimPrefix(MessageToken(key), Stem)
}

// Mention returns Slack's `<@U…>` form for a user ID.
func Mention(user string) string { return "<@" + user + ">" }

// MentionWithLabel returns Slack's `<@U…|label>` form.
func MentionWithLabel(user, label string) string { return "<@" + user + "|" + label + ">" }

// AllIDLiterals enumerates every distinctive fixture ID, for the
// no-corpus-literals deny-set (testkit's buildDenySet).
var AllIDLiterals = []string{
	CutoverSteadyChannel, CutoverWalkChannel, CutoverDroppedChannel,
	BotChannelExclusive, BotChannelArchived, BotDMSelf, BotTeamID, BotWorkspaceUser, BotWorkspaceBot, BotWorkspaceChannel,
	RateChannels[0], RateChannels[1], RateChannels[2], RateChannels[3], RateChannels[4], RateChannels[5],
	TeamID,
	UserOwner, UserDisplay, UserRealOnly, UserUsernameOnly, UserNoName,
	UserDeleted, UserBot, UserMentionResolved, UserMentionFailing,
	UserDMPartner, UserUnknown,
	BotWithUser, BotNoUser, BotUnknown, BotDeleted, BotLookupFailing,
	ChannelPublic, ChannelPrivate, ChannelOffAllowlist, DMOwner,
	GroupDMOwner, ChannelUnknown,
	FileOnlyFileID,
	// DMListScenario.
	UserDMBotPublic, UserDMBotPrivate, UserDMBotOffAllowlist, UserDMBotUnknownFlag,
	UserDMBotIntegration, UserDMBotAdd, UserDMNonBot, UserDMBotOnlyExcluded,
	UserDMBotRoster, BotDMIntegration,
	DMBotPublic, DMBotPrivate, DMBotOffAllowlist, DMBotUnknownFlag, DMBotIntegration,
	DMBotAdd, DMNonBot, DMBotOnlyExcluded, DMSelf, DMBotToBot, GroupDMBots,
}

// CutoverScenario adds small historical populations to the Reader DM family.
const (
	CutoverSteadyChannel             = "C0EXAMPLE84"
	CutoverWalkChannel               = "C0EXAMPLE85"
	CutoverDroppedChannel            = "C0EXAMPLE86"
	CutoverAnnotation                = Stem + "-cutover-annotation"
	MsgCutoverOld         MessageKey = "cutover-old"
	MsgCutoverWalkOld     MessageKey = "cutover-walk-old"
	MsgCutoverWalkMiddle  MessageKey = "cutover-walk-middle"
	MsgCutoverWalkTop     MessageKey = "cutover-walk-top"
	MsgCutoverNext        MessageKey = "cutover-next"
	MsgCutoverNextReply   MessageKey = "cutover-next-reply"
)

// CutoverRoot and CutoverReply name each legacy conversation's marked thread.
func CutoverRoot(channel string) MessageKey  { return MessageKey("cutover-root-" + channel) }
func CutoverReply(channel string) MessageKey { return MessageKey("cutover-reply-" + channel) }

// AllTextLiterals enumerates the stem every fixture name, conversation
// name and text carries, in both cases, for the deny-set. It covers
// every name and token by substring; never a generic value such as the
// instance.
var AllTextLiterals = []string{
	Stem,
	strings.ToUpper(Stem[:1]) + Stem[1:],
}

// BotScenario's additional workspace and conversations. Existing DM-family
// users UserDMBotPublic and UserDMBotPrivate are its primary Readers.
const (
	BotChannelExclusive                = "C0EXAMPLE81"
	BotChannelArchived                 = "C0EXAMPLE82"
	BotDMSelf                          = "D0EXAMPLE81"
	BotTeamID                          = "T0EXAMPLE81"
	BotWorkspaceUser                   = "U0EXAMPLE81"
	BotWorkspaceBot                    = "B0EXAMPLE81"
	BotWorkspaceChannel                = "C0EXAMPLE83"
	BotChannelExclusiveName            = Stem + "-reader-exclusive"
	BotChannelArchivedName             = Stem + "-reader-archived"
	BotTeamName                        = Stem + "-second-workspace"
	BotTeamDomain                      = Stem + "-second"
	BotWorkspaceUsername               = Stem + "-second-reader"
	BotWorkspaceBotName                = Stem + "-second-bot"
	BotWorkspaceChannelName            = Stem + "-second-channel"
	MsgBotExclusive         MessageKey = "reader-exclusive"
	MsgBotArchived          MessageKey = "reader-archived"
	MsgBotSelf              MessageKey = "reader-self"
	MsgBotWorkspace         MessageKey = "reader-second-workspace"
)

// BotWorkspaceSharedText distinguishes data under a conversation ID shared
// by both workspaces; directory IDs also overlap in BotScenario.
const BotWorkspaceSharedText = Stem + "-workspace-isolation"
const MsgBotWorkspaceShared MessageKey = "reader-shared-id"

// Scoped Slack error codes used by Reader tests.
const (
	ErrMissingScope         = "missing_scope"
	ErrAccessDenied         = "access_denied"
	ErrChannelLimitedAccess = "channel_is_limited_access"
	ErrMethodNotSupported   = "method_not_supported_for_channel_type"
	ErrEKMAccessDenied      = "ekm_access_denied"
	ErrTeamAccessNotGranted = "team_access_not_granted"
)

// BotFirstConversations and BotSecondConversations are the complete
// all-kind listings for the primary workspace's two Readers in BotScenario.
var BotFirstConversations = []string{
	BotChannelExclusive, BotChannelArchived, GroupDMBots, BotDMSelf, DMBotPublic, DMNonBot, DMBotToBot, ChannelPrivate, ChannelPublic,
}
var BotSecondConversations = []string{
	BotChannelArchived, GroupDMBots, DMBotPrivate, DMBotToBot, ChannelPrivate, ChannelPublic,
}

// BotPublicMembers is the complete ChannelPublic roster in BotScenario.
var BotPublicMembers = []string{
	UserOwner, UserDisplay, UserRealOnly, UserUsernameOnly, UserNoName, UserBot,
	UserDMBotPublic, UserDMBotUnknownFlag, UserDMBotOnlyExcluded, UserDMBotRoster, UserDMBotPrivate,
}
