package fakeslack

import (
	"slices"
	"strconv"
	"time"
)

const (
	day    = 24 * time.Hour
	hour   = time.Hour
	minute = time.Minute
)

// text is a scenario message text: the conversation's token, the
// message's own token, then any extra words (a mention).
func text(convToken string, key MessageKey, extra ...string) string {
	s := convToken + " " + MessageToken(key)
	for _, e := range extra {
		s += " " + e
	}
	return s
}

// DefaultScenario returns a fresh copy of the default workspace:
//
//   - users: the human UserOwner; one user per name-precedence step
//     (display name, real name only, username only, none); a deleted
//     user; a bot user; a user first known through users.info; a user
//     whose users.info lookup fails; UserOwner's 1:1 DM partner;
//   - bots: one whose bots.info reports a user, one that reports none;
//   - conversations: public and private fixture channels with
//     different member sets larger than one page (the private one a
//     legacy G-prefixed channel); a separate channel UserOwner is in;
//     a 1:1 DM and a C-prefixed group DM of
//     UserOwner;
//   - ChannelPublic's history: FillerCount old fillers (so the full
//     history spans several pages), a message with a stale embedded
//     profile name, threads whose parents lie beyond the horizon,
//     between ShortRereadWindow and the horizon, inside D but older than
//     RecentWindow, and recent; a broadcast reply; a recent thread
//     whose newest replies are file-only then skip-list (so its
//     `latest_reply` is a reply the connector does not store); a message
//     that becomes a parent only at phase 1; mentions; skipped messages
//     top-level and as replies; bot-ID-only messages; a message with
//     both `user` and `bot_id`;
//   - phase 1: a late reply in every thread, the late root's first
//     reply, a new top-level message, a new private-channel message.
func DefaultScenario() Scenario {
	pub := func(key MessageKey, off time.Duration, user string, extra ...string) Message {
		return Message{Key: key, Channel: ChannelPublic, Offset: off, User: user, Text: text(TokenPublic, key, extra...)}
	}
	reply := func(m Message, parent MessageKey) Message { m.Parent = parent; return m }
	phase1 := func(m Message) Message { m.Phase, m.Offset = 1, 0; return m }

	var msgs []Message
	for i := 1; i <= FillerCount; i++ {
		msgs = append(msgs, pub(FillerKey(i), -60*day+time.Duration(i)*hour, UserDisplay))
	}
	stale := pub(MsgStaleProfile, -50*day, UserDisplay)
	stale.ProfileName = StaleProfileName

	skippedReply := reply(pub(MsgThreadRecentSkippedReply, -1*hour-45*minute, UserNoName, Mention(UserNoName)), MsgThreadRecent)
	skippedReply.Subtype = SubtypeSkipped
	fileOnlyReply := reply(Message{Key: MsgThreadRecentFileOnlyReply, Channel: ChannelPublic, Offset: -1*hour - 42*minute, User: UserDisplay,
		Files: []File{{ID: FileOnlyFileID, Name: MessageToken(MsgThreadRecentFileOnlyReply)}}}, MsgThreadRecent)
	broadcast := reply(pub(MsgThreadRecentBroadcast, -1*hour-40*minute, UserUsernameOnly), MsgThreadRecent)
	broadcast.Broadcast = true

	skipped := pub(MsgSkippedSubtype, -6*hour, UserNoName, Mention(UserNoName))
	skipped.Subtype = SubtypeSkipped
	fileOnly := Message{Key: MsgFileOnly, Channel: ChannelPublic, Offset: -5*hour - 50*minute, User: UserDisplay,
		Files: []File{{ID: FileOnlyFileID, Name: MessageToken(MsgFileOnly)}}}

	botWithUser := Message{Key: MsgBotWithUser, Channel: ChannelPublic, Offset: -7 * hour, BotID: BotWithUser,
		Subtype: SubtypeBotMessage, Text: text(TokenPublic, MsgBotWithUser)}
	botNoUserText := text(TokenPublic, MsgBotNoUser)
	botNoUser := Message{Key: MsgBotNoUser, Channel: ChannelPublic, Offset: -6*hour - 50*minute, BotID: BotNoUser,
		Subtype: SubtypeBotMessage, Text: botNoUserText,
		Blocks: `[{"type":"section","text":{"type":"mrkdwn","text":"` + botNoUserText + `"}}]`}

	unstoredSkipped := reply(pub(MsgThreadUnstoredLatestSkippedReply, -7*hour-50*minute, UserNoName, Mention(UserNoName)), MsgThreadUnstoredLatest)
	unstoredSkipped.Subtype = SubtypeSkipped
	unstoredFileOnly := reply(Message{Key: MsgThreadUnstoredLatestFileOnlyReply, Channel: ChannelPublic, Offset: -7*hour - 52*minute, User: UserDisplay,
		Files: []File{{ID: FileOnlyFileID, Name: MessageToken(MsgThreadUnstoredLatestFileOnlyReply)}}}, MsgThreadUnstoredLatest)

	userAndBotID := pub(MsgUserAndBotID, -6*hour-40*minute, UserDisplay)
	userAndBotID.BotID = BotWithUser

	msgs = append(msgs,
		stale,

		pub(MsgThreadBeyondHorizon, -45*day, UserDisplay),
		reply(pub(MsgThreadBeyondHorizonReply, -45*day+hour, UserRealOnly), MsgThreadBeyondHorizon),
		phase1(reply(pub(MsgThreadBeyondHorizonLateReply, 0, UserUsernameOnly), MsgThreadBeyondHorizon)),

		pub(MsgThreadBetween, -20*day, UserRealOnly),
		reply(pub(MsgThreadBetweenReply, -20*day+hour, UserDisplay), MsgThreadBetween),
		phase1(reply(pub(MsgThreadBetweenLateReply, 0, UserDisplay), MsgThreadBetween)),

		pub(MsgThreadInsideDOld, -10*day, UserUsernameOnly),
		reply(pub(MsgThreadInsideDOldReply, -10*day+hour, UserDisplay), MsgThreadInsideDOld),
		phase1(reply(pub(MsgThreadInsideDOldLateReply, 0, UserRealOnly), MsgThreadInsideDOld)),

		pub(MsgThreadUnstoredLatest, -8*hour, UserRealOnly),
		reply(pub(MsgThreadUnstoredLatestReply, -7*hour-55*minute, UserUsernameOnly), MsgThreadUnstoredLatest),
		unstoredFileOnly,
		unstoredSkipped,

		botWithUser,
		botNoUser,
		userAndBotID,
		skipped,
		fileOnly,
		pub(MsgMentionKnown, -5*hour, UserRealOnly, Mention(UserDisplay)),
		pub(MsgMentionKnownLabel, -4*hour-50*minute, UserDisplay, MentionWithLabel(UserUsernameOnly, MentionLabel)),
		pub(MsgMentionResolved, -4*hour-40*minute, UserDisplay, Mention(UserMentionResolved)),
		pub(MsgMentionFailing, -4*hour-30*minute, UserDisplay, Mention(UserMentionFailing)),

		pub(MsgLateRoot, -3*hour, UserRealOnly),
		phase1(reply(pub(MsgLateRootFirstReply, 0, UserDisplay), MsgLateRoot)),

		pub(MsgThreadRecent, -2*hour, UserDisplay),
		reply(pub(MsgThreadRecentReply, -1*hour-50*minute, UserRealOnly), MsgThreadRecent),
		skippedReply,
		fileOnlyReply,
		broadcast,
		phase1(reply(pub(MsgThreadRecentLateReply, 0, UserRealOnly), MsgThreadRecent)),

		phase1(pub(MsgPhaseTopLevel, 0, UserUsernameOnly)),

		Message{Key: MsgPrivateParent, Channel: ChannelPrivate, Offset: -3 * day, User: UserRealOnly, Text: text(TokenPrivate, MsgPrivateParent)},
		Message{Key: MsgPrivateReply, Channel: ChannelPrivate, Parent: MsgPrivateParent, Offset: -3*day + 10*minute, User: UserUsernameOnly, Text: text(TokenPrivate, MsgPrivateReply)},
		Message{Key: MsgPrivateDeletedUser, Channel: ChannelPrivate, Offset: -2 * day, User: UserDeleted, Text: text(TokenPrivate, MsgPrivateDeletedUser)},
		Message{Key: MsgPrivateOwner, Channel: ChannelPrivate, Offset: -1 * day, User: UserOwner, Text: text(TokenPrivate, MsgPrivateOwner)},
		Message{Key: MsgPrivateLate, Channel: ChannelPrivate, Phase: 1, User: UserUsernameOnly, Text: text(TokenPrivate, MsgPrivateLate)},

		Message{Key: MsgOffAllowlist, Channel: ChannelOffAllowlist, Offset: -1 * day, User: UserDisplay, Text: text(TokenOffAllowlist, MsgOffAllowlist)},
		Message{Key: MsgDMPartner, Channel: DMOwner, Offset: -1 * day, User: UserDMPartner, Text: text(TokenDM, MsgDMPartner)},
		Message{Key: MsgDMOwner, Channel: DMOwner, Offset: -23 * hour, User: UserOwner, Text: text(TokenDM, MsgDMOwner)},
		Message{Key: MsgGroupDM, Channel: GroupDMOwner, Offset: -1 * day, User: UserDisplay, Text: text(TokenGroupDM, MsgGroupDM)},
	)

	return Scenario{
		Team: Team{ID: TeamID, Name: TeamName, Domain: TeamDomain},
		Users: []User{
			{ID: UserOwner, Username: OwnerUsername, RealName: OwnerRealName, DisplayName: OwnerDisplayName},
			{ID: UserDisplay, Username: DisplayUserUsername, RealName: DisplayUserRealName, DisplayName: DisplayUserDisplayName},
			{ID: UserRealOnly, Username: RealOnlyUsername, RealName: RealOnlyRealName},
			{ID: UserUsernameOnly, Username: UsernameOnlyUsername},
			{ID: UserNoName},
			{ID: UserDeleted, Username: DeletedUsername, DisplayName: DeletedDisplayName, Deleted: true},
			{ID: UserBot, Username: BotUserUsername, DisplayName: BotUserDisplayName, IsBot: true, BotID: BotWithUser},
			{ID: UserMentionResolved, Username: MentionResolvedUsername, DisplayName: MentionResolvedDisplayName},
			{ID: UserMentionFailing, Username: MentionFailingUsername, DisplayName: MentionFailingDisplayName},
			{ID: UserDMPartner, Username: DMPartnerUsername, DisplayName: DMPartnerDisplayName},
		},
		Bots: []Bot{
			{ID: BotWithUser, Name: BotWithUserName, UserID: UserBot},
			{ID: BotNoUser, Name: BotNoUserName},
		},
		Conversations: []Conversation{
			{ID: ChannelPublic, Name: ChannelPublicName, Kind: KindPublic,
				Members: []string{UserOwner, UserDisplay, UserRealOnly, UserUsernameOnly, UserNoName, UserBot}},
			{ID: ChannelPrivate, Name: ChannelPrivateName, Kind: KindPrivate,
				Members: []string{UserOwner, UserRealOnly, UserUsernameOnly, UserDeleted}},
			{ID: ChannelOffAllowlist, Name: ChannelOffAllowlistName, Kind: KindPublic,
				Members: []string{UserOwner, UserDisplay, UserRealOnly}},
			{ID: DMOwner, Kind: KindIM, Members: []string{UserOwner, UserDMPartner}},
			{ID: GroupDMOwner, Name: GroupDMOwnerName, Kind: KindMPIM,
				Members: []string{UserOwner, UserDisplay, UserDMPartner}},
		},
		Messages:         msgs,
		UserLookupErrors: map[string]string{UserMentionFailing: ErrUserNotFound},
	}
}

// WithChannelReaders adds UserDMBotPrivate to a DefaultScenario-derived
// scenario and joins it and UserBot to ChannelPublic and ChannelPrivate.
// Use it after composing RescanScenario, AttributionScenario or a local
// message/timing variant; it leaves messages, phases and all other memberships
// unchanged. The concise harness Reader (UserBot) can read both channels;
// testkit.SlackChannelReaders configures both distinct Readers.
//
// Repeated application adds no duplicate user or membership. Changed slices
// are copied so the supplied scenario's users and membership lists stay intact.
func WithChannelReaders(sc Scenario) Scenario {
	sc.Users = slices.Clone(sc.Users)
	if !slices.ContainsFunc(sc.Users, func(u User) bool { return u.ID == UserDMBotPrivate }) {
		sc.Users = append(sc.Users, User{
			ID: UserDMBotPrivate, Username: DMBotPrivateUsername,
			DisplayName: DMBotPrivateDisplayName, IsBot: true,
		})
	}
	sc.Conversations = slices.Clone(sc.Conversations)
	for i := range sc.Conversations {
		c := &sc.Conversations[i]
		if c.ID != ChannelPublic && c.ID != ChannelPrivate {
			continue
		}
		c.Members = slices.Clone(c.Members)
		for _, id := range []string{UserBot, UserDMBotPrivate} {
			if !slices.Contains(c.Members, id) {
				c.Members = append(c.Members, id)
			}
		}
	}
	return sc
}

// DMListScenario extends DefaultScenario with the Reader DM family. Readers
// UserDMBotPublic and UserDMBotPrivate join their respective channels, DMs
// with UserOwner, the shared DMBotToBot and GroupDMBots. The public Reader
// also joins DMNonBot with UserDMNonBot, a person in no channel. UserDMBotAdd
// authors a channel message but belongs to no Reader-visible conversation,
// supplying a known zero-visible caller. Other DM populations remain available
// to test that conversations outside every Reader listing are not requested.
func DMListScenario() Scenario {
	sc := DefaultScenario()
	bot := func(id, username, display string) User {
		return User{ID: id, Username: username, DisplayName: display, IsBot: true}
	}
	unknownFlag := bot(UserDMBotUnknownFlag, DMBotUnknownFlagUsername, DMBotUnknownFlagDisplay)
	unknownFlag.BotFlagAbsent = true
	integration := bot(UserDMBotIntegration, DMBotIntegrationUsername, DMBotIntegrationDisplay)
	integration.BotID = BotDMIntegration
	sc.Users = append(sc.Users,
		bot(UserDMBotPublic, DMBotPublicUsername, DMBotPublicDisplayName),
		bot(UserDMBotPrivate, DMBotPrivateUsername, DMBotPrivateDisplayName),
		bot(UserDMBotOffAllowlist, DMBotOffAllowlistUsername, DMBotOffAllowlistDisplay),
		unknownFlag,
		integration,
		bot(UserDMBotAdd, DMBotAddUsername, DMBotAddDisplayName),
		User{ID: UserDMNonBot, Username: DMNonBotUsername, DisplayName: DMNonBotDisplayName},
		bot(UserDMBotOnlyExcluded, DMBotOnlyExcludedUsername, DMBotOnlyExcludedDisplay),
		bot(UserDMBotRoster, DMBotRosterUsername, DMBotRosterDisplayName),
	)
	sc.Bots = append(sc.Bots, Bot{ID: BotDMIntegration, Name: BotDMIntegrationName, UserID: UserDMBotIntegration})

	inChannel := map[string][]string{
		ChannelPublic:       {UserDMBotPublic, UserDMBotUnknownFlag, UserDMBotOnlyExcluded, UserDMBotRoster},
		ChannelPrivate:      {UserDMBotPrivate},
		ChannelOffAllowlist: {UserDMBotOffAllowlist},
	}
	for i := range sc.Conversations {
		c := &sc.Conversations[i]
		c.Members = append(c.Members, inChannel[c.ID]...)
	}

	dm := func(id string, members ...string) Conversation {
		return Conversation{ID: id, Kind: KindIM, Members: members}
	}
	sc.Conversations = append(sc.Conversations,
		dm(DMBotPublic, UserOwner, UserDMBotPublic),
		dm(DMBotPrivate, UserOwner, UserDMBotPrivate),
		dm(DMBotOffAllowlist, UserOwner, UserDMBotOffAllowlist),
		dm(DMBotUnknownFlag, UserOwner, UserDMBotUnknownFlag),
		dm(DMBotIntegration, UserOwner, UserDMBotIntegration),
		dm(DMBotAdd, UserOwner, UserDMBotAdd),
		dm(DMNonBot, UserDMBotPublic, UserDMNonBot),
		dm(DMBotOnlyExcluded, UserOwner, UserDMBotOnlyExcluded),
		dm(DMSelf, UserOwner, UserOwner),
		dm(DMBotToBot, UserDMBotPublic, UserDMBotPrivate),
		Conversation{ID: GroupDMBots, Name: GroupDMBotsName, Kind: KindMPIM,
			Members: []string{UserOwner, UserDMBotPublic, UserDMBotPrivate}},
	)

	msg := func(key MessageKey, channel, token, user string) Message {
		return Message{Key: key, Channel: channel, Offset: -12 * hour, User: user, Text: text(token, key)}
	}
	integrationMsg := Message{Key: MsgDMBotIntegration, Channel: DMBotIntegration, Offset: -12 * hour,
		BotID: BotDMIntegration, Subtype: SubtypeBotMessage, Text: text(TokenDMBotIntegration, MsgDMBotIntegration)}
	sc.Messages = append(sc.Messages,
		msg(MsgDMBotPublic, DMBotPublic, TokenDMBotPublic, UserDMBotPublic),
		msg(MsgDMBotPrivate, DMBotPrivate, TokenDMBotPrivate, UserDMBotPrivate),
		msg(MsgDMBotOffAllowlist, DMBotOffAllowlist, TokenDMBotOffAllowlist, UserDMBotOffAllowlist),
		msg(MsgDMBotUnknownFlag, DMBotUnknownFlag, TokenDMBotUnknownFlag, UserDMBotUnknownFlag),
		integrationMsg,
		msg(MsgDMBotAdd, DMBotAdd, TokenDMBotAdd, UserDMBotAdd),
		msg(MsgDMNonBot, DMNonBot, TokenDMNonBot, UserDMNonBot),
		msg(MsgDMZeroVisiblePoster, ChannelPublic, TokenPublic, UserDMBotAdd),
		msg(MsgDMBotOnlyExcluded, DMBotOnlyExcluded, TokenDMBotOnlyExcluded, UserDMBotOnlyExcluded),
		msg(MsgDMSelf, DMSelf, TokenDMSelf, UserOwner),
		msg(MsgDMBotToBot, DMBotToBot, TokenDMBotToBot, UserDMBotPublic),
		msg(MsgGroupDMBots, GroupDMBots, TokenGroupDMBots, UserDMBotPublic),
	)
	return sc
}

// RescanScenario returns DefaultScenario extended with the rescan family, for tests of the trailing rescan's edits and
// deletes. Every message is in ChannelPublic, revealed at phase 0, and
// placed against RescanWindow (the default rescan_window) days clear of
// its start and of the newest minutes:
//
//   - inside the window (about two days old): MsgRescanTop; the thread
//     MsgRescanThread with MsgRescanThreadReply and
//     MsgRescanThreadSecondReply; the thread MsgRescanGoneThread with
//     MsgRescanGoneThreadReply; MsgRescanOldParentReply, the in-window
//     reply under MsgRescanOldParent; MsgRescanMention, mentioning
//     UserMentionFailing (whose users.info fails until
//     ClearUserLookupError);
//   - between the window and ShortRereadWindow (ten to twelve days
//     old): MsgRescanOutside, MsgRescanOldParent and its older reply
//     MsgRescanOutsideReply;
//   - inside the window under MsgThreadBeyondHorizon, a parent beyond
//     Horizon: MsgRescanBeyondHorizonReply and
//     MsgRescanBeyondHorizonSecondReply (the backfill stores them; no
//     rescan reads them).
//
// Every text is TokenPublic and the message's MessageToken (and the
// mention); a source edit in a test writes EditedToken. The controls
// apply the mutations: EditText, MarkEdited (an edit that keeps the
// text), DeleteMessage (a message, a reply, or a parent that becomes a
// tombstone) and DeleteThread.
//
// The older band (a D shorter than the horizon) needs no addition:
// ShortRereadWindow is the test D, between RescanWindow and Horizon;
// MsgThreadBetween and MsgThreadBetweenReply are already-fetched
// messages between it and the horizon, and a late reply to
// MsgThreadBetween is MsgThreadBetweenLateReply (phase 1) or one a test
// posts with Post.
//
// No user, conversation, member or later phase is added.
func RescanScenario() Scenario {
	sc := DefaultScenario()
	pub := func(key MessageKey, off time.Duration, user string, parent MessageKey, extra ...string) Message {
		return Message{Key: key, Channel: ChannelPublic, Parent: parent, Offset: off, User: user, Text: text(TokenPublic, key, extra...)}
	}
	inside := -2 * day
	sc.Messages = append(sc.Messages,
		pub(MsgRescanOldParent, -12*day, UserRealOnly, ""),
		pub(MsgRescanOutsideReply, -11*day, UserDisplay, MsgRescanOldParent),
		pub(MsgRescanOutside, -10*day, UserUsernameOnly, ""),

		pub(MsgRescanTop, inside, UserDisplay, ""),
		pub(MsgRescanThread, inside+hour, UserRealOnly, ""),
		pub(MsgRescanThreadReply, inside+2*hour, UserDisplay, MsgRescanThread),
		pub(MsgRescanThreadSecondReply, inside+3*hour, UserUsernameOnly, MsgRescanThread),
		pub(MsgRescanOldParentReply, inside+4*hour, UserDisplay, MsgRescanOldParent),
		pub(MsgRescanMention, inside+5*hour, UserDisplay, "", Mention(UserMentionFailing)),
		pub(MsgRescanGoneThread, inside+6*hour, UserRealOnly, ""),
		pub(MsgRescanGoneThreadReply, inside+7*hour, UserDisplay, MsgRescanGoneThread),
		pub(MsgRescanBeyondHorizonReply, inside+8*hour, UserRealOnly, MsgThreadBeyondHorizon),
		pub(MsgRescanBeyondHorizonSecondReply, inside+9*hour, UserDisplay, MsgThreadBeyondHorizon),
	)
	return sc
}

// AttributionScenario returns DefaultScenario extended with the
// attribution family, for tests of how a message's
// author is resolved when it is not a plain user post:
//
//   - bots: BotDeleted (deleted, no user) and BotLookupFailing, whose
//     bots.info answers ErrBotNotFound (BotLookupErrors);
//   - ChannelPublic, phase 0: MsgUnattributed, a message with neither
//     `user` nor `bot_id` (Message.Unattributed), and the bot-ID-only
//     messages MsgBotDeleted and MsgBotLookupFailing.
//
// No member, conversation or later phase is added.
func AttributionScenario() Scenario {
	sc := DefaultScenario()
	sc.Bots = append(sc.Bots,
		Bot{ID: BotDeleted, Name: BotDeletedName, Deleted: true},
		Bot{ID: BotLookupFailing, Name: BotLookupFailingName},
	)
	sc.BotLookupErrors = map[string]string{BotLookupFailing: ErrBotNotFound}
	bot := func(key MessageKey, off time.Duration, botID string) Message {
		return Message{Key: key, Channel: ChannelPublic, Offset: off, BotID: botID,
			Subtype: SubtypeBotMessage, Text: text(TokenPublic, key)}
	}
	sc.Messages = append(sc.Messages,
		Message{Key: MsgUnattributed, Channel: ChannelPublic, Offset: -3*hour - 30*minute, Unattributed: true,
			Text: text(TokenPublic, MsgUnattributed)},
		bot(MsgBotDeleted, -3*hour-20*minute, BotDeleted),
		bot(MsgBotLookupFailing, -3*hour-10*minute, BotLookupFailing),
	)
	return sc
}

// BotScenario extends the default through DMListScenario with two Readers
// (UserDMBotPublic and UserDMBotPrivate), shared public/private/group-DM
// memberships, an exclusive public channel, an archived shared channel and
// a self-DM. DMBotToBot is shared with caller-relative partners. A second
// workspace has BotWorkspaceUser, BotWorkspaceBot and BotWorkspaceChannel,
// plus overlapping channel/user/bot IDs with distinct data to check isolation.
// No default scenario entry changes unless this variant is requested.
func BotScenario() Scenario {
	sc := DMListScenario()
	for i := range sc.Conversations {
		c := &sc.Conversations[i]
		switch c.ID {
		case ChannelPublic:
			c.Members = append(c.Members, UserDMBotPrivate)
		case ChannelPrivate:
			c.Members = append(c.Members, UserDMBotPublic)
		}
	}
	sc.Conversations = append(sc.Conversations,
		Conversation{ID: BotChannelExclusive, Name: BotChannelExclusiveName, Kind: KindPublic, Members: []string{UserDMBotPublic}},
		Conversation{ID: BotChannelArchived, Name: BotChannelArchivedName, Kind: KindPublic, Archived: true, Members: []string{UserDMBotPublic, UserDMBotPrivate}},
		Conversation{ID: BotDMSelf, Kind: KindIM, Members: []string{UserDMBotPublic, UserDMBotPublic}},
	)
	for _, entry := range []struct {
		key     MessageKey
		channel string
	}{
		{MsgBotExclusive, BotChannelExclusive}, {MsgBotArchived, BotChannelArchived}, {MsgBotSelf, BotDMSelf},
	} {
		sc.Messages = append(sc.Messages, Message{Key: entry.key, Channel: entry.channel, User: UserDMBotPublic,
			Offset: -hour, Text: text(TokenPublic, entry.key)})
	}
	sc.Workspaces = []Scenario{{
		Team: Team{ID: BotTeamID, Name: BotTeamName, Domain: BotTeamDomain},
		Users: []User{
			{ID: BotWorkspaceUser, Username: BotWorkspaceUsername, IsBot: true, BotID: BotWorkspaceBot},
			{ID: UserDisplay, Username: BotWorkspaceUsername},
		},
		Bots: []Bot{
			{ID: BotWorkspaceBot, Name: BotWorkspaceBotName, UserID: BotWorkspaceUser},
			{ID: BotNoUser, Name: BotWorkspaceBotName},
		},
		Conversations: []Conversation{
			{ID: BotWorkspaceChannel, Name: BotWorkspaceChannelName, Kind: KindPublic, Members: []string{BotWorkspaceUser}},
			{ID: ChannelPublic, Name: BotWorkspaceChannelName, Kind: KindPublic, Members: []string{BotWorkspaceUser}},
		},
		Messages: []Message{
			{Key: MsgBotWorkspace, Channel: BotWorkspaceChannel, User: BotWorkspaceUser, Offset: -hour, Text: text(TokenPublic, MsgBotWorkspace)},
			{Key: MsgBotWorkspaceShared, Channel: ChannelPublic, User: BotWorkspaceUser, Offset: -hour, Text: BotWorkspaceSharedText},
		},
	}}
	return sc
}

// DMHistoryMessageCount is the full DMNonBot history in DMHistoryScenario.
const DMHistoryMessageCount = 10

// DMHistoryScenario extends BotScenario with older DMNonBot messages for
// multi-page recovery from an unavailable conversation.
func DMHistoryScenario() Scenario {
	sc := BotScenario()
	for i := 1; i < DMHistoryMessageCount; i++ {
		key := MessageKey(string(MsgDMNonBot) + "-older-" + strconv.Itoa(i))
		sc.Messages = append(sc.Messages, Message{Key: key, Channel: DMNonBot, User: UserDMNonBot,
			Offset: -time.Duration(i+1) * hour, Text: text(TokenDMNonBot, key)})
	}
	return sc
}

// CutoverScenario retains the DM family's memberships and adds three channels
// with short histories. The second workspace comes unchanged from BotScenario.
// Existing scenarios and every existing message remain unchanged.
func CutoverScenario() Scenario {
	sc := DMListScenario()
	sc.Workspaces = BotScenario().Workspaces
	sc.Conversations = append(sc.Conversations,
		Conversation{ID: CutoverSteadyChannel, Name: Stem + "-cutover-steady", Kind: KindPublic, Members: []string{UserOwner, UserDMBotPublic}},
		Conversation{ID: CutoverWalkChannel, Name: Stem + "-cutover-walk", Kind: KindPrivate, Members: []string{UserOwner, UserDMBotPrivate}},
		Conversation{ID: CutoverDroppedChannel, Name: Stem + "-cutover-dropped", Kind: KindPublic, Members: []string{UserOwner}},
	)
	for _, channel := range []string{CutoverSteadyChannel, CutoverWalkChannel, CutoverDroppedChannel, ChannelOffAllowlist, DMBotPublic, DMBotOffAllowlist} {
		root, reply := CutoverRoot(channel), CutoverReply(channel)
		sc.Messages = append(sc.Messages,
			Message{Key: root, Channel: channel, User: UserOwner, Offset: -10 * minute, Text: text(TokenPublic, root)},
			Message{Key: reply, Channel: channel, User: UserOwner, Parent: root, Offset: -9 * minute, Text: text(TokenPublic, reply)},
		)
	}
	for _, m := range []Message{
		{Key: MsgCutoverOld, Channel: CutoverSteadyChannel, Offset: -60 * day},
		{Key: MsgCutoverWalkOld, Channel: CutoverWalkChannel, Offset: -60 * day},
		{Key: MsgCutoverWalkMiddle, Channel: CutoverWalkChannel, Offset: -45 * day},
		{Key: MsgCutoverWalkTop, Channel: CutoverWalkChannel, Offset: -5 * minute},
	} {
		m.User, m.Text = UserOwner, text(TokenPublic, m.Key)
		sc.Messages = append(sc.Messages, m)
	}
	return sc
}
