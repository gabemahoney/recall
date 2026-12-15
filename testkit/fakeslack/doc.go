// Package fakeslack is a fake Slack Web API for hermetic tests: an httptest server whose data comes only from the
// constants and the scenario in this package. Untagged tests reach
// Slack only through it, never the network.
//
// # Why a leaf package
//
// It imports only the standard library. testkit imports
// internal/ingest/slack, so tests inside the Slack packages cannot
// import testkit; they, external test packages, testkit and the
// acceptance tests can all import this package without a cycle.
//
// # Starting it
//
//	clock := testkit.NewTestClock(time.Time{})
//	token := testkit.NewSlackUserToken(t)
//	fake := fakeslack.Start(t, fakeslack.Options{Token: token.Reveal(), Now: clock.Now})
//	// point the connector at fake.URL()
//
// Start registers Close with t.Cleanup. The token is generated at run
// time by testkit; the fake holds no token constant and never logs,
// records or echoes a token. URL ends in APIPath, so a method's URL is
// URL()+method, as with https://slack.com/api/. Requests may be GET or
// POST with form or query parameters; the token is read from
// `Authorization: Bearer …` or the `token` parameter.
//
// # Bot tokens and workspaces
//
// Options.Tokens accepts Token values: a runtime Value, a unique safe Name,
// TeamID and bot UserID. Omit Options.Token for bot-only setup, or supply both
// for mixed tests. The legacy Token follows Scenario.Owner and SetOwner;
// named bots keep their own identities. Scenario.Workspaces adds independent
// Scenario data sets keyed by Team.ID; Owner may be empty for bot-only data.
// IDs may overlap between teams. Nested workspaces are refused.
//
// BotScenario is the opt-in multi-bot fixture. Its primary Readers are
// UserDMBotPublic and UserDMBotPrivate. BotFirstConversations and
// BotSecondConversations give their complete all-kind sets. BotWorkspaceUser
// is in a second team, BotTeamID. The variant reuses the DM family and adds
// shared, exclusive and archived channels and a bot self-DM; DefaultScenario
// and DMListScenario stay unchanged.
//
// auth.test reports the presented token's bot and team. A bot lists only its
// own memberships, even with a different user parameter; types, archive
// filtering and paging still apply. Each IM's user is relative to that bot,
// including the self-DM and the two bots' shared DM. Channel methods require
// membership: a same-team public channel outside it answers ErrNotInChannel;
// other inaccessible or unknown conversations answer ErrChannelNotFound.
// users.info and bots.info see the whole token workspace, never another team.
//
// Bot cursors are bound to the exact presented credential, including distinct
// credentials for the same bot. They contain only method, keyset position and
// an internal generation, never token bytes. Legacy cursors keep their format.
// RepeatListingCursor(name, n) repeats the incoming cursor on the next n
// continuation listing pages; zero clears it, and other tokens are unaffected.
//
// AcceptBotToken adds a credential; RevokeNamedToken revokes just that name;
// RotateToken atomically accepts a fresh value/name and revokes the old one.
// A replacement may name a different bot or team. Repeating an accepted value
// for the same bot/team retains its first name and cursor identity. Different
// values require different names, which remain reserved after revocation.
// AddMember, RemoveMember and Members accept an optional team ID (the primary
// team by default). Other scenario-data controls target the primary team.
//
// SetTokenFault(name, method, channel, fault) persists a TokenFault;
// TokenFaultNext adds a finite count, and ClearTokenFault removes that entry.
// Empty channel matches the whole method, including auth/listing/lookups.
// Status defaults to 200; Error is the Slack code. RetryAfter nil omits the
// header, otherwise it supplies the exact header text. Needed accepts any JSON
// value, including malformed scope lists, for missing_scope tests.
// Fault order is: unknown method, global 429, global 5xx, authentication,
// scoped channel fault, scoped method fault, global conversation fault, handler.
// A consumed global fault leaves scoped counts untouched; a scoped clear leaves
// peer tokens and global faults alone.
//
// TokenCount(name, method) and TokenCounts(name) count every request, including
// errors and retries. Requests adds TokenName, TeamID and UserID to the existing
// timestamped log. Revoked credentials retain their identity; unknown ones use
// UnknownTokenName and no identity. Legacy credentials use OwnerTokenName.
// Names are test-chosen labels, never credentials; all aggregate observations
// retain their previous meaning.
//
// # Methods
//
// Methods lists the eight served methods: auth.test,
// conversations.history, conversations.replies, conversations.members,
// conversations.info, users.info, bots.info and users.conversations.
// Responses use Slack's `ok`/`error` envelope, `has_more` and
// `response_metadata.next_cursor`, and Slack's field names: message
// `ts`, `thread_ts`, `latest_reply`, `reply_count`, `user`, `bot_id`,
// `subtype`, `text`, `blocks`, `files`, `user_profile` and `edited`;
// user `name`, `real_name`, `profile.display_name`, `is_bot` and
// `deleted` (`is_bot` omitted for a user whose bot flag is unknown,
// User.BotFlagAbsent); conversation `name` and the kind flags `is_channel`,
// `is_group`, `is_private`, `is_im` and `is_mpim`; bot `user_id`.
//
//   - Paging: every paged method (history, replies, members,
//     users.conversations) pages at Options.PageSize (DefaultPageSize,
//     3, unless set); a request's `limit` can lower it. Cursors are
//     keyset positions, so a page fetched after a reveal or a member
//     change never repeats or skips an item that was already there. The
//     last page has an empty next cursor.
//   - conversations.history: top-level messages and broadcast replies
//     inside `oldest`/`latest` (exclusive unless `inclusive`; an absent
//     `latest` is unbounded). With `latest` sent, or neither bound,
//     they come newest first and paging walks backwards. With only
//     `oldest` sent they come oldest first and paging walks forwards
//     from `oldest`: Slack returns the messages closest to `oldest` in
//     that case (its legacy history docs: "allowing you to page forward
//     through history"); the order within a page is undocumented and
//     the fake picks oldest first, so a connector that depends on page
//     order is caught. A connector sends explicit bounds and never
//     depends on page order. A cursor from one walk direction is
//     ErrInvalidCursor in the other.
//   - conversations.replies: for `ts` naming a visible top-level
//     message or any visible reply in its thread (as Slack documents),
//     every page starts with that root, whatever the bounds, followed
//     by up to a page of its replies inside the bounds, oldest first.
//     Slack repeats the root at the head of every page (slackdump strips
//     it from the second page on), and the root comes on top of the
//     page size: `limit` counts replies only, so a page holds up to
//     page size + 1 messages. An unthreaded message returns just
//     itself. A missing, malformed or unknown `ts` answers
//     ErrThreadNotFound, as Slack documents ("Value for ts was missing
//     or invalid"). A root carries `thread_ts`, `reply_count` and
//     `latest_reply` only while it has a visible reply (a reply hidden
//     by HideReply still counts, a deleted one does not).
//   - Deletes: a deleted message (DeleteMessage) is served by neither
//     method and is no conversations.replies handle (ErrThreadNotFound),
//     except a deleted parent that still has replies: Slack keeps it as
//     a tombstone, served in history and at the head of its replies with
//     subtype SubtypeTombstone, text TombstoneText, `hidden` true, its
//     thread fields and no author. A deleted thread (DeleteThread) is
//     gone whole: its root and replies are not served, and
//     conversations.replies naming any of them answers
//     ErrThreadNotFound.
//   - users.conversations with a legacy token: the conversations `user` (default the token
//     owner) is in, filtered by `types` (default public_channel) and
//     `exclude_archived`, sorted by ID. For another user, a non-public
//     conversation is listed only when the token owner is a member too
//     (Slack: "Non-public channels are restricted to those where the
//     calling user shares membership").
//   - Kind flags follow Slack's conversation object: a private channel
//     with a LegacyPrivatePrefix (G) ID has `is_channel` false and
//     `is_group` true, any other private channel `is_channel` true;
//     every non-public kind has `is_private` true. A conversation's
//     kind is read from these flags, never from its ID prefix: the
//     default scenario's private channel is G-prefixed and its group DM
//     C-prefixed.
//   - With a legacy token, a private channel, 1:1 DM or group DM is visible only while the
//     token owner is a member; otherwise every channel method answers
//     ErrChannelNotFound, as for an unknown ID. A public channel is
//     always visible to a legacy owner token.
//   - Errors: ErrNotAuthed (no token), ErrInvalidAuth (any other token),
//     ErrTokenRevoked, ErrChannelNotFound, ErrUserNotFound,
//     ErrBotNotFound, ErrThreadNotFound, ErrInvalidCursor and the other
//     Err constants; ErrUnknownMethod for a method not served.
//
// # Clock and data
//
// Options.Now is the test's clock (testkit.TestClock.Now). A phase-0
// message's ts is the clock's reading at Start (Anchor) plus its
// Message.Offset; a later-phase message's ts is the clock's reading when
// AdvancePhase reveals it plus its Offset; a posted message's ts is the
// reading at Post. Each ts is unique within its conversation. Tests name
// messages by MessageKey constants and read their ts with TS or MustTS.
//
// DefaultScenario is the default scenario data; its doc lists every family:
// thread timing relative to D and the horizon (Horizon,
// ShortRereadWindow, RecentWindow), a message that becomes a parent only
// when its first reply arrives, a broadcast reply, a thread whose
// newest replies are file-only then skip-list (so its `latest_reply` is
// not a stored reply), mention resolution (a known user, a user first
// resolved through users.info, a user whose lookup fails), skipped
// messages (a skip-list subtype and a file-only post, top-level and as
// replies), posters (each name-precedence step, a deleted user, a bot
// user, a bot with and without a user, a message with both `user` and
// `bot_id`, a stale embedded profile name), member sets larger than a
// page, a channel tests leave off the allowlist, and a 1:1 DM and a
// group DM of the owner. Every ID is a placeholder; every name and text carries Stem
// and each message's text its MessageToken, so a lexical lookup finds
// exactly one message. AllIDLiterals and AllTextLiterals feed the
// no-corpus-literals deny-set.
//
// AttributionScenario is the attribution variant: the default
// scenario plus a deleted bot, a bot whose bots.info fails, a
// bot-ID-only message of each, and a message with neither `user` nor
// `bot_id`. A scenario message must name a user or a bot unless it sets
// Message.Unattributed, so no message loses its author by mistake.
//
// DMListScenario is the DM variant: the default scenario plus
// the token owner's 1:1 DMs with bots in allowlisted channels, with a
// bot only in a channel tests leave off the allowlist, with a bot whose
// bot flag is unknown, with an integration-style bot, with a bot meant
// for dm_bots_add, with a human meant for a list and with a bot meant
// to be left out of dm_bots_only; a bot in a channel with no DM (a
// caller roster); the owner's self-DM; a bot-to-bot DM the owner is not
// in; and a group DM of the owner with two bots. UserDMPartner and
// DMOwner are its human DM partner and human DM. A 1:1 DM's
// conversations.members answers its two parties (the owner alone for
// the self-DM), and its conversation object's `user` is the party who
// is not the owner (the owner, for the self-DM). The family is opt-in:
// only a test passing it as Options.Scenario sees it. Each DM holds one
// message, and a single item is never chunked, so a test that needs a
// DM's chunks adds messages with Post.
//
// RescanScenario is the rescan variant: the default scenario
// plus ChannelPublic messages placed against RescanWindow (the default
// rescan_window): a top-level message, two threads and a reply under a
// parent older than the window, all inside it; a message mentioning
// UserMentionFailing inside it; a top-level message and a reply
// between the window and ShortRereadWindow; and two replies inside the
// window under the parent beyond Horizon. A test edits a message's
// text to EditedToken, so the old and the new text are each found by
// their own token. Its doc also names the existing data of the older band
// (ShortRereadWindow as the test D, MsgThreadBetween and its replies).
//
// # Controls
//
// Each control takes the test's tb and fails it on an unknown key, user,
// conversation or method. A change is visible on the next request.
//
//   - AdvancePhase: reveal the next phase's messages and replies,
//     keeping each root's `reply_count` and `latest_reply` consistent.
//   - Post: add a message or reply at the clock's current reading.
//   - EditText: change a message's source text (and mark it `edited`).
//   - MarkEdited: mark a message `edited` and keep its text (an edit
//     that saved the same text).
//   - DeleteMessage: delete a message or a reply at the source; a parent
//     that still has replies becomes a tombstone and its replies stay.
//   - DeleteThread: delete a parent and all its replies at once.
//   - HideReply: stop serving a reply, as if deleted, while its root's
//     `reply_count` and `latest_reply` still count it.
//   - RenameUser: change a user's display name.
//   - SetBotFlag: make users.info report a user's `is_bot` true or
//     false, or omit it (BotFlagTrue, BotFlagFalse, BotFlagAbsent).
//   - SetUserLookupError, ClearUserLookupError: make users.info fail or
//     succeed for an ID.
//   - SetBotLookupError, ClearBotLookupError: the same for bots.info
//     (Scenario.BotLookupErrors sets them from Start).
//   - SetOwner: change the token owner auth.test reports.
//   - AddMember, RemoveMember: change a conversation's members.
//
// # Fault injection
//
// Injected responses are counted and logged like any other request.
//
//   - RateLimitNext(method, n, seconds): the next n requests to method
//     answer HTTP 429 with `Retry-After: seconds` (before the token
//     check); other methods are unaffected.
//   - FailNext(method, n, status): the next n requests answer a 5xx.
//   - RevokeToken: every token accepted so far answers ErrTokenRevoked
//     on every method, for good. AcceptToken accepts a replacement the
//     test generated at run time.
//   - SetConversationError(method, channel, code),
//     ClearConversationError: method answers code for that conversation
//     only. method must take a `channel` (conversations.history,.replies, .members, .info); naming auth.test, users.info,
//     bots.info or users.conversations fails the test.
//
// Without scoped faults, a request is answered in this order: unknown method, armed 429,
// an armed 5xx, the token check, a per-conversation error, the method.
//
// # Observation
//
//   - Count(method), Counts, Total: per-method counters of every request
//     received, whatever the answer. Accounting tests compare the
//     connector's recorded per-method counts with these.
//   - Requests: the ordered request log; each entry has the method, the
//     clock's reading, the asserted parameters (channel, cursor, limit,
//     oldest, latest, inclusive, ts, user, bot, types) and the HTTP
//     status and Slack error answered. It never holds a token.
//   - UsersInfoIDs, UsersInfoAsked: every ID users.info was asked about.
//     A "never looked up" assertion (a human DM partner, say) reads this
//     record; pair it with a premise that a lookup it should hold did
//     happen, so an empty record cannot pass for the wrong reason.
//   - Request.Types is the `types` a users.conversations request sent,
//     so a test can check that DM discovery asks for 1:1 DMs only.
//   - UnknownMethods: every method called that is not served.
//
// # Extending
//
// Extension is additive: an existing constant (ID, name, key), an
// existing scenario entry and each of its attributes (offset, phase,
// author, subtype, text, files, members), a counter and a control never
// change value or meaning. self-tests and acceptance tests
// enumerate the default scenario: ChannelPublic's whole history and
// its phase-1 set, each thread's replies and `reply_count`, the member
// sets, and users.conversations for UserOwner and UserDMPartner over
// every type. So:
//
//   - A new scenario puts its data in a variant scenario: an
//     exported function in this package named for its family (for
//     example DMListScenario) that starts from DefaultScenario(),
//     appends, and is passed as Options.Scenario. A variant may add
//     users, bots, conversations of any Kind, members, messages
//     (including in existing conversations) and later phases (a
//     Message.Phase greater than any so far); tests on the default
//     scenario never see it.
//   - DefaultScenario itself may gain only what no existing assertion
//     enumerates: a user, a bot, or a whole new conversation of which
//     neither UserOwner nor UserDMPartner is a member, with its own
//     members and messages. Never a message, reply, member or phase in
//     an existing conversation, a conversation either of those users is
//     in, or a phase above 1.
//   - New constants: IDs of the C0EXAMPLE01 shape in a block no other
//     fixture in the repository uses (this family owns 7x and, for
//     DMListScenario, 9x except C0EXAMPLE90; BotScenario owns its 8x
//     additions; 59 is for absent IDs;
//     check the others by searching the repository);
//     names and texts carrying Stem; every new ID in AllIDLiterals.
//   - A message attribute: add a Message field and render it in wire.
//   - A control or an injection point: add a Server method that changes
//     state under mu; an injection keyed by method applies to every
//     served method (a per-conversation one to every method that takes
//     a `channel`).
//   - A method: add its name constant to Methods, its handler to
//     handlers and, when it takes a `channel`, its name to
//     channelMethods; routing, counting, logging, the token check and
//     fault injection apply unchanged.
package fakeslack
