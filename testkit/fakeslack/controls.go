package fakeslack

import (
	"encoding/json"
	"net/http"
	"sort"
	"strings"
	"testing"
)

// Scenario controls. Each takes the calling test's tb and fails it on
// misuse (an unknown key, user, conversation or method), so a test
// never checks an error. Every change is visible on the next request.

// Phase returns the current phase (0 until the first AdvancePhase).
func (s *Server) Phase() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.st.phase
}

// AdvancePhase reveals every message of the next phase, each at the
// clock's current reading plus its Offset, and returns the new phase.
// A revealed reply updates its root's `reply_count` and `latest_reply`
// and, for a root that had none, makes it a thread parent.
func (s *Server) AdvancePhase(tb testing.TB) int {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.phase++
	s.st.reveal(s.st.phase, s.now())
	return s.st.phase
}

// Post adds m and reveals it at once at the clock's current reading
// (m.Phase and m.Offset are ignored), returning its ts. m.Key must be
// new; a reply's Parent must be a revealed top-level message.
func (s *Server) Post(tb testing.TB, m Message) string {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	m.Phase, m.Offset = s.st.phase, 0
	if p := s.st.msgs[m.Parent]; m.Parent != "" && (p == nil || !p.revealed || p.deleted) {
		tb.Fatalf("fakeslack.Post %q: parent %q is not a revealed message that is still there", m.Key, m.Parent)
	}
	if err := s.st.addMessage(m); err != nil {
		tb.Fatalf("fakeslack.Post: %v", err)
	}
	ms := s.st.msgs[m.Key]
	s.st.place(s.st.convs[m.Channel], ms, s.now().UnixMicro())
	return formatTS(ms.micros)
}

// TS returns the ts of the message key names, and false while it is
// not revealed. It fails tb for an unknown key.
func (s *Server) TS(tb testing.TB, key MessageKey) (string, bool) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.message(tb, key)
	if !ms.revealed {
		return "", false
	}
	return formatTS(ms.micros), true
}

// MustTS returns the ts of a revealed message, failing tb otherwise.
func (s *Server) MustTS(tb testing.TB, key MessageKey) string {
	tb.Helper()
	ts, ok := s.TS(tb, key)
	if !ok {
		tb.Fatalf("fakeslack.MustTS: message %q is not revealed", key)
	}
	return ts
}

// Text returns the current source text of the message key names.
func (s *Server) Text(tb testing.TB, key MessageKey) string {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.message(tb, key).Text
}

// EditText changes a message's source text and marks it `edited` at
// the clock's current reading.
func (s *Server) EditText(tb testing.TB, key MessageKey, text string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.message(tb, key)
	ms.Text = text
	ms.editedMicros = s.now().UnixMicro()
}

// MarkEdited marks a message `edited` at the clock's current reading
// and leaves its text as it is: Slack records an edit that saved the
// same text.
func (s *Server) MarkEdited(tb testing.TB, key MessageKey) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.message(tb, key).editedMicros = s.now().UnixMicro()
}

// DeleteMessage deletes a revealed message at the source, as a Slack
// user deleting it does:
//
//   - a reply is no longer served (conversations.replies, and
//     conversations.history for a broadcast reply) and no longer counted:
//     its root's `reply_count` and `latest_reply` follow the replies left.
//     Deleting the last reply of a tombstoned parent removes the
//     tombstone too;
//   - a top-level message with replies becomes a tombstone: history and
//     replies serve it with subtype SubtypeTombstone, text TombstoneText
//     and `hidden` true, with its thread fields, and its replies stay;
//   - any other top-level message is no longer served, and
//     conversations.replies naming it answers ErrThreadNotFound.
//
// TS and MustTS still return its ts. It fails tb for an unknown,
// unrevealed or already deleted message.
func (s *Server) DeleteMessage(tb testing.TB, key MessageKey) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.message(tb, key)
	if !ms.revealed || ms.deleted {
		tb.Fatalf("fakeslack.DeleteMessage: %q is not a revealed message that is still there", key)
	}
	ms.deleted = true
}

// DeleteThread deletes a revealed top-level message and every reply to
// it at once: none is served or counted, and conversations.replies
// naming the root or any of the replies answers ErrThreadNotFound.
// TS and MustTS still return their ts. It fails tb for a reply, an
// unrevealed message or one already deleted.
func (s *Server) DeleteThread(tb testing.TB, root MessageKey) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.message(tb, root)
	if ms.Parent != "" || !ms.revealed || ms.deleted {
		tb.Fatalf("fakeslack.DeleteThread: %q is not a revealed top-level message that is still there", root)
	}
	ms.deleted = true
	for _, o := range s.st.convs[ms.Channel].msgs {
		if o.Parent == root {
			o.deleted = true
		}
	}
}

// HideReply stops serving a revealed reply, as if it was deleted, while
// its root keeps the `reply_count` and `latest_reply` that count it: the
// state a thread is in when its replies are gone but the parent still
// reports them. conversations.replies leaves the reply out (a `ts`
// naming it answers ErrThreadNotFound) and conversations.history leaves
// it out when it is a broadcast reply. TS and MustTS still return its
// ts. It fails tb for a top-level or unrevealed message.
func (s *Server) HideReply(tb testing.TB, key MessageKey) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ms := s.message(tb, key)
	if ms.Parent == "" || !ms.revealed {
		tb.Fatalf("fakeslack.HideReply: %q is not a revealed reply", key)
	}
	ms.hidden = true
}

// RenameUser sets a user's display name (the first step of the name
// precedence).
func (s *Server) RenameUser(tb testing.TB, id, displayName string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.user(tb, id).DisplayName = displayName
}

// SetBotFlag sets the bot flag users.info reports for a user:
// BotFlagTrue or BotFlagFalse sends `is_bot` with that value,
// BotFlagAbsent omits it (an unknown flag). It fails tb for an unknown
// user or flag.
func (s *Server) SetBotFlag(tb testing.TB, id string, flag BotFlag) {
	tb.Helper()
	if flag != BotFlagTrue && flag != BotFlagFalse && flag != BotFlagAbsent {
		tb.Fatalf("fakeslack.SetBotFlag: unknown bot flag %d", int(flag))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	u := s.user(tb, id)
	u.IsBot, u.BotFlagAbsent = flag == BotFlagTrue, flag == BotFlagAbsent
}

// SetUserLookupError makes users.info answer code for id (for example
// ErrUserNotFound), whether or not id is a scenario user.
func (s *Server) SetUserLookupError(tb testing.TB, id, code string) {
	tb.Helper()
	if id == "" || code == "" {
		tb.Fatalf("fakeslack.SetUserLookupError: empty user ID or error code")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.lookupErr[id] = code
}

// ClearUserLookupError lets users.info answer id normally again: the
// user for a scenario user, ErrUserNotFound otherwise.
func (s *Server) ClearUserLookupError(tb testing.TB, id string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.st.lookupErr, id)
}

// SetBotLookupError makes bots.info answer code for id (for example
// ErrBotNotFound), whether or not id is a scenario bot.
func (s *Server) SetBotLookupError(tb testing.TB, id, code string) {
	tb.Helper()
	if id == "" || code == "" {
		tb.Fatalf("fakeslack.SetBotLookupError: empty bot ID or error code")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.botLookupErr[id] = code
}

// ClearBotLookupError lets bots.info answer id normally again: the bot
// for a scenario bot, ErrBotNotFound otherwise.
func (s *Server) ClearBotLookupError(tb testing.TB, id string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.st.botLookupErr, id)
}

// SetOwner changes the token owner auth.test reports. Which private
// conversations the token can see follows the new owner.
func (s *Server) SetOwner(tb testing.TB, id string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.st.owner = s.user(tb, id).ID
}

// AddMember adds a user to a conversation's members. An optional team ID
// selects a workspace; omitting it selects Scenario.Team.
func (s *Server) AddMember(tb testing.TB, channel, user string, teamID ...string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workspaceConv(tb, channel, teamID).members[s.workspaceUser(tb, user, teamID).ID] = true
}

// RemoveMember removes a user from a conversation's members, optionally
// selecting a workspace by team ID as in AddMember.
func (s *Server) RemoveMember(tb testing.TB, channel, user string, teamID ...string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workspaceConv(tb, channel, teamID).members, s.workspaceUser(tb, user, teamID).ID)
}

// Members returns a conversation's current members, sorted, optionally
// selecting a workspace by team ID as in AddMember.
func (s *Server) Members(tb testing.TB, channel string, teamID ...string) []string {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	cs := s.workspaceConv(tb, channel, teamID)
	out := make([]string, 0, len(cs.members))
	for id := range cs.members {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// Fault injection. Every injected response is counted and logged like
// any other request.

// RateLimitNext makes the next n requests to method answer HTTP 429
// with `Retry-After: <retryAfterSeconds>` and error ErrRateLimited,
// before the token check. Other methods are unaffected. Arming again
// replaces the remaining count.
func (s *Server) RateLimitNext(tb testing.TB, method string, n, retryAfterSeconds int) {
	tb.Helper()
	s.servedMethod(tb, method)
	if n < 0 || retryAfterSeconds < 0 {
		tb.Fatalf("fakeslack.RateLimitNext: negative count %d or Retry-After %d", n, retryAfterSeconds)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rateLimits[method] = &armedFault{remaining: n, value: retryAfterSeconds}
}

// FailNext makes the next n requests to method answer the HTTP status
// (500 to 599) with error ErrInternal, before the token check.
func (s *Server) FailNext(tb testing.TB, method string, n, status int) {
	tb.Helper()
	s.servedMethod(tb, method)
	if n < 0 || status < http.StatusInternalServerError || status > 599 {
		tb.Fatalf("fakeslack.FailNext: count %d or status %d out of range", n, status)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serverErrs[method] = &armedFault{remaining: n, value: status}
}

// RevokeToken revokes every token accepted so far: from now on each of
// them answers ErrTokenRevoked on every method, for good.
func (s *Server) RevokeToken(tb testing.TB) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	for tok := range s.valid {
		s.revoked[tok] = true
		delete(s.valid, tok)
	}
}

// AcceptToken accepts a replacement token the test generated at run
// time. A revoked token cannot be accepted again.
func (s *Server) AcceptToken(tb testing.TB, token string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if token == "" || s.revoked[token] {
		// Never print the value.
		tb.Fatalf("fakeslack.AcceptToken: the token is empty or was revoked")
	}
	s.valid[token] = true
	s.tokens[token] = &identity{name: OwnerTokenName, st: s.st, legacy: true}
}

// SetConversationError makes method answer the Slack error code (for
// example ErrChannelNotFound or ErrNotInChannel) for requests naming
// channel, after the token check. Other conversations and methods are
// unaffected. method must take a `channel` (see channelMethods); for
// one that takes none (auth.test, users.info, bots.info,
// users.conversations) the error could never fire, so tb fails.
func (s *Server) SetConversationError(tb testing.TB, method, channel, code string) {
	tb.Helper()
	s.channelMethod(tb, "SetConversationError", method)
	if channel == "" || code == "" {
		tb.Fatalf("fakeslack.SetConversationError: empty conversation or error code")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.convErrs[method] == nil {
		s.convErrs[method] = map[string]string{}
	}
	s.convErrs[method][channel] = code
}

// ClearConversationError removes an error SetConversationError set. It
// fails tb, as SetConversationError does, for a method that takes no
// `channel`.
func (s *Server) ClearConversationError(tb testing.TB, method, channel string) {
	tb.Helper()
	s.channelMethod(tb, "ClearConversationError", method)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.convErrs[method], channel)
}

// Lookups shared by the controls; s.mu is held.

func (s *Server) message(tb testing.TB, key MessageKey) *msgState {
	tb.Helper()
	ms := s.st.msgs[key]
	if ms == nil {
		tb.Fatalf("fakeslack: unknown message %q", key)
	}
	return ms
}

func (s *Server) user(tb testing.TB, id string) *User {
	tb.Helper()
	u := s.st.users[id]
	if u == nil {
		tb.Fatalf("fakeslack: unknown user %q", id)
	}
	return u
}

func (s *Server) conv(tb testing.TB, id string) *convState {
	tb.Helper()
	cs := s.st.convs[id]
	if cs == nil {
		tb.Fatalf("fakeslack: unknown conversation %q", id)
	}
	return cs
}

// servedMethod fails tb unless method is served.
func (s *Server) servedMethod(tb testing.TB, method string) {
	tb.Helper()
	if _, ok := handlers[method]; !ok {
		tb.Fatalf("fakeslack: %q is not a served method", method)
	}
}

// channelMethod fails tb unless method is served and takes a
// `channel`.
func (s *Server) channelMethod(tb testing.TB, control, method string) {
	tb.Helper()
	s.servedMethod(tb, method)
	if !channelMethods[method] {
		tb.Fatalf("fakeslack.%s: %q takes no channel, so a per-conversation error could never fire", control, method)
	}
}

// AcceptBotToken accepts a named runtime token. Repeating the same value for
// the same bot/team retains its original observation name and cursor identity.
// Distinct values require distinct names, including after revocation.
func (s *Server) AcceptBotToken(tb testing.TB, token Token) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acceptBotToken(tb, token)
}

func (s *Server) acceptBotToken(tb testing.TB, token Token) {
	tb.Helper()
	st := s.workspaces[token.TeamID]
	if token.Value == "" || token.Name == "" || token.Name == OwnerTokenName || token.Name == UnknownTokenName ||
		strings.Contains(token.Name, token.Value) || s.revoked[token.Value] || st == nil || st.users[token.UserID] == nil || !st.users[token.UserID].IsBot {
		tb.Fatalf("fakeslack.AcceptBotToken: invalid credential, safe name or bot identity")
	}
	if old := s.tokens[token.Value]; old != nil {
		if old.legacy || old.st != st || old.user != token.UserID {
			tb.Fatalf("fakeslack.AcceptBotToken: credential already has another identity")
		}
		return
	}
	for value, id := range s.tokens {
		if id.name == token.Name || strings.Contains(token.Name, value) || strings.Contains(id.name, token.Value) {
			tb.Fatalf("fakeslack.AcceptBotToken: duplicate or unsafe observation name")
		}
	}
	s.nextTokenID++
	s.tokens[token.Value] = &identity{name: token.Name, user: token.UserID, st: st, cursorID: s.nextTokenID}
	s.valid[token.Value] = true
}

// RevokeNamedToken revokes just name, retaining its identity for failed counts.
func (s *Server) RevokeNamedToken(tb testing.TB, name string) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revokeNamedToken(tb, name)
}

func (s *Server) revokeNamedToken(tb testing.TB, name string) {
	tb.Helper()
	for value, id := range s.tokens {
		if id.name == name && !id.legacy {
			s.revoked[value] = true
			delete(s.valid, value)
			return
		}
	}
	tb.Fatalf("fakeslack: unknown named bot token")
}

// RotateToken accepts replacement then revokes only oldName atomically.
// The replacement must be a fresh value/name; its bot and workspace may differ.
func (s *Server) RotateToken(tb testing.TB, oldName string, replacement Token) {
	tb.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.namedToken(tb, oldName)
	if s.tokens[replacement.Value] != nil {
		tb.Fatalf("fakeslack.RotateToken: replacement must be fresh")
	}
	s.acceptBotToken(tb, replacement)
	s.revokeNamedToken(tb, oldName)
}

// TokenFault describes a scoped error envelope. Status zero means HTTP 200.
// RetryAfter nil omits the header; a pointer supplies its exact value, including
// an empty or unusable value. Needed nil omits the field; other JSON values are
// served verbatim, allowing malformed scope lists. Supply no secrets here.
type TokenFault struct {
	Status     int
	Error      string
	RetryAfter *string
	Needed     any
}

type faultKey struct{ method, channel string }
type tokenFault struct {
	TokenFault
	remaining int // -1 is persistent
}

// SetTokenFault sets a persistent fault for name/method and optional channel
// (empty matches the whole method). Clear it with ClearTokenFault.
func (s *Server) SetTokenFault(tb testing.TB, name, method, channel string, fault TokenFault) {
	tb.Helper()
	s.setTokenFault(tb, name, method, channel, -1, fault)
}

// TokenFaultNext replaces a scoped fault with exactly n responses; zero clears it.
func (s *Server) TokenFaultNext(tb testing.TB, name, method, channel string, n int, fault TokenFault) {
	tb.Helper()
	if n < 0 {
		tb.Fatalf("fakeslack.TokenFaultNext: negative count")
	}
	if n == 0 {
		s.ClearTokenFault(tb, name, method, channel)
		return
	}
	s.setTokenFault(tb, name, method, channel, n, fault)
}

func (s *Server) setTokenFault(tb testing.TB, name, method, channel string, n int, fault TokenFault) {
	tb.Helper()
	s.servedMethod(tb, method)
	if channel != "" {
		s.channelMethod(tb, "SetTokenFault", method)
	}
	if fault.Status == 0 {
		fault.Status = http.StatusOK
	}
	if fault.Status < 200 || fault.Status > 599 || fault.Error == "" {
		tb.Fatalf("fakeslack.SetTokenFault: invalid status or empty error")
	}
	if fault.RetryAfter != nil {
		value := *fault.RetryAfter
		fault.RetryAfter = &value
	}
	if fault.Needed != nil {
		data, err := json.Marshal(fault.Needed)
		if err != nil {
			tb.Fatalf("fakeslack.SetTokenFault: needed is not JSON")
		}
		fault.Needed = json.RawMessage(data)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.namedToken(tb, name)
	if s.tokenFaults[name] == nil {
		s.tokenFaults[name] = map[faultKey]*tokenFault{}
	}
	s.tokenFaults[name][faultKey{method, channel}] = &tokenFault{TokenFault: fault, remaining: n}
}

// ClearTokenFault removes only the specified scoped fault, leaving peers alone.
func (s *Server) ClearTokenFault(tb testing.TB, name, method, channel string) {
	tb.Helper()
	s.servedMethod(tb, method)
	if channel != "" {
		s.channelMethod(tb, "ClearTokenFault", method)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.namedToken(tb, name)
	delete(s.tokenFaults[name], faultKey{method, channel})
}

// RepeatListingCursor makes the next n continuation pages for name repeat their
// incoming users.conversations cursor. Zero clears it; first pages are unchanged.
func (s *Server) RepeatListingCursor(tb testing.TB, name string, n int) {
	tb.Helper()
	if n < 0 {
		tb.Fatalf("fakeslack.RepeatListingCursor: negative count")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.namedToken(tb, name)
	s.repeatLists[name] = n
}

func (s *Server) namedToken(tb testing.TB, name string) *identity {
	tb.Helper()
	for _, id := range s.tokens {
		if id.name == name && !id.legacy {
			return id
		}
	}
	tb.Fatalf("fakeslack: unknown named bot token")
	return nil
}

// scopedFault consumes channel-specific faults before method-wide ones.
func (s *Server) scopedFault(name, method, channel string) *TokenFault {
	keys := []faultKey{{method, channel}}
	if channel != "" {
		keys = append(keys, faultKey{method, ""})
	}
	for _, key := range keys {
		f := s.tokenFaults[name][key]
		if f != nil && f.remaining != 0 {
			if f.remaining > 0 {
				f.remaining--
			}
			return &f.TokenFault
		}
	}
	return nil
}

func (s *Server) workspace(tb testing.TB, teamID []string) *state {
	tb.Helper()
	if len(teamID) == 0 {
		return s.st
	}
	if len(teamID) != 1 || s.workspaces[teamID[0]] == nil {
		tb.Fatalf("fakeslack: unknown workspace")
	}
	return s.workspaces[teamID[0]]
}
func (s *Server) workspaceUser(tb testing.TB, user string, teamID []string) *User {
	tb.Helper()
	u := s.workspace(tb, teamID).users[user]
	if u == nil {
		tb.Fatalf("fakeslack: unknown workspace user")
	}
	return u
}
func (s *Server) workspaceConv(tb testing.TB, channel string, teamID []string) *convState {
	tb.Helper()
	cs := s.workspace(tb, teamID).convs[channel]
	if cs == nil {
		tb.Fatalf("fakeslack: unknown workspace conversation")
	}
	return cs
}
