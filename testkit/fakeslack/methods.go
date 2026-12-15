package fakeslack

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
)

// Wire shapes: Slack's JSON field names, only the fields the fake
// serves.

type wireMessage struct {
	Type         string          `json:"type"`
	Subtype      string          `json:"subtype,omitempty"`
	TS           string          `json:"ts"`
	ThreadTS     string          `json:"thread_ts,omitempty"`
	ParentUserID string          `json:"parent_user_id,omitempty"`
	ReplyCount   int             `json:"reply_count,omitempty"`
	LatestReply  string          `json:"latest_reply,omitempty"`
	User         string          `json:"user,omitempty"`
	BotID        string          `json:"bot_id,omitempty"`
	Text         string          `json:"text"`
	Blocks       json.RawMessage `json:"blocks,omitempty"`
	Files        []wireFile      `json:"files,omitempty"`
	UserProfile  *wireMsgProfile `json:"user_profile,omitempty"`
	Edited       *wireEdited     `json:"edited,omitempty"`
	// Hidden is set on a tombstone (Slack's `hidden: true`).
	Hidden bool `json:"hidden,omitempty"`
}

type wireFile struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type wireMsgProfile struct {
	DisplayName string `json:"display_name"`
}

type wireEdited struct {
	User string `json:"user,omitempty"`
	TS   string `json:"ts"`
}

type wireUser struct {
	ID       string `json:"id"`
	TeamID   string `json:"team_id"`
	Name     string `json:"name"`
	Deleted  bool   `json:"deleted"`
	RealName string `json:"real_name,omitempty"`
	// IsBot is nil only for a user whose bot flag is unknown
	// (User.BotFlagAbsent), so `is_bot` is omitted; false is sent.
	IsBot   *bool           `json:"is_bot,omitempty"`
	Profile wireUserProfile `json:"profile"`
}

type wireUserProfile struct {
	DisplayName           string `json:"display_name"`
	DisplayNameNormalized string `json:"display_name_normalized"`
	RealName              string `json:"real_name"`
	RealNameNormalized    string `json:"real_name_normalized"`
	BotID                 string `json:"bot_id,omitempty"`
}

type wireBot struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Deleted bool   `json:"deleted"`
	UserID  string `json:"user_id,omitempty"`
}

type wireConversation struct {
	ID         string `json:"id"`
	Name       string `json:"name,omitempty"`
	IsChannel  bool   `json:"is_channel"`
	IsGroup    bool   `json:"is_group"`
	IsIM       bool   `json:"is_im"`
	IsMPIM     bool   `json:"is_mpim"`
	IsPrivate  bool   `json:"is_private"`
	IsArchived bool   `json:"is_archived"`
	IsMember   bool   `json:"is_member"`
	// User is a 1:1 DM's other party, seen from the token owner (the
	// owner itself for the owner's self-DM).
	User string `json:"user,omitempty"`
}

type wireMetadata struct {
	NextCursor string `json:"next_cursor"`
}

// authTest answers auth.test: the token owner and the team.
func (s *Server) authTest(r *http.Request) (map[string]any, string) {
	id := requestIdentity(r)
	st := id.st
	u := st.users[id.user]
	return map[string]any{
		"url":     "https://" + st.team.Domain + TeamURLSuffix,
		"team":    st.team.Name,
		"user":    u.Username,
		"team_id": st.team.ID,
		"user_id": u.ID,
	}, ""
}

// conversation resolves the `channel` parameter to a conversation the
// caller can see; bots also require public-channel membership.
func (s *Server) conversation(r *http.Request) (*convState, string) {
	id := requestIdentity(r)
	cs := id.st.convs[r.Form.Get(ParamChannel)]
	if cs == nil {
		return nil, ErrChannelNotFound
	}
	if !id.legacy && !cs.members[id.user] && cs.Kind == KindPublic {
		return nil, ErrNotInChannel
	}
	if cs.Kind.isPrivateKind() && !cs.members[id.user] {
		return nil, ErrChannelNotFound
	}
	return cs, ""
}

// bounds is the oldest/latest/inclusive window of history and replies.
// Slack's default latest is now; no fake message is newer than the
// clock unless a test places one there, so an absent latest is
// unbounded here.
type bounds struct {
	oldest, latest       int64
	hasOldest, hasLatest bool
	inclusive            bool
}

func parseBounds(r *http.Request) (bounds, string) {
	var b bounds
	if v := r.Form.Get(ParamOldest); v != "" {
		m, ok := parseTS(v)
		if !ok {
			return b, ErrInvalidTSOldest
		}
		b.oldest, b.hasOldest = m, true
	}
	if v := r.Form.Get(ParamLatest); v != "" {
		m, ok := parseTS(v)
		if !ok {
			return b, ErrInvalidTSLatest
		}
		b.latest, b.hasLatest = m, true
	}
	switch strings.ToLower(r.Form.Get(ParamInclusive)) {
	case "true", "1":
		b.inclusive = true
	}
	return b, ""
}

func (b bounds) contains(m int64) bool {
	if b.hasOldest && (m < b.oldest || (m == b.oldest && !b.inclusive)) {
		return false
	}
	if b.hasLatest && (m > b.latest || (m == b.latest && !b.inclusive)) {
		return false
	}
	return true
}

// limit is the page size for r: the server's page size, lowered by a
// positive `limit`.
func (s *Server) limit(r *http.Request) int {
	if n, err := strconv.Atoi(r.Form.Get(ParamLimit)); err == nil && n > 0 && n < s.pageSize {
		return n
	}
	return s.pageSize
}

// Cursors are keyset positions: the method and the sort key of the last
// item returned, base64-encoded so they read as opaque, like Slack's.
// A page after a reveal or a member change therefore never repeats or
// skips an item that was already in place.

func encodeCursor(method, key string) string {
	return base64.StdEncoding.EncodeToString([]byte(method + ":" + key))
}

func decodeCursor(method, c string) (string, bool) {
	b, err := base64.StdEncoding.DecodeString(c)
	if err != nil {
		return "", false
	}
	m, key, ok := strings.Cut(string(b), ":")
	if !ok || m != method || key == "" {
		return "", false
	}
	return key, true
}

// cursorMethod adds an opaque per-credential generation, never token bytes.
func cursorMethod(method string, r *http.Request) string {
	id := requestIdentity(r)
	if id.legacy {
		return method
	}
	return method + "@" + strconv.Itoa(id.cursorID)
}

// microsCursor decodes a ts-keyed cursor; "" means the first page.
func microsCursor(method string, r *http.Request) (int64, bool, string) {
	c := r.Form.Get(ParamCursor)
	if c == "" {
		return 0, false, ""
	}
	key, ok := decodeCursor(cursorMethod(method, r), c)
	if !ok {
		return 0, false, ErrInvalidCursor
	}
	m, err := strconv.ParseInt(key, 10, 64)
	if err != nil {
		return 0, false, ErrInvalidCursor
	}
	return m, true, ""
}

// historyCursor decodes a conversations.history cursor for the walk
// direction: a forward walk's keys carry forwardKeyPrefix, a backward
// walk's do not, and a cursor of the other direction is
// ErrInvalidCursor.
func historyCursor(r *http.Request, forward bool) (int64, bool, string) {
	c := r.Form.Get(ParamCursor)
	if c == "" {
		return 0, false, ""
	}
	key, ok := decodeCursor(cursorMethod(MethodConversationsHistory, r), c)
	if !ok {
		return 0, false, ErrInvalidCursor
	}
	rest, isForward := strings.CutPrefix(key, forwardKeyPrefix)
	if isForward != forward {
		return 0, false, ErrInvalidCursor
	}
	m, err := strconv.ParseInt(rest, 10, 64)
	if err != nil {
		return 0, false, ErrInvalidCursor
	}
	return m, true, ""
}

// forwardKeyPrefix marks a history cursor of the forward walk (only
// `oldest` sent), so a cursor is never reused across the two walk
// directions.
const forwardKeyPrefix = "fwd"

// conversationsHistory answers conversations.history: the visible
// top-level messages and broadcast replies inside the bounds. With
// `latest` sent, or neither bound, they are newest first and each page
// continues backwards. With only `oldest` sent they are the messages
// closest to `oldest`, oldest first, and each page continues forwards:
// Slack's legacy history docs say "If oldest is provided but not latest
// then the messages returned are those closest to oldest, allowing you
// to page forward through history"; the current docs neither repeat nor
// contradict it. Oldest first within a page is the fake's choice (Slack
// does not document it), so a connector that depends on page order
// fails here; a connector should send both bounds and never depend on
// the order.
func (s *Server) conversationsHistory(r *http.Request) (map[string]any, string) {
	caller := requestIdentity(r)
	cs, code := s.conversation(r)
	if code != "" {
		return nil, code
	}
	b, code := parseBounds(r)
	if code != "" {
		return nil, code
	}
	forward := b.hasOldest && !b.hasLatest
	after, hasCursor, code := historyCursor(r, forward)
	if code != "" {
		return nil, code
	}
	var items []*msgState
	for _, ms := range cs.msgs {
		if !caller.st.served(cs, ms) || (ms.Parent != "" && !ms.Broadcast) || !b.contains(ms.micros) {
			continue
		}
		if hasCursor && (forward && ms.micros <= after || !forward && ms.micros >= after) {
			continue
		}
		items = append(items, ms)
	}
	sort.Slice(items, func(i, j int) bool {
		if forward {
			return items[i].micros < items[j].micros
		}
		return items[i].micros > items[j].micros
	})
	page, more := pageOf(items, s.limit(r))
	out := make([]wireMessage, len(page))
	for i, ms := range page {
		out[i] = s.wire(caller.st, cs, ms)
	}
	next := ""
	if more {
		key := strconv.FormatInt(page[len(page)-1].micros, 10)
		if forward {
			key = forwardKeyPrefix + key
		}
		next = encodeCursor(cursorMethod(MethodConversationsHistory, r), key)
	}
	return map[string]any{
		"messages":          out,
		"has_more":          more,
		"pin_count":         0,
		"response_metadata": wireMetadata{NextCursor: next},
	}, ""
}

// conversationsReplies answers conversations.replies: every page starts
// with the thread's root, whatever the bounds, followed by up to a
// page of its visible replies inside the bounds, oldest first. Slack
// repeats the root at the head of every page (clients such as slackdump
// strip it from the second page on), and the root comes on top of the
// page size: `limit` and Options.PageSize count replies only, so a
// page holds up to one message more than the page size. That keeps a
// walk advancing at limit 1, and catches a connector that counts or
// stores the root once per page, or reads a page's length as its
// number of replies.
// As in Slack's documentation, `ts` may name the thread's parent or
// any visible reply in it (either returns the whole thread), and an
// unthreaded message returns just itself. A missing, malformed or
// unknown `ts` is thread_not_found ("Value for ts was missing or
// invalid").
func (s *Server) conversationsReplies(r *http.Request) (map[string]any, string) {
	caller := requestIdentity(r)
	cs, code := s.conversation(r)
	if code != "" {
		return nil, code
	}
	want, ok := parseTS(r.Form.Get(ParamTS))
	if !ok {
		return nil, ErrThreadNotFound
	}
	root := s.threadRoot(caller.st, cs, want)
	if root == nil {
		return nil, ErrThreadNotFound
	}
	b, code := parseBounds(r)
	if code != "" {
		return nil, code
	}
	after, hasCursor, code := microsCursor(MethodConversationsReplies, r)
	if code != "" {
		return nil, code
	}
	var items []*msgState
	for _, ms := range caller.st.servedReplies(cs, root.Key) {
		if !b.contains(ms.micros) || (hasCursor && ms.micros <= after) {
			continue
		}
		items = append(items, ms)
	}
	page, more := pageOf(items, s.limit(r))
	out := make([]wireMessage, 0, len(page)+1)
	out = append(out, s.wire(caller.st, cs, root))
	for _, ms := range page {
		out = append(out, s.wire(caller.st, cs, ms))
	}
	next := ""
	if more {
		next = encodeCursor(cursorMethod(MethodConversationsReplies, r), strconv.FormatInt(page[len(page)-1].micros, 10))
	}
	return map[string]any{
		"messages":          out,
		"has_more":          more,
		"response_metadata": wireMetadata{NextCursor: next},
	}, ""
}

// threadRoot returns the served top-level message of cs (a tombstone
// included) whose thread holds the served message at ts (the message
// itself when it is top-level), or nil when cs serves no message at ts:
// a deleted message, or every message of a deleted thread, is no
// handle.
func (s *Server) threadRoot(st *state, cs *convState, ts int64) *msgState {
	for _, ms := range cs.msgs {
		if !st.served(cs, ms) || ms.micros != ts {
			continue
		}
		if ms.Parent == "" {
			return ms
		}
		if root := st.msgs[ms.Parent]; root != nil && st.served(cs, root) {
			return root
		}
	}
	return nil
}

// conversationsMembers answers conversations.members: member IDs
// sorted, cursor-paged.
func (s *Server) conversationsMembers(r *http.Request) (map[string]any, string) {
	cs, code := s.conversation(r)
	if code != "" {
		return nil, code
	}
	ids := make([]string, 0, len(cs.members))
	for id := range cs.members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	page, next, code := idPage(MethodConversationsMembers, r, ids, s.limit(r))
	if code != "" {
		return nil, code
	}
	return map[string]any{
		"members":           page,
		"response_metadata": wireMetadata{NextCursor: next},
	}, ""
}

// conversationsInfo answers conversations.info.
func (s *Server) conversationsInfo(r *http.Request) (map[string]any, string) {
	cs, code := s.conversation(r)
	if code != "" {
		return nil, code
	}
	return map[string]any{"channel": s.wireConv(requestIdentity(r).user, cs)}, ""
}

// usersInfo answers users.info, or the error set for the ID.
func (s *Server) usersInfo(r *http.Request) (map[string]any, string) {
	caller := requestIdentity(r)
	id := r.Form.Get(ParamUser)
	if code := caller.st.lookupErr[id]; code != "" {
		return nil, code
	}
	u := caller.st.users[id]
	if u == nil {
		return nil, ErrUserNotFound
	}
	var isBot *bool
	if !u.BotFlagAbsent {
		v := u.IsBot
		isBot = &v
	}
	return map[string]any{"user": wireUser{
		ID:       u.ID,
		TeamID:   caller.st.team.ID,
		Name:     u.Username,
		Deleted:  u.Deleted,
		RealName: u.RealName,
		IsBot:    isBot,
		Profile: wireUserProfile{
			DisplayName:           u.DisplayName,
			DisplayNameNormalized: u.DisplayName,
			RealName:              u.RealName,
			RealNameNormalized:    u.RealName,
			BotID:                 u.BotID,
		},
	}}, ""
}

// botsInfo answers bots.info, or the error set for the ID.
func (s *Server) botsInfo(r *http.Request) (map[string]any, string) {
	caller := requestIdentity(r)
	id := r.Form.Get(ParamBot)
	if code := caller.st.botLookupErr[id]; code != "" {
		return nil, code
	}
	b := caller.st.bots[id]
	if b == nil {
		return nil, ErrBotNotFound
	}
	return map[string]any{"bot": wireBot{ID: b.ID, Name: b.Name, Deleted: b.Deleted, UserID: b.UserID}}, ""
}

// usersConversations answers users.conversations: the conversations
// `user` (default the token owner) is a member of, filtered by `types`
// (default public_channel) and `exclude_archived`, sorted by ID and
// cursor-paged. For another user, a non-public conversation is listed
// only when the token owner is a member too, as Slack documents
// ("Non-public channels are restricted to those where the calling user
// shares membership"); for the owner the rule changes nothing. Bot credentials
// always list their own memberships, regardless of the user parameter.
func (s *Server) usersConversations(r *http.Request) (map[string]any, string) {
	caller := requestIdentity(r)
	user := r.Form.Get(ParamUser)
	if user == "" || !caller.legacy {
		user = caller.user
	}
	if caller.st.users[user] == nil {
		return nil, ErrUserNotFound
	}
	want := map[Kind]bool{}
	types := r.Form.Get(ParamTypes)
	if types == "" {
		types = TypePublicChannel
	}
	for _, t := range strings.Split(types, ",") {
		k, ok := kindByTypeName(strings.TrimSpace(t))
		if !ok {
			return nil, ErrInvalidTypes
		}
		want[k] = true
	}
	excludeArchived := r.Form.Get(ParamExcludeArchived) == "true" || r.Form.Get(ParamExcludeArchived) == "1"
	byID := map[string]*convState{}
	var ids []string
	for _, cs := range caller.st.sortedConvs() {
		if !want[cs.Kind] || !cs.members[user] || (cs.Kind.isPrivateKind() && !cs.members[caller.user]) || (excludeArchived && cs.Archived) {
			continue
		}
		byID[cs.ID] = cs
		ids = append(ids, cs.ID)
	}
	page, next, code := idPage(MethodUsersConversations, r, ids, s.limit(r))
	if code != "" {
		return nil, code
	}
	out := make([]wireConversation, len(page))
	for i, id := range page {
		out[i] = s.wireConv(caller.user, byID[id])
	}
	if name := caller.name; !caller.legacy && r.Form.Get(ParamCursor) != "" && s.repeatLists[name] > 0 {
		s.repeatLists[name]--
		next = r.Form.Get(ParamCursor)
	}
	return map[string]any{
		"channels":          out,
		"response_metadata": wireMetadata{NextCursor: next},
	}, ""
}

// kindByTypeName maps a `types` entry to a kind.
func kindByTypeName(name string) (Kind, bool) {
	for k, n := range kindTypeNames {
		if n == name {
			return k, true
		}
	}
	return 0, false
}

// idPage pages sorted IDs by a keyset cursor on the ID.
func idPage(method string, r *http.Request, ids []string, size int) ([]string, string, string) {
	if c := r.Form.Get(ParamCursor); c != "" {
		after, ok := decodeCursor(cursorMethod(method, r), c)
		if !ok {
			return nil, "", ErrInvalidCursor
		}
		i := sort.SearchStrings(ids, after)
		if i < len(ids) && ids[i] == after {
			i++
		}
		ids = ids[i:]
	}
	page, more := pageOf(ids, size)
	next := ""
	if more {
		next = encodeCursor(cursorMethod(method, r), page[len(page)-1])
	}
	return append([]string{}, page...), next, ""
}

// pageOf returns the first size items and whether more remain.
func pageOf[T any](items []T, size int) ([]T, bool) {
	if len(items) <= size {
		return items, false
	}
	return items[:size], true
}

// wire renders one message as the token owner sees it now.
func (s *Server) wire(st *state, cs *convState, ms *msgState) wireMessage {
	if st.tombstone(cs, ms) {
		// Slack's tombstone of a deleted parent that still has replies:
		// fixed text, subtype tombstone, hidden, the thread fields kept;
		// no author, blocks, files, profile or edit (Slack names its own
		// system user as the author; the fake names none).
		replies := st.replies(cs, ms.Key)
		ts := formatTS(ms.micros)
		return wireMessage{
			Type:        "message",
			Subtype:     SubtypeTombstone,
			TS:          ts,
			ThreadTS:    ts,
			ReplyCount:  len(replies),
			LatestReply: formatTS(replies[len(replies)-1].micros),
			Text:        TombstoneText,
			Hidden:      true,
		}
	}
	w := wireMessage{
		Type:    "message",
		Subtype: ms.Subtype,
		TS:      formatTS(ms.micros),
		User:    ms.User,
		BotID:   ms.BotID,
		Text:    ms.Text,
	}
	if ms.Blocks != "" {
		w.Blocks = json.RawMessage(ms.Blocks)
	}
	for _, f := range ms.Files {
		w.Files = append(w.Files, wireFile(f))
	}
	if ms.ProfileName != "" {
		w.UserProfile = &wireMsgProfile{DisplayName: ms.ProfileName}
	}
	if ms.editedMicros != 0 {
		w.Edited = &wireEdited{User: ms.User, TS: formatTS(ms.editedMicros)}
	}
	if ms.Parent != "" {
		root := st.msgs[ms.Parent]
		w.ThreadTS = formatTS(root.micros)
		w.ParentUserID = root.User
		if ms.Broadcast && w.Subtype == "" {
			w.Subtype = SubtypeThreadBroadcast
		}
		return w
	}
	if replies := st.replies(cs, ms.Key); len(replies) > 0 {
		w.ThreadTS = w.TS
		w.ReplyCount = len(replies)
		w.LatestReply = formatTS(replies[len(replies)-1].micros)
	}
	return w
}

// wireConv renders one conversation as the token owner sees it.
func (s *Server) wireConv(user string, cs *convState) wireConversation {
	w := wireConversation{
		ID:         cs.ID,
		Name:       cs.Name,
		IsArchived: cs.Archived,
		IsMember:   cs.members[user],
	}
	switch cs.Kind {
	case KindPublic:
		w.IsChannel = true
	case KindPrivate:
		// Slack's conversation object: a private channel created before
		// March 2021 has a G-prefixed ID, `is_channel` false and
		// `is_group` true; a later one is C-prefixed with `is_channel`
		// true. Both have `is_private` true, the flag to classify by.
		legacy := strings.HasPrefix(cs.ID, LegacyPrivatePrefix)
		w.IsChannel, w.IsGroup, w.IsPrivate = !legacy, legacy, true
	case KindMPIM:
		w.IsMPIM, w.IsPrivate = true, true
	case KindIM:
		w.IsIM, w.IsPrivate = true, true
		for m := range cs.members {
			if m != user {
				w.User = m
			}
		}
		// The owner's self-DM: its one party is the owner.
		if w.User == "" && len(cs.members) == 1 && cs.members[user] {
			w.User = user
		}
	}
	return w
}
