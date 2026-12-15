package fakeslack

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Kind is a conversation's kind. Every kind Slack has is modelled, so a
// scenario can hold channels, DMs and group DMs side by side.
type Kind int

// Conversation kinds.
const (
	// KindPublic is a public channel (`public_channel`).
	KindPublic Kind = iota + 1
	// KindPrivate is a private channel (`private_channel`).
	KindPrivate
	// KindIM is a 1:1 direct message (`im`).
	KindIM
	// KindMPIM is a group direct message (`mpim`).
	KindMPIM
)

// kindTypeNames maps each kind to its users.conversations `types` name.
var kindTypeNames = map[Kind]string{
	KindPublic:  TypePublicChannel,
	KindPrivate: TypePrivateChannel,
	KindIM:      TypeIM,
	KindMPIM:    TypeMPIM,
}

// TypeName returns the kind's users.conversations `types` name, or ""
// for an unknown kind.
func (k Kind) TypeName() string { return kindTypeNames[k] }

// String returns TypeName, or Kind(n) for an unknown kind.
func (k Kind) String() string {
	if s, ok := kindTypeNames[k]; ok {
		return s
	}
	return fmt.Sprintf("Kind(%d)", int(k))
}

// isPrivateKind reports whether the token owner must be a member to see
// the conversation at all (every kind but a public channel).
func (k Kind) isPrivateKind() bool { return k != KindPublic }

// Team is the workspace auth.test reports.
type Team struct {
	ID     string
	Name   string
	Domain string
}

// User is one workspace user as users.info reports it. The three name
// fields are Slack's `profile.display_name`, `real_name` and `name`
// (the username); any of them may be empty.
type User struct {
	ID          string
	Username    string
	RealName    string
	DisplayName string
	IsBot       bool
	Deleted     bool
	// BotID is `profile.bot_id` for a bot user; "" otherwise.
	BotID string
	// BotFlagAbsent omits `is_bot` from the users.info record, so the
	// user's bot flag is unknown; IsBot is then ignored.
	BotFlagAbsent bool
}

// BotFlag is a user's bot flag as users.info reports it, set by
// Server.SetBotFlag.
type BotFlag int

// Bot flags. The zero value is no flag and is refused.
const (
	// BotFlagFalse reports `is_bot` false.
	BotFlagFalse BotFlag = iota + 1
	// BotFlagTrue reports `is_bot` true.
	BotFlagTrue
	// BotFlagAbsent omits `is_bot` (User.BotFlagAbsent).
	BotFlagAbsent
)

// Bot is one bot as bots.info reports it.
type Bot struct {
	ID   string
	Name string
	// UserID is the bot's user; "" means bots.info reports no user.
	UserID  string
	Deleted bool
}

// Conversation is one conversation of any kind. Members are user IDs;
// a 1:1 DM's members are its two parties, so it lists exactly two: two
// users, or one user twice for that user's self-DM (served as one
// member). Name is empty for a 1:1 DM, as in Slack.
type Conversation struct {
	ID       string
	Name     string
	Kind     Kind
	Members  []string
	Archived bool
}

// File is one entry of a message's `files`.
type File struct {
	ID   string
	Name string
}

// MessageKey names a scenario message. Slack identifies a message by
// its ts, which the fake assigns at run time from its clock; tests name
// messages by key and read the ts with Server.TS.
type MessageKey string

// Message is one scenario message: a top-level message (Parent empty)
// or a thread reply (Parent names its root, a top-level message of the
// same conversation).
type Message struct {
	Key     MessageKey
	Channel string
	// Parent is the root's key for a reply, "" for a top-level message.
	// A top-level message is a thread parent (with `thread_ts`,
	// `reply_count` and `latest_reply`) only while it has at least one
	// visible reply, so a message becomes a parent when its first reply
	// is revealed or posted.
	Parent MessageKey
	// Broadcast marks a reply also sent to the channel: it appears in
	// conversations.history too, with subtype `thread_broadcast`.
	Broadcast bool
	// Phase is the phase that reveals the message: 0 is visible from
	// Start, n > 0 from the n-th Server.AdvancePhase.
	Phase int
	// Offset places the message on the fake's clock. A phase-0 message's
	// ts is the anchor (the clock's reading at Start) plus Offset; a
	// later-phase message's ts is the clock's reading when its phase is
	// revealed plus Offset. Offsets are normally zero or negative.
	Offset time.Duration
	// User is the author's user ID; "" for a bot-ID-only message.
	User string
	// BotID is the posting bot's ID; "" for a user message.
	BotID string
	// Subtype is Slack's message subtype; "" for a plain message.
	Subtype string
	// Text is the raw source text, mentions in Slack's `<@U…>` form.
	Text string
	// Blocks is a raw JSON array for `blocks`; "" means none.
	Blocks string
	// Files are the message's `files`; empty means none.
	Files []File
	// ProfileName, when set, is the display name embedded in the
	// message's `user_profile`, as Slack records it at post time.
	ProfileName string
	// Unattributed marks a message that deliberately carries neither
	// `user` nor `bot_id` (User and BotID both empty). Without it a
	// message with neither is refused, so a scenario never loses its
	// author by mistake.
	Unattributed bool
}

// Scenario is the whole data set a fake serves. DefaultScenario returns
// the default scenario data; a test may extend a copy before Start, using
// constants only.
type Scenario struct {
	// Workspaces adds independent workspaces; each has its own IDs and data.
	// Nested Workspaces are not supported.
	Workspaces []Scenario
	Team       Team
	// Owner is the legacy token owner reported by auth.test. It may be empty
	// for a workspace used only by named bot tokens.
	Owner         string
	Users         []User
	Bots          []Bot
	Conversations []Conversation
	Messages      []Message
	// UserLookupErrors makes users.info answer the given Slack error
	// code for a user ID from Start on (Server.ClearUserLookupError
	// lifts it).
	UserLookupErrors map[string]string
	// BotLookupErrors makes bots.info answer the given Slack error code
	// for a bot ID from Start on (Server.ClearBotLookupError lifts it).
	BotLookupErrors map[string]string
}

// clone returns a deep copy, so a server never shares slices with its
// caller.
func (sc Scenario) clone() Scenario {
	out := sc
	out.Workspaces = make([]Scenario, len(sc.Workspaces))
	for i, workspace := range sc.Workspaces {
		out.Workspaces[i] = workspace.clone()
	}
	out.Users = append([]User(nil), sc.Users...)
	out.Bots = append([]Bot(nil), sc.Bots...)
	out.Conversations = make([]Conversation, len(sc.Conversations))
	for i, c := range sc.Conversations {
		c.Members = append([]string(nil), c.Members...)
		out.Conversations[i] = c
	}
	out.Messages = make([]Message, len(sc.Messages))
	for i, m := range sc.Messages {
		m.Files = append([]File(nil), m.Files...)
		out.Messages[i] = m
	}
	out.UserLookupErrors = make(map[string]string, len(sc.UserLookupErrors))
	for k, v := range sc.UserLookupErrors {
		out.UserLookupErrors[k] = v
	}
	out.BotLookupErrors = make(map[string]string, len(sc.BotLookupErrors))
	for k, v := range sc.BotLookupErrors {
		out.BotLookupErrors[k] = v
	}
	return out
}

// msgState is one message's run-time state.
type msgState struct {
	Message
	// micros is the ts in microseconds since the Unix epoch; valid
	// only when revealed.
	micros   int64
	revealed bool
	// editedMicros is the time of the last EditText, 0 if never edited.
	editedMicros int64
	// hidden is set by HideReply: the reply is no longer served, while
	// its root's `reply_count` and `latest_reply` still count it.
	hidden bool
	// deleted is set by DeleteMessage and DeleteThread: the message is
	// gone at the source. A deleted reply is neither served nor counted;
	// a deleted top-level message that still has replies is served as a
	// tombstone (state.tombstone), any other is not served at all.
	deleted bool
}

// convState is one conversation's run-time state.
type convState struct {
	Conversation
	members map[string]bool
	// msgs is every message of the conversation, revealed or not, in
	// scenario then post order.
	msgs []*msgState
}

// state is the fake's whole mutable data set. Every access holds
// Server.mu.
type state struct {
	team      Team
	owner     string
	users     map[string]*User
	bots      map[string]*Bot
	convs     map[string]*convState
	msgs      map[MessageKey]*msgState
	phase     int
	lookupErr map[string]string
	// botLookupErr is lookupErr for bots.info.
	botLookupErr map[string]string
}

// newState validates sc and builds the run-time state, revealing the
// phase-0 messages at anchor.
func newState(sc Scenario, anchor time.Time) (*state, error) {
	st := &state{
		team:      sc.Team,
		owner:     sc.Owner,
		users:     map[string]*User{},
		bots:      map[string]*Bot{},
		convs:     map[string]*convState{},
		msgs:      map[MessageKey]*msgState{},
		lookupErr: map[string]string{},

		botLookupErr: map[string]string{},
	}
	for i := range sc.Users {
		u := sc.Users[i]
		if u.ID == "" || st.users[u.ID] != nil {
			return nil, fmt.Errorf("user %d: empty or duplicate ID %q", i, u.ID)
		}
		st.users[u.ID] = &u
	}
	if sc.Owner != "" && st.users[sc.Owner] == nil {
		return nil, fmt.Errorf("owner %q is not a scenario user", sc.Owner)
	}
	for i := range sc.Bots {
		b := sc.Bots[i]
		if b.ID == "" || st.bots[b.ID] != nil {
			return nil, fmt.Errorf("bot %d: empty or duplicate ID %q", i, b.ID)
		}
		if b.UserID != "" && st.users[b.UserID] == nil {
			return nil, fmt.Errorf("bot %q: user %q is not a scenario user", b.ID, b.UserID)
		}
		st.bots[b.ID] = &b
	}
	for _, c := range sc.Conversations {
		if c.ID == "" || st.convs[c.ID] != nil {
			return nil, fmt.Errorf("conversation: empty or duplicate ID %q", c.ID)
		}
		if c.Kind.TypeName() == "" {
			return nil, fmt.Errorf("conversation %q: unknown kind %d", c.ID, int(c.Kind))
		}
		// Two parties: two users, or one user twice for a self-DM.
		if c.Kind == KindIM && len(c.Members) != 2 {
			return nil, fmt.Errorf("conversation %q: a 1:1 DM lists exactly two parties (one user twice for a self-DM), got %d", c.ID, len(c.Members))
		}
		cs := &convState{Conversation: c, members: map[string]bool{}}
		for _, m := range c.Members {
			if st.users[m] == nil {
				return nil, fmt.Errorf("conversation %q: member %q is not a scenario user", c.ID, m)
			}
			cs.members[m] = true
		}
		st.convs[c.ID] = cs
	}
	for id, code := range sc.UserLookupErrors {
		if id == "" || code == "" {
			return nil, fmt.Errorf("user lookup error %q=%q: empty user ID or error code", id, code)
		}
		st.lookupErr[id] = code
	}
	for id, code := range sc.BotLookupErrors {
		if id == "" || code == "" {
			return nil, fmt.Errorf("bot lookup error %q=%q: empty bot ID or error code", id, code)
		}
		st.botLookupErr[id] = code
	}
	for i := range sc.Messages {
		if err := st.addMessage(sc.Messages[i]); err != nil {
			return nil, err
		}
	}
	st.reveal(0, anchor)
	return st, nil
}

// addMessage validates m and stores it unrevealed.
func (st *state) addMessage(m Message) error {
	if m.Key == "" || st.msgs[m.Key] != nil {
		return fmt.Errorf("message: empty or duplicate key %q", m.Key)
	}
	cs := st.convs[m.Channel]
	if cs == nil {
		return fmt.Errorf("message %q: conversation %q is not in the scenario", m.Key, m.Channel)
	}
	if m.Phase < 0 {
		return fmt.Errorf("message %q: negative phase %d", m.Key, m.Phase)
	}
	if m.User == "" && m.BotID == "" && !m.Unattributed {
		return fmt.Errorf("message %q: neither a user nor a bot ID", m.Key)
	}
	if m.Unattributed && (m.User != "" || m.BotID != "") {
		return fmt.Errorf("message %q: marked unattributed but carries a user or a bot ID", m.Key)
	}
	if m.User != "" && st.users[m.User] == nil {
		return fmt.Errorf("message %q: user %q is not a scenario user", m.Key, m.User)
	}
	if m.BotID != "" && st.bots[m.BotID] == nil {
		return fmt.Errorf("message %q: bot %q is not a scenario bot", m.Key, m.BotID)
	}
	if m.Parent != "" {
		p := st.msgs[m.Parent]
		switch {
		case p == nil:
			return fmt.Errorf("message %q: parent %q is not an earlier scenario message", m.Key, m.Parent)
		case p.Channel != m.Channel:
			return fmt.Errorf("message %q: parent %q is in another conversation", m.Key, m.Parent)
		case p.Parent != "":
			return fmt.Errorf("message %q: parent %q is itself a reply", m.Key, m.Parent)
		case p.Phase > m.Phase:
			return fmt.Errorf("message %q: parent %q is revealed in a later phase", m.Key, m.Parent)
		}
	} else if m.Broadcast {
		return fmt.Errorf("message %q: only a reply can be broadcast", m.Key)
	}
	ms := &msgState{Message: m}
	ms.Files = append([]File(nil), m.Files...)
	st.msgs[m.Key] = ms
	cs.msgs = append(cs.msgs, ms)
	return nil
}

// reveal makes every message of phase visible, in scenario order, with
// ts base+Offset made unique within its conversation.
func (st *state) reveal(phase int, base time.Time) {
	for _, cs := range st.sortedConvs() {
		for _, ms := range cs.msgs {
			if ms.revealed || ms.Phase != phase {
				continue
			}
			st.place(cs, ms, base.Add(ms.Offset).UnixMicro())
		}
	}
}

// place reveals ms at the first free microsecond at or after micros in
// its conversation (Slack's ts is unique per conversation).
func (st *state) place(cs *convState, ms *msgState, micros int64) {
	taken := map[int64]bool{}
	for _, o := range cs.msgs {
		if o.revealed {
			taken[o.micros] = true
		}
	}
	for taken[micros] {
		micros++
	}
	ms.micros = micros
	ms.revealed = true
}

// sortedConvs returns the conversations ordered by ID.
func (st *state) sortedConvs() []*convState {
	out := make([]*convState, 0, len(st.convs))
	for _, cs := range st.convs {
		out = append(out, cs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// replies returns the visible replies of root, oldest first, hidden
// ones (HideReply) included and deleted ones (DeleteMessage) left out:
// the replies the root's `reply_count` and `latest_reply` count.
func (st *state) replies(cs *convState, root MessageKey) []*msgState {
	var out []*msgState
	for _, ms := range cs.msgs {
		if ms.revealed && !ms.deleted && ms.Parent == root {
			out = append(out, ms)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].micros < out[j].micros })
	return out
}

// servedReplies returns the replies of root conversations.replies
// serves: replies without the hidden ones, oldest first.
func (st *state) servedReplies(cs *convState, root MessageKey) []*msgState {
	var out []*msgState
	for _, ms := range st.replies(cs, root) {
		if !ms.hidden {
			out = append(out, ms)
		}
	}
	return out
}

// tombstone reports whether ms is a deleted top-level message that
// still has replies: Slack keeps such a parent as a tombstone (subtype
// SubtypeTombstone) so its thread stays readable.
func (st *state) tombstone(cs *convState, ms *msgState) bool {
	return ms.deleted && ms.Parent == "" && len(st.replies(cs, ms.Key)) > 0
}

// served reports whether ms is served at all: revealed, not hidden, and
// not deleted unless it is a tombstone.
func (st *state) served(cs *convState, ms *msgState) bool {
	return ms.revealed && !ms.hidden && (!ms.deleted || st.tombstone(cs, ms))
}

// formatTS renders microseconds since the epoch as a Slack ts.
func formatTS(micros int64) string {
	sec, frac := micros/1_000_000, micros%1_000_000
	if frac < 0 {
		sec, frac = sec-1, frac+1_000_000
	}
	return fmt.Sprintf("%d.%06d", sec, frac)
}

// parseTS parses a Slack ts ("1700000000", "1700000000.5" or
// "1700000000.123456") into microseconds since the epoch.
func parseTS(s string) (int64, bool) {
	secPart, fracPart, hasFrac := strings.Cut(s, ".")
	sec, err := strconv.ParseInt(secPart, 10, 64)
	if err != nil || secPart == "" || strings.HasPrefix(secPart, "+") {
		return 0, false
	}
	var frac int64
	if hasFrac {
		if fracPart == "" || len(fracPart) > 6 {
			return 0, false
		}
		f, err := strconv.ParseInt(fracPart, 10, 64)
		if err != nil || strings.HasPrefix(fracPart, "+") || strings.HasPrefix(fracPart, "-") {
			return 0, false
		}
		for i := len(fracPart); i < 6; i++ {
			f *= 10
		}
		frac = f
	}
	if sec < 0 {
		return 0, false
	}
	return sec*1_000_000 + frac, true
}
