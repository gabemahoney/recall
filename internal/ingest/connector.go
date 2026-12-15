package ingest

// The source-agnostic connector contract. See the package
// comment's "Connectors" section for the rules every implementation
// follows; this file holds the types and the interface.

import (
	"context"
	"time"
)

// ConversationKind is one of the four conversation kinds.
type ConversationKind string

const (
	ConversationPublicChannel  ConversationKind = "public_channel"
	ConversationPrivateChannel ConversationKind = "private_channel"
	ConversationDM             ConversationKind = "dm"
	ConversationGroupDM        ConversationKind = "group_dm"
)

// Valid reports whether k is one of the four kinds.
func (k ConversationKind) Valid() bool {
	switch k {
	case ConversationPublicChannel, ConversationPrivateChannel, ConversationDM, ConversationGroupDM:
		return true
	}
	return false
}

// Conversation describes one conversation the connector includes, as
// it is now.
type Conversation struct {
	// ID is the native conversation ID. Required.
	ID string
	// Name is the conversation's current name. Optional: empty means
	// unknown, and the last known name is kept.
	Name string
	// Kind is required and must be Valid.
	Kind ConversationKind
}

// Flag is a tri-state poster flag. The zero value is FlagUnknown, so a
// report that does not set a flag leaves it unknown ("absent").
type Flag uint8

const (
	// FlagUnknown: the connector does not report this flag. The stored
	// value is kept (unknown until something reports it).
	FlagUnknown Flag = iota
	// FlagFalse: the connector reports the flag as false.
	FlagFalse
	// FlagTrue: the connector reports the flag as true.
	FlagTrue
)

// FlagOf converts a known boolean to a Flag.
func FlagOf(v bool) Flag {
	if v {
		return FlagTrue
	}
	return FlagFalse
}

// Known reports whether the flag carries a value.
func (f Flag) Known() bool { return f == FlagTrue || f == FlagFalse }

// Value returns the flag's value and whether it is known. An unknown
// flag returns (false, false).
func (f Flag) Value() (value, known bool) {
	return f == FlagTrue, f.Known()
}

// PosterReport is what a connector currently knows about one poster.
// Poster reports are the only source of a poster's current name.
type PosterReport struct {
	// ID is the poster's native ID. Required.
	ID string
	// Name is the poster's current name. Optional: empty (or only
	// whitespace) means unknown; it is never accrued and leaves the
	// current name as it was.
	Name string
	// IsBot and Gone are tri-state; FlagUnknown keeps the stored value.
	IsBot Flag
	Gone  Flag
}

// PosterRequest selects the posters a Posters call reports.
type PosterRequest struct {
	// All asks for a full poster refresh: every poster the source can
	// report. With All set, IDs lists every poster recall already
	// knows for the instance (possibly none), so a connector that
	// cannot or should not list its whole source may report just
	// those; a connector that can list everything may ignore IDs. A
	// poster the connector reports and IDs omits is new to recall and
	// is created.
	All bool
	// IDs are the native IDs to report. When All is false they are
	// exactly the posters wanted (the posters observed since the last
	// refresh, together with any the connector reported changed through
	// PosterChangeReporter), and the runner never sends an empty
	// request.
	IDs []string
}

// MembershipReport is one conversation's membership as it is now.
type MembershipReport struct {
	// Members are the native IDs of the current members.
	Members []string
	// Complete reports whether Members is the full current set. When
	// true, anyone not listed is not a member.
	Complete bool
	// NonMembers are native IDs the connector confirms are not members.
	// Meaningful only when Complete is false; when Complete is true
	// everyone not listed is already a non-member.
	NonMembers []string
}

// IsZero reports whether r is the zero report: no members, not
// complete, no confirmed non-members. Returned with an error from
// Connector.Membership it means "no report"; see Membership.
func (r MembershipReport) IsZero() bool {
	return len(r.Members) == 0 && !r.Complete && len(r.NonMembers) == 0
}

// MessageKind discriminates the three message shapes.
type MessageKind string

const (
	// MessageNew is a message as it is now. Delivering one that recall
	// already holds is a re-delivery: nothing happens unless its raw
	// text changed, which recall treats as an edit.
	MessageNew MessageKind = "new"
	// MessageEdit carries a message's new raw text. Only
	// ConversationID, ID and Text (plus optional SearchText and
	// MentionIDs) are read. An edit of a message recall does not hold
	// is ignored.
	MessageEdit MessageKind = "edit"
	// MessageDelete says the message is gone. Only ConversationID and
	// ID are read.
	MessageDelete MessageKind = "delete"
)

// Message is one message emission. A MessageNew has exactly
// one author, one conversation, a timestamp and raw source text.
type Message struct {
	Kind MessageKind
	// ConversationID is the native ID of the conversation. Required.
	ConversationID string
	// ID is the stable native message ID; the connector's ExternalID
	// composes the item's external ID from ConversationID and ID.
	// Required.
	ID string
	// AuthorID is the author's native ID. Required for MessageNew.
	AuthorID string
	// Timestamp is when the message was posted. Required for
	// MessageNew.
	Timestamp time.Time
	// Text is the raw source text. Edits are decided on its hash. Required
	// for MessageNew and MessageEdit (it may be
	// empty only when the source text is empty).
	Text string
	// SearchText is the searchable text recall stores. Optional:
	// empty means Text. A connector that implements MessageRenderer
	// has its rendered text stored instead.
	SearchText string
	// SourceRef is an optional source reference (for example a link).
	SourceRef string
	// ThreadRootID is the native message ID of the thread root this
	// message replies to. A value equal to the message's own ID marks
	// the message as a thread root. Optional: empty means the message
	// names no thread root.
	ThreadRootID string
	// MentionIDs are the native IDs of the posters the message
	// mentions. Optional.
	MentionIDs []string
	// AuthorName is the author's current name as the connector knows
	// it when it emits the message. Optional: empty means none.
	AuthorName string
}

// FetchResult is one page of messages from Connector.Fetch.
type FetchResult struct {
	// Messages are in source order.
	Messages []Message
	// Cursor is the opaque position after Messages. The runner stores
	// it durably and passes it to the next Fetch for the conversation
	// once every message in the page is stored.
	Cursor string
	// CaughtUp reports that there is nothing more to fetch right now:
	// a backfilling conversation has reached the present.
	CaughtUp bool
	// ThreadMarks are per-root thread marks to advance (see
	// ThreadMark). The runner records them, with Cursor, only once
	// every message in the page is stored, so a mark never passes a
	// reply recall has not stored; a page that fails or that the
	// ingest gate refuses records none. A mark only moves forward: one
	// whose LatestReplyTime is not after the stored mark's changes
	// nothing. Only a connector that implements ThreadTracker sets it.
	ThreadMarks []ThreadMark
	// PruneThreadsBefore, when not zero, drops the thread state of the
	// conversation's roots whose RootTime is before it (roots that
	// have left the connector's tracking horizon), with Cursor. Thread
	// state only: no item is touched.
	PruneThreadsBefore time.Time
	// Presence are the presence reports of the ranges this page
	// completed (see PresenceReport). Optional: a connector whose source
	// states its deletes, or that never re-reads a range, sets none. The
	// runner applies them after every message in the page is stored and
	// before it records Cursor, so a page that fails or that the ingest
	// gate refuses applies none; a report whose application fails fails
	// the page, which is fetched again. Every report's ConversationID
	// must be the fetched conversation.
	Presence []PresenceReport
}

// PresenceReport says which messages are present, now, in one range of
// one conversation that the connector has just read completely from its
// source. It is how a connector whose source never
// states a delete (a polling connector that learns of a delete only by
// a message's absence) gets recall to delete it, without seeing the
// store: core deletes every stored item of the instance and
// conversation inside the range that the report does not name, through
// the same path as a MessageDelete (one delete-propagate row, the
// fetched count decremented once; a repeated report changes nothing).
// The connector reports the present only; recall keeps the history.
//
// A range is one of two kinds:
//
//   - top level (ThreadRootID empty): the conversation's messages whose
//     timestamp is within [From, To] and that reply to no other
//     message (thread roots included, replies excluded);
//   - thread (ThreadRootID set): the replies of that thread root whose
//     timestamp is within [From, To] (the root itself excluded). A
//     thread the source no longer has is reported with no Present ID.
//
// Only stored items of the instance's conversation ConversationID
// whose whole stored timestamp is inside the range are candidates: for
// a top-level range, those that are no reply (no thread key, or their
// own message ID as thread key); for a thread range, those
// whose thread key is ThreadRootID, other than the root. Items in other
// conversations or instances, outside the range, or (for a thread
// range) under another root are never touched. Recall stores item times
// at whole seconds, so an item counts as inside only when its whole
// second is: a connector whose source times are finer starts From on a
// whole second and ends To one nanosecond before one, so no message of
// the range is left out.
//
// A connector reports a range only when it has read every message of
// it in the page that carries the report (a range read over several
// pages is reported by the page that completes it, or split into ranges
// each read whole). From and To are the bounds the connector asked its
// source for, never the time the report is applied, so a message
// posted while the report waits is never inside it. The report has no
// history field.
type PresenceReport struct {
	// ConversationID is the native conversation ID. Required.
	ConversationID string
	// ThreadRootID is the native message ID of the thread root whose
	// replies the range covers; empty for a top-level range.
	ThreadRootID string
	// From and To bound the range, both included. Required; From must
	// not be after To.
	From, To time.Time
	// Present are the native message IDs of every message of the range
	// that the connector would emit: a message the connector skips (and
	// so never emits) is left out, so its item, if any, is deleted. An
	// ID outside the range, or of the other kind, protects nothing and
	// harms nothing. Order and repeats do not matter.
	Present []string
}

// ThreadMark is the thread state of one thread root: the
// latest reply recall has fetched in that thread. Source-neutral: IDs
// are native message IDs of one conversation, and only the times are
// compared.
type ThreadMark struct {
	// RootID is the root's native message ID. Required.
	RootID string
	// RootTime is the root's timestamp. Required. Thread state is read
	// by root time (ThreadState) and pruned by it
	// (FetchResult.PruneThreadsBefore).
	RootTime time.Time
	// LatestReplyID is the native message ID of the latest reply
	// fetched in the thread, which may be a reply the connector skips
	// and so never emits: what was fetched, not what was stored.
	// Required.
	LatestReplyID string
	// LatestReplyTime is that reply's timestamp, the mark's order: a
	// mark moves only to a later LatestReplyTime. Required.
	LatestReplyTime time.Time
}

// ThreadState reads the per-root thread state recall holds for one
// connector instance. Core implements it over the store and the cycle
// runner hands it to a connector that implements ThreadTracker; the
// connector never writes it directly (it returns marks in
// FetchResult.ThreadMarks), so marks advance only after the replies up
// to them are stored.
type ThreadState interface {
	// ThreadMarks returns the stored marks of conversationID's roots
	// whose RootTime is within [from, to], compared at whole seconds
	// (a root in the same second as either bound is included), in no
	// particular order. A conversation with none returns none.
	ThreadMarks(ctx context.Context, conversationID string, from, to time.Time) ([]ThreadMark, error)
}

// ThreadTracker is an optional interface for a Connector that keeps
// per-root thread state, for example to fetch only the
// replies of threads that moved since recall last fetched them. The
// runner calls UseThreadState once, when it is built, before any cycle.
type ThreadTracker interface {
	UseThreadState(ThreadState)
}

// SelectionView is recall's own membership data for one connector
// instance, as core holds it when a cycle starts listing: for
// each of the instance's conversations whose membership is fresh, its
// current members and their stored bot flags. The cycle runner builds it
// once per cycle, before Conversations, and hands it to a connector that
// implements ConversationSelector, so the connector can decide what to
// include from recall's records without reading the store.
//
// A conversation's membership is fresh when its last successful
// membership snapshot is no older than MaxAge at At (an age exactly equal
// to MaxAge is fresh; a failed snapshot attempt never refreshes it). Its
// current members are the members the last applied membership report
// listed: every member for a complete report, the listed ones for an
// incomplete one; a former member is never one. Every conversation of
// the instance counts, included or not: one the connector stopped
// listing keeps its last snapshot until that ages out, since its
// membership is no longer refreshed.
//
// The view reflects the membership refreshes of earlier cycles: the
// runner builds it before this cycle's refresh. On an instance's first
// cycle over a fresh state it holds nothing.
type SelectionView struct {
	// At is the time freshness was judged at, on the core clock.
	At time.Time
	// MaxAge is the membership maximum age freshness was judged under
	// (the deployment's membership_max_age).
	MaxAge time.Duration
	// Conversations are the conversations with at least one fresh
	// current member, in ascending ID order (bytewise). A conversation
	// whose membership is not fresh, or that has no current member, is
	// absent.
	Conversations []SelectionConversation
}

// SelectionConversation is one conversation of a SelectionView.
type SelectionConversation struct {
	// ID is the native conversation ID.
	ID string
	// Members are the fresh current members, in ascending ID order
	// (bytewise); never empty.
	Members []SelectionMember
}

// SelectionMember is one fresh current member of a
// SelectionConversation.
type SelectionMember struct {
	// ID is the member's native poster ID.
	ID string
	// IsBot is the poster's stored bot flag, as the last poster report
	// that set it said; FlagUnknown when none did.
	IsBot Flag
}

// ConversationSelector is an optional interface for a Connector that
// decides which conversations it includes from recall's own membership
// data (SelectionView). Each cycle, once StartCycle has succeeded, the
// runner builds the view and calls UseSelectionView, then Conversations;
// the view is the connector's to read until the next call replaces it.
// When the view cannot be built (a store failure), the runner calls
// neither: the cycle fails instance-wide as a failed Conversations does,
// and no conversation's included flag changes.
type ConversationSelector interface {
	UseSelectionView(SelectionView)
}

// MessageRenderer is an optional interface for a Connector whose
// searchable text is derived from the raw source text with the help of
// the source, for example by replacing references to posters
// with their current names. Core, not the connector, decides when it
// runs: the runner hands it to core when it is built, and core calls
// RenderMessage for a MessageNew or MessageEdit only after the ingest
// gate admitted the message, and only when the message is new to
// recall or its raw-text hash differs from the stored one. An
// unchanged re-delivery never reaches it, so a change at the source
// that leaves the raw text as it was (a rename of a referenced poster)
// is never an edit and never re-renders. Edits are always decided on
// the hash of Text, never on the rendered text.
type MessageRenderer interface {
	// RenderMessage returns the searchable text recall stores for m (and
	// sends as an edit's new text) in place of m.SearchText, or of m.Text
	// when m.SearchText is empty. An empty result keeps that default. An
	// error stores nothing for the message: core returns it to the
	// runner as a failure of the message's conversation (it should be an
	// *Error, as for every Connector method), so the page is fetched
	// and the message rendered again in a later cycle.
	RenderMessage(ctx context.Context, m Message) (string, error)
}

// Connector is the source-agnostic connector contract. The
// core cycle runner (internal/connector) drives it; a connector never
// sees the store, the sink or the clock, and keeps no history.
//
// Every error a method returns should be an *Error carrying one of the
// closed classes; any other error counts as ClassInternal.
//
// The runner calls a connector from one goroutine at a time, in this
// order each cycle: StartCycle, UseSelectionView (only for a connector
// that implements ConversationSelector), Conversations, Membership for each
// included conversation, ChangedPosters (only for a connector that
// implements PosterChangeReporter, and only when the cycle's poster
// refresh is not a full one), Posters, Fetch (polling, then backfill;
// for a connector that implements MessageRenderer, core calls
// RenderMessage while it stores each page's messages), and EndCycle
// (then CycleCondition, ListExcluded, CredentialReports and TakeRequestCounts, for a
// connector that implements ConditionReporter, ListExclusionReporter, CredentialReporter or
// RequestCounter; ListExcluded only when Conversations succeeded and
// core recorded its listing). A ClassAuth failure ends the cycle's
// remaining work (no further Membership, Posters or Fetch), but that
// cycle still calls EndCycle and CycleCondition (and ListExcluded, when
// Conversations succeeded and core recorded its listing), unless the
// failure was StartCycle's. From the next cycle on, the
// runner calls none of StartCycle through EndCycle (nor CycleCondition
// or ListExcluded) for the instance, retries authentication at most once
// per auth retry interval (see Reauthenticator) and resumes once a retry
// succeeds; it still takes the request counts every cycle. CredentialReports
// is also sampled after a failed StartCycle or Reauthenticate, but not while
// merely waiting to retry authentication.
//
// # A read that fails part-way
//
// A source can fail part-way through a read (for example a malformed
// record in the middle of a file) yet still have records before the
// failure that recall should keep. Such a connector does not fail
// StartCycle, because a StartCycle failure applies nothing that cycle.
// It serves the records before the failure and none at or after it:
//
//   - Conversations lists the conversations declared before the
//     failure, with no error. A connector that re-read its source from
//     the start, and whose failure came before a conversation it listed
//     in the previous cycle, keeps listing that conversation too, so the
//     failure does not stop it being included;
//   - Membership returns, for every included conversation, the
//     membership read before the failure (a non-zero MembershipReport)
//     together with the failure's *Error. The runner applies the rows
//     and records the conversation's snapshot attempt as failed with
//     the error's class, so the last successful snapshot time and its
//     completeness do not change. For a conversation kept listed though
//     the read did not reach it, it returns the zero report with the
//     error: the rows stay unchanged and the attempt is recorded as
//     failed;
//   - Posters reports the posters read before the failure, with no
//     error;
//   - Fetch returns the messages before the failure, with a cursor at
//     the failure and no error (an error would discard the page), and
//     reports CaughtUp once nothing before the failure is left. For a
//     conversation kept listed though the read did not reach it, it
//     returns the failure's *Error, so the cursor does not advance;
//   - EndCycle returns the failure's *Error, with Line set where the
//     source has lines. This is the error the runner records as the
//     instance's health (class and HealthDetail, for example
//     "malformed_source" and "line 12"); the Membership errors are
//     recorded against the snapshots only.
//
// Once the source is fixed, the next cycle reads on from the stored
// cursors and every method succeeds again.
type Connector interface {
	// StartCycle is called once at the top of every cycle. A non-nil
	// error is an instance-wide failure: the runner records it as the
	// instance's health, records a failed membership snapshot for
	// every included conversation, leaves membership rows unchanged
	// and skips the rest of the cycle, so nothing from the source is
	// applied that cycle. A source that can still serve the records
	// before a failure reports it as described in "A read that fails
	// part-way" instead.
	StartCycle(ctx context.Context) error

	// Conversations lists the conversations the connector currently
	// includes. A conversation it stops listing keeps its rows but is
	// no longer included: it gets no membership refresh, poll or
	// backfill, and if it is listed again it resumes from its stored
	// cursor. An error is instance-wide, as for StartCycle, and changes
	// no conversation's included flag.
	Conversations(ctx context.Context) ([]Conversation, error)

	// Membership reports one included conversation's current
	// membership. An error is that conversation's alone:
	//
	//   - with the zero MembershipReport (IsZero), the read produced
	//     nothing: the runner leaves the membership rows unchanged and
	//     records a failed snapshot attempt with the error's class;
	//   - with a non-zero report, the read failed part-way and the
	//     report is what was read before the failure: the runner
	//     applies its rows as for a successful report and records a
	//     failed snapshot attempt with the error's class, keeping the
	//     last successful snapshot time and completeness. A partial
	//     view in which nobody is a member is reported as Complete with
	//     no Members, since the zero report means "no report".
	Membership(ctx context.Context, conversationID string) (MembershipReport, error)

	// Posters reports the requested posters (see PosterRequest) as they
	// are now, in the order the connector observed them. Posters the
	// connector cannot report (for example, the source says the poster
	// does not exist) are omitted. A connector that could not get an
	// answer about a poster at all (the source unavailable or rate
	// limited, the credentials refused) returns that error instead of
	// omitting the poster, so the refresh is not counted as done and is
	// retried. A connector whose source recorded several successive
	// states of one poster since it last reported that poster (for
	// example a rename and a rename back, each restated in a file) may
	// report the poster once per state, in the order the states were
	// recorded: the runner applies the reports in order, so every name
	// reported accrues and the last report is the current state. An
	// error, like a failure listing the known posters for a full
	// refresh, is instance-wide: the runner applies none of the
	// reports, sets the instance's health to the error's class (the
	// cycle's first instance-wide failure wins) and does not mark the
	// cycle successful; the observed-poster set is kept for the next
	// refresh, a full refresh runs again next cycle, and the rest of
	// the cycle still runs.
	Posters(ctx context.Context, req PosterRequest) ([]PosterReport, error)

	// Fetch returns the next page of messages for one included
	// conversation, from the opaque cursor the previous page returned
	// (empty: the start of the conversation's history). Backfill and
	// polling share this one path and cursor. A page whose cursor
	// equals the cursor passed in counts as no progress: the runner
	// stores its messages but fetches that conversation no further
	// this cycle. An error is that conversation's alone; the result is
	// then ignored and the cursor does not advance.
	Fetch(ctx context.Context, conversationID, cursor string) (FetchResult, error)

	// EndCycle is called once after a cycle's work, in every cycle
	// whose StartCycle succeeded. A non-nil error is an instance-wide
	// failure found during the cycle that did not stop it (for example
	// a malformed record after which nothing was served; see "A read
	// that fails part-way"): the runner records it as the instance's
	// health, with its HealthDetail (the line, where set), unless an
	// earlier instance-wide failure in the same cycle was recorded
	// instead; work already done stands.
	EndCycle(ctx context.Context) error

	// ExternalID composes the item external ID of a message. It is stable
	// and unique within the instance.
	ExternalID(conversationID, messageID string) (string, error)
}

// RequestCount is the number of requests a connector sent to its
// source with one Credential and method during one minute (request
// accounting). It never names a conversation or carries a credential value.
type RequestCount struct {
	// Credential is the configured credential name (a valid secrets-file
	// key), never its value. Required.
	Credential string
	// Method is the source's name for the request kind (for a web API,
	// the method called). Required.
	Method string
	// Minute is the start of the UTC minute the requests were sent in,
	// on the connector's clock (a whole minute: no seconds).
	Minute time.Time
	// Count is the number of requests, at least 1.
	Count int
}

// RequestCounter is an optional interface for a Connector that counts
// the requests it sends to its source. The runner takes the counts at
// the end of every cycle (whatever the cycle's outcome) and once more
// when its loop stops, and records them durably through core; a count
// the store could not record is kept by the runner and recorded with
// the next ones. Every request names its Credential and counts, whatever
// its answer.
type RequestCounter interface {
	// TakeRequestCounts returns the requests sent since the previous
	// call, by Credential, method and minute, and forgets them. It does not fail.
	TakeRequestCounts() []RequestCount
}

// CredentialState is one of the closed set of per-Credential health states.
type CredentialState string

const (
	CredentialStateOK                CredentialState = "ok"
	CredentialStateRateLimited       CredentialState = "rate_limited"
	CredentialStateDuplicate         CredentialState = "duplicate"
	CredentialStateAuth              CredentialState = "auth"
	CredentialStateMissingScope      CredentialState = "missing_scope"
	CredentialStateTenantMismatch    CredentialState = "tenant_mismatch"
	CredentialStateSourceUnavailable CredentialState = "source_unavailable"
	CredentialStateMalformedSource   CredentialState = "malformed_source"
	CredentialStateInternal          CredentialState = "internal"
)

// Valid reports whether s belongs to the closed state set.
func (s CredentialState) Valid() bool {
	switch s {
	case CredentialStateOK, CredentialStateRateLimited, CredentialStateDuplicate:
		return true
	default:
		return s.Failing()
	}
}

// Failing reports whether s stops a Credential from reading. Invalid states
// are not classified; callers accepting reports must also check Valid.
func (s CredentialState) Failing() bool {
	switch s {
	case CredentialStateAuth, CredentialStateMissingScope, CredentialStateTenantMismatch,
		CredentialStateSourceUnavailable, CredentialStateMalformedSource, CredentialStateInternal:
		return true
	}
	return false
}

// CredentialReport describes one configured Credential. Fields carry only
// configuration names, source identities and scope names, never credential
// values. Empty optional fields mean unknown, replacing any previous value.
type CredentialReport struct {
	// Credential is its configured secrets-file key name. Required.
	Credential string
	State      CredentialState
	// NativePosterID is the source's native identity, before instance scoping.
	NativePosterID string
	// DuplicateOf names another Credential, only for the duplicate state.
	DuplicateOf string
	// NeededScope is a comma-separated list of nonempty scope names, only for
	// missing_scope. Names contain lowercase ASCII letters, digits, ':', '.'
	// and '_'; unrecognized is the fallback for an unrecognized source value.
	NeededScope string
}

// CredentialReporter is an optional Connector interface. The runner samples
// it after the cycle's last cycle method or Reauthenticate call and records
// the reports atomically with that cycle's health. Authentication-only waits
// do not sample it. When every non-duplicate Credential is Failing, the
// connector must return the corresponding instance-wide error itself.
type CredentialReporter interface {
	// CredentialReports returns one report per configured Credential, in
	// configuration order. It cannot fail and carries no credential values.
	CredentialReports() []CredentialReport
}

// TenantBinder is an optional Connector interface for a source account's
// native identity. The runner supplies the callback once at construction,
// before any cycle method or Reauthenticate call. It is scoped to this
// instance alone and uses the context of the connector call that invokes it.
type TenantBinder interface {
	// UseTenantBinder installs a callback that validates every candidate,
	// durably records the first valid Tenant, and returns the recorded ID on
	// every successful call, including calls with a different valid candidate.
	// A recorded Tenant never changes. Validation and persistence failures
	// return an error without exposing the candidate. The connector must check
	// the returned ID before reading from that account; it must handle errors.
	UseTenantBinder(bind func(context.Context, string) (string, error))
}

// ExhaustiveLister is an optional Connector interface whose implementation
// explicitly opts the instance into Cutover Purge. Reporting Credentials or
// binding a Tenant alone does not opt in.
type ExhaustiveLister interface {
	// ConversationsExhaustive reports whether this cycle's last successful
	// Conversations call listed every conversation visible through the
	// instance's source. It is false before a successful listing this cycle.
	ConversationsExhaustive() bool
}

// AuthRetryInterval is the minimum interval between authentication retries.
const AuthRetryInterval = 5 * time.Minute

// Reauthenticator is an optional interface for a Connector whose source
// can refuse its credentials. Once any call of a cycle fails
// with ClassAuth, from the next cycle on the runner calls none of the
// connector's cycle methods for the instance (see Connector for what the
// failing cycle still calls), and at most once per the runner's auth
// retry interval (AuthRetryInterval) it calls Reauthenticate instead; when that succeeds the
// runner runs a full cycle at once, which resumes from the stored
// cursors. A connector without this interface gets a full cycle as its
// retry, at the same pace.
type Reauthenticator interface {
	// Reauthenticate obtains the credentials afresh (for example by
	// reading them again from where they are configured) and checks them
	// with the source. A failure should be an *Error: ClassAuth when the
	// credentials are missing or refused. Its detail must never carry a
	// credential value.
	Reauthenticate(ctx context.Context) error
}

// RateLimitObserver is an optional interface for a Connector that waits
// out its source's rate limits itself (honouring the source's retry
// instruction) rather than failing the call. The runner calls
// ObserveRateLimits once, when it is built, before any cycle; the
// connector then calls report every time the source asks it to slow
// down, from the goroutine running the connector method that met the
// limit, before it waits. report records the instance as rate limited
// at once (status shows that it is being limited), and the
// cycle's health keeps it until a cycle completes unlimited. Whether or
// not a connector implements this interface, a call that fails with
// ClassRateLimited, even one conversation's, marks the instance the same
// way (a source limits the instance, never one conversation), while
// staying that call's error.
type RateLimitObserver interface {
	ObserveRateLimits(report func(*Error))
}

// ConditionReporter is an optional interface for a Connector whose cycle
// can find a condition worth showing in the instance's health that is
// not a failure of the cycle: for example a configured conversation that
// the source reports unavailable while every other conversation was read
// (a failure in one conversation never stops the others). The
// runner calls CycleCondition once per cycle, after EndCycle. The
// condition is recorded as the instance's health state without failing
// the cycle, so it never stops the cycle counting as successful. It
// ranks below an instance-wide failure of the same cycle and below
// backfilling (while any conversation is backfilling, the
// instance reports backfilling); when backfilling outranks it, its
// health detail is still recorded.
type ConditionReporter interface {
	// CycleCondition returns the condition of the cycle that just ended,
	// or nil. Its detail must never carry a conversation identity.
	CycleCondition() *Error
}

// ListExclusionReporter is an optional interface for a Connector whose
// selection applies an operator-configured list that can leave out a
// partner whose conversation would otherwise be included (the list
// warning): for example a list that, when set, limits included
// conversations to the partners it names. Status warns while any partner
// is excluded that way: every caller sees the warning and the number of
// partners, and only admin sees their poster IDs.
//
// The runner calls ListExcluded once per cycle, after EndCycle, and only
// in a cycle whose Conversations succeeded (and whose listing core
// recorded): core then replaces the instance's stored warning with the
// result, durably, in the cycle's health. A cycle whose listing failed,
// or that did not list (StartCycle failed, or the instance waits to
// retry authentication), keeps the stored warning. Recording it creates
// no poster, conversation or membership record.
type ListExclusionReporter interface {
	// ListExcluded returns the native poster IDs of the partners the
	// cycle's successful Conversations left out only because the
	// operator list does not name them, each of whom would otherwise
	// have had a conversation included; empty when there are none, and
	// always empty when the connector applies no such list. It does not
	// fail. The IDs never appear in health detail or a log line.
	ListExcluded() []string
}

// PosterChangeReporter is an optional interface for a Connector whose
// source says which posters changed between poster refreshes (for
// example a file that restates a poster record, or a source that sends
// profile-change events). Between full refreshes the runner asks
// Posters only for the posters recall observed since the last refresh
// (authors, mentions and members that became current), so without this
// interface a changed poster recall has not otherwise observed is
// refreshed only at the next full refresh.
type PosterChangeReporter interface {
	// ChangedPosters returns the native IDs of the posters whose state
	// changed since the connector last reported them through Posters.
	// The runner calls it once per cycle, after Membership, when that
	// cycle's poster refresh is not a full one, and adds the IDs to the
	// Posters request (PosterRequest.IDs). It reports what the
	// connector already knows and does not fail; a connector forgets a
	// change once Posters has reported it.
	ChangedPosters(ctx context.Context) []string
}
