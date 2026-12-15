package core

// The connector core: every store effect of a connector cycle
// goes through here, so the cycle runner (internal/connector) needs no
// store access. Three groups of operations, all scoped to one instance
// through a ConnectorInstance handle:
//
//   - the message path (connector_messages.go): messages are emitted
//     through IngestSink and its ingest gate;
//   - the poster and membership recorder (connector_posters.go): not
//     gated, so poster and membership refresh continue during an
//     upgrade window;
//   - connector state (this file): conversations and their included
//     flag, per-conversation ingest state and cursors, the posters
//     observed since the last refresh, and instance health;
//   - per-root thread state (connector_thread_state.go): the read side
//     handed to a thread-tracking connector, and the page write that
//     records a page's thread marks with its cursor.
//
// Every timestamp comes from the injected Clock (WithConnectorClock).

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// Read models of connector state. They are the store's types, named
// here so callers above core (the cycle runner, status) never import
// internal/store.
type (
	// ConnectorConversation is a stored conversation.
	ConnectorConversation = store.Conversation
	// ConnectorIngestState is one conversation's ingest state.
	ConnectorIngestState = store.IngestState
	// ConnectorHealth is one instance's stored health.
	ConnectorHealth = store.ConnectorHealth
	// Poster is a poster with its accrued names.
	Poster = store.Poster
	// PosterName is one accrued name.
	PosterName = store.PosterName
	// Membership is one membership row.
	Membership = store.Membership
	// MembershipSnapshot is a conversation's snapshot state.
	MembershipSnapshot = store.MembershipSnapshot
	// MembershipChange is what one applied membership report changed.
	MembershipChange = store.MembershipChange
)

// Instance health states besides the error classes. A
// stored state is one of these or an ingest.ErrorClass.
const (
	ConnectorStateOK          = "ok"
	ConnectorStateDegraded    = "degraded"
	ConnectorStateBackfilling = "backfilling"
)

// ErrConversationNotIncluded is returned for a message or membership
// report of a conversation that is unknown or not included: authors,
// members and mentions count only from included conversations, so nothing is
// recorded.
var ErrConversationNotIncluded = errors.New("core: conversation is not included")

// ConnectorCore is the connector-side core over one store. Construct
// with NewConnectorCore.
type ConnectorCore struct {
	sink  *IngestSink
	clock Clock
}

// ConnectorCoreOption tunes NewConnectorCore.
type ConnectorCoreOption func(*ConnectorCore)

// WithConnectorClock injects the observation clock. Nil keeps
// WallClock.
func WithConnectorClock(c Clock) ConnectorCoreOption {
	return func(cc *ConnectorCore) {
		if c != nil {
			cc.clock = c
		}
	}
}

// NewConnectorCore builds the connector core over sink. Messages are
// emitted through sink and its ingest gate; every other write goes to
// the sink's store directly and is not gated.
func NewConnectorCore(sink *IngestSink, opts ...ConnectorCoreOption) (*ConnectorCore, error) {
	if sink == nil || sink.s == nil {
		return nil, errors.New("core.NewConnectorCore: nil sink or store")
	}
	cc := &ConnectorCore{sink: sink, clock: WallClock{}}
	for _, o := range opts {
		o(cc)
	}
	return cc, nil
}

// Clock returns the core's clock. The cycle runner measures its
// budget, period and interval on it.
func (cc *ConnectorCore) Clock() Clock { return cc.clock }

// MessageGate returns the sink's ingest-gate decision: nil when
// message emission may proceed, or *IngestRefusalError during an
// upgrade window. Every message emission checks the gate itself; this
// lets the runner skip fetching while the gate refuses.
func (cc *ConnectorCore) MessageGate(ctx context.Context) error {
	return checkIngestGate(ctx, cc.sink.ingest)
}

// ExternalIDFunc composes the item external ID of a message from its
// native conversation and message IDs (ingest.Connector.ExternalID).
type ExternalIDFunc func(conversationID, messageID string) (string, error)

// InstanceOption tunes ConnectorCore.Instance.
type InstanceOption func(*ConnectorInstance)

// WithExternalIDs sets the instance's external-ID composition, which
// the message path uses to find a reply's stored thread root.
// It must be the composition the external IDs passed to ApplyMessage
// were made with; the cycle runner passes its connector's ExternalID.
// Nil keeps the default, ident.ExternalID (`<conversation-id>:
// <message-id>`).
func WithExternalIDs(f ExternalIDFunc) InstanceOption {
	return func(ci *ConnectorInstance) {
		if f != nil {
			ci.externalID = f
		}
	}
}

// WithRenderer sets the instance's render step (ingest.MessageRenderer):
// the message path calls it for a new message, or one whose raw-text
// hash changed, once the ingest gate admitted it, and stores its text.
// The cycle runner passes its connector when the connector implements
// the interface. Nil keeps the default: no render step, so the stored
// text is the message's SearchText, else its Text.
func WithRenderer(r ingest.MessageRenderer) InstanceOption {
	return func(ci *ConnectorInstance) {
		if r != nil {
			ci.renderer = r
		}
	}
}

// Instance returns the handle for one connector instance. The name
// must be valid. The handle keeps, in memory, the set of
// posters observed since the last poster refresh; use one handle per
// instance for the life of the process.
func (cc *ConnectorCore) Instance(name string, opts ...InstanceOption) (*ConnectorInstance, error) {
	if err := ident.ValidateInstanceName(name); err != nil {
		return nil, fmt.Errorf("core.ConnectorCore.Instance: %w", err)
	}
	ci := &ConnectorInstance{cc: cc, name: name, observed: make(map[string]struct{}), externalID: ident.ExternalID}
	for _, o := range opts {
		o(ci)
	}
	return ci, nil
}

// ConnectorInstance is the connector core scoped to one instance.
// Native IDs passed to its methods are the instance's native IDs.
type ConnectorInstance struct {
	cc   *ConnectorCore
	name string
	// externalID composes a message's external ID (WithExternalIDs).
	externalID ExternalIDFunc
	// renderer is the connector's render step (WithRenderer), or nil.
	renderer ingest.MessageRenderer

	mu       sync.Mutex
	observed map[string]struct{}
}

// Name returns the instance name.
func (ci *ConnectorInstance) Name() string { return ci.name }

func (ci *ConnectorInstance) store() *store.Store { return ci.cc.sink.s }

// BindTenant records this instance's first Tenant and returns its permanent
// native ID. Every candidate is validated, even after the instance is bound.
// Failures never include a submitted ID or database diagnostic.
func (ci *ConnectorInstance) BindTenant(ctx context.Context, tenantID string) (string, error) {
	if err := ident.ValidateNative(tenantID); err != nil {
		return "", fmt.Errorf("core: bind tenant: %w", err)
	}
	tenant, err := ci.store().BindConnectorTenant(ctx, ci.name, tenantID, ci.cc.clock.Now())
	if err != nil {
		// The store returns only fixed validation and persistence errors.
		return "", fmt.Errorf("core: bind tenant: %w", err)
	}
	return tenant.TenantID, nil
}

// ConversationRef composes the conversation reference of a native
// conversation ID.
func (ci *ConnectorInstance) ConversationRef(conversationID string) (string, error) {
	ref, err := ident.ConversationRef(ci.name, conversationID)
	if err != nil {
		return "", malformed("invalid conversation ID", err)
	}
	return ref, nil
}

// PosterID composes the poster ID of a native poster ID.
func (ci *ConnectorInstance) PosterID(nativeID string) (string, error) {
	pid, err := ident.PosterID(ci.name, nativeID)
	if err != nil {
		return "", malformed("invalid poster ID", err)
	}
	return pid, nil
}

// ---------------------------------------------------------------------
// Conversations
// ---------------------------------------------------------------------

// SyncConversations makes convs exactly the instance's included
// conversations: each is upserted (name and kind latest-wins; an
// empty name keeps the stored one) and included, and every other
// conversation of the instance stays stored but is no longer included.
// An invalid descriptor (bad ID, unknown kind, duplicate ID) rejects
// the whole list with a ClassMalformedSource *ingest.Error and changes
// nothing.
func (ci *ConnectorInstance) SyncConversations(ctx context.Context, convs []ingest.Conversation) error {
	ds := make([]store.ConversationDescriptor, 0, len(convs))
	seen := make(map[string]struct{}, len(convs))
	for _, c := range convs {
		d, err := ci.descriptor(c)
		if err != nil {
			return err
		}
		if _, dup := seen[c.ID]; dup {
			return ingest.NewError(ingest.ClassMalformedSource, "duplicate conversation ID")
		}
		seen[c.ID] = struct{}{}
		ds = append(ds, d)
	}
	if err := ci.store().SyncIncludedConversations(ctx, ci.name, ds); err != nil {
		return fmt.Errorf("core: sync conversations: %w", err)
	}
	return nil
}

// UpsertConversation creates or updates one conversation without
// changing its included flag (a new one starts not included).
func (ci *ConnectorInstance) UpsertConversation(ctx context.Context, c ingest.Conversation) error {
	d, err := ci.descriptor(c)
	if err != nil {
		return err
	}
	if err := ci.store().UpsertConversation(ctx, d); err != nil {
		return fmt.Errorf("core: upsert conversation: %w", err)
	}
	return nil
}

// Conversations returns every stored conversation of the instance,
// included or not, ordered by reference.
func (ci *ConnectorInstance) Conversations(ctx context.Context) ([]ConnectorConversation, error) {
	cs, err := ci.store().ListConversations(ctx, ci.name)
	if err != nil {
		return nil, fmt.Errorf("core: list conversations: %w", err)
	}
	return cs, nil
}

// IncludedConversations returns the instance's included conversations,
// ordered by reference.
func (ci *ConnectorInstance) IncludedConversations(ctx context.Context) ([]ConnectorConversation, error) {
	all, err := ci.Conversations(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ConnectorConversation, 0, len(all))
	for _, c := range all {
		if c.Included {
			out = append(out, c)
		}
	}
	return out, nil
}

func (ci *ConnectorInstance) descriptor(c ingest.Conversation) (store.ConversationDescriptor, error) {
	if _, err := ci.ConversationRef(c.ID); err != nil {
		return store.ConversationDescriptor{}, err
	}
	if !c.Kind.Valid() {
		return store.ConversationDescriptor{}, ingest.NewError(ingest.ClassMalformedSource, "unknown conversation kind")
	}
	return store.ConversationDescriptor{
		Instance: ci.name,
		NativeID: c.ID,
		Name:     c.Name,
		Kind:     string(c.Kind),
	}, nil
}

// includedConversation returns a stored, included conversation, or
// ErrConversationNotIncluded.
func (ci *ConnectorInstance) includedConversation(ctx context.Context, conversationID string) (store.Conversation, error) {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return store.Conversation{}, err
	}
	conv, err := ci.store().GetConversation(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		return store.Conversation{}, ErrConversationNotIncluded
	}
	if err != nil {
		return store.Conversation{}, fmt.Errorf("core: read conversation: %w", err)
	}
	if !conv.Included {
		return store.Conversation{}, ErrConversationNotIncluded
	}
	return conv, nil
}

// includedRef returns the reference of an included conversation, or
// ErrConversationNotIncluded.
func (ci *ConnectorInstance) includedRef(ctx context.Context, conversationID string) (string, error) {
	conv, err := ci.includedConversation(ctx, conversationID)
	if err != nil {
		return "", err
	}
	return conv.Ref, nil
}

// ---------------------------------------------------------------------
// Ingest state and cursors
// ---------------------------------------------------------------------

// IngestState returns a conversation's ingest state. A conversation
// with no stored state returns the zero state (no cursor, backfill not
// complete), which starts a full-history backfill.
func (ci *ConnectorInstance) IngestState(ctx context.Context, conversationID string) (ConnectorIngestState, error) {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return ConnectorIngestState{}, err
	}
	st, err := ci.store().GetIngestState(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		return ConnectorIngestState{ConversationRef: ref}, nil
	}
	if err != nil {
		return ConnectorIngestState{}, fmt.Errorf("core: read ingest state: %w", err)
	}
	return st, nil
}

// IngestStates returns the stored ingest state of every conversation
// of the instance that has one, ordered by reference.
func (ci *ConnectorInstance) IngestStates(ctx context.Context) ([]ConnectorIngestState, error) {
	sts, err := ci.store().ListIngestStates(ctx, ci.name)
	if err != nil {
		return nil, fmt.Errorf("core: list ingest states: %w", err)
	}
	return sts, nil
}

// RecordProgress durably stores a conversation's cursor after every
// message of a page is stored, with the backfill state (complete once
// caughtUp; it never goes back) and the sync time. It clears the
// conversation's last error class.
func (ci *ConnectorInstance) RecordProgress(ctx context.Context, conversationID, cursor string, caughtUp bool) error {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return err
	}
	if err := ci.store().RecordIngestProgress(ctx, ref, cursor, caughtUp, ci.cc.clock.Now()); err != nil {
		return fmt.Errorf("core: record ingest progress: %w", err)
	}
	return nil
}

// RecordConversationError records a failed sync of one conversation
// with its class. The cursor and backfill state are unchanged.
func (ci *ConnectorInstance) RecordConversationError(ctx context.Context, conversationID string, class ingest.ErrorClass) error {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return err
	}
	if !class.Valid() {
		class = ingest.ClassInternal
	}
	if err := ci.store().RecordIngestError(ctx, ref, string(class)); err != nil {
		return fmt.Errorf("core: record ingest error: %w", err)
	}
	return nil
}

// ---------------------------------------------------------------------
// Posters observed since the last refresh (in memory)
// ---------------------------------------------------------------------

// ObservedPosters returns the native IDs of the posters observed since
// they were last refreshed, ascending: message authors and mentions of
// stored or edited messages, and members that became current. The set
// lives in memory only; after a start the runner's first cycle does a
// full poster refresh instead.
func (ci *ConnectorInstance) ObservedPosters() []string {
	ci.mu.Lock()
	defer ci.mu.Unlock()
	out := make([]string, 0, len(ci.observed))
	for id := range ci.observed {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// ForgetObservedPosters removes ids from the observed set once their
// poster reports are applied. Posters observed again meanwhile are
// removed too; they were refreshed by the same reports.
func (ci *ConnectorInstance) ForgetObservedPosters(ids []string) {
	ci.mu.Lock()
	defer ci.mu.Unlock()
	for _, id := range ids {
		delete(ci.observed, id)
	}
}

func (ci *ConnectorInstance) observe(ids ...string) {
	ci.mu.Lock()
	defer ci.mu.Unlock()
	for _, id := range ids {
		if id != "" {
			ci.observed[id] = struct{}{}
		}
	}
}

// ---------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------

// HealthReport is one write of an instance's health.
type HealthReport struct {
	// State is ConnectorStateOK, ConnectorStateDegraded, ConnectorStateBackfilling or an
	// ingest.ErrorClass value.
	State string
	// Detail is an error state's detail (ingest.Error.HealthDetail), or,
	// under backfilling, the detail of a cycle condition that
	// backfilling outranks; empty for none. Ignored for degraded, which
	// records no detail; its Credential reports explain the failures.
	Detail string
	// CycleSucceeded stamps the last successful cycle with the clock's
	// time.
	CycleSucceeded bool
	// FullPosterRefresh stamps the last full poster refresh with the
	// clock's time.
	FullPosterRefresh bool
	// RateLimited records that the instance is being rate limited; false clears it.
	RateLimited bool
	// ReplaceListExcluded makes the write replace the instance's list
	// warning with ListExcluded: the partners the cycle's
	// successful conversation listing left out only because an
	// operator-configured list does not name them
	// (ingest.ListExclusionReporter). An empty ListExcluded clears the
	// warning. False keeps the stored warning: a cycle whose listing
	// failed, or that did not list.
	ReplaceListExcluded bool
	// ListExcluded are the native poster IDs behind the warning. Core
	// stores them as the instance's poster IDs (PosterID), once each; a
	// native ID that composes no poster ID is left out. Recording them
	// creates no poster, conversation or membership record.
	ListExcluded []string
	// ReplaceCredentials replaces this instance's stored Credential reports
	// with Credentials, including clearing them when empty. False preserves
	// them, as required for auth-only waits and writes outside a cycle.
	ReplaceCredentials bool
	// Credentials contain native poster IDs; core scopes them to this instance.
	// Read only when ReplaceCredentials is true. Invalid reports reject the
	// entire health write without exposing any submitted value.
	Credentials []ingest.CredentialReport
}

// RecordHealth writes the instance's health.
func (ci *ConnectorInstance) RecordHealth(ctx context.Context, h HealthReport) error {
	if h.State != ConnectorStateOK && h.State != ConnectorStateDegraded && h.State != ConnectorStateBackfilling && !ingest.ErrorClass(h.State).Valid() {
		return errors.New("core: record health: unknown state")
	}
	if h.State == ConnectorStateDegraded {
		h.Detail = ""
	}
	now := ci.cc.clock.Now()
	u := store.HealthUpdate{State: h.State, ErrorDetail: h.Detail, RateLimited: h.RateLimited, At: now}
	if h.CycleSucceeded {
		u.LastSuccessfulCycleAt = now
	}
	if h.FullPosterRefresh {
		u.LastFullPosterRefreshAt = now
	}
	if h.ReplaceListExcluded {
		u.ReplaceListExcluded = true
		u.ListExcluded = ci.listExcludedPosterIDs(h.ListExcluded)
	}
	if h.ReplaceCredentials {
		u.ReplaceCredentials = true
		u.Credentials = make([]store.ConnectorCredential, 0, len(h.Credentials))
		for _, report := range h.Credentials {
			var posterID string
			if report.NativePosterID != "" {
				var err error
				posterID, err = ci.PosterID(report.NativePosterID)
				if err != nil {
					return errors.New("core: record health: invalid credential poster ID")
				}
			}
			u.Credentials = append(u.Credentials, store.ConnectorCredential{
				Credential: report.Credential, State: report.State, PosterID: posterID,
				DuplicateOf: report.DuplicateOf, NeededScope: report.NeededScope,
			})
		}
	}
	// The store validates report fields and returns fixed validation/SQL
	// errors, so wrapping here cannot expose a submitted report value.
	if err := ci.store().UpdateConnectorHealth(ctx, ci.name, u); err != nil {
		return fmt.Errorf("core: record health: %w", err)
	}
	return nil
}

// listExcludedPosterIDs composes the poster IDs of a list warning's
// native IDs, ascending and once each. A native ID that composes no
// poster ID is left out rather than failing the health write, and is
// never echoed: it names a conversation partner.
func (ci *ConnectorInstance) listExcludedPosterIDs(natives []string) []string {
	seen := make(map[string]struct{}, len(natives))
	out := make([]string, 0, len(natives))
	for _, n := range natives {
		pid, err := ci.PosterID(n)
		if err != nil {
			continue
		}
		if _, dup := seen[pid]; dup {
			continue
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}
	sort.Strings(out)
	return out
}

// Health reads the instance's health. ok is false when none was
// recorded yet.
func (ci *ConnectorInstance) Health(ctx context.Context) (h ConnectorHealth, ok bool, err error) {
	h, err = ci.store().GetConnectorHealth(ctx, ci.name)
	if errors.Is(err, store.ErrNotFound) {
		return ConnectorHealth{}, false, nil
	}
	if err != nil {
		return ConnectorHealth{}, false, fmt.Errorf("core: read health: %w", err)
	}
	return h, true, nil
}

// malformed builds a ClassMalformedSource error whose health detail is
// fixed text: the rejected value is never echoed (it is source data).
func malformed(detail string, cause error) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassMalformedSource, Detail: detail, Err: cause}
}
