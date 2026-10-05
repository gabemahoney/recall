package core

// The poster and membership recorder (SR-7, SR-4.1). Neither is gated
// by the ingest gate: poster and membership refresh continue during an
// upgrade window (SR-4.4).
//
// SR-7 rules, and where each is enforced:
//
//   - a poster is created only from a poster report, or from an author,
//     member or mention of an included conversation (here and in the
//     message path; ApplyMembership refuses a conversation that is not
//     included);
//   - names are accrued in the SR-7.2 compare form and an empty name is
//     never accrued (internal/store, through internal/namenorm);
//   - only a poster report sets the current name; a message's author
//     name accrues but never sets it (store.PosterObservation.FromReport);
//   - flags take the latest reported value and an unknown flag keeps
//     the stored one;
//   - a poster has exactly one linked identity, its own ID, and posters
//     are never merged by name: nothing here looks a poster up by name;
//   - observations within one batch follow the connector's report
//     order, each taking the next observation sequence number.

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/store"
)

// ApplyPosterReports applies poster reports in slice order, in one
// transaction, all observed at the clock's current time. Each report
// creates its poster if absent; a non-empty name accrues and becomes
// the current name; each known flag overwrites the stored value. An
// invalid native ID rejects the batch with a ClassMalformedSource
// *ingest.Error and records nothing.
func (ci *ConnectorInstance) ApplyPosterReports(ctx context.Context, reports []ingest.PosterReport) error {
	if len(reports) == 0 {
		return nil
	}
	at := ci.cc.clock.Now()
	obs := make([]store.PosterObservation, 0, len(reports))
	for _, r := range reports {
		pid, err := ci.PosterID(r.ID)
		if err != nil {
			return err
		}
		obs = append(obs, store.PosterObservation{
			PosterID:   pid,
			Name:       r.Name,
			FromReport: true,
			IsBot:      flagPtr(r.IsBot),
			Gone:       flagPtr(r.Gone),
			At:         at,
		})
	}
	if err := ci.store().ApplyPosterObservations(ctx, obs); err != nil {
		return fmt.Errorf("core: apply poster reports: %w", err)
	}
	return nil
}

// ApplyMembership applies one successful membership report for an
// included conversation (store.ApplyMembershipReport): listed members
// become current, with their posters created if absent, and every
// other member of the conversation stops being current, for a complete
// and an incomplete report alike (an unknown poster is never current).
// Members that became current join the observed-poster set.
//
// ErrConversationNotIncluded for a conversation that is unknown or not
// included: nothing is recorded. An invalid native ID rejects the
// report with a ClassMalformedSource *ingest.Error and records
// nothing; the caller records the failed attempt.
func (ci *ConnectorInstance) ApplyMembership(ctx context.Context, conversationID string, r ingest.MembershipReport) (MembershipChange, error) {
	return ci.applyMembership(ctx, conversationID, r, "")
}

// ApplyPartialMembership applies a membership report the connector
// returned together with an error (ingest.Connector.Membership): the
// rows change exactly as for ApplyMembership, and in the same
// transaction the snapshot records a failed attempt with class, so the
// last successful snapshot time and its completeness are unchanged
// (store.ApplyPartialMembershipReport). An invalid class counts as
// ClassInternal.
//
// ErrConversationNotIncluded and an invalid native ID behave as for
// ApplyMembership: nothing is recorded, and the caller records the
// failed attempt with RecordMembershipFailure.
func (ci *ConnectorInstance) ApplyPartialMembership(ctx context.Context, conversationID string, r ingest.MembershipReport, class ingest.ErrorClass) (MembershipChange, error) {
	if !class.Valid() {
		class = ingest.ClassInternal
	}
	return ci.applyMembership(ctx, conversationID, r, class)
}

// applyMembership applies a report's rows and records the snapshot
// attempt: successful when failClass is empty, otherwise failed.
func (ci *ConnectorInstance) applyMembership(ctx context.Context, conversationID string, r ingest.MembershipReport, failClass ingest.ErrorClass) (MembershipChange, error) {
	ref, err := ci.includedRef(ctx, conversationID)
	if err != nil {
		return MembershipChange{}, err
	}
	in := store.MembershipInput{Complete: r.Complete}
	if in.Members, err = ci.posterIDs(r.Members); err != nil {
		return MembershipChange{}, err
	}
	if !r.Complete {
		if in.NonMembers, err = ci.posterIDs(r.NonMembers); err != nil {
			return MembershipChange{}, err
		}
	}
	var ch MembershipChange
	if failClass == "" {
		ch, err = ci.store().ApplyMembershipReport(ctx, ref, in, ci.cc.clock.Now())
	} else {
		ch, err = ci.store().ApplyPartialMembershipReport(ctx, ref, in, string(failClass), ci.cc.clock.Now())
	}
	if err != nil {
		return MembershipChange{}, fmt.Errorf("core: apply membership: %w", err)
	}
	for _, pid := range ch.Joined {
		ci.observe(nativeOf(ci.name, pid))
	}
	return ch, nil
}

// RecordMembershipFailure records a failed snapshot attempt for a
// conversation: membership rows are unchanged, the class is recorded,
// and the last successful snapshot time is not advanced. A conversation
// that was never stored is skipped (it has no snapshot to fail).
func (ci *ConnectorInstance) RecordMembershipFailure(ctx context.Context, conversationID string, class ingest.ErrorClass) error {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return err
	}
	if !class.Valid() {
		class = ingest.ClassInternal
	}
	if _, err := ci.store().GetConversation(ctx, ref); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("core: record membership failure: %w", err)
	}
	if err := ci.store().RecordMembershipFailure(ctx, ref, string(class), ci.cc.clock.Now()); err != nil {
		return fmt.Errorf("core: record membership failure: %w", err)
	}
	return nil
}

// Poster reads a poster of this instance by native ID, with its names
// in first-seen order. ok is false when no such poster exists.
func (ci *ConnectorInstance) Poster(ctx context.Context, nativeID string) (p Poster, ok bool, err error) {
	pid, err := ci.PosterID(nativeID)
	if err != nil {
		return Poster{}, false, err
	}
	p, err = ci.store().GetPoster(ctx, pid)
	if errors.Is(err, store.ErrNotFound) {
		return Poster{}, false, nil
	}
	if err != nil {
		return Poster{}, false, fmt.Errorf("core: read poster: %w", err)
	}
	return p, true, nil
}

// KnownPosters returns the native IDs of every stored poster of the
// instance, ascending. The runner sends them with a full poster
// refresh (ingest.PosterRequest).
func (ci *ConnectorInstance) KnownPosters(ctx context.Context) ([]string, error) {
	pids, err := ci.store().ListPosterIDs(ctx, ci.name)
	if err != nil {
		return nil, fmt.Errorf("core: list posters: %w", err)
	}
	out := make([]string, 0, len(pids))
	for _, pid := range pids {
		out = append(out, nativeOf(ci.name, pid))
	}
	return out, nil
}

// Memberships returns every membership row of a conversation, current
// or not, ordered by poster ID.
func (ci *ConnectorInstance) Memberships(ctx context.Context, conversationID string) ([]Membership, error) {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return nil, err
	}
	ms, err := ci.store().ListConversationMemberships(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("core: list memberships: %w", err)
	}
	return ms, nil
}

// MembershipSnapshot reads a conversation's snapshot state. ok is
// false when no snapshot was ever attempted.
func (ci *ConnectorInstance) MembershipSnapshot(ctx context.Context, conversationID string) (snap MembershipSnapshot, ok bool, err error) {
	ref, err := ci.ConversationRef(conversationID)
	if err != nil {
		return MembershipSnapshot{}, false, err
	}
	snap, err = ci.store().GetMembershipSnapshot(ctx, ref)
	if errors.Is(err, store.ErrNotFound) {
		return MembershipSnapshot{}, false, nil
	}
	if err != nil {
		return MembershipSnapshot{}, false, fmt.Errorf("core: read membership snapshot: %w", err)
	}
	return snap, true, nil
}

// posterIDs composes poster IDs for native IDs, in order.
func (ci *ConnectorInstance) posterIDs(natives []string) ([]string, error) {
	out := make([]string, 0, len(natives))
	for _, n := range natives {
		pid, err := ci.PosterID(n)
		if err != nil {
			return nil, err
		}
		out = append(out, pid)
	}
	return out, nil
}

// nativeOf strips this instance's prefix from a poster ID.
func nativeOf(instance, posterID string) string {
	return posterID[len(instance)+1:]
}

// flagPtr maps a tri-state flag to the store's nil-for-unknown form.
func flagPtr(f ingest.Flag) *bool {
	v, known := f.Value()
	if !known {
		return nil
	}
	return &v
}
