package core

// Accepted callers and their visible sets (SR-11.2, SR-12.2, SR-12.3).
//
// Step 5 of the caller gate (access.go) judges a declaration that is not
// the admin secret: resolveCaller accepts it or not. Step 6 builds an
// accepted caller's restricted decision: callerVisibleSet. Both read the
// database through callerRecords, per request: nothing is cached, so a
// poster report, a join or a leave applied before a request is what that
// request sees (Q12).
//
// # Resolution (SR-11.2)
//
// A declaration is accepted only when all of these hold, judged on the
// declared value bytewise (no normalization, no name lookup):
//
//   - it is a well-formed poster ID (ident.ParsePosterID);
//   - its instance is configured in connectors.yaml, enabled or not;
//   - the poster is known (it has a poster record);
//   - the poster is not gone. Unknown gone counts as not gone
//     (store.Poster.EffectiveGone);
//   - the poster is a bot, or its ID is listed in human_callers. Unknown
//     bot counts as not a bot (store.Poster.EffectiveIsBot).
//
// Anything else is not recognized, with one refusal value for every
// sub-cause: resolveCaller reports only accepted or not, and no exported
// value tells the causes apart. Grants and denies are never consulted
// here, so a grant never makes a poster accepted.
//
// # The visible set (SR-12.2, SR-12.3)
//
// An accepted caller sees the conversations of
//
//	fresh current memberships ∪ grants − denies
//
// as one restricted decision (RestrictedVisibility):
//
//   - fresh current memberships: store FreshCurrentMemberships at the
//     deployment's clock (Deployment.Clock) under membership_max_age. A
//     stale or never-snapshotted conversation is not in it;
//   - grants: the poster's grants entry, whatever the snapshot's
//     freshness and whether or not the conversation is known yet;
//   - denies: the poster's denies entry, removed last, so a deny always
//     wins, over a grant too.
//
// Each conversation becomes the key (source = instance, scope = native
// conversation ID) its connector items carry. Only conversations of a
// configured instance are kept, so a grant naming another source can
// never reach a legacy or corpus item that happens to carry the same
// (source, scope); the reserved legacy Slack source can never be an
// instance at all. Items with no scope never match a key (Epic 8's
// predicate). Names play no part, so a rename never changes the set. An
// empty set is the restricted-empty decision: the caller sees nothing,
// never everything.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
)

// callerRecords is the database the gate resolves a declaration
// against. *store.Store and store.ReadOnlyRecords satisfy it. A nil
// callerRecords is an empty database: every poster unknown, no
// memberships.
type callerRecords interface {
	GetPoster(ctx context.Context, posterID string) (store.Poster, error)
	FreshCurrentMemberships(ctx context.Context, posterID string, now time.Time, maxAge time.Duration) ([]store.MemberConversation, error)
}

// storeRecords is s as callerRecords; a nil store is the empty database
// (a nil callerRecords), never a nil pointer inside the interface.
func storeRecords(s *store.Store) callerRecords {
	if s == nil {
		return nil
	}
	return s
}

// errCallerResolution prefixes a failure to read the records a
// resolution needs. It never carries the declared value: store errors
// name no bound parameter.
const errCallerResolution = "core: caller resolution"

// resolveCaller is SR-11.2's resolution of a non-admin declaration
// (declared, the raw value) in configuration cfg: accepted reports
// whether it is an accepted caller, and poster is then its stored poster
// record, whose ID is exactly declared. A non-nil error is a failure to
// read the records, never a refusal.
func resolveCaller(ctx context.Context, recs callerRecords, cfg DeploymentConfig, declared string) (poster store.Poster, accepted bool, err error) {
	ref, perr := ident.ParsePosterID(declared)
	if perr != nil {
		return store.Poster{}, false, nil
	}
	if !instanceConfigured(cfg.Connectors, ref.Instance) {
		return store.Poster{}, false, nil
	}
	if recs == nil {
		return store.Poster{}, false, nil
	}
	poster, gerr := recs.GetPoster(ctx, declared)
	if errors.Is(gerr, store.ErrNotFound) {
		return store.Poster{}, false, nil
	}
	if gerr != nil {
		return store.Poster{}, false, fmt.Errorf("%s: %w", errCallerResolution, gerr)
	}
	if poster.EffectiveGone() {
		return store.Poster{}, false, nil
	}
	if poster.EffectiveIsBot() || slices.Contains(cfg.Visibility.HumanCallers, declared) {
		return poster, true, nil
	}
	return store.Poster{}, false, nil
}

// instanceConfigured reports whether name is a configured instance of
// cfg, enabled or not, compared bytewise.
func instanceConfigured(cfg config.ConnectorsConfig, name string) bool {
	for _, in := range cfg.Instances {
		if in.Name == name {
			return true
		}
	}
	return false
}

// callerVisibleSet is step 6: the restricted decision of the accepted
// caller posterID (see the file comment), with freshness measured at
// now. cfg is the deployment's configuration. It is called only for a
// poster resolveCaller accepted.
func callerVisibleSet(ctx context.Context, recs callerRecords, cfg DeploymentConfig, posterID string, now time.Time) (Visibility, error) {
	set := map[ConversationKey]bool{}
	add := func(instance, native string) {
		if native == "" || !instanceConfigured(cfg.Connectors, instance) {
			return
		}
		set[ConversationKey{Source: instance, Scope: native}] = true
	}

	// Fresh current memberships. A non-positive maximum age (only a
	// hand-built deployment can carry one; the loader refuses it) makes
	// no membership fresh: it never widens.
	if maxAge := cfg.Visibility.MembershipMaxAge; recs != nil && maxAge > 0 {
		fresh, err := recs.FreshCurrentMemberships(ctx, posterID, now, maxAge)
		if err != nil {
			return Visibility{}, fmt.Errorf("%s: %w", errCallerResolution, err)
		}
		for _, c := range fresh {
			add(c.Instance, c.NativeID)
		}
	}

	// Grants, whatever the freshness. The loader validated every
	// reference; one that does not parse is skipped, never widened.
	for _, r := range cfg.Visibility.Grants[posterID] {
		if ref, err := ident.ParseConversationRef(r); err == nil {
			add(ref.Instance, ref.Native)
		}
	}

	// Denies, last: a deny always wins.
	for _, r := range cfg.Visibility.Denies[posterID] {
		if ref, err := ident.ParseConversationRef(r); err == nil {
			delete(set, ConversationKey{Source: ref.Instance, Scope: ref.Native})
		}
	}

	keys := make([]ConversationKey, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Source != keys[j].Source {
			return keys[i].Source < keys[j].Source
		}
		return keys[i].Scope < keys[j].Scope
	})
	return RestrictedVisibility(keys), nil
}
