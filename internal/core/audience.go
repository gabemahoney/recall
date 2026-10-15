package core

// The caller classification (SR-11.2, SR-11.3, SR-13.1, SR-14.2).
//
// One classification says who a call answers: its audience. The caller
// gate for message reads and annotate (access.go) and caller-scoped
// status (status.go) both take it from here, so caller resolution has one
// implementation. An audience is one of:
//
//   - open: open mode. The declaration is ignored;
//   - admin: the declaration matches the admin secret (adminSecretMatches);
//   - accepted: an accepted caller (resolveCaller, SR-11.2), with its
//     poster ID and current name from its stored poster record and its
//     restricted visible set (callerVisibleSet, SR-12.2);
//   - disabled: a non-admin call in disabled mode. Everyone sees
//     everything; status also carries the identity result enforced mode
//     would give (missing, not recognized or accepted);
//   - refused: a call the gate refuses, with the refusal a read gets and
//     the identity status reports: missing when nothing is declared, not
//     recognized for every other declaration.
//
// # Reads and status differ in two places
//
// The two purposes run the same steps, except:
//
//   - under a config error a read refuses every caller, admin included
//     (step 1), while status checks the admin secret first, so admin sees
//     every row even when a config file is invalid; any other declaration
//     reads not recognized and none reads missing;
//   - in disabled mode a read never resolves the declaration (no step
//     reads anything there), while status resolves it to report the
//     identity result enforced mode would give.
//
// Status never refuses: a resolution that cannot complete (the database
// is unreadable) gives a declared non-admin the refused view, never more.
//
// # What an audience withholds
//
// Upgrade done and total counts reach only admin and open mode (SR-14.2).
// An accepted or disabled-mode audience gets the bare "upgrade in
// progress" reason in a query refusal and in annotate's ingest refusal
// (withholdsUpgradeCounts; annotate's admin-only check refuses such a
// caller before its ingest gate today), and status applies the same rule
// through its one admin-only field selection (withholdAdminOnly). A call
// that ran no gate (an explicit decision with no deployment: test entry
// points) has the zero audience and keeps today's text.

import (
	"context"
	"time"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/store"
)

// audienceKind discriminates a CallerAudience. Its zero value is no
// classification: no gate ran.
type audienceKind uint8

const (
	audienceNone audienceKind = iota
	audienceOpen
	audienceAdmin
	audienceAccepted
	audienceDisabled
	audienceRefused
)

// callerIdentity is a declaration's identity result as status reports it
// for a non-admin caller.
type callerIdentity uint8

const (
	// identityUnjudged: the classification did not judge the identity
	// (open mode, admin, a disabled-mode read).
	identityUnjudged callerIdentity = iota
	identityMissing
	identityNotRecognized
	identityAccepted
)

// classifyPurpose selects the read or the status variant of the
// classification (see the file comment).
type classifyPurpose uint8

const (
	forRead classifyPurpose = iota
	forStatus
)

// CallerAudience is the caller classification of one call. It is built
// only by core's classification (the caller gate and the status
// audience builders); the zero value is "no gate ran". It never holds
// the declared value: an accepted caller's poster ID and name come from
// its stored poster record.
type CallerAudience struct {
	kind     audienceKind
	identity callerIdentity

	// posterID and posterName are the accepted identity's poster record
	// ID and current name ("" when it has none); set only when identity
	// is identityAccepted.
	posterID   string
	posterName string

	// vis is the decision a read proceeds under: open for open mode,
	// admin and disabled mode, the visible set for an accepted caller.
	// Zero for a refused audience.
	vis Visibility

	// refusal is a refused read's refusal; nil for status.
	refusal *AccessRefusalError
}

// withholdsUpgradeCounts reports whether the audience may not see the
// upgrade done and total counts (SR-14.2): every audience in a connector
// deployment or under a config error but admin. Only accepted and
// disabled-mode audiences ever reach a refusal or reason text that could
// carry them; the zero audience (no gate) keeps today's text.
func (a CallerAudience) withholdsUpgradeCounts() bool {
	return a.kind == audienceAccepted || a.kind == audienceDisabled
}

// readOutcome is a read gate's outcome: the decision the call proceeds
// under, or the refusal.
func (a CallerAudience) readOutcome() (Visibility, error) {
	if a.kind == audienceRefused {
		return Visibility{}, a.refusal
	}
	return a.vis, nil
}

// identityOf is the identity a refused or unresolved non-admin
// declaration reads as: missing when nothing is declared, not recognized
// otherwise.
func identityOf(caller CallerDeclaration) callerIdentity {
	if !caller.Declared() {
		return identityMissing
	}
	return identityNotRecognized
}

// refusedAudience is the refused audience with the read refusal r and the
// identity of caller.
func refusedAudience(caller CallerDeclaration, r *AccessRefusalError) CallerAudience {
	return CallerAudience{kind: audienceRefused, identity: identityOf(caller), refusal: r}
}

// callerRefusal is the step-4 or step-5 refusal of caller: identity
// missing when nothing is declared, not recognized otherwise.
func callerRefusal(caller CallerDeclaration) *AccessRefusalError {
	if !caller.Declared() {
		return &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalCaller}
	}
	return &AccessRefusalError{Text: RefusalCallerNotRecognized, Kind: AccessRefusalCaller}
}

// isAdmin reports whether caller matches d's admin secret. Admin is
// enabled only in the present state; Secret() is the zero Secret
// otherwise, and the compare runs in constant time either way.
func (d Deployment) isAdmin(caller CallerDeclaration) bool {
	return d.AdminSecret.Enabled() && adminSecretMatches(d.AdminSecret.Secret(), caller)
}

// classifySteps runs the checks that read nothing (the gate's steps 1 to
// 4, and their status variant). When they decide, resolve is false and a
// is the audience. resolve true means the declaration goes on to
// resolveAudience, with a.kind the audience it resolves within:
// audienceAccepted for the gate's step 5, audienceDisabled for a
// disabled-mode status.
func (d Deployment) classifySteps(caller CallerDeclaration, p classifyPurpose) (a CallerAudience, resolve bool) {
	admin := CallerAudience{kind: audienceAdmin, vis: OpenVisibility()}
	switch d.Kind {
	case DeploymentOpen:
		// Open mode: the declaration is ignored.
		return CallerAudience{kind: audienceOpen, vis: OpenVisibility()}, false
	case DeploymentConfigError:
		if p == forStatus {
			// Status never refuses, and admin sees everything even under
			// a config error; every other declaration reads as not
			// recognized.
			if d.isAdmin(caller) {
				return admin, false
			}
			return refusedAudience(caller, nil), false
		}
		// Step 1, for every caller. A config-error deployment always
		// carries its problem; the fallback keeps a hand-built value
		// failing closed.
		if problem := d.configProblem(); problem != nil {
			return refusedAudience(caller, &AccessRefusalError{Text: problem.Error(), Kind: AccessRefusalConfig}), false
		}
		return refusedAudience(caller, &AccessRefusalError{Text: RefusalCallerIdentityMissing, Kind: AccessRefusalConfig}), false
	case DeploymentConnector:
		// Step 2, before any other caller check. In disabled mode it
		// decides only what the audience withholds: everyone proceeds.
		if d.isAdmin(caller) {
			return admin, false
		}
		if d.EnforcementDisabled() {
			// Disabled mode: only step 1 applies, and a connector
			// deployment has no config error, so every call proceeds
			// under the open decision. Status alone resolves the
			// declaration, for the identity it reports.
			disabled := CallerAudience{kind: audienceDisabled, vis: OpenVisibility()}
			if p == forStatus {
				if !caller.Declared() {
					disabled.identity = identityMissing
					return disabled, false
				}
				return disabled, true
			}
			return disabled, false
		}
		// Step 3: no visibility.yaml. Access never widens because the
		// file is gone; admin alone proceeds.
		if d.VisibilityConfigMissing {
			return refusedAudience(caller, &AccessRefusalError{Text: RefusalVisibilityConfigMissing, Kind: AccessRefusalVisibilityConfigMissing}), false
		}
		// Step 4.
		if !caller.Declared() {
			return refusedAudience(caller, callerRefusal(caller)), false
		}
		return CallerAudience{kind: audienceAccepted}, true
	default:
		// The zero (unresolved) kind and an unknown kind fail closed:
		// they never grant admin, open access or an accepted caller.
		return refusedAudience(caller, callerRefusal(caller)), false
	}
}

// resolveAudience is steps 5 and 6 for a declaration classifySteps sent
// on, within a.kind: the one place a non-admin declaration is judged, and
// the seam where later work authenticates the claim before it is
// resolved. Step 5 resolves the declaration (resolveCaller, SR-11.2): one
// refusal value for every way it is not recognized. Step 6 builds an
// accepted caller's restricted decision (callerVisibleSet, SR-12.2), with
// freshness measured on d's clock. Within disabled mode only the identity
// result is recorded: the decision stays open. A non-nil error is a
// failure to read the records, never a refusal.
func (d Deployment) resolveAudience(ctx context.Context, recs callerRecords, caller CallerDeclaration, a CallerAudience) (CallerAudience, error) {
	poster, accepted, err := resolveCaller(ctx, recs, d.Config, caller.value())
	if err != nil {
		return CallerAudience{}, err
	}
	if a.kind == audienceDisabled {
		a.identity = identityNotRecognized
		if accepted {
			a.identity = identityAccepted
			a.posterID, a.posterName = poster.ID, poster.CurrentName
		}
		return a, nil
	}
	if !accepted {
		return refusedAudience(caller, callerRefusal(caller)), nil
	}
	vis, err := callerVisibleSet(ctx, recs, d.Config, poster.ID, d.now())
	if err != nil {
		return CallerAudience{}, err
	}
	return CallerAudience{
		kind:       audienceAccepted,
		identity:   identityAccepted,
		posterID:   poster.ID,
		posterName: poster.CurrentName,
		vis:        vis,
	}, nil
}

// callerAudience is the read gate's classification of caller over recs
// (nil: an empty database).
func (d Deployment) callerAudience(ctx context.Context, recs callerRecords, caller CallerDeclaration) (CallerAudience, error) {
	a, resolve := d.classifySteps(caller, forRead)
	if !resolve {
		return a, nil
	}
	return d.resolveAudience(ctx, recs, caller, a)
}

// StatusAudience is who one status call answers and what it may show
// (SR-14.2): the deployment, the caller's classification and the
// conversation rows that caller may see and its Topic block, read when the
// audience was built.
// Build it with Deployment.StatusAudience; the zero value has no
// deployment and is never read as open (Status then withholds every
// admin-only field and adds nothing).
type StatusAudience struct {
	deployment *Deployment
	caller     CallerAudience
	rows       []store.ConversationStatusRow
	// topics is the Topic block (status_topics.go): nil for open mode, a
	// refused caller and a failed, timed-out or panicking read.
	topics *availability.TopicsStatus
}

// StatusAudience classifies caller for a status call in deployment d over
// the open store s (nil: an empty database), and reads the conversation
// rows it may see from s. It never fails, because status never refuses
// (SR-14.1):
//
//   - open mode: the open audience, no rows read;
//   - admin (checked first, under a config error too): every included
//     conversation's row;
//   - disabled mode, non-admin: every row, and the identity result
//     enforced mode would give;
//   - accepted: the rows of its visible set only;
//   - refused or undeclared: no rows; a declared non-admin whose
//     resolution cannot complete reads as not recognized.
//
// A failed row read gives no rows. Neither failure ever yields more.
//
// The Topic block follows the Topic caller classification, independent of
// the above (statusTopics): an owner's figures, admin's totals (under a
// config error too) with phase progress only during the Topic re-embed phase,
// nothing in open mode or for a refused caller. Owners never receive phase
// progress. It is read in one bounded recovering probe; a failed read omits
// the whole block. See docs/architecture/topics.md for the counting rules.
//
// Serve passes its open store; the one-shot CLI passes its one-shot
// store through serve.OneshotAvailability.StatusAudience.
func (d Deployment) StatusAudience(ctx context.Context, s *store.Store, caller CallerDeclaration) StatusAudience {
	recs := storeRecords(s)
	a, resolve := d.classifySteps(caller, forStatus)
	if resolve {
		r, err := d.resolveAudience(ctx, recs, caller, a)
		switch {
		case err == nil:
			a = r
		case a.kind == audienceDisabled:
			a.identity = identityNotRecognized
		default:
			a = refusedAudience(caller, nil)
		}
	}
	var topics *availability.TopicsStatus
	if a.kind != audienceOpen {
		topics = d.statusTopics(ctx, s, caller)
	}
	return StatusAudience{deployment: &d, caller: a, rows: statusRows(ctx, s, a), topics: topics}
}

// statusRows reads the conversation rows audience a may see: every
// included conversation for admin and disabled mode, the visible set for
// an accepted caller, none for anyone else. A failed read gives none.
func statusRows(ctx context.Context, s *store.Store, a CallerAudience) []store.ConversationStatusRow {
	if s == nil {
		return nil
	}
	var restr store.ConversationRestriction
	switch a.kind {
	case audienceAdmin, audienceDisabled:
		restr = store.Unrestricted()
	case audienceAccepted:
		r, err := a.vis.StoreRestriction()
		if err != nil {
			return nil
		}
		restr = r
	default:
		return nil
	}
	rows, err := s.ConversationStatusRows(ctx, restr)
	if err != nil {
		return nil
	}
	return rows
}

// statusCaller is the caller block for audience a with n rows shown.
func (a CallerAudience) statusCaller(n int) *availability.CallerStatus {
	if a.kind == audienceAdmin {
		return &availability.CallerStatus{State: availability.CallerAdmin}
	}
	switch a.identity {
	case identityAccepted:
		p := &availability.CallerPoster{PosterID: a.posterID, VisibleConversations: n}
		if a.posterName != "" {
			name := a.posterName
			p.Name = &name
		}
		if n == 0 {
			p.Warning = availability.ZeroVisibleConversationsWarning
		}
		return &availability.CallerStatus{State: availability.CallerAccepted, CallerPoster: p}
	case identityNotRecognized:
		return &availability.CallerStatus{State: availability.CallerNotRecognized}
	default:
		return &availability.CallerStatus{State: availability.CallerMissing}
	}
}

// statusConversation is one conversation row as status reports it, with
// the admin-only lag set (withholdAdminOnly removes it for every other
// audience) and both ages measured at now.
func statusConversation(r store.ConversationStatusRow, now time.Time) availability.ConversationStatus {
	c := availability.ConversationStatus{
		Ref:          r.Ref,
		Name:         optionalString(r.Name),
		Kind:         r.Kind,
		Backfill:     availability.BackfillInProgress,
		LastSyncAt:   optionalTime(r.LastSuccessfulSyncAt),
		ErrorClass:   optionalString(r.LastErrorClass),
		FetchedCount: r.FetchedCount,
		StoredCount:  r.StoredCount,
		Snapshot:     availability.ConversationSnapshot{Result: availability.SnapshotNever},
		Lag:          &availability.ConversationLag{},
	}
	if r.BackfillComplete {
		c.Backfill = availability.BackfillComplete
	}
	if snap := r.Snapshot; snap != nil {
		c.Snapshot.Result = availability.SnapshotFailed
		if snap.LastAttemptOK {
			c.Snapshot.Result = availability.SnapshotOK
		}
		c.Snapshot.ErrorClass = optionalString(snap.LastErrorClass)
		c.Snapshot.LastAttemptAt = optionalTime(snap.LastAttemptAt)
		if !snap.LastSuccessfulAt.IsZero() {
			c.Snapshot.LastSuccessfulAt = optionalTime(snap.LastSuccessfulAt)
			complete := snap.Complete
			c.Snapshot.Complete = &complete
			age := secondsSince(now, snap.LastSuccessfulAt)
			c.Snapshot.AgeSeconds = &age
		}
	}
	if r.NewestItemAt != nil {
		lag := secondsSince(now, *r.NewestItemAt)
		c.Lag.Seconds = &lag
	}
	return c
}

// secondsSince is now minus t in whole seconds, truncated toward zero.
// It is never capped: a far-past t gives a large value, and a t after now
// (a skewed clock) a negative one.
func secondsSince(now, t time.Time) int64 {
	return int64(now.Sub(t) / time.Second)
}

// optionalString is s, or nil when it is empty.
func optionalString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// optionalTime is t in UTC, or nil when it is zero.
func optionalTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	u := t.UTC()
	return &u
}
