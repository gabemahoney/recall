package core

// The Topic caller classification and admin targeting (SR-1.1 to SR-1.4,
// SR-5.1, SR-7.2). Design: docs/architecture/topics.md §1 and §2.
//
// One classification decides every Topic call on both surfaces. It
// reuses, unchanged, the personas admin compare (Deployment.isAdmin,
// audience.go: the admin secret's state is present and the declaration
// matches it in constant time) and the personas acceptance rule
// (resolveCaller, caller_resolution.go: a well-formed poster ID, its
// instance configured in connectors.yaml, a known poster, not gone, a
// bot or listed in human_callers). It never runs the message gate's
// steps (classifySteps), never builds a visible set, and never reads
// grants, denies, memberships, membership_max_age, enforce or the
// visibility-config-missing condition: Topics are owner-scoped, not
// visibility-scoped.
//
// # Outcome by deployment state (Deployment.Kind)
//
//	Deployment                           admin secret  accepted     other or none
//	open mode                            refused       refused      refused
//	connector, enforced                  admin         owner        refused
//	connector, disabled (enforce: false) admin         owner        refused
//	connector, visibility.yaml missing   admin         owner        refused
//	config error (one-shot CLI only)     admin         refused      refused
//	unresolved or unknown kind           refused       refused      refused
//
// "refused" is the one tier-3 error, ErrTopicCallerIdentityRequired
// (RefusalAcceptedCallerIdentityRequired), byte-identical for every
// cause: it never echoes or depends on the declaration and never says
// admin or owner. Under a config error no record is read: only the admin
// compare runs.
//
// # The departure from personas (Resolution 1)
//
// With visibility.yaml missing, the message gate refuses every non-admin
// at its step 3 (audience.go) and status reports the caller as
// not_recognized. Topics resolve the owner there anyway: owner scoping
// does not depend on message visibility, and human_callers, which decides
// acceptance, is empty when the file is missing (only bots are accepted).
//
// # The owner
//
// An accepted caller's owner is the ID of its stored poster record,
// bytewise the declared value. Classification runs on every call against
// the database as it is then; nothing is cached between calls.
//
// # Admin targeting (SR-1.4, SR-5.1)
//
// Admin owns no Topics: every admin call acts on exactly one owner, named
// by the admin-only `owner` parameter. A parameter is supplied whenever it
// is present, the empty string included. Targeting is two steps, because
// its checks fall in two tiers and tier-5 checks run in each operation's
// documented parameter order (SR-7.2).
//
// The first, TopicCaller.Target, is tiers 3 and 4 only. Each operation
// runs it right after classification, before any tier-5 check. It
// returns a PendingTopicTarget, or:
//
//   - for a refused (zero) caller: tier 3, ErrTopicCallerIdentityRequired;
//   - for a non-admin that supplied `owner`, with any value (the empty
//     string and its own identity included): tier 4,
//     ErrTopicAdminCallerRequired, byte-identical whatever the value;
//   - for admin with no `owner`: tier 4, ErrTopicOwnerRequired.
//
// The second, PendingTopicTarget.CheckOwner, is the well-formed owner
// check, one tier-5 check. Each operation runs it at `owner`'s documented
// parameter position among its own tier-5 checks: add's order is key,
// values, owner, intent, so an admin add with an invalid key and a
// malformed owner gets the key error. When the operation takes a cursor,
// cursor exclusivity is its first tier-5 check and the owner check comes
// after it (SR-9.4). CheckOwner returns the TopicTarget:
//
//   - a non-admin's own identity;
//   - for admin with an `owner` ident.ParsePosterID rejects, the empty
//     string included: tier 5, ErrTopicOwnerMalformed. The admin secret
//     never parses as a poster ID, so a target equal to it gets this
//     error too; the value is never compared with the secret and never
//     echoed;
//   - admin's well-formed `owner`, which need not be known to recall.
//
// The pending target holds the unchecked value and exposes nothing: a
// TopicTarget, the only way to an acting owner, exists only once both
// steps have passed, so no operation can act on an owner it has not
// checked or skip tier 4.
//
// Later operations add their own targeting inputs to TopicTargeting
// (`owners`, which takes no `owner`, and admin-issued cursors, which
// carry the target, so an admin presenting one is not refused for naming
// no owner); the steps' signatures stay.
//
// # The CLI resolves read-only
//
// Serve's MCP Topic calls classify against the deployment and admin
// secret serve resolved and loaded at start, over its open store
// (ClassifyTopicCaller). A one-shot Topic CLI call resolves the
// deployment read-only on every invocation
// (ResolveTopicDeploymentStateDir, over ResolveDeploymentStateDirReadOnly),
// loads the admin secret (Deployment.LoadAdminSecret, through the
// binding's secrets-file reader, which writes a rejected or insecure
// secret's one fixed line first on stderr), and classifies over the
// database opened read-only (ClassifyTopicCallerStateDir,
// store.WithReadOnlyRecords). Nothing on that path sets the enforcement
// latch, opens the database for writing, creates or migrates it: a
// refused call leaves the database file's bytes and user_version
// unchanged, and a missing database is available and empty (every
// declared poster unknown). A database that exists but cannot be opened
// or read is the tier-2 ErrTopicDatabaseUnavailable, and the store's
// error never reaches caller-visible text.
//
// Nothing on the Topic path writes the disabled-mode warning
// (DisabledModeWarning), consults the message availability gate, the
// upgrade state, chunker, ingest-source or connector health, or the
// ingest gate.

import (
	"context"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/store"
)

// topicCallerKind discriminates a TopicCaller. Its zero value is refused.
type topicCallerKind uint8

const (
	topicCallerRefused topicCallerKind = iota
	topicCallerAdmin
	topicCallerOwner
)

// TopicCaller is the Topic classification of one call: admin, or an
// accepted owner. Only the classification builds one; the zero value is
// refused, and every step taking it fails closed with the tier-3 error.
// It never holds the declared value: an owner's identity is its stored
// poster record's ID.
type TopicCaller struct {
	kind  topicCallerKind
	owner string
}

// IsAdmin reports whether the caller is admin.
func (c TopicCaller) IsAdmin() bool { return c.kind == topicCallerAdmin }

// IsOwner reports whether the caller is an accepted owner.
func (c TopicCaller) IsOwner() bool { return c.kind == topicCallerOwner }

// Owner returns an accepted owner's identity, and "" for admin or a
// refused caller.
func (c TopicCaller) Owner() string {
	if c.kind != topicCallerOwner {
		return ""
	}
	return c.owner
}

// ClassifyTopicCaller classifies caller for a Topic call in deployment d
// over the open store s (nil: an empty database), as serve does for MCP
// Topic calls (see the file comment). It returns the admin or owner
// caller, ErrTopicCallerIdentityRequired (tier 3) for every refusal, or
// ErrTopicDatabaseUnavailable (tier 2) when the poster record cannot be
// read.
func (d Deployment) ClassifyTopicCaller(ctx context.Context, s *store.Store, caller CallerDeclaration) (TopicCaller, error) {
	c, resolve, err := d.topicCallerSteps(caller)
	if !resolve {
		return c, err
	}
	return d.resolveTopicOwner(ctx, storeRecords(s), caller)
}

// ClassifyTopicCallerStateDir is ClassifyTopicCaller over the database of
// stateDir, opened read-only (store.WithReadOnlyRecords) and only when a
// declaration must be resolved against the poster records: nothing is
// created, migrated or written, and a missing database is an empty one.
// A failure to open or read an existing database is
// ErrTopicDatabaseUnavailable.
func (d Deployment) ClassifyTopicCallerStateDir(ctx context.Context, stateDir string, caller CallerDeclaration) (TopicCaller, error) {
	c, resolve, err := d.topicCallerSteps(caller)
	if !resolve {
		return c, err
	}
	var rerr error
	if oerr := store.WithReadOnlyRecords(ctx, stateDir, func(ctx context.Context, r store.ReadOnlyRecords) error {
		c, rerr = d.resolveTopicOwner(ctx, r, caller)
		return nil
	}); oerr != nil {
		return TopicCaller{}, ErrTopicDatabaseUnavailable
	}
	return c, rerr
}

// topicCallerSteps runs the checks that read nothing: the deployment's
// kind and the admin compare. resolve true means the declaration goes on
// to the acceptance rule (resolveTopicOwner); otherwise c and err are the
// outcome.
func (d Deployment) topicCallerSteps(caller CallerDeclaration) (c TopicCaller, resolve bool, err error) {
	switch d.Kind {
	case DeploymentConnector:
		// Enforced, disabled or without visibility.yaml alike.
		if d.isAdmin(caller) {
			return TopicCaller{kind: topicCallerAdmin}, false, nil
		}
		if !caller.Declared() {
			return TopicCaller{}, false, ErrTopicCallerIdentityRequired
		}
		return TopicCaller{}, true, nil
	case DeploymentConfigError:
		// Admin only; no record is read.
		if d.isAdmin(caller) {
			return TopicCaller{kind: topicCallerAdmin}, false, nil
		}
		return TopicCaller{}, false, ErrTopicCallerIdentityRequired
	default:
		// Open mode, the zero (unresolved) kind and an unknown kind
		// refuse every caller, whatever was declared.
		return TopicCaller{}, false, ErrTopicCallerIdentityRequired
	}
}

// resolveTopicOwner applies the personas acceptance rule (resolveCaller)
// to a connector deployment's non-admin declaration over recs (nil: an
// empty database): the accepted poster's stored ID is the owner, and any
// other outcome is the tier-3 refusal. A failure to read the records is
// the tier-2 error; the store's error is dropped.
func (d Deployment) resolveTopicOwner(ctx context.Context, recs callerRecords, caller CallerDeclaration) (TopicCaller, error) {
	poster, accepted, err := resolveCaller(ctx, recs, d.Config, caller.value())
	if err != nil {
		return TopicCaller{}, ErrTopicDatabaseUnavailable
	}
	if !accepted {
		return TopicCaller{}, ErrTopicCallerIdentityRequired
	}
	return TopicCaller{kind: topicCallerOwner, owner: poster.ID}, nil
}

// TopicTargeting is a call's input to the admin-targeting steps
// (TopicCaller.Target, then PendingTopicTarget.CheckOwner). Later
// operations add their own inputs (`owners`, which takes no `owner`; an
// admin-issued cursor's target).
type TopicTargeting struct {
	// Owner is the `owner` parameter's value as given, never trimmed or
	// normalized.
	Owner string

	// OwnerSupplied reports whether `owner` was supplied: a property
	// present in the MCP arguments, a --owner flag given on the CLI, the
	// empty string included (SR-5.1).
	OwnerSupplied bool
}

// PendingTopicTarget is a call's targeting once the tier-4 step
// (TopicCaller.Target) has passed and before the well-formed owner check
// (CheckOwner) has run. It exposes nothing: its only use is CheckOwner,
// which turns it into the TopicTarget. Only Target builds a usable one;
// the zero value fails closed with the tier-3 error.
type PendingTopicTarget struct {
	// owner is the caller's own identity, or admin's `owner` as given,
	// unchecked.
	owner string
	admin bool
	// ok is set only by Target, so a zero value is refused.
	ok bool
}

// TopicTarget is the owner a Topic call acts on: the caller's own
// identity, or admin's well-formed target. Only CheckOwner builds one, so
// a TopicTarget always has passed both targeting steps.
type TopicTarget struct {
	owner string
	admin bool
}

// Owner returns the acting owner's identity.
func (t TopicTarget) Owner() string { return t.owner }

// ByAdmin reports whether admin is acting on the owner.
func (t TopicTarget) ByAdmin() bool { return t.admin }

// Target is the tier-4 admin-targeting step (see the file comment): the
// pending target for caller c and the call's targeting input, or the
// tier-4 error. A refused (zero) caller gets the tier-3 error. It does not
// check that admin's `owner` is well formed: each operation calls
// CheckOwner on the result at `owner`'s documented position among its
// tier-5 checks.
func (c TopicCaller) Target(in TopicTargeting) (PendingTopicTarget, error) {
	switch c.kind {
	case topicCallerOwner:
		if in.OwnerSupplied {
			return PendingTopicTarget{}, ErrTopicAdminCallerRequired
		}
		return PendingTopicTarget{owner: c.owner, ok: true}, nil
	case topicCallerAdmin:
		if !in.OwnerSupplied {
			return PendingTopicTarget{}, ErrTopicOwnerRequired
		}
		return PendingTopicTarget{owner: in.Owner, admin: true, ok: true}, nil
	default:
		return PendingTopicTarget{}, ErrTopicCallerIdentityRequired
	}
}

// CheckOwner is the well-formed owner check, a tier-5 check (see the file
// comment): the acting owner, or ErrTopicOwnerMalformed when admin's
// `owner` is not a well-formed poster ID (ident.ParsePosterID), the empty
// string included. A non-admin's own identity always passes. Each
// operation calls it at `owner`'s documented parameter position among
// its tier-5 checks, after cursor exclusivity when the operation takes a
// cursor. A zero (not from Target) pending target gets the tier-3 error.
func (p PendingTopicTarget) CheckOwner() (TopicTarget, error) {
	if !p.ok {
		return TopicTarget{}, ErrTopicCallerIdentityRequired
	}
	if p.admin {
		if _, err := ident.ParsePosterID(p.owner); err != nil {
			return TopicTarget{}, ErrTopicOwnerMalformed
		}
	}
	return TopicTarget{owner: p.owner, admin: p.admin}, nil
}

// ResolveTopicDeploymentStateDir is a one-shot Topic CLI call's
// deployment resolution: ResolveDeploymentStateDirReadOnly, which never
// sets the enforcement latch and never opens the database for writing.
// A config problem is a DeploymentConfigError deployment with a nil
// error (admin alone may proceed); a missing database is available and
// empty. A failure to probe an existing database is
// ErrTopicDatabaseUnavailable (tier 2), reported before tier 3; the
// underlying error is dropped. The binding then loads the admin secret
// (Deployment.LoadAdminSecret) before classifying.
func ResolveTopicDeploymentStateDir(ctx context.Context, stateDir string) (Deployment, error) {
	d, err := ResolveDeploymentStateDirReadOnly(ctx, stateDir)
	if err != nil {
		return Deployment{}, ErrTopicDatabaseUnavailable
	}
	return d, nil
}
