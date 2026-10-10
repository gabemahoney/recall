// Package startup owns the pre-serve model-comparison + routing decision
// (SR-1.4, E15 t3.o7w.zn.3b.kc). After the config loader
// (internal/config/modelconfig.go) has accepted the operator's
// model_config.yaml and probed the TEI backend, the serve entry point
// asks this package what to do next: normal startup, first-run
// initialization, upgrade mode, resume of an interrupted upgrade, or
// cancellation of an interrupted upgrade whose config was reverted.
//
// Kept in its own package (not internal/config, not internal/serve) so
// the routing decision is grep-visible in one place and Task 2 of the
// epic — the actual upgrade engine — can plug in without churning the
// serve wiring. Imports are deliberately narrow: internal/availability
// (for the durable upgrade-state schema E14 owns, D3), the standard
// library, and nothing else.
package startup

import (
	"context"
	"errors"
	"fmt"

	"github.com/gabemahoney/recall/internal/availability"
)

// ActiveModelReader is the DB accessor for the recorded active
// embedding model ID. Satisfied by *store.Store (via
// GetActiveModelID). Declared as an interface here so this package
// stays free of a store dependency — cleaner testability, cleaner
// import layering.
type ActiveModelReader interface {
	GetActiveModelID(ctx context.Context) (id string, ok bool, err error)
}

// ActiveModelWriter is the DB accessor for setting the active model
// ID. Only first-run initialization (D6) uses it, once. The upgrade
// flip (upgrade.Flip) does not: it writes the row directly, in the
// same transaction that clears the upgrade_state row. See
// internal/store/embeddings.go for why no other code path may set
// this row.
type ActiveModelWriter interface {
	SetActiveModelID(ctx context.Context, id string) error
}

// ActiveModelStore is the union both callers care about.
type ActiveModelStore interface {
	ActiveModelReader
	ActiveModelWriter
}

// UpgradeStateReader is the narrow read of the canonical durable
// upgrade-state schema (D3, E14 owner). Satisfied by
// *availability.UpgradeStateReader.
type UpgradeStateReader interface {
	Read(ctx context.Context) (availability.UpgradeStateRow, error)
}

// Decision is the routing signal produced by DecideStartup. Exactly
// one case is set. Callers switch on Kind.
type Decision struct {
	Kind DecisionKind

	// ConfigModelID is the model ID from model_config.yaml (as
	// probed and validated by the config loader). Always populated.
	ConfigModelID string

	// PriorActiveModelID is the DB's recorded active model ID at the
	// moment of the decision. Empty for KindFirstRunInit (first run
	// has no prior). Populated for KindNormalStartup (matches
	// ConfigModelID), KindUpgrade (the "old" side), and
	// KindResumeUpgrade.
	PriorActiveModelID string

	// UpgradeState is the durable upgrade-state row that was read.
	// Only meaningful for KindResumeUpgrade and KindCancelUpgrade
	// (in_progress=true) and exposed so consumers can render "resume
	// from Done/Total" or "cancelled the upgrade to TargetModelID at
	// Done/Total" without re-reading the row.
	UpgradeState availability.UpgradeStateRow
}

// DecisionKind enumerates the five startup routes.
type DecisionKind int

const (
	// KindNormalStartup — config and DB agree on the active model.
	// Serve proceeds with the ordinary path; no upgrade state is
	// written.
	KindNormalStartup DecisionKind = iota + 1

	// KindFirstRunInit — the DB has no recorded active model
	// (nothing has ever been embedded). The config's model ID is
	// written as the initial active model and serve proceeds
	// normally. This is initialization, NOT an upgrade (D6). No
	// upgrade state is written.
	KindFirstRunInit

	// KindUpgrade — config's model differs from the DB's active
	// model. Serve enters upgrade mode carrying both IDs; the actual
	// upgrade engine (Epic Task 2 of E15) is invoked via
	// UpgradeStarter.
	KindUpgrade

	// KindResumeUpgrade — the durable in-progress flag is set and the
	// config names a model other than the DB's active one. A prior
	// upgrade was interrupted; serve routes to the resume path without
	// resetting progress. This route also covers a config changed to a
	// THIRD model mid-upgrade: the upgrade engine compares the target
	// the row recorded at entry with the configured model — equal
	// resumes, different cancels the stale upgrade and restarts the
	// re-embed from 0 toward the configured model (upgrade.Run, stage
	// 0). A legacy row that records no target is judged by the partial
	// vectors' model IDs instead. Deciding in the engine keeps the
	// durable upgrade gate up throughout the restart.
	KindResumeUpgrade

	// KindCancelUpgrade — the durable in-progress flag is set but the
	// config names the DB's active model: the operator reverted the
	// config mid-upgrade (b.8cm). The active model never changed (only
	// the flip changes it), so the pending upgrade is abandoned: the
	// caller clears the upgrade-state row and deletes the abandoned
	// target's partial vectors (upgrade.CancelPendingUpgrade), then
	// proceeds as a normal startup on the active model. Resuming
	// instead could never finish — the engine cannot re-embed under,
	// or flip to, the model that is already active.
	KindCancelUpgrade
)

// String is the operator-facing routing label used in log lines and
// tests.
func (k DecisionKind) String() string {
	switch k {
	case KindNormalStartup:
		return "normal"
	case KindFirstRunInit:
		return "first-run-init"
	case KindUpgrade:
		return "upgrade"
	case KindResumeUpgrade:
		return "resume-upgrade"
	case KindCancelUpgrade:
		return "cancel-upgrade"
	default:
		return fmt.Sprintf("unknown(%d)", int(k))
	}
}

// DecideStartup compares the config's model against the DB's recorded
// active model and the durable upgrade-state row, returning a typed
// routing decision.
//
// Priority is:
//
//  1. Durable in-progress flag set (a prior run's interrupted upgrade
//     owns the routing):
//     a. recorded active model matches config → KindCancelUpgrade
//     (the config was reverted mid-upgrade), whatever target the row
//     recorded;
//     b. otherwise → KindResumeUpgrade; the engine resumes when the
//     config names the row's recorded target and restarts from 0
//     when it names a third model.
//  2. No recorded active model ID → KindFirstRunInit; the writer is
//     invoked to record configModelID as the initial active ID. Never
//     writes upgrade state.
//  3. Recorded active model matches config → KindNormalStartup.
//  4. Recorded active model differs from config → KindUpgrade.
//
// DecideStartup only decides: apart from the first-run initialization
// it writes nothing — cancelling a pending upgrade is the caller's
// step.
//
// Errors from either the ActiveModelReader or the UpgradeStateReader
// surface unwrapped (context text prepended). Nothing is silently
// swallowed.
func DecideStartup(
	ctx context.Context,
	configModelID string,
	store ActiveModelStore,
	upgrade UpgradeStateReader,
) (Decision, error) {
	if configModelID == "" {
		return Decision{}, errors.New("startup: config model ID is empty (loader should have refused this)")
	}
	if store == nil {
		return Decision{}, errors.New("startup: active-model store is required")
	}
	if upgrade == nil {
		return Decision{}, errors.New("startup: upgrade-state reader is required")
	}

	// Priority 1: durable in-progress flag wins.
	row, err := upgrade.Read(ctx)
	if err != nil {
		return Decision{}, fmt.Errorf("startup: read upgrade state: %w", err)
	}

	active, hasActive, err := store.GetActiveModelID(ctx)
	if err != nil {
		return Decision{}, fmt.Errorf("startup: read active model ID: %w", err)
	}

	if row.InProgress {
		if hasActive && active == configModelID {
			return Decision{
				Kind:               KindCancelUpgrade,
				ConfigModelID:      configModelID,
				PriorActiveModelID: active,
				UpgradeState:       row,
			}, nil
		}
		return Decision{
			Kind:               KindResumeUpgrade,
			ConfigModelID:      configModelID,
			PriorActiveModelID: active,
			UpgradeState:       row,
		}, nil
	}

	// Priority 2: first run.
	if !hasActive {
		if err := store.SetActiveModelID(ctx, configModelID); err != nil {
			return Decision{}, fmt.Errorf("startup: initialize active model ID: %w", err)
		}
		return Decision{
			Kind:          KindFirstRunInit,
			ConfigModelID: configModelID,
		}, nil
	}

	// Priorities 3 and 4.
	if active == configModelID {
		return Decision{
			Kind:               KindNormalStartup,
			ConfigModelID:      configModelID,
			PriorActiveModelID: active,
		}, nil
	}
	return Decision{
		Kind:               KindUpgrade,
		ConfigModelID:      configModelID,
		PriorActiveModelID: active,
	}, nil
}
