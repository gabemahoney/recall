package core

import (
	"context"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// StateDirReadOnly selects the strict existing-state opener for CLI reads.
// Omitting it from a state-directory seam retains writable initialization.
type StateDirReadOnly bool

func openStateDirRead(ctx context.Context, stateDir string, mode ...StateDirReadOnly) (*store.Store, error) {
	if len(mode) > 0 && mode[0] {
		return store.OpenExistingReadOnly(ctx, stateDir)
	}
	return store.Open(stateDir)
}

// ValidateReadOnlyStateDir checks prerequisites before any deployment probe
// opens SQLite. Public poster reads retain their tolerance of invalid configs;
// only a valid connector declaration introduces the latch prerequisite.
func ValidateReadOnlyStateDir(ctx context.Context, stateDir string) error {
	s, err := store.OpenExistingReadOnly(ctx, stateDir)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	cfg, err := config.ReadConnectorsConfig(stateDir)
	if err != nil || !cfg.Configured() {
		return nil
	}
	latch, err := s.EnforcementLatch(ctx)
	if err != nil {
		return err
	}
	if !latch.Set {
		return &store.ReadOnlyStateDirError{
			StateDir: stateDir,
			Reason:   "connector enforcement latch is unset; run recall serve with write access first",
		}
	}
	return nil
}
