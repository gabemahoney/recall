package harness

// Shared test helpers for the harness package. Kept in its own file so
// that they remain available after the deletion of the legacy planner
// tests (planner_test.go no longer exists), without breaking
// capture_test.go or the resolve tests.

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

// corpusExecutor wires an Executor to a BuildState-built state, resolving
// channel and author keys through the manifest. Shared by the full-corpus
// stub-runner tests (e2e, current-decision e2e, legacy non-perturbation).
func corpusExecutor(m *corpusfmt.Manifest, bin string, st *State, conceptsPath string) *Executor {
	return &Executor{
		BinPath:      bin,
		StateDir:     st.StateDir,
		ConceptsPath: conceptsPath,
		ResolveChannel: func(name string) (string, bool) {
			c, ok := m.ChannelByKey(name)
			return c.ID, ok
		},
		ResolveAuthor: func(name string) (string, bool) {
			u, ok := m.UserByKey(name)
			return u.ID, ok
		},
	}
}

// stubBatchRunner builds a Runner over a BuildState-built state that takes
// its plans from a stub batch invoker replaying entries (no live Claude)
// and executes them with exec.
func stubBatchRunner(t *testing.T, m *corpusfmt.Manifest, st *State, exec *Executor, entries []BatchOutputEntry) *Runner {
	t.Helper()
	stub := newStubBatchInvoker()
	stub.Entries = entries
	return &Runner{
		Manifest: m,
		State:    st,
		Batch: &BatchSeam{
			Invoker:      stub,
			Timeout:      60 * time.Second,
			StateDir:     st.StateDir,
			ConceptsPath: exec.ConceptsPath,
		},
		Exec:       exec,
		InputPath:  filepath.Join(t.TempDir(), "batch-in.json"),
		OutputPath: filepath.Join(t.TempDir(), "batch-out.json"),
	}
}

// testManifest loads the eval corpus manifest for use by tests in this
// package. Panics on error so callers can stay one-liners.
func testManifest() *corpusfmt.Manifest {
	path := "../corpus/manifest.yaml"
	m, err := corpusfmt.LoadManifest(path)
	if err != nil {
		panic(err)
	}
	return m
}

// pickChannel returns the first "channel"-kind manifest entry (DMs are
// not offered to the planner, so this mirrors the production surface).
// Shared by capture_test.go and resolve_test.go.
func pickChannel(t *testing.T, m *corpusfmt.Manifest) corpusfmt.Channel {
	t.Helper()
	for _, c := range m.Channels {
		if c.Kind == "channel" {
			return c
		}
	}
	t.Fatal("manifest has no channel-kind entries")
	return corpusfmt.Channel{}
}

// pickUser returns the first non-bot manifest user. Shared by
// capture_test.go and resolve_test.go.
func pickUser(t *testing.T, m *corpusfmt.Manifest) corpusfmt.User {
	t.Helper()
	for _, u := range m.Users {
		if !u.Bot {
			return u
		}
	}
	t.Fatal("manifest has no non-bot users")
	return corpusfmt.User{}
}
