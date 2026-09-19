package harness

// Shared test helpers for the harness package. Kept in its own file so
// that planner_test.go (scheduled for later deletion under Epic
// t1.ou8.1k) can go away without breaking capture_test.go or the
// resolve tests.

import (
	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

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
