package supervise

// Scope: the order `recall supervise stop` stops recorded children in
// (recordedStopOrder), for recorded child sets a live supervisor run
// cannot produce: a missing child, and names from another version (stopped
// after the known children, alphabetically).
//
// Not here: the stop itself, and the order of the three children a
// supervisor records (supervisor_test.go,
// TestSupervisorStopStopsOrphanedChildren).

import (
	"strings"
	"testing"
)

func TestRecordedStopOrder(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		recorded []string
		want     []string
	}{
		{
			name:     "every child, recorded in start order",
			recorded: []string{"embedder", "chunker", "serve"},
			want:     []string{"serve", "chunker", "embedder"},
		},
		{
			name:     "serve only (an Epic 3 state)",
			recorded: []string{"serve"},
			want:     []string{"serve"},
		},
		{
			name:     "a sidecar missing",
			recorded: []string{"embedder", "serve"},
			want:     []string{"serve", "embedder"},
		},
		{
			name:     "unknown names after the known children, alphabetically",
			recorded: []string{"zeta", "embedder", "alpha", "serve", "chunker"},
			want:     []string{"serve", "chunker", "embedder", "alpha", "zeta"},
		},
		{
			name:     "only unknown names",
			recorded: []string{"reranker", "indexer"},
			want:     []string{"indexer", "reranker"},
		},
		{
			name: "nothing recorded",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			children := map[string]ChildState{}
			for _, name := range tc.recorded {
				children[name] = ChildState{}
			}
			if got := recordedStopOrder(children); strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Errorf("stop order %v; want %v", got, tc.want)
			}
		})
	}
}
