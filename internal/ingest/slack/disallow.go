package slack

// Operator disallow-list component.
//
// # Why this exists
//
// SR-2.4 makes the operator disallow list the ONLY channel-selection
// mechanism recall exposes. There is no allow-list, no per-scope
// include/exclude rule set, no config-driven filter DSL. An operator
// either lets recall see a channel or names it in this file. Both
// ingest boundaries — the backfill (later task in this epic) and the
// E13 Socket Mode tail — consult the same component so a single edit
// governs every path the data can take into the store.
//
// # File convention
//
// Path is deployment-chosen (state directory). Format is deliberately
// the simplest thing a human editing a text file over SSH can produce
// without ceremony:
//
//   - One channel ID per line (raw Slack channel ID, e.g. C0123ABCD).
//   - Blank lines are ignored.
//   - '#' begins a comment; anything from '#' to end-of-line is
//     stripped. A line that is entirely a comment is ignored.
//   - Leading and trailing whitespace on each ID is trimmed.
//   - Duplicates are harmless — the underlying set deduplicates.
//
// A missing file is NOT an error: it yields an empty list, which admits
// every channel. This is the correct default for a fresh deployment
// where the operator has not yet chosen to exclude anything. Making
// absence an error would force every deployment to ship an empty
// placeholder file, which is precisely the kind of ceremony the "text
// file over SSH" convention exists to avoid.
//
// # Consultation model
//
// The disallow list is consulted at each ingest BOUNDARY — the outer
// event the transport reacts to (a backfill run start, a tail message
// arrival). A boundary consultation re-reads the file so that an
// operator edit takes effect on the NEXT boundary without a restart.
// This deliberately trades a syscall per boundary for zero-ops
// hot-reload; the file is small and the boundary rate is modest.
//
// The component exposes two shapes for that:
//
//   - DisallowSource.Snapshot(): callers that want a stable view for the
//     duration of a boundary (e.g. backfill iterating a channel list)
//     load one Set at the boundary and check Contains cheaply. Set is
//     immutable after Load, so its Contains is safe for unbounded
//     concurrent reads with no lock.
//   - DisallowSource.DisallowFunc(): returns a slack.DisallowFunc that
//     re-reads the file on every call. Suited to boundaries whose
//     "consultation" IS the per-item check (e.g. the E13 tail, where
//     each inbound message is its own boundary). Concurrent calls are
//     safe: each call performs its own read and builds its own
//     transient set; nothing is shared across goroutines.
//
// Both shapes satisfy the ingester's DisallowFunc seam (via
// Set.DisallowFunc or DisallowSource.DisallowFunc) without adapter code,
// which is what "consumable unchanged by the E13 tail" means in
// practice.
//
// # What this file deliberately does NOT do
//
//   - No allow-list. Adding one would give two mechanisms with
//     conflicting semantics; SR-2.4 rejects that on purpose.
//   - No retroactive prune. Adding a channel here after ingest has
//     already stored items does not remove those items. Removal is the
//     job of the future `forget` command, which is a separate ticket
//     and a separate operator gesture.
//   - No caching or fsnotify watcher. The re-read-per-boundary policy
//     is the entire freshness story; a cache would need an
//     invalidation strategy that adds complexity without benefit at
//     the boundary rates recall runs at.
//   - No file writes. The list is an operator artifact, not runtime
//     state. Recall never edits it.

import (
	"bufio"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// Set is an immutable, in-memory snapshot of the disallowed channel
// IDs at a moment in time. Once Load returns, the Set is read-only;
// its Contains method is safe for unbounded concurrent use without
// external synchronization. This is what lets a boundary hand the same
// Set to many worker goroutines with confidence.
type Set struct {
	ids map[string]struct{}
}

// Contains reports whether channelID is on the disallow list. Empty
// channelID is never on the list (an empty ID cannot identify a Slack
// channel; treating it as disallowed would be a silent bug amplifier).
func (s *Set) Contains(channelID string) bool {
	if s == nil || channelID == "" {
		return false
	}
	_, ok := s.ids[channelID]
	return ok
}

// Len returns the number of distinct channel IDs on the list. Useful
// for operator-facing logging ("loaded N disallowed channels") without
// exposing the underlying map.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	return len(s.ids)
}

// DisallowFunc returns a slack.DisallowFunc backed by this immutable
// snapshot. The closure holds a reference to the Set; if the operator
// edits the file after this call, the closure keeps answering with
// the snapshot it was built from. That is the correct semantics for a
// boundary that has already begun: mid-boundary rule changes would be
// worse than a stale answer per boundary.
func (s *Set) DisallowFunc() DisallowFunc {
	return func(channelID string) bool { return s.Contains(channelID) }
}

// Load reads and parses a disallow-list file at path.
//
// Semantics:
//
//   - A missing file (os.IsNotExist) returns an empty Set and nil
//     error. This is the "operator has not yet chosen to exclude
//     anything" default and MUST NOT be surfaced as a failure.
//   - Any other read error (permission denied, IO error) is returned.
//     A file the operator meant to be honoured but cannot be read is a
//     real misconfiguration; silently admitting all channels in that
//     case would be a data-leak footgun.
//   - Parse errors are impossible by construction: the grammar is
//     "strip comment, trim, keep non-empty". No line can be malformed.
//
// An empty path is treated as "no file configured" and returns an
// empty Set with nil error. This lets a deployment that has not wired
// a state directory yet run without touching the disallow logic.
func Load(path string) (*Set, error) {
	if path == "" {
		return emptySet(), nil
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return emptySet(), nil
		}
		return nil, fmt.Errorf("slack: read disallow list %q: %w", path, err)
	}
	defer f.Close()

	ids := make(map[string]struct{})
	sc := bufio.NewScanner(f)
	// A channel ID is short; the default 64 KiB scanner buffer is
	// plenty. A pathologically long line is a corrupt file, not a
	// legitimate input; letting the scanner error out is fine.
	for sc.Scan() {
		id := stripLine(sc.Text())
		if id == "" {
			continue
		}
		ids[id] = struct{}{}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("slack: scan disallow list %q: %w", path, err)
	}
	return &Set{ids: ids}, nil
}

// stripLine applies the comment/whitespace rules to a raw line and
// returns the channel ID it contains, or "" if the line contributes
// nothing (blank, comment-only, or whitespace-only).
func stripLine(line string) string {
	if i := strings.IndexByte(line, '#'); i >= 0 {
		line = line[:i]
	}
	return strings.TrimSpace(line)
}

// emptySet returns a fresh empty Set. Callers get a non-nil *Set even
// in the missing-file case so Contains and Len are safe without a nil
// check at every use site.
func emptySet() *Set {
	return &Set{ids: map[string]struct{}{}}
}

// DisallowSource binds a disallow-list file path so callers can
// consult it repeatedly across ingest boundaries. It carries no cached
// state: every Snapshot / DisallowFunc call re-reads the file from
// disk. That is the entire mechanism by which an operator edit "takes
// effect on the next run without a restart" — there is no watcher, no
// invalidation, just a fresh read at each boundary.
//
// DisallowSource is safe for concurrent use because it holds only its
// immutable Path. All state produced by its methods is either an
// immutable Set or a stateless closure over Path.
//
// (The name is DisallowSource rather than Source to avoid colliding
// with the Source constant in mapping.go — Slack's canonical source
// identifier string. Two different concepts, two different names.)
type DisallowSource struct {
	// Path is the on-disk location of the disallow-list file. An empty
	// Path means "no file configured"; Snapshot returns an empty Set
	// and DisallowFunc returns a closure that admits everything.
	Path string
}

// Snapshot re-reads Path and returns an immutable Set. A boundary that
// checks many channels should call Snapshot once at boundary start and
// use the returned Set for the remainder of the boundary; that gives a
// stable view (an edit mid-boundary cannot cause a channel to flip
// state under the boundary's feet) at the cost of one syscall per
// boundary.
func (s DisallowSource) Snapshot() (*Set, error) {
	return Load(s.Path)
}

// DisallowFunc returns a slack.DisallowFunc that re-reads Path on
// every call. Suited to boundaries whose consultation IS the per-item
// check — the E13 Socket Mode tail, where each inbound message is its
// own boundary and there is no natural "load once" moment.
//
// If a read fails at call time the function conservatively returns
// false (admit the channel). A truly unreadable disallow file is an
// operator problem that should be surfaced by the transport's own
// health monitoring; blocking every channel silently on read failure
// would create an outage the operator cannot diagnose from the ingest
// logs. Callers that want strict handling should use Snapshot at a
// boundary of their own choosing and inspect the error.
func (s DisallowSource) DisallowFunc() DisallowFunc {
	path := s.Path
	return func(channelID string) bool {
		set, err := Load(path)
		if err != nil {
			return false
		}
		return set.Contains(channelID)
	}
}
