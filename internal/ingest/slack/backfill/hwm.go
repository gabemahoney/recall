package backfill

// Per-channel high-water marks.
//
// # What a mark represents
//
// A mark is the largest Slack message ts (as a time.Time) that has been
// FULLY parsed AND enqueued into the sink for one channel. The next run
// treats the mark as a STRICTLY-GREATER lower bound: a re-run with an
// existing mark never re-emits history the prior run already ingested.
//
// # Advance discipline
//
// Marks advance ONLY through Set, and coordinator.go calls Set exactly
// once per channel — AFTER WalkExport returns nil. Two consequences:
//
//   - A crash mid-channel leaves the prior mark. On the next run the
//     coordinator re-fetches the channel from the last good mark and
//     re-walks; the tolerant parser's HWM guard drops the messages the
//     prior run already emitted before the crash (they satisfy
//     ts <= mark), so the crash produces at most one channel of
//     redundant read work, never duplicate emissions.
//   - Set persists atomically before it returns. If the process dies
//     between "sink accepted the last message" and "mark file rewritten",
//     the next run treats the channel as un-advanced. The trade-off is
//     "at least once" over "exactly once" — the sink's edit/delete
//     enqueue-as-ack policy (SR-1.7) handles the duplicate cleanly.
//
// # Persistence shape
//
// One JSON file per state directory (Marks.path). Entire file is
// rewritten on every Set via write-temp-then-rename so a mid-write crash
// leaves either the prior file or the new one, never a half-written mix.
// A single-file design is fine at Slack scale: channels number in the
// hundreds at most, and the file is bytes-per-channel; the atomic
// rewrite still costs a millisecond.
//
// The file uses map[channelID]string where the value is an
// RFC3339Nano timestamp (e.g. "2024-01-01T00:00:00.003300Z"). An earlier
// revision persisted seconds-since-epoch as a float64: at Slack ts
// magnitudes (~1.7e9 seconds) float64 has ~1us of quantisation slop, so
// a mark like 1726561234.003300 reloaded as 1726561234.003299931 — the
// re-run's ts==mark boundary check then included the previously-emitted
// message and re-emitted it after every restart, which is a duplicate,
// not the at-most-one carve-out the crash-window story permits. The
// string encoding is lossless for Go's time.Time and is still trivially
// operator-inspectable with `jq`; it just costs a Format/Parse per Set
// and per Load, which is negligible at boundary rate.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// HWMFileName is the on-disk name of the marks file inside the staging
// root. Kept as a constant so tests and operator docs share one name.
const HWMFileName = "hwm.json"

// Marks is the in-memory view of per-channel high-water marks plus the
// disk persistence machinery. Zero value is not usable; construct via
// LoadMarks.
//
// Marks is safe for concurrent Get/Set from the coordinator's channel
// loop (which is sequential today, but the seam should not force that
// choice on a future concurrent redesign).
type Marks struct {
	mu    sync.Mutex
	path  string
	byCh  map[string]time.Time
}

// LoadMarks reads (or creates) the marks file at
// <stagingRoot>/hwm.json. A missing file is not an error: the first
// backfill run on a fresh state directory starts with an empty map,
// which is exactly the cold-start behaviour cmd/recall depends on.
//
// stagingRoot is typically ExecRunner.StagingRoot() — the same
// directory the per-channel export trees live under. Keeping the mark
// file next to the exports keeps every backfill artifact in one place
// operators can `ls -la` and understand.
func LoadMarks(stagingRoot string) (*Marks, error) {
	if strings.TrimSpace(stagingRoot) == "" {
		return nil, errors.New("backfill.LoadMarks: stagingRoot is required")
	}
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		return nil, fmt.Errorf("backfill.LoadMarks: create staging root: %w", err)
	}
	path := filepath.Join(stagingRoot, HWMFileName)
	m := &Marks{path: path, byCh: map[string]time.Time{}}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return m, nil
		}
		return nil, fmt.Errorf("backfill.LoadMarks: read %q: %w", path, err)
	}
	if len(data) == 0 {
		return m, nil
	}
	raw := map[string]string{}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("backfill.LoadMarks: parse %q: %w", path, err)
	}
	for ch, s := range raw {
		if ch == "" || s == "" {
			continue
		}
		ts, perr := time.Parse(time.RFC3339Nano, s)
		if perr != nil {
			// A malformed entry from an out-of-band edit is skipped
			// rather than fatally failing Load: the coordinator will
			// treat that channel as un-marked and re-walk from zero,
			// which is at worst a redundant read (the parser's HWM
			// guard picks up on nothing). Silent skip is safer than
			// refusing to serve every channel because one line is bad.
			continue
		}
		m.byCh[ch] = ts.UTC()
	}
	return m, nil
}

// Get returns the mark for channelID, or the zero time when the channel
// has no mark yet. Zero-time is the "cold-start for this channel" sentinel
// the walker recognises (see shouldSkipByHWM in parser.go).
func (m *Marks) Get(channelID string) time.Time {
	if m == nil || channelID == "" {
		return time.Time{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.byCh[channelID]
}

// Set records a new mark for channelID and rewrites the on-disk file
// atomically. Callers pass the LARGEST emitted ts from a completed
// WalkExport; a zero ts leaves the mark untouched (no messages emitted
// on this run means no new information to persist).
//
// A ts that would move the mark BACKWARDS is rejected: the coordinator
// should not call Set with a smaller value, and doing so would silently
// re-open history for re-emission. Returning an error here surfaces the
// invariant violation instead.
func (m *Marks) Set(channelID string, ts time.Time) error {
	if m == nil {
		return errors.New("backfill.Marks.Set: nil marks")
	}
	if channelID == "" {
		return errors.New("backfill.Marks.Set: channelID is required")
	}
	if ts.IsZero() {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	prior, has := m.byCh[channelID]
	if has && ts.Before(prior) {
		return fmt.Errorf("backfill.Marks.Set: %s: new mark %s precedes prior %s",
			channelID, ts.Format(time.RFC3339Nano), prior.Format(time.RFC3339Nano))
	}
	m.byCh[channelID] = ts
	return m.persistLocked()
}

// Clear removes the mark for channelID and rewrites the on-disk file
// atomically. Used by the `recall ingest slack forget <channel-id>`
// driver so that a subsequent re-add of the channel re-ingests from
// origin rather than skipping history the operator has just pruned.
// The PM decision (verbatim) is that HWM clear is part of the forget
// cascade so re-add re-ingests.
//
// A channelID with no existing mark is not an error: the on-disk file
// is still rewritten (a no-op rewrite) so the atomicity guarantee is
// symmetric with Set — the caller always sees the write-through
// persist before Clear returns.
func (m *Marks) Clear(channelID string) error {
	if m == nil {
		return errors.New("backfill.Marks.Clear: nil marks")
	}
	if channelID == "" {
		return errors.New("backfill.Marks.Clear: channelID is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.byCh, channelID)
	return m.persistLocked()
}

// Snapshot returns a copy of the current mark map. Handy for operator
// tooling and tests that want to assert against every channel at once
// without holding the Marks mutex.
func (m *Marks) Snapshot() map[string]time.Time {
	if m == nil {
		return map[string]time.Time{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]time.Time, len(m.byCh))
	for k, v := range m.byCh {
		out[k] = v
	}
	return out
}

// Path exposes the on-disk file the marks live in. Used by cmd/recall's
// operator-facing warnings and by tests inspecting the persisted state.
func (m *Marks) Path() string {
	if m == nil {
		return ""
	}
	return m.path
}

// persistLocked writes the current map to disk atomically. Called with
// m.mu held. Uses write-temp-then-rename so a crash mid-write cannot
// leave a partial file: os.Rename is atomic within a filesystem, and
// the temp file is in the same directory to keep it there.
func (m *Marks) persistLocked() error {
	// Sort keys for stable file contents so a diff between successive
	// snapshots stays readable in an operator's git-style tooling.
	// json.Marshal on a map already emits keys in sorted order, but we
	// build the intermediate through an explicit sort so a future
	// format tweak (comments, section headers) has one obvious place
	// to attach.
	keys := make([]string, 0, len(m.byCh))
	for k := range m.byCh {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ordered := make(map[string]string, len(m.byCh))
	for _, k := range keys {
		ordered[k] = m.byCh[k].UTC().Format(time.RFC3339Nano)
	}
	data, err := json.MarshalIndent(ordered, "", "  ")
	if err != nil {
		return fmt.Errorf("backfill.Marks.persist: marshal: %w", err)
	}
	dir := filepath.Dir(m.path)
	tmp, err := os.CreateTemp(dir, HWMFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("backfill.Marks.persist: create temp: %w", err)
	}
	tmpPath := tmp.Name()
	_, writeErr := tmp.Write(data)
	syncErr := tmp.Sync()
	closeErr := tmp.Close()
	if writeErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("backfill.Marks.persist: write: %w", writeErr)
	}
	if syncErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("backfill.Marks.persist: sync: %w", syncErr)
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("backfill.Marks.persist: close: %w", closeErr)
	}
	if err := os.Rename(tmpPath, m.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("backfill.Marks.persist: rename: %w", err)
	}
	return nil
}

