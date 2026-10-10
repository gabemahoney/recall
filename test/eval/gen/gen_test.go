// Tests for the eval corpus generator against the committed corpus:
// byte-identical regeneration, structural shape invariants, and that
// the legacy storylines alone regenerate to the committed corpus minus
// the #zine channel (b.55k append-only storyline contract).
package gen

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
	_ "github.com/gabemahoney/recall/testkit/proctmp" // a private, reaped TMPDIR for this test binary (b.hwb)
)

const (
	manifestPath = "../corpus/manifest.yaml"
	srcDir       = "../corpus/src"
	corpusPath   = "../corpus/corpus.jsonl"
	indexPath    = "../corpus/index.json"

	// appendedChannelKey is the manifest key of the channel whose
	// storyline was appended after the legacy corpus (b.55k).
	appendedChannelKey = "zine"
)

// TestGeneratorMatchesCommittedCorpus regenerates from the storyline
// sources and asserts byte-identity with the committed corpus.jsonl —
// the determinism property the hand-labeled ts values depend on.
func TestGeneratorMatchesCommittedCorpus(t *testing.T) {
	recs, idx, err := Generate(manifestPath, srcDir)
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := WriteOutputs(recs, idx, dir+"/corpus.jsonl", dir+"/index.json"); err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(corpusPath)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(dir + "/corpus.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(got) {
		t.Fatal("committed corpus.jsonl is stale: re-run `go run ./test/eval/cmd/gencorpus` and re-check query labels")
	}
	wantIdx, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	gotIdx, err := os.ReadFile(dir + "/index.json")
	if err != nil {
		t.Fatal(err)
	}
	if string(wantIdx) != string(gotIdx) {
		t.Fatal("committed index.json is stale: re-run `go run ./test/eval/cmd/gencorpus`")
	}
}

// TestCorpusShape pins the structural invariants: message-count
// bounds, unique ts, chronological order, resolvable threads with
// parents strictly earlier, all channels/users known, time range.
func TestCorpusShape(t *testing.T) {
	m, err := corpusfmt.LoadManifest(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := corpusfmt.ReadCorpus(corpusPath)
	if err != nil {
		t.Fatal(err)
	}

	channels := map[string]corpusfmt.Channel{}
	for _, c := range m.Channels {
		channels[c.ID] = c
	}
	users := map[string]bool{}
	for _, u := range m.Users {
		users[u.ID] = true
	}

	seen := map[string]struct{}{}
	tsInChannel := map[string]map[string]float64{}
	ingestable, dm, threaded := 0, 0, 0
	prev := -1.0
	for _, r := range recs {
		if _, dup := seen[r.Ts]; dup {
			t.Fatalf("duplicate ts %s", r.Ts)
		}
		seen[r.Ts] = struct{}{}

		ch, ok := channels[r.ChannelID]
		if !ok {
			t.Fatalf("record %s: unknown channel %s", r.Ts, r.ChannelID)
		}
		if ch.Kind != r.ChannelKind || ch.Name != r.ChannelName {
			t.Fatalf("record %s: channel fields disagree with manifest", r.Ts)
		}
		switch {
		case r.BotID != "":
			if r.UserID != "" || r.Subtype != "bot_message" {
				t.Fatalf("record %s: bot record must have empty user_id and subtype bot_message", r.Ts)
			}
		case !users[r.UserID]:
			t.Fatalf("record %s: unknown user %s", r.Ts, r.UserID)
		}

		v, err := strconv.ParseFloat(r.Ts, 64)
		if err != nil {
			t.Fatalf("record %s: bad ts", r.Ts)
		}
		if v < prev {
			t.Fatalf("corpus not sorted at ts %s", r.Ts)
		}
		prev = v
		if sec := int64(v); sec < m.TimeRange.Start.Unix() || sec > m.TimeRange.End.Unix() {
			t.Fatalf("record %s outside manifest time range", r.Ts)
		}

		if tsInChannel[r.ChannelID] == nil {
			tsInChannel[r.ChannelID] = map[string]float64{}
		}
		tsInChannel[r.ChannelID][r.Ts] = v

		if !strings.Contains(r.Permalink, r.ChannelID) {
			t.Fatalf("record %s: permalink does not carry channel ID", r.Ts)
		}
		if r.ChannelKind == "im" || r.ChannelKind == "mpim" {
			dm++
		} else {
			ingestable++
		}
		if r.ThreadTs != "" {
			threaded++
		}
	}

	for _, r := range recs {
		if r.ThreadTs == "" {
			continue
		}
		parent, ok := tsInChannel[r.ChannelID][r.ThreadTs]
		if !ok {
			t.Fatalf("record %s: thread_ts %s not in channel %s", r.Ts, r.ThreadTs, r.ChannelID)
		}
		self := tsInChannel[r.ChannelID][r.Ts]
		if parent >= self {
			t.Fatalf("record %s: thread parent %s is not earlier", r.Ts, r.ThreadTs)
		}
	}

	if ingestable < MinMessages || ingestable > MaxMessages {
		t.Fatalf("ingestable messages = %d, want %d..%d", ingestable, MinMessages, MaxMessages)
	}
	if dm == 0 {
		t.Fatal("corpus must include DM records (the negative fixture)")
	}
	if threaded < 100 {
		t.Fatalf("threaded replies = %d, want a substantially threaded corpus", threaded)
	}
	t.Logf("corpus: %d ingestable, %d dm, %d threaded", ingestable, dm, threaded)
}

// TestLegacyStorylinesRegenerateToCorpusMinusZine regenerates from
// only the legacy storyline files (every source not declaring the
// #zine channel) and asserts the output equals the committed corpus
// with #zine records removed (same order, all fields) and the
// committed index without its #zine refs. This is the "corpus minus
// #zine equals the pre-b.3pi corpus" premise of the legacy
// non-perturbation test: it fails if the #zine source sorted before
// any legacy file (shifting the global ts sequence) or if any legacy
// record or ts moved.
func TestLegacyStorylinesRegenerateToCorpusMinusZine(t *testing.T) {
	assertLegacyRegenerates(t, manifestPath, srcDir, corpusPath, indexPath)
}

func assertLegacyRegenerates(t *testing.T, manifest, src, corpus, index string) {
	t.Helper()
	m, err := corpusfmt.LoadManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	zine, ok := m.ChannelByKey(appendedChannelKey)
	if !ok || zine.Key != appendedChannelKey {
		t.Fatalf("manifest has no channel with key %q", appendedChannelKey)
	}

	// Copy every storyline file except the one(s) declaring #zine.
	legacyDir := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	var zineFiles, legacyFiles int
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var sf SourceFile
		if err := yaml.Unmarshal(raw, &sf); err != nil {
			t.Fatalf("decode %s: %v", e.Name(), err)
		}
		if ch, ok := m.ChannelByKey(sf.Channel); ok && ch.Key == appendedChannelKey {
			zineFiles++
			continue
		}
		legacyFiles++
		if err := os.WriteFile(filepath.Join(legacyDir, e.Name()), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if zineFiles != 1 || legacyFiles == 0 {
		t.Fatalf("storyline files: %d declaring #%s (want 1), %d legacy (want >0)", zineFiles, zine.Name, legacyFiles)
	}

	gotRecs, gotIdx, err := Generate(manifest, legacyDir)
	if err != nil {
		t.Fatal(err)
	}

	committed, err := corpusfmt.ReadCorpus(corpus)
	if err != nil {
		t.Fatal(err)
	}
	var wantRecs []corpusfmt.Record
	for _, r := range committed {
		if r.ChannelID != zine.ID {
			wantRecs = append(wantRecs, r)
		}
	}
	if len(wantRecs) == len(committed) {
		t.Fatalf("committed corpus has no #%s (%s) records", zine.Name, zine.ID)
	}
	if len(gotRecs) != len(wantRecs) {
		t.Fatalf("legacy-only regeneration: %d records, committed corpus minus #%s: %d", len(gotRecs), zine.Name, len(wantRecs))
	}
	for i := range wantRecs {
		if gotRecs[i] != wantRecs[i] {
			t.Fatalf("record %d differs from committed corpus minus #%s:\n got  %+v\n want %+v", i, zine.Name, gotRecs[i], wantRecs[i])
		}
	}

	committedIdx, err := corpusfmt.ReadIndex(index)
	if err != nil {
		t.Fatal(err)
	}
	wantIdx := corpusfmt.Index{}
	for ref, ts := range committedIdx {
		if !strings.HasPrefix(ref, zine.Name+"/") {
			wantIdx[ref] = ts
		}
	}
	if len(wantIdx) == len(committedIdx) {
		t.Fatalf("committed index has no %s/ refs", zine.Name)
	}
	if len(gotIdx) != len(wantIdx) {
		t.Errorf("legacy-only index: %d refs, committed index minus %s/: %d", len(gotIdx), zine.Name, len(wantIdx))
	}
	for ref, want := range wantIdx {
		if got, ok := gotIdx[ref]; !ok || got != want {
			t.Errorf("index ref %s: legacy-only regeneration %q, committed %q", ref, got, want)
		}
	}
	for ref := range gotIdx {
		if _, ok := wantIdx[ref]; !ok {
			t.Errorf("index ref %s: produced by legacy-only regeneration but absent from committed index", ref)
		}
	}
}
