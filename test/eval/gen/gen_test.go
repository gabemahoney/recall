package gen

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/test/eval/corpusfmt"
)

const (
	manifestPath = "../corpus/manifest.yaml"
	srcDir       = "../corpus/src"
	corpusPath   = "../corpus/corpus.jsonl"
	indexPath    = "../corpus/index.json"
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
