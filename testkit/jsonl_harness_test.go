package testkit

// Tests: the JSONL connector fixture family and harness
// (jsonl_fixtures.go, jsonl_records.go, jsonl_harness.go): the two-way
// drift check between the embedded fixtures and their constant specs,
// the deny-set registration of the fixture literals, and the
// Options.JSONL / Handle.JSONL harness itself: in-process loading,
// appends between cycles, the injectable clock and queue draining.
//
// In package testkit (not testkit_test) for the same reason as
// corpus_test.go: the drift check is driven through the unexported
// verifyJSONLFixtures seam over a synthetic fs.FS, so drift paths are
// testable without corrupting the embedded fixtures, and testkit
// self-tests are the one place fixture literals may appear.
//
// Not here: what the connector reports for a given input
// (internal/ingest/jsonl) and the stored outcomes of fixture cycles
// (test/acceptance/jsonl_connector_test.go).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
)

// jsonlEmbeddedMapFS copies the embedded JSONL fixtures into a MapFS a
// test may mutate.
func jsonlEmbeddedMapFS(t *testing.T) fstest.MapFS {
	t.Helper()
	sub, err := fs.Sub(jsonlFixtureFS, jsonlDir)
	if err != nil {
		t.Fatalf("fs.Sub: %v", err)
	}
	out := fstest.MapFS{}
	entries, err := fs.ReadDir(sub, ".")
	if err != nil {
		t.Fatalf("read embedded JSONL fixtures: %v", err)
	}
	for _, e := range entries {
		data, err := fs.ReadFile(sub, e.Name())
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		out[e.Name()] = &fstest.MapFile{Data: data}
	}
	if len(out) != len(JSONLFixtureSpecs) {
		t.Fatalf("embedded fixtures = %d files, want one per spec (%d)", len(out), len(JSONLFixtureSpecs))
	}
	return out
}

// cloneJSONLSpecs deep-copies specs so a case can mutate one.
func cloneJSONLSpecs(specs []JSONLFixtureSpec) []JSONLFixtureSpec {
	out := make([]JSONLFixtureSpec, len(specs))
	for i, s := range specs {
		s.Records = append([]JSONLRecord(nil), s.Records...)
		out[i] = s
	}
	return out
}

// wantDrift fails unless err is a drift error naming every offender.
func wantDrift(t *testing.T, what string, err error, offenders ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: verifyJSONLFixtures = nil, want a drift error", what)
		return
	}
	for _, o := range offenders {
		if !strings.Contains(err.Error(), o) {
			t.Errorf("%s: drift error %q does not name %q", what, err, o)
		}
	}
}

// TestVerifyJSONLFixtures_DriftBothDirections is the SR-18.4 two-way
// drift check, modelled on TestVerifyChannels_DriftBothDirections:
// a fixture constant with no file and a file with no constant both
// fail, and so does removing any single constant record from any spec
// or any single line from any fixture file. Each failure names the
// fixture (and, for a line, its number). Files other than *.jsonl are
// ignored.
func TestVerifyJSONLFixtures_DriftBothDirections(t *testing.T) {
	base := jsonlEmbeddedMapFS(t)
	if err := verifyJSONLFixtures(base, JSONLFixtureSpecs); err != nil {
		t.Fatalf("embedded fixtures: verifyJSONLFixtures = %v, want nil", err)
	}
	withReadme := fstest.MapFS{"README.md": &fstest.MapFile{Data: []byte("not a fixture\n")}}
	for k, v := range base {
		withReadme[k] = v
	}
	if err := verifyJSONLFixtures(withReadme, JSONLFixtureSpecs); err != nil {
		t.Errorf("a README beside the fixtures: verifyJSONLFixtures = %v, want it ignored", err)
	}

	// Set level: a constant with no file, a file with no constant.
	for _, s := range JSONLFixtureSpecs {
		noFile := fstest.MapFS{}
		for k, v := range base {
			if k != string(s.Name) {
				noFile[k] = v
			}
		}
		wantDrift(t, "file removed for "+string(s.Name), verifyJSONLFixtures(noFile, JSONLFixtureSpecs), string(s.Name))

		var noSpec []JSONLFixtureSpec
		for _, o := range JSONLFixtureSpecs {
			if o.Name != s.Name {
				noSpec = append(noSpec, o)
			}
		}
		wantDrift(t, "constant removed for "+string(s.Name), verifyJSONLFixtures(base, noSpec), string(s.Name))
	}
	const orphan = "orphan.jsonl"
	extra := fstest.MapFS{orphan: &fstest.MapFile{Data: RenderJSONLFile(jsonlPosterBotOne)}}
	for k, v := range base {
		extra[k] = v
	}
	wantDrift(t, "orphan fixture file", verifyJSONLFixtures(extra, JSONLFixtureSpecs), orphan)

	// Record level: every constant record and every file line matters.
	for si, s := range JSONLFixtureSpecs {
		for ri := range s.Records {
			specs := cloneJSONLSpecs(JSONLFixtureSpecs)
			specs[si].Records = append(specs[si].Records[:ri:ri], specs[si].Records[ri+1:]...)
			wantDrift(t, fmt.Sprintf("%s: constant record %d removed", s.Name, ri), verifyJSONLFixtures(base, specs), string(s.Name), "line ")
		}
		lines := strings.SplitAfter(string(base[string(s.Name)].Data), "\n")
		if lines[len(lines)-1] == "" {
			lines = lines[:len(lines)-1]
		}
		for li := range lines {
			fsys := fstest.MapFS{}
			for k, v := range base {
				fsys[k] = v
			}
			cut := strings.Join(lines[:li], "") + strings.Join(lines[li+1:], "")
			fsys[string(s.Name)] = &fstest.MapFile{Data: []byte(cut)}
			wantDrift(t, fmt.Sprintf("%s: line %d removed", s.Name, li+1), verifyJSONLFixtures(fsys, JSONLFixtureSpecs), string(s.Name), "line ")
		}
	}

	// Field level: a constant that changes value no longer matches its
	// fixture line.
	specs := cloneJSONLSpecs(JSONLFixtureSpecs)
	specs[0].Records[0].Name = JSONLBotOneRenamed
	wantDrift(t, "a changed constant", verifyJSONLFixtures(base, specs), string(specs[0].Name), "line 2")
}

// TestVerifyJSONLFixtures_DeclaredFailureIsProvedAgainstTheParser:
// a failure fixture's constants must name the line and reason the
// parser reports, and a valid fixture must declare none.
func TestVerifyJSONLFixtures_DeclaredFailureIsProvedAgainstTheParser(t *testing.T) {
	base := jsonlEmbeddedMapFS(t)
	idx := func(name JSONLFixtureName) int {
		for i, s := range JSONLFixtureSpecs {
			if s.Name == name {
				return i
			}
		}
		t.Fatalf("no spec %s", name)
		return -1
	}
	cases := []struct {
		name   string
		mutate func(*JSONLFixtureSpec)
		target JSONLFixtureName
	}{
		{"failure line off by one", func(s *JSONLFixtureSpec) { s.FailLine++ }, JSONLFixtureMalformedLine},
		{"wrong failure reason", func(s *JSONLFixtureSpec) { s.FailReason = jsonl.ReasonUnknownKind }, JSONLFixtureMalformedLine},
		{"failure fixture declares none", func(s *JSONLFixtureSpec) { s.FailLine, s.FailReason = 0, "" }, JSONLFixtureColonMessage},
		{"valid fixture declares one", func(s *JSONLFixtureSpec) { s.FailLine, s.FailReason = 2, jsonl.ReasonUnknownField }, JSONLFixtureMain},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			specs := cloneJSONLSpecs(JSONLFixtureSpecs)
			c.mutate(&specs[idx(c.target)])
			wantDrift(t, c.name, verifyJSONLFixtures(base, specs), string(c.target))
		})
	}
}

// TestBuildDenySet_CoversEveryJSONLLiteral: the SR-10.1 deny-set holds
// every entry of the JSONL literal slices, and every distinctive value
// the JSONL fixtures and append scripts carry (IDs, names, texts) is
// caught by some deny-set entry, so a test file outside testkit that
// hand-types one fails the lint.
func TestBuildDenySet_CoversEveryJSONLLiteral(t *testing.T) {
	deny := buildDenySet(t)
	set := make(map[string]bool, len(deny))
	for _, d := range deny {
		set[d] = true
	}
	for _, slice := range [][]string{AllJSONLIDLiterals, AllJSONLTextLiterals} {
		for _, s := range slice {
			if !set[s] {
				t.Errorf("deny-set lacks JSONL literal %q", s)
			}
		}
	}

	caught := func(v string) bool {
		for _, d := range deny {
			if strings.Contains(v, d) {
				return true
			}
		}
		return false
	}
	var recs []JSONLRecord
	for _, s := range JSONLFixtureSpecs {
		recs = append(recs, s.Records...)
	}
	for _, s := range AllJSONLScripts {
		recs = append(recs, s.Records...)
	}
	for _, r := range recs {
		values := []string{r.ID, r.Conversation, r.Author, r.ThreadRoot, r.Name, r.AuthorName, r.Text}
		values = append(values, r.Members...)
		values = append(values, r.Mentions...)
		for _, v := range values {
			if v != "" && !caught(v) {
				t.Errorf("JSONL fixture value %q (record kind %q) is not caught by the deny-set", v, r.Kind)
			}
		}
	}
}

// TestLoadJSONL_RunsCyclesInProcess: Options.JSONL loads the selected
// fixture into a test-owned copy and runs the requested number of
// cycles in-process (the runner and core sink, no serve), recording
// each report; Handle.Items holds the instance's items.
func TestLoadJSONL_RunsCyclesInProcess(t *testing.T) {
	h := Load(t, Options{JSONL: &JSONLOptions{Cycles: 2}})
	j := h.JSONL
	if j == nil {
		t.Fatal("Handle.JSONL = nil with Options.JSONL set")
	}
	if j.InstanceName != JSONLInstance || j.Instance().Name() != JSONLInstance {
		t.Errorf("instance = %q / %q, want %q", j.InstanceName, j.Instance().Name(), JSONLInstance)
	}
	if len(j.Reports) != 2 {
		t.Fatalf("reports = %d, want 2 (Cycles: 2)", len(j.Reports))
	}
	for i, rep := range j.Reports {
		if rep.InstanceError != nil || rep.Aborted || rep.State != core.ConnectorStateOK {
			t.Errorf("cycle %d: error=%v aborted=%v state=%q, want a clean ok cycle", i+1, rep.InstanceError, rep.Aborted, rep.State)
		}
	}
	if got := j.Reports[0].Messages[core.MessageCreated]; got != len(JSONLExpectedItems) {
		t.Errorf("cycle 1 created %d items, want %d", got, len(JSONLExpectedItems))
	}
	if got := j.Reports[1].Messages[core.MessageCreated]; got != 0 {
		t.Errorf("cycle 2 created %d items, want 0 (nothing appended)", got)
	}

	data, err := os.ReadFile(j.Path)
	if err != nil {
		t.Fatalf("read the fixture copy: %v", err)
	}
	if !bytes.Equal(data, JSONLFixtureBytes(t, JSONLFixtureMain)) {
		t.Errorf("fixture copy at %s differs from the main fixture", j.Path)
	}
	if len(h.Items) != len(JSONLExpectedItems) {
		t.Errorf("Handle.Items = %d, want %d", len(h.Items), len(JSONLExpectedItems))
	}
	for _, e := range JSONLExpectedItems {
		if _, ok := h.Items[JSONLExternalID(e.Conversation, e.ID)]; !ok {
			t.Errorf("Handle.Items lacks %s", JSONLExternalID(e.Conversation, e.ID))
		}
	}

	other := Load(t, Options{JSONL: &JSONLOptions{Fixture: JSONLFixtureShrinkBefore}})
	if got, err := os.ReadFile(other.JSONL.Path); err != nil || !bytes.Equal(got, JSONLFixtureBytes(t, JSONLFixtureShrinkBefore)) {
		t.Errorf("Fixture option: copy = %v bytes (err %v), want the shrink-before fixture", len(got), err)
	}
	if other.JSONL.Path == j.Path || other.StateDir == h.StateDir {
		t.Errorf("two loads share a path: source %s / %s, state %s / %s", other.JSONL.Path, j.Path, other.StateDir, h.StateDir)
	}

	none := Load(t, Options{JSONL: &JSONLOptions{NoFile: true}})
	if _, err := os.Stat(none.JSONL.Path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("NoFile: stat source = %v, want no file", err)
	}
	if len(none.JSONL.Reports) != 1 || none.JSONL.Reports[0].InstanceError == nil {
		t.Errorf("NoFile: reports = %+v, want one failed cycle", none.JSONL.Reports)
	}
}

// TestJSONLHarness_AppendIsVisibleOnTheNextCycleOnly: an append writes
// exactly the rendered records after the existing bytes, and the
// appended message is stored by the next cycle, not before.
func TestJSONLHarness_AppendIsVisibleOnTheNextCycleOnly(t *testing.T) {
	h := Load(t, Options{JSONL: &JSONLOptions{}})
	j := h.JSONL
	before, err := os.ReadFile(j.Path)
	if err != nil {
		t.Fatal(err)
	}
	j.AppendScript(t, JSONLScriptLateRootReply, JSONLScriptJoin)
	after, err := os.ReadFile(j.Path)
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte(nil), before...), RenderJSONLRecords(append(append([]JSONLRecord(nil), JSONLScriptLateRootReply.Records...), JSONLScriptJoin.Records...)...)...)
	if !bytes.Equal(after, want) {
		t.Fatalf("file after AppendScript:\n%s\nwant:\n%s", after, want)
	}

	if _, ok := j.Item(t, JSONLChannelOne, JSONLMsgLateRootReply); ok {
		t.Fatal("appended message stored before the next cycle")
	}
	if got := MemberRows(t, j.Instance(), JSONLChannelTwo); got[JSONLBotOne] {
		t.Fatal("appended join applied before the next cycle")
	}
	j.Cycle(t)
	if _, ok := j.Item(t, JSONLChannelOne, JSONLMsgLateRootReply); !ok {
		t.Fatal("appended message not stored by the next cycle")
	}
	if got := MemberRows(t, j.Instance(), JSONLChannelTwo); !got[JSONLBotOne] {
		t.Fatal("appended join not applied by the next cycle")
	}
}

// TestJSONLHarness_ClockAllowsSeveralObservationsInOneSecond: the
// harness stamps observations with the clock it was given, which only
// moves when the test moves it, so cycles in one clock second observe
// within that second and only the sequence orders them.
func TestJSONLHarness_ClockAllowsSeveralObservationsInOneSecond(t *testing.T) {
	ctx := context.Background()
	clk := NewTestClock(time.Time{})
	h := Load(t, Options{JSONL: &JSONLOptions{Clock: clk}})
	j := h.JSONL
	if j.Clock != clk {
		t.Fatal("Handle.JSONL.Clock is not the clock passed in JSONLOptions")
	}
	start := clk.Now()

	j.AppendScript(t, JSONLScriptRenameAway)
	j.Cycle(t)
	j.AppendScript(t, JSONLScriptRenameBack)
	j.Cycle(t)
	p, ok, err := j.Instance().Poster(ctx, JSONLBotOne)
	if err != nil || !ok {
		t.Fatalf("Poster(bot one): ok=%v err=%v", ok, err)
	}
	if len(p.Names) != 2 {
		t.Fatalf("names = %+v, want A and B", p.Names)
	}
	a, b := p.Names[0], p.Names[1]
	for _, n := range p.Names {
		if !n.FirstSeen.Equal(start) || !n.LastSeen.Equal(start) {
			t.Errorf("name %q seen %v..%v, want every observation at the clock's %v", n.Name, n.FirstSeen, n.LastSeen, start)
		}
	}
	if a.LastSeenSeq <= b.LastSeenSeq {
		t.Errorf("same second: A last-seen seq %d not after B's %d", a.LastSeenSeq, b.LastSeenSeq)
	}

	clk.Advance(time.Second)
	j.AppendScript(t, JSONLScriptRenameAway)
	j.Cycle(t)
	p, _, _ = j.Instance().Poster(ctx, JSONLBotOne)
	if got := p.Names[1].LastSeen; !got.Equal(start.Add(time.Second)) {
		t.Errorf("after Advance: B last seen %v, want %v", got, start.Add(time.Second))
	}
}

// TestJSONLHarness_DrainQueuesLeavesNoWorkAndTheStateDirReopens:
// DrainQueues runs every queue the cycles fed with the in-process
// fakes, leaving nothing pending or failed, and the state directory
// then opens through the normal store open path.
func TestJSONLHarness_DrainQueuesLeavesNoWorkAndTheStateDirReopens(t *testing.T) {
	ctx := context.Background()
	h := Load(t, Options{JSONL: &JSONLOptions{}})
	h.JSONL.DrainQueues(t)
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk, coretype.PendingEditPropagate, coretype.PendingDeletePropagate} {
		c, err := h.Store.CountPending(ctx, kind)
		if err != nil {
			t.Fatalf("CountPending(%s): %v", kind, err)
		}
		if c.Pending != 0 || c.InProgress != 0 || c.Failed != 0 || c.Done == 0 {
			t.Errorf("%s after DrainQueues = %+v, want all done and some done", kind, c)
		}
	}

	dir := h.StateDir
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open(drained state dir): %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	first := JSONLExpectedItems[0]
	if _, err := s.LookupItemByExternalID(ctx, JSONLInstance, JSONLExternalID(first.Conversation, first.ID)); err != nil {
		t.Errorf("reopened store: lookup %s: %v", first.ID, err)
	}
}
