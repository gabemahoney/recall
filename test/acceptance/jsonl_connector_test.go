package acceptance

// JSONL connector end to end (Epic 9 AC 1, 3 for a failed read, and 4;
// SR-6.3): fixture cycles run in-process through the real cycle runner
// and core sink into a real store (testkit Options.JSONL), and the
// stored outcome is asserted:
//
//   - the main fixture's inventory: items (source, scope, author poster
//     ID, external ID, author name at ingest), posters with their
//     accrued names and flags (the author-only poster has no current
//     name), conversations with kinds and included flags, memberships,
//     and a fresh membership snapshot on every successful read;
//   - each append script's end state (rename A->B->A in one cycle,
//     join, leave, going gone, the late root's first reply);
//   - a restart rebuilding membership from the whole file, with no new
//     items;
//   - a shrink, or a rewrite or replacement that is not shorter, re-read
//     from the start with no duplicate items;
//   - a malformed line: records before it stored (membership included),
//     those at or after it not, health malformed_source with the line,
//     every snapshot attempt an error with the last success kept, and
//     ingest resuming once the file is fixed;
//   - a rewrite whose malformed line comes before a conversation's
//     declaration keeping that conversation included, its rows, cursor
//     and backfill unchanged and its snapshot attempt failed;
//   - a successful rewrite that no longer declares a conversation
//     leaving it not included, its items and member rows kept;
//   - the refusals (unknown version, ':' IDs, a testingester corpus),
//     each its own named case with its line and reason;
//   - a missing file: health source_unavailable, every snapshot an
//     error, member rows unchanged.
//
// Every expected value comes from testkit constants. Not here: parsing
// classification (internal/ingest/jsonl), the SR-7 poster rules and
// cycle mechanics (internal/core, internal/connector), and thread keys
// and metadata (a later Task).

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/connector"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// jsonlLoad loads a JSONL fixture through the harness.
func jsonlLoad(t *testing.T, o testkit.JSONLOptions) (*testkit.Handle, *testkit.JSONLHarness) {
	t.Helper()
	h := testkit.Load(t, testkit.Options{JSONL: &o})
	return h, h.JSONL
}

func jsonlHealth(t *testing.T, j *testkit.JSONLHarness) core.ConnectorHealth {
	t.Helper()
	h, ok, err := j.Instance().Health(context.Background())
	if err != nil || !ok {
		t.Fatalf("Health: ok=%v err=%v", ok, err)
	}
	return h
}

// jsonlWantHealthError asserts an error health state whose detail
// starts with "line N" when line > 0, and the cycle report's error.
func jsonlWantHealthError(t *testing.T, j *testkit.JSONLHarness, class ingest.ErrorClass, line int) core.ConnectorHealth {
	t.Helper()
	h := jsonlHealth(t, j)
	if h.State != string(class) {
		t.Errorf("health state = %q, want %q", h.State, class)
	}
	if line > 0 && !strings.HasPrefix(h.ErrorDetail, fmt.Sprintf("line %d", line)) {
		t.Errorf("health detail = %q, want it to report line %d", h.ErrorDetail, line)
	}
	rep := j.Reports[len(j.Reports)-1]
	var ce *ingest.Error
	if !errors.As(rep.InstanceError, &ce) || ce.Class != class || (line > 0 && ce.Line != line) {
		t.Errorf("cycle error = %v, want %s at line %d", rep.InstanceError, class, line)
	}
	return h
}

func jsonlWantHealthOK(t *testing.T, j *testkit.JSONLHarness) {
	t.Helper()
	h := jsonlHealth(t, j)
	if h.State != core.ConnectorStateOK || h.ErrorDetail != "" || !h.LastSuccessfulCycleAt.Equal(j.Clock.Now()) {
		t.Errorf("health = %+v, want ok, no detail, last success now (%v)", h, j.Clock.Now())
	}
}

// jsonlItemIDs returns the stored items' external IDs, sorted, and
// fails if the store holds a duplicate.
func jsonlItemIDs(t *testing.T, h *testkit.Handle, j *testkit.JSONLHarness) []string {
	t.Helper()
	items := j.Items(t)
	n, err := h.Store.CountItems(context.Background(), store.ListFilter{Source: j.InstanceName})
	if err != nil {
		t.Fatalf("CountItems: %v", err)
	}
	if int(n) != len(items) {
		t.Errorf("store holds %d items for %d external IDs: duplicates", n, len(items))
	}
	out := make([]string, 0, len(items))
	for id := range items {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// jsonlExtIDs composes and sorts external IDs of one conversation's
// messages.
func jsonlExtIDs(conv string, msgIDs ...string) []string {
	out := make([]string, 0, len(msgIDs))
	for _, m := range msgIDs {
		out = append(out, testkit.JSONLExternalID(conv, m))
	}
	sort.Strings(out)
	return out
}

func jsonlWantItems(t *testing.T, h *testkit.Handle, j *testkit.JSONLHarness, want []string) {
	t.Helper()
	got := jsonlItemIDs(t, h, j)
	if len(want) == 0 && len(got) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("stored items = %v, want %v", got, want)
	}
}

// jsonlConversationIDs returns the stored conversations' native IDs.
func jsonlConversationIDs(t *testing.T, j *testkit.JSONLHarness) []string {
	t.Helper()
	cs, err := j.Instance().Conversations(context.Background())
	if err != nil {
		t.Fatalf("Conversations: %v", err)
	}
	var out []string
	for _, c := range cs {
		out = append(out, c.NativeID)
	}
	sort.Strings(out)
	return out
}

// jsonlRows is the member rows a member set leaves: every current member
// current, every former member (in former, not in current) not.
func jsonlRows(current, former []string) map[string]bool {
	out := map[string]bool{}
	for _, m := range former {
		out[m] = false
	}
	for _, m := range current {
		out[m] = true
	}
	return out
}

func jsonlWantRows(t *testing.T, j *testkit.JSONLHarness, conv string, want map[string]bool) {
	t.Helper()
	if got := testkit.MemberRows(t, j.Instance(), conv); !reflect.DeepEqual(got, want) {
		t.Errorf("%s member rows = %v, want %v", conv, got, want)
	}
}

func jsonlSnapshot(t *testing.T, j *testkit.JSONLHarness, conv string) core.MembershipSnapshot {
	t.Helper()
	s, ok, err := j.Instance().MembershipSnapshot(context.Background(), conv)
	if err != nil || !ok {
		t.Fatalf("MembershipSnapshot(%s): ok=%v err=%v", conv, ok, err)
	}
	return s
}

func jsonlPoster(t *testing.T, j *testkit.JSONLHarness, id string) (core.Poster, bool) {
	t.Helper()
	p, ok, err := j.Instance().Poster(context.Background(), id)
	if err != nil {
		t.Fatalf("Poster(%s): %v", id, err)
	}
	return p, ok
}

func jsonlNames(p core.Poster) []string {
	var out []string
	for _, n := range p.Names {
		out = append(out, n.Name)
	}
	return out
}

func jsonlBoolEq(a, b *bool) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// TestJSONL_FixtureInventory is Epic 9 AC 1: one cycle over the main
// fixture stores exactly the items, posters, accrued names,
// conversations and memberships the constants declare; a later cycle
// with nothing appended is a fresh, complete snapshot that stores no
// item.
func TestJSONL_FixtureInventory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h, j := jsonlLoad(t, testkit.JSONLOptions{})
	ci := j.Instance()
	jsonlWantHealthOK(t, j)

	// Items.
	var wantIDs []string
	for _, e := range testkit.JSONLExpectedItems {
		wantIDs = append(wantIDs, testkit.JSONLExternalID(e.Conversation, e.ID))
	}
	sort.Strings(wantIDs)
	jsonlWantItems(t, h, j, wantIDs)
	items := j.Items(t)
	for _, e := range testkit.JSONLExpectedItems {
		ext := testkit.JSONLExternalID(e.Conversation, e.ID)
		it := items[ext]
		author, _ := ci.PosterID(e.Author)
		if string(it.Source) != j.InstanceName || it.Scope != e.Conversation || it.Author != author ||
			it.ExternalID != ext || !it.Timestamp.Equal(e.Timestamp) || it.Text != e.Text {
			t.Errorf("item %s = source %q scope %q author %q ts %v text %q; want %q %q %q %v %q",
				ext, it.Source, it.Scope, it.Author, it.Timestamp, it.Text, j.InstanceName, e.Conversation, author, e.Timestamp, e.Text)
		}
		cd, err := h.Store.LookupConnectorItem(ctx, j.InstanceName, ext)
		if err != nil || cd.AuthorName != e.AuthorName {
			t.Errorf("item %s author name at ingest = %q (%v), want %q", ext, cd.AuthorName, err, e.AuthorName)
		}
	}

	// Posters and their accrued names.
	known, err := ci.KnownPosters(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wantPosters []string
	for _, e := range testkit.JSONLExpectedPosters {
		wantPosters = append(wantPosters, e.ID)
	}
	sort.Strings(wantPosters)
	if !reflect.DeepEqual(known, wantPosters) {
		t.Errorf("posters = %v, want %v", known, wantPosters)
	}
	for _, e := range testkit.JSONLExpectedPosters {
		p, ok := jsonlPoster(t, j, e.ID)
		if !ok {
			continue
		}
		if p.CurrentName != e.CurrentName || !reflect.DeepEqual(jsonlNames(p), e.Names) ||
			!jsonlBoolEq(p.IsBot, e.IsBot) || !jsonlBoolEq(p.Gone, e.Gone) {
			t.Errorf("poster %s = current %q names %v bot %v gone %v; want %q %v %v %v",
				e.ID, p.CurrentName, jsonlNames(p), p.IsBot, p.Gone, e.CurrentName, e.Names, e.IsBot, e.Gone)
		}
	}

	// Conversations and memberships.
	cs, err := ci.Conversations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]core.ConnectorConversation{}
	for _, c := range cs {
		byID[c.NativeID] = c
	}
	if len(cs) != len(testkit.JSONLExpectedConversations) {
		t.Errorf("conversations = %d, want %d", len(cs), len(testkit.JSONLExpectedConversations))
	}
	t0 := j.Clock.Now()
	for _, e := range testkit.JSONLExpectedConversations {
		c := byID[e.ID]
		if c.Name != e.Name || c.Kind != string(e.Kind) || !c.Included {
			t.Errorf("conversation %s = name %q kind %q included %v; want %q %q true", e.ID, c.Name, c.Kind, c.Included, e.Name, e.Kind)
		}
		jsonlWantRows(t, j, e.ID, jsonlRows(e.Members, nil))
		if s := jsonlSnapshot(t, j, e.ID); !s.LastAttemptOK || !s.Complete || !s.LastSuccessfulAt.Equal(t0) {
			t.Errorf("%s snapshot = %+v, want a complete success at %v", e.ID, s, t0)
		}
	}

	// A cycle with nothing appended is a fresh snapshot and stores nothing.
	j.Clock.Advance(time.Minute)
	rep := j.Cycle(t)
	if n := rep.Messages[core.MessageCreated]; n != 0 {
		t.Errorf("second cycle created %d items, want 0", n)
	}
	jsonlWantHealthOK(t, j)
	for _, e := range testkit.JSONLExpectedConversations {
		if s := jsonlSnapshot(t, j, e.ID); !s.LastAttemptOK || !s.LastSuccessfulAt.Equal(j.Clock.Now()) {
			t.Errorf("%s snapshot after the second cycle = %+v, want a success now", e.ID, s)
		}
	}
	jsonlWantItems(t, h, j, wantIDs)
}

// TestJSONL_AppendScriptsLeaveTheDeclaredEndState: each append script,
// read by the next cycle, leaves the end state its constants declare.
func TestJSONL_AppendScriptsLeaveTheDeclaredEndState(t *testing.T) {
	t.Parallel()
	cases := []struct {
		script testkit.JSONLScript
		check  func(t *testing.T, j *testkit.JSONLHarness)
	}{
		{testkit.JSONLScriptRename, func(t *testing.T, j *testkit.JSONLHarness) {
			p, _ := jsonlPoster(t, j, testkit.JSONLBotOne)
			if want := []string{testkit.JSONLBotOneName, testkit.JSONLBotOneRenamed}; !reflect.DeepEqual(jsonlNames(p), want) || p.CurrentName != testkit.JSONLBotOneName {
				t.Fatalf("bot one = current %q names %v, want current A and names %v", p.CurrentName, jsonlNames(p), want)
			}
			if a, b := p.Names[0], p.Names[1]; a.LastSeenSeq <= b.LastSeenSeq || !a.LastSeen.Equal(b.LastSeen) {
				t.Errorf("A last seen %v seq %d, B %v seq %d: want the same second, A's sequence after B's", a.LastSeen, a.LastSeenSeq, b.LastSeen, b.LastSeenSeq)
			}
		}},
		{testkit.JSONLScriptJoin, func(t *testing.T, j *testkit.JSONLHarness) {
			jsonlWantRows(t, j, testkit.JSONLChannelTwo, jsonlRows(testkit.JSONLChannelTwoMembersAfterJoin, testkit.JSONLChannelTwoMembers))
		}},
		{testkit.JSONLScriptLeave, func(t *testing.T, j *testkit.JSONLHarness) {
			jsonlWantRows(t, j, testkit.JSONLChannelOne, jsonlRows(testkit.JSONLChannelOneMembersAfterLeave, testkit.JSONLChannelOneMembers))
		}},
		{testkit.JSONLScriptGoingGone, func(t *testing.T, j *testkit.JSONLHarness) {
			p, _ := jsonlPoster(t, j, testkit.JSONLBotTwo)
			if p.Gone == nil || !*p.Gone || p.IsBot == nil || !*p.IsBot || p.CurrentName != testkit.JSONLBotTwoName ||
				!reflect.DeepEqual(jsonlNames(p), []string{testkit.JSONLBotTwoName}) {
				t.Errorf("bot two = %+v, want gone, still a bot, name unchanged", p)
			}
		}},
		{testkit.JSONLScriptLateRootReply, func(t *testing.T, j *testkit.JSONLHarness) {
			it, ok := j.Item(t, testkit.JSONLChannelOne, testkit.JSONLMsgLateRootReply)
			author, _ := j.Instance().PosterID(testkit.JSONLUnknownFlagPoster)
			if !ok || it.Author != author || it.Text != testkit.JSONLTextLateRootReply {
				t.Errorf("late root reply = %+v (stored %v), want it stored by the unknown-flag poster", it, ok)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.script.Name, func(t *testing.T) {
			_, j := jsonlLoad(t, testkit.JSONLOptions{})
			j.AppendScript(t, tc.script)
			j.Cycle(t)
			jsonlWantHealthOK(t, j)
			tc.check(t, j)
		})
	}
}

// TestJSONL_RestartRebuildsMembershipWithNoNewItems is Epic 9 AC 4: a
// restart drops the connector's in-memory view; the next cycle rebuilds
// posters and membership from the whole file (records long before the
// stored position included), applies a record appended meanwhile, and
// emits no message again.
func TestJSONL_RestartRebuildsMembershipWithNoNewItems(t *testing.T) {
	t.Parallel()
	h, j := jsonlLoad(t, testkit.JSONLOptions{})
	before := jsonlItemIDs(t, h, j)

	j.AppendScript(t, testkit.JSONLScriptLeave)
	j.Restart(t)
	j.Clock.Advance(time.Minute)
	rep := j.Cycle(t)
	jsonlWantHealthOK(t, j)
	total := 0
	for _, n := range rep.Messages {
		total += n
	}
	if total != 0 {
		t.Errorf("restart cycle message outcomes = %v, want no message re-emitted", rep.Messages)
	}
	jsonlWantItems(t, h, j, before)
	if rep.PosterRefresh != connector.PosterRefreshFull {
		t.Errorf("restart cycle poster refresh = %q, want full", rep.PosterRefresh)
	}
	for _, e := range testkit.JSONLExpectedConversations {
		want := jsonlRows(e.Members, nil)
		if e.ID == testkit.JSONLChannelOne {
			want = jsonlRows(testkit.JSONLChannelOneMembersAfterLeave, e.Members)
		}
		jsonlWantRows(t, j, e.ID, want)
		if s := jsonlSnapshot(t, j, e.ID); !s.LastAttemptOK || !s.LastSuccessfulAt.Equal(j.Clock.Now()) {
			t.Errorf("%s snapshot after restart = %+v, want a success now", e.ID, s)
		}
	}
	for _, e := range testkit.JSONLExpectedPosters {
		if p, _ := jsonlPoster(t, j, e.ID); p.CurrentName != e.CurrentName || !reflect.DeepEqual(jsonlNames(p), e.Names) {
			t.Errorf("poster %s after restart = current %q names %v, want %q %v", e.ID, p.CurrentName, jsonlNames(p), e.CurrentName, e.Names)
		}
	}
}

// TestJSONL_ShrinkOrReplacementIsReReadWithoutDuplicates is Epic 9 AC 4:
// a file that shrinks, or is rewritten in place or replaced without
// shrinking, is read again from the start; re-delivered messages are
// absorbed, new ones stored once, and membership follows the new file.
func TestJSONL_ShrinkOrReplacementIsReReadWithoutDuplicates(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		to      testkit.JSONLFixtureName
		replace bool
		members []string
	}{
		{"shrink rewritten in place", testkit.JSONLFixtureShrinkAfter, false, testkit.JSONLShrinkAfterMembers},
		{"shrink replaced", testkit.JSONLFixtureShrinkAfter, true, testkit.JSONLShrinkAfterMembers},
		{"longer rewritten in place", testkit.JSONLFixtureReplaceLonger, false, testkit.JSONLReplaceLongerMembers},
		{"longer replaced", testkit.JSONLFixtureReplaceLonger, true, testkit.JSONLReplaceLongerMembers},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, j := jsonlLoad(t, testkit.JSONLOptions{Fixture: testkit.JSONLFixtureShrinkBefore})
			was := map[string]bool{}
			var union []string
			for _, r := range testkit.JSONLFixture(testkit.JSONLFixtureShrinkBefore).Messages() {
				was[r.ID] = true
				union = append(union, r.ID)
			}
			again, added := 0, 0
			for _, r := range testkit.JSONLFixture(tc.to).Messages() {
				if was[r.ID] {
					again++
				} else {
					added++
					union = append(union, r.ID)
				}
			}

			if tc.replace {
				j.ReplaceFixture(t, tc.to)
			} else {
				j.RewriteFixture(t, tc.to)
			}
			j.Clock.Advance(time.Minute)
			rep := j.Cycle(t)
			jsonlWantHealthOK(t, j)
			if rep.Messages[core.MessageCreated] != added || rep.Messages[core.MessageUnchanged] != again {
				t.Errorf("outcomes = %v, want %d created and %d re-delivered unchanged", rep.Messages, added, again)
			}
			jsonlWantItems(t, h, j, jsonlExtIDs(testkit.JSONLChannelOne, union...))
			jsonlWantRows(t, j, testkit.JSONLChannelOne, jsonlRows(tc.members, testkit.JSONLShrinkBeforeMembers))
		})
	}
}

// jsonlWantMalformedLineState asserts the stored state of the
// malformed-line fixture stopped at its bad line.
func jsonlWantMalformedLineState(t *testing.T, h *testkit.Handle, j *testkit.JSONLHarness) {
	t.Helper()
	hl := jsonlWantHealthError(t, j, ingest.ClassMalformedSource, testkit.JSONLMalformedLineNumber)
	if !hl.LastSuccessfulCycleAt.IsZero() {
		t.Errorf("last successful cycle = %v, want none", hl.LastSuccessfulCycleAt)
	}
	jsonlWantItems(t, h, j, jsonlExtIDs(testkit.JSONLChannelOne, testkit.JSONLMsgMalformedBefore))
	if got := jsonlConversationIDs(t, j); !reflect.DeepEqual(got, []string{testkit.JSONLChannelOne}) {
		t.Errorf("conversations = %v, want only channel one (channel two is declared after the bad line)", got)
	}
	// Line 7 replaced line 4's members before the bad line, so the
	// first read reports the line-7 set: the human is no member.
	jsonlWantRows(t, j, testkit.JSONLChannelOne, jsonlRows(testkit.JSONLMalformedMembersAtFailure, nil))
	if s := jsonlSnapshot(t, j, testkit.JSONLChannelOne); s.LastAttemptOK || s.LastErrorClass != string(ingest.ClassMalformedSource) || !s.LastSuccessfulAt.IsZero() {
		t.Errorf("snapshot = %+v, want a malformed_source attempt and no success", s)
	}
	if _, ok := jsonlPoster(t, j, testkit.JSONLBotTwo); ok {
		t.Error("bot two, whose poster record follows the bad line, was stored")
	}
}

// TestJSONL_MalformedLineStopsIngestThenResumesWhenFixed is Epic 9 AC 4
// and the PM decision for a malformed line mid-file: the records before
// it are stored, membership changes included, and nothing at or after
// it; health reports malformed_source with the 1-based line; every
// snapshot attempt is an error. The state holds on a further cycle, and
// once the file is fixed (rewritten in place, or replaced) the next
// cycle stores the rest exactly once.
func TestJSONL_MalformedLineStopsIngestThenResumesWhenFixed(t *testing.T) {
	t.Parallel()
	for _, replace := range []bool{false, true} {
		name := "fixed in place"
		if replace {
			name = "fixed by replacement"
		}
		t.Run(name, func(t *testing.T) {
			h, j := jsonlLoad(t, testkit.JSONLOptions{Fixture: testkit.JSONLFixtureMalformedLine})
			jsonlWantMalformedLineState(t, h, j)
			j.Clock.Advance(time.Minute)
			j.Cycle(t)
			jsonlWantMalformedLineState(t, h, j)

			if replace {
				j.ReplaceFixture(t, testkit.JSONLFixtureMalformedLineFixed)
			} else {
				j.RewriteFixture(t, testkit.JSONLFixtureMalformedLineFixed)
			}
			j.Clock.Advance(time.Minute)
			j.Cycle(t)
			jsonlWantHealthOK(t, j)
			jsonlWantItems(t, h, j, jsonlExtIDs(testkit.JSONLChannelOne,
				testkit.JSONLMsgMalformedBefore, testkit.JSONLMsgMalformedBad, testkit.JSONLMsgMalformedAfter))
			if got, want := jsonlConversationIDs(t, j), []string{testkit.JSONLChannelOne, testkit.JSONLChannelTwo}; !reflect.DeepEqual(got, want) {
				t.Errorf("conversations = %v, want %v", got, want)
			}
			jsonlWantRows(t, j, testkit.JSONLChannelOne, jsonlRows(testkit.JSONLMalformedMembersAfter, nil))
			if s := jsonlSnapshot(t, j, testkit.JSONLChannelOne); !s.LastAttemptOK || !s.LastSuccessfulAt.Equal(j.Clock.Now()) {
				t.Errorf("snapshot = %+v, want a success now", s)
			}
			if p, ok := jsonlPoster(t, j, testkit.JSONLBotTwo); !ok || p.CurrentName != testkit.JSONLBotTwoName {
				t.Errorf("bot two = %+v (stored %v), want it named from its poster record", p, ok)
			}
		})
	}
}

// TestJSONL_MalformedLineAppendedAfterASuccessKeepsTheLastSuccess: a
// malformed record appended to a file that was read successfully stops
// the next cycle at it: the appended records before it are applied (a
// leave and a message), the record after it is not, every
// conversation's snapshot attempt is an error, and the last successful
// snapshot and cycle times stay where they were. Fixing the line in
// place resumes ingest on the next cycle, storing the rest once.
func TestJSONL_MalformedLineAppendedAfterASuccessKeepsTheLastSuccess(t *testing.T) {
	t.Parallel()
	h, j := jsonlLoad(t, testkit.JSONLOptions{})
	t0 := j.Clock.Now()
	before := jsonlItemIDs(t, h, j)
	early := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(1), testkit.JSONLHuman, 30, testkit.JSONLTextFailure)
	good := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(2), testkit.JSONLBotOne, 31, testkit.JSONLTextFailure)
	bad := good
	bad.Extra = map[string]any{testkit.JSONLMalformedField: 1}
	after := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(3), testkit.JSONLHuman, 32, testkit.JSONLTextFailure)
	head := append(append([]testkit.JSONLRecord(nil), testkit.JSONLScriptLeave.Records...), early)
	// The header, the main records, the appended head, then the bad one.
	badLine := 1 + len(testkit.JSONLMainRecords) + len(head) + 1

	j.Append(t, append(head, bad, after)...)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	hl := jsonlWantHealthError(t, j, ingest.ClassMalformedSource, badLine)
	if !hl.LastSuccessfulCycleAt.Equal(t0) {
		t.Errorf("last successful cycle = %v, want it kept at %v", hl.LastSuccessfulCycleAt, t0)
	}
	withEarly := append(append([]string(nil), before...), testkit.JSONLExternalID(testkit.JSONLChannelOne, early.ID))
	sort.Strings(withEarly)
	jsonlWantItems(t, h, j, withEarly)
	for _, e := range testkit.JSONLExpectedConversations {
		s := jsonlSnapshot(t, j, e.ID)
		if s.LastAttemptOK || s.LastErrorClass != string(ingest.ClassMalformedSource) || !s.LastAttemptAt.Equal(j.Clock.Now()) || !s.LastSuccessfulAt.Equal(t0) {
			t.Errorf("%s snapshot = %+v, want a failed attempt now and the last success kept at %v", e.ID, s, t0)
		}
		want := jsonlRows(e.Members, nil)
		if e.ID == testkit.JSONLChannelOne {
			want = jsonlRows(testkit.JSONLChannelOneMembersAfterLeave, e.Members)
		}
		jsonlWantRows(t, j, e.ID, want)
	}

	j.RewriteSource(t, append(testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain), testkit.RenderJSONLRecords(append(head, good, after)...)...))
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)
	want := append(withEarly, jsonlExtIDs(testkit.JSONLChannelOne, good.ID, after.ID)...)
	sort.Strings(want)
	jsonlWantItems(t, h, j, want)
	for _, e := range testkit.JSONLExpectedConversations {
		if s := jsonlSnapshot(t, j, e.ID); !s.LastAttemptOK || !s.LastSuccessfulAt.Equal(j.Clock.Now()) {
			t.Errorf("%s snapshot after the fix = %+v, want a success now", e.ID, s)
		}
	}
}

// TestJSONL_FailedReReadKeepsTheConversationItDidNotReach: a file read
// successfully, then rewritten with a malformed line before channel
// two's declaration, is re-read from the start and stops at that line.
// Channel two stays included with its member rows unchanged; its
// snapshot attempt fails with malformed_source and its last success,
// cursor and backfill state stay as they were. Channel one, reached
// before the line, takes the membership read before it. Health reports
// malformed_source with the line. Once the file is fixed, the next
// cycle syncs channel two normally.
func TestJSONL_FailedReReadKeepsTheConversationItDidNotReach(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	h, j := jsonlLoad(t, testkit.JSONLOptions{Fixture: testkit.JSONLFixtureMalformedLineFixed})
	t0 := j.Clock.Now()
	items := jsonlItemIDs(t, h, j)
	two := testkit.JSONLChannelTwo
	stateBefore, err := j.Instance().IngestState(ctx, two)
	if err != nil || !stateBefore.BackfillComplete || stateBefore.Cursor == "" {
		t.Fatalf("channel two ingest state after the good read = %+v, %v; want a cursor and backfill complete", stateBefore, err)
	}

	j.RewriteFixture(t, testkit.JSONLFixtureMalformedLine)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	hl := jsonlWantHealthError(t, j, ingest.ClassMalformedSource, testkit.JSONLMalformedLineNumber)
	if !hl.LastSuccessfulCycleAt.Equal(t0) {
		t.Errorf("last successful cycle = %v, want it kept at %v", hl.LastSuccessfulCycleAt, t0)
	}
	jsonlWantItems(t, h, j, items)
	included, err := j.Instance().IncludedConversations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var includedIDs []string
	for _, c := range included {
		includedIDs = append(includedIDs, c.NativeID)
	}
	if want := []string{testkit.JSONLChannelOne, two}; !reflect.DeepEqual(includedIDs, want) {
		t.Errorf("included conversations = %v, want %v", includedIDs, want)
	}
	jsonlWantRows(t, j, two, jsonlRows(testkit.JSONLChannelTwoMembers, nil))
	jsonlWantRows(t, j, testkit.JSONLChannelOne, jsonlRows(testkit.JSONLMalformedMembersAtFailure, testkit.JSONLMalformedMembersAfter))
	if s := jsonlSnapshot(t, j, two); s.LastAttemptOK || s.LastErrorClass != string(ingest.ClassMalformedSource) ||
		!s.LastAttemptAt.Equal(j.Clock.Now()) || !s.LastSuccessfulAt.Equal(t0) {
		t.Errorf("channel two snapshot = %+v, want a failed malformed_source attempt now and the last success kept at %v", s, t0)
	}
	st, err := j.Instance().IngestState(ctx, two)
	if err != nil || st.Cursor != stateBefore.Cursor || st.BackfillComplete != stateBefore.BackfillComplete ||
		!st.LastSuccessfulSyncAt.Equal(stateBefore.LastSuccessfulSyncAt) {
		t.Errorf("channel two ingest state = %+v (%v), want cursor, backfill and last sync unchanged from %+v", st, err, stateBefore)
	}

	j.RewriteFixture(t, testkit.JSONLFixtureMalformedLineFixed)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)
	jsonlWantRows(t, j, two, jsonlRows(testkit.JSONLChannelTwoMembers, nil))
	if s := jsonlSnapshot(t, j, two); !s.LastAttemptOK || !s.LastSuccessfulAt.Equal(j.Clock.Now()) {
		t.Errorf("channel two snapshot after the fix = %+v, want a success now", s)
	}
	if st, err := j.Instance().IngestState(ctx, two); err != nil || st.LastErrorClass != "" || !st.LastSuccessfulSyncAt.Equal(j.Clock.Now()) {
		t.Errorf("channel two ingest state after the fix = %+v (%v), want synced now with no error", st, err)
	}
}

// TestJSONL_RewriteThatOmitsAConversationExcludesItAndKeepsItsData: a
// successful read of a rewritten file that no longer declares a
// conversation leaves that conversation stored but not included, with
// its items and member rows kept.
func TestJSONL_RewriteThatOmitsAConversationExcludesItAndKeepsItsData(t *testing.T) {
	t.Parallel()
	h, j := jsonlLoad(t, testkit.JSONLOptions{})
	before := jsonlItemIDs(t, h, j)
	j.RewriteFixture(t, testkit.JSONLFixtureShrinkAfter)
	j.Clock.Advance(time.Minute)
	j.Cycle(t)
	jsonlWantHealthOK(t, j)

	stored := map[string]bool{}
	for _, id := range jsonlItemIDs(t, h, j) {
		stored[id] = true
	}
	for _, id := range before {
		if !stored[id] {
			t.Errorf("item %s was dropped", id)
		}
	}
	cs, err := j.Instance().Conversations(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	included := map[string]bool{}
	for _, c := range cs {
		included[c.NativeID] = c.Included
	}
	for _, e := range testkit.JSONLExpectedConversations {
		if e.ID == testkit.JSONLChannelOne {
			if !included[e.ID] {
				t.Errorf("%s, still declared, is not included", e.ID)
			}
			continue
		}
		if inc, ok := included[e.ID]; !ok || inc {
			t.Errorf("%s stored %v included %v, want stored and not included", e.ID, ok, inc)
		}
		jsonlWantRows(t, j, e.ID, jsonlRows(e.Members, nil))
	}
}

// TestJSONL_RefusalsStoreNothingFromTheRefusedLineOn: an unknown
// version, a ':' conversation ID, a ':' message ID and a testingester
// corpus are refused as malformed_source at their line, each with its
// own reason (health detail and cycle error); nothing at or after it is
// stored (the ':' message fixture keeps the conversation
// and the valid message before it).
func TestJSONL_RefusalsStoreNothingFromTheRefusedLineOn(t *testing.T) {
	t.Parallel()
	cases := []struct {
		fixture testkit.JSONLFixtureName
		line    int
		reason  string
		convs   []string
		items   []string
	}{
		{testkit.JSONLFixtureUnknownVersion, testkit.JSONLUnknownVersionLineNumber, jsonl.ReasonUnsupportedVersion, nil, nil},
		{testkit.JSONLFixtureTestingesterCorpus, testkit.JSONLTestingesterCorpusLineNumber, jsonl.ReasonUnknownFormat, nil, nil},
		{testkit.JSONLFixtureColonConversation, testkit.JSONLColonConversationLineNumber, jsonl.ReasonColonInID, nil, nil},
		{testkit.JSONLFixtureColonMessage, testkit.JSONLColonMessageLineNumber, jsonl.ReasonColonInID,
			[]string{testkit.JSONLChannelOne}, jsonlExtIDs(testkit.JSONLChannelOne, testkit.JSONLMsgColonValidBefore)},
	}
	for _, tc := range cases {
		t.Run(string(tc.fixture), func(t *testing.T) {
			h, j := jsonlLoad(t, testkit.JSONLOptions{Fixture: tc.fixture})
			hl := jsonlWantHealthError(t, j, ingest.ClassMalformedSource, tc.line)
			if !strings.HasSuffix(hl.ErrorDetail, tc.reason) {
				t.Errorf("health detail = %q, want the reason %q", hl.ErrorDetail, tc.reason)
			}
			var ce *ingest.Error
			if errors.As(j.Reports[len(j.Reports)-1].InstanceError, &ce) && ce.Detail != tc.reason {
				t.Errorf("cycle error reason = %q, want %q", ce.Detail, tc.reason)
			}
			jsonlWantItems(t, h, j, tc.items)
			if got := jsonlConversationIDs(t, j); !reflect.DeepEqual(got, tc.convs) {
				t.Errorf("conversations = %v, want %v", got, tc.convs)
			}
			if tc.convs == nil {
				if known, _ := j.Instance().KnownPosters(context.Background()); len(known) != 0 {
					t.Errorf("posters = %v, want none", known)
				}
			}
		})
	}
}

// TestJSONL_MissingFileIsSourceUnavailable is Epic 9 AC 3 for a failed
// read: a missing file records source_unavailable, marks every
// conversation's snapshot attempt as an error with the last success
// kept, and leaves member rows and items unchanged; once the file is
// back the next cycle succeeds with nothing duplicated. A file missing
// from the first cycle stores nothing.
func TestJSONL_MissingFileIsSourceUnavailable(t *testing.T) {
	t.Parallel()
	t.Run("removed after a successful read", func(t *testing.T) {
		h, j := jsonlLoad(t, testkit.JSONLOptions{})
		t0 := j.Clock.Now()
		before := jsonlItemIDs(t, h, j)
		j.RemoveSource(t)
		j.Clock.Advance(time.Minute)
		j.Cycle(t)
		hl := jsonlWantHealthError(t, j, ingest.ClassSourceUnavailable, 0)
		if !hl.LastSuccessfulCycleAt.Equal(t0) {
			t.Errorf("last successful cycle = %v, want it kept at %v", hl.LastSuccessfulCycleAt, t0)
		}
		for _, e := range testkit.JSONLExpectedConversations {
			s := jsonlSnapshot(t, j, e.ID)
			if s.LastAttemptOK || s.LastErrorClass != string(ingest.ClassSourceUnavailable) || !s.LastSuccessfulAt.Equal(t0) {
				t.Errorf("%s snapshot = %+v, want a source_unavailable attempt and the last success kept", e.ID, s)
			}
			jsonlWantRows(t, j, e.ID, jsonlRows(e.Members, nil))
		}
		jsonlWantItems(t, h, j, before)

		j.RewriteFixture(t, testkit.JSONLFixtureMain)
		j.Clock.Advance(time.Minute)
		j.Cycle(t)
		jsonlWantHealthOK(t, j)
		jsonlWantItems(t, h, j, before)
	})
	t.Run("missing from the start", func(t *testing.T) {
		h, j := jsonlLoad(t, testkit.JSONLOptions{NoFile: true})
		jsonlWantHealthError(t, j, ingest.ClassSourceUnavailable, 0)
		jsonlWantItems(t, h, j, nil)
		if got := jsonlConversationIDs(t, j); len(got) != 0 {
			t.Errorf("conversations = %v, want none", got)
		}
	})
}
