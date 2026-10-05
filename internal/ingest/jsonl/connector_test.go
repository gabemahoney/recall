package jsonl_test

// Scope: what the JSONL connector reports through the contract for a
// given file (SR-6.2, SR-6.3 at the connector): every record kind's
// contract report, restated poster and conversation state, complete
// memberships, the author name at ingest, posterless authors and
// mentions, queued poster changes (PosterChangeReporter), refusals of
// another format or version, a missing or unreadable file, partial
// last lines, Fetch pages and cursors, re-reading from the start
// after a restart, a shrink or a replacement, and a re-read stopped by
// a malformed line still listing the conversations it did not reach.
//
// The connector is driven directly, not through the runner. Stored
// outcomes (items, posters, memberships, health, no duplicates) are
// asserted end to end in test/acceptance/jsonl_connector_test.go;
// malformed-line classification is in format_test.go.

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/jsonl"
	"github.com/gabemahoney/recall/testkit"
)

// newConnector writes data to a test-owned source file and returns a
// connector over it.
func newConnector(t *testing.T, data []byte, opts ...jsonl.Option) *jsonl.Connector {
	t.Helper()
	c, err := jsonl.New(testkit.WriteJSONLSource(t, data), opts...)
	if err != nil {
		t.Fatalf("jsonl.New: %v", err)
	}
	return c
}

// connectorAt returns a connector over an existing path.
func connectorAt(t *testing.T, path string) *jsonl.Connector {
	t.Helper()
	c, err := jsonl.New(path)
	if err != nil {
		t.Fatalf("jsonl.New: %v", err)
	}
	return c
}

// sourcePath returns a path for a source file in a test-owned dir.
func sourcePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "source.jsonl")
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// changeFile rewrites the file in place, or, when replace is set,
// replaces it with a new file renamed over it.
func changeFile(t *testing.T, path string, data []byte, replace bool) {
	t.Helper()
	if !replace {
		writeFile(t, path, data)
		return
	}
	tmp := path + ".new"
	writeFile(t, tmp, data)
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func appendFile(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// cycleView is what one connector cycle reported.
type cycleView struct {
	Convs   []ingest.Conversation
	Members map[string]ingest.MembershipReport
	// Msgs are every conversation's fetched messages, in order.
	Msgs map[string][]ingest.Message
	// Cursors are the conversations' cursors after the cycle.
	Cursors map[string]string
	EndErr  error
}

// runCycle drives one cycle as the runner does, without the poster
// refresh: StartCycle, Conversations, Membership for each (failing the
// test on a Membership error), then Fetch of each from cursors until
// caught up, then EndCycle. A StartCycle failure is returned.
func runCycle(t *testing.T, c *jsonl.Connector, cursors map[string]string) (cycleView, error) {
	t.Helper()
	ctx := context.Background()
	if err := c.StartCycle(ctx); err != nil {
		return cycleView{}, err
	}
	v := cycleView{Members: map[string]ingest.MembershipReport{}, Msgs: map[string][]ingest.Message{}, Cursors: map[string]string{}}
	var err error
	if v.Convs, err = c.Conversations(ctx); err != nil {
		t.Fatalf("Conversations: %v", err)
	}
	for _, cv := range v.Convs {
		rep, err := c.Membership(ctx, cv.ID)
		if err != nil {
			t.Fatalf("Membership(%s): %v", cv.ID, err)
		}
		v.Members[cv.ID] = rep
	}
	for _, cv := range v.Convs {
		cur := cursors[cv.ID]
		for page := 0; ; page++ {
			if page > 100 {
				t.Fatalf("Fetch(%s): not caught up after 100 pages", cv.ID)
			}
			res, err := c.Fetch(ctx, cv.ID, cur)
			if err != nil {
				t.Fatalf("Fetch(%s): %v", cv.ID, err)
			}
			v.Msgs[cv.ID] = append(v.Msgs[cv.ID], res.Messages...)
			if !res.CaughtUp && res.Cursor == cur {
				t.Fatalf("Fetch(%s): cursor unchanged and not caught up", cv.ID)
			}
			cur = res.Cursor
			if res.CaughtUp {
				break
			}
		}
		v.Cursors[cv.ID] = cur
	}
	v.EndErr = c.EndCycle(ctx)
	return v, nil
}

// mustCycle is runCycle that fails the test on any cycle error.
func mustCycle(t *testing.T, c *jsonl.Connector, cursors map[string]string) cycleView {
	t.Helper()
	v, err := runCycle(t, c, cursors)
	if err != nil {
		t.Fatalf("StartCycle: %v", err)
	}
	if v.EndErr != nil {
		t.Fatalf("EndCycle: %v", v.EndErr)
	}
	return v
}

// messageIDs lists messages as kind:id.
func messageIDs(msgs []ingest.Message) []string {
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, string(m.Kind)+":"+m.ID)
	}
	return out
}

func newIDs(ids ...string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, string(ingest.MessageNew)+":"+id)
	}
	return out
}

func flag(v *bool) ingest.Flag {
	if v == nil {
		return ingest.FlagUnknown
	}
	return ingest.FlagOf(*v)
}

func wantClass(t *testing.T, what string, err error, class ingest.ErrorClass) {
	t.Helper()
	if err == nil || ingest.ClassOf(err) != class {
		t.Errorf("%s: err = %v (class %q), want class %q", what, err, ingest.ClassOf(err), class)
	}
}

// postersByID calls Posters and indexes the reports; a poster reported
// twice fails the test.
func postersByID(t *testing.T, c *jsonl.Connector, req ingest.PosterRequest) map[string]ingest.PosterReport {
	t.Helper()
	reps, err := c.Posters(context.Background(), req)
	if err != nil {
		t.Fatalf("Posters: %v", err)
	}
	out := map[string]ingest.PosterReport{}
	for _, r := range reps {
		if _, dup := out[r.ID]; dup {
			t.Fatalf("Posters reported %s twice: %+v", r.ID, reps)
		}
		out[r.ID] = r
	}
	return out
}

// TestConnector_MainFixtureMapsEveryRecordKind: one cycle over the main
// fixture reports the conversations (ID, name, kind) in declaration
// order, a complete membership for each, a poster report for every
// poster record (and none for the author-only poster), and through
// Fetch every message with its author, timestamp, text, thread root,
// mentions and author name at ingest, followed by the edit and the
// delete. External IDs are `<conversation-id>:<message-id>`.
func TestConnector_MainFixtureMapsEveryRecordKind(t *testing.T) {
	ctx := context.Background()
	c := newConnector(t, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
	if err := c.StartCycle(ctx); err != nil {
		t.Fatalf("StartCycle: %v", err)
	}
	convs, err := c.Conversations(ctx)
	if err != nil {
		t.Fatalf("Conversations: %v", err)
	}
	var wantConvs []ingest.Conversation
	for _, e := range testkit.JSONLExpectedConversations {
		wantConvs = append(wantConvs, ingest.Conversation{ID: e.ID, Name: e.Name, Kind: e.Kind})
		rep, err := c.Membership(ctx, e.ID)
		if err != nil || !rep.Complete || !reflect.DeepEqual(rep.Members, e.Members) || len(rep.NonMembers) != 0 {
			t.Errorf("Membership(%s) = %+v, %v; want complete %v", e.ID, rep, err, e.Members)
		}
	}
	if !reflect.DeepEqual(convs, wantConvs) {
		t.Errorf("Conversations = %+v, want %+v", convs, wantConvs)
	}

	got := postersByID(t, c, ingest.PosterRequest{All: true})
	for _, e := range testkit.JSONLExpectedPosters {
		rep, ok := got[e.ID]
		if e.CurrentName == "" {
			if ok {
				t.Errorf("Posters reported %s, which has no poster record", e.ID)
			}
			continue
		}
		want := ingest.PosterReport{ID: e.ID, Name: e.CurrentName, IsBot: flag(e.IsBot), Gone: flag(e.Gone)}
		if rep != want {
			t.Errorf("poster %s = %+v, want %+v", e.ID, rep, want)
		}
	}
	if len(got) != len(testkit.JSONLExpectedPosters)-1 {
		t.Errorf("Posters reported %d posters, want %d", len(got), len(testkit.JSONLExpectedPosters)-1)
	}

	// Fetch: every message as posted, then channel one's edit and delete.
	fetched := map[string][]ingest.Message{}
	for _, cv := range convs {
		res, err := c.Fetch(ctx, cv.ID, "")
		if err != nil || !res.CaughtUp {
			t.Fatalf("Fetch(%s) = caughtUp %v, %v; want one caught-up page", cv.ID, res.CaughtUp, err)
		}
		fetched[cv.ID] = res.Messages
	}
	next := map[string]int{}
	for _, e := range testkit.JSONLExpectedItems {
		i := next[e.Conversation]
		next[e.Conversation]++
		if i >= len(fetched[e.Conversation]) {
			t.Fatalf("%s: message %s not fetched", e.Conversation, e.ID)
		}
		want := ingest.Message{
			Kind: ingest.MessageNew, ConversationID: e.Conversation, ID: e.ID, AuthorID: e.Author,
			Timestamp: e.Timestamp, Text: e.Text, ThreadRootID: e.ThreadRoot, MentionIDs: e.Mentions, AuthorName: e.AuthorName,
		}
		m := fetched[e.Conversation][i]
		if len(m.MentionIDs) == 0 && len(want.MentionIDs) == 0 {
			m.MentionIDs, want.MentionIDs = nil, nil
		}
		if !reflect.DeepEqual(m, want) {
			t.Errorf("message %s =\n %+v\nwant\n %+v", e.ID, m, want)
		}
		ext, err := c.ExternalID(e.Conversation, e.ID)
		if err != nil || ext != testkit.JSONLExternalID(e.Conversation, e.ID) {
			t.Errorf("ExternalID(%s, %s) = %q, %v", e.Conversation, e.ID, ext, err)
		}
	}
	tail := fetched[testkit.JSONLChannelOne][next[testkit.JSONLChannelOne]:]
	wantTail := []ingest.Message{
		{Kind: ingest.MessageEdit, ConversationID: testkit.JSONLChannelOne, ID: testkit.JSONLMsgEdited, Text: testkit.JSONLTextEditedFinal},
		{Kind: ingest.MessageDelete, ConversationID: testkit.JSONLChannelOne, ID: testkit.JSONLMsgDeleted},
	}
	if !reflect.DeepEqual(tail, wantTail) {
		t.Errorf("channel one after its messages = %+v, want the edit then the delete %+v", tail, wantTail)
	}
	for conv, msgs := range fetched {
		if conv != testkit.JSONLChannelOne && len(msgs) != next[conv] {
			t.Errorf("%s fetched %d records, want its %d messages", conv, len(msgs), next[conv])
		}
	}

	_, err = c.ExternalID(testkit.JSONLChannelOne, testkit.JSONLColonMessageID)
	wantClass(t, "ExternalID with ':'", err, ingest.ClassMalformedSource)
	_, err = c.Membership(ctx, testkit.JSONLColonConversationID)
	wantClass(t, "Membership(undeclared)", err, ingest.ClassConversationUnavailable)
	_, err = c.Fetch(ctx, testkit.JSONLColonConversationID, "")
	wantClass(t, "Fetch(undeclared)", err, ingest.ClassConversationUnavailable)
	if err := c.EndCycle(ctx); err != nil {
		t.Fatalf("EndCycle: %v", err)
	}
	_, err = c.Fetch(ctx, testkit.JSONLChannelOne, "")
	wantClass(t, "Fetch outside a cycle", err, ingest.ClassInternal)
}

// TestConnector_RestatedState: a later poster record changes only the
// fields it restates (an empty name counts as not restated); a later
// conversation record's members replace the set while its omitted name
// and kind keep their values; membership is always complete.
func TestConnector_RestatedState(t *testing.T) {
	emptyName := testkit.JSONLRecord{Kind: jsonl.KindPoster, ID: testkit.JSONLHuman, IsBot: testkit.JSONLBool(true), Extra: map[string]any{"name": ""}}
	cases := []struct {
		name        string
		appended    []testkit.JSONLRecord
		poster      ingest.PosterReport
		conv        ingest.Conversation
		wantMembers []string
	}{
		{
			name:     "rename restates the name only",
			appended: testkit.JSONLScriptRenameAway.Records,
			poster:   ingest.PosterReport{ID: testkit.JSONLBotOne, Name: testkit.JSONLBotOneRenamed, IsBot: ingest.FlagTrue, Gone: ingest.FlagUnknown},
		},
		{
			name:     "going gone restates the gone flag only",
			appended: testkit.JSONLScriptGoingGone.Records,
			poster:   ingest.PosterReport{ID: testkit.JSONLBotTwo, Name: testkit.JSONLBotTwoName, IsBot: ingest.FlagTrue, Gone: ingest.FlagTrue},
		},
		{
			name:     "an empty name keeps the name",
			appended: []testkit.JSONLRecord{emptyName},
			poster:   ingest.PosterReport{ID: testkit.JSONLHuman, Name: testkit.JSONLHumanName, IsBot: ingest.FlagTrue, Gone: ingest.FlagUnknown},
		},
		{
			name:        "join replaces the member set and keeps name and kind",
			appended:    testkit.JSONLScriptJoin.Records,
			conv:        ingest.Conversation{ID: testkit.JSONLChannelTwo, Name: testkit.JSONLChannelTwoName, Kind: ingest.ConversationPrivateChannel},
			wantMembers: testkit.JSONLChannelTwoMembersAfterJoin,
		},
		{
			name:        "leave replaces the member set",
			appended:    testkit.JSONLScriptLeave.Records,
			conv:        ingest.Conversation{ID: testkit.JSONLChannelOne, Name: testkit.JSONLChannelOneName, Kind: ingest.ConversationPublicChannel},
			wantMembers: testkit.JSONLChannelOneMembersAfterLeave,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := append(testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain), testkit.RenderJSONLRecords(tc.appended...)...)
			c := newConnector(t, data)
			v := mustCycle(t, c, nil)
			if tc.poster.ID != "" {
				if got := postersByID(t, c, ingest.PosterRequest{All: true})[tc.poster.ID]; got != tc.poster {
					t.Errorf("poster = %+v, want %+v", got, tc.poster)
				}
			}
			if tc.conv.ID != "" {
				for _, cv := range v.Convs {
					if cv.ID == tc.conv.ID && cv != tc.conv {
						t.Errorf("conversation = %+v, want %+v", cv, tc.conv)
					}
				}
				rep := v.Members[tc.conv.ID]
				if !rep.Complete || !reflect.DeepEqual(rep.Members, tc.wantMembers) {
					t.Errorf("membership = %+v, want complete %v", rep, tc.wantMembers)
				}
			}
		})
	}
}

// TestConnector_PosterChangesAreQueuedInFileOrder: after the first
// cycle, each poster record read is queued as a report of the state
// after that record, so A->B->A read in one cycle is reported as B then
// A; ChangedPosters names the poster once; a report leaves the queue
// once Posters returns it, after which the poster's current state is
// reported. A restart rebuild queues one current-state report per
// poster instead.
func TestConnector_PosterChangesAreQueuedInFileOrder(t *testing.T) {
	ctx := context.Background()
	path := sourcePath(t)
	writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
	c := connectorAt(t, path)
	mustCycle(t, c, nil)
	var wantRebuilt []string
	for _, e := range testkit.JSONLExpectedPosters {
		if e.CurrentName != "" {
			wantRebuilt = append(wantRebuilt, e.ID)
		}
	}
	if got := c.ChangedPosters(ctx); !reflect.DeepEqual(got, wantRebuilt) {
		t.Fatalf("ChangedPosters after the first read = %v, want every poster with a record once %v", got, wantRebuilt)
	}
	postersByID(t, c, ingest.PosterRequest{All: true})
	if got := c.ChangedPosters(ctx); len(got) != 0 {
		t.Fatalf("ChangedPosters after a full refresh = %v, want none", got)
	}

	appendFile(t, path, testkit.RenderJSONLRecords(testkit.JSONLScriptRename.Records...))
	mustCycle(t, c, nil)
	if got := c.ChangedPosters(ctx); !reflect.DeepEqual(got, []string{testkit.JSONLBotOne}) {
		t.Fatalf("ChangedPosters after A->B->A = %v, want [bot one]", got)
	}
	reps, err := c.Posters(ctx, ingest.PosterRequest{IDs: []string{testkit.JSONLBotOne}})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, r := range reps {
		names = append(names, r.Name)
	}
	if want := []string{testkit.JSONLBotOneRenamed, testkit.JSONLBotOneName}; !reflect.DeepEqual(names, want) {
		t.Fatalf("Posters(bot one) names = %v, want B then A %v", names, want)
	}
	if got := c.ChangedPosters(ctx); len(got) != 0 {
		t.Errorf("ChangedPosters after the reports were taken = %v, want none", got)
	}
	reps, _ = c.Posters(ctx, ingest.PosterRequest{IDs: []string{testkit.JSONLBotOne, testkit.JSONLAuthorOnlyPoster}})
	if len(reps) != 1 || reps[0].Name != testkit.JSONLBotOneName {
		t.Errorf("Posters(bot one, author-only) = %+v, want bot one's current state only", reps)
	}

	restarted := connectorAt(t, path)
	mustCycle(t, restarted, nil)
	if got := restarted.ChangedPosters(ctx); !reflect.DeepEqual(got, wantRebuilt) {
		t.Errorf("ChangedPosters after a restart = %v, want %v", got, wantRebuilt)
	}
	reps, _ = restarted.Posters(ctx, ingest.PosterRequest{IDs: []string{testkit.JSONLBotOne}})
	if len(reps) != 1 || reps[0].Name != testkit.JSONLBotOneName {
		t.Errorf("rebuilt Posters(bot one) = %+v, want one report of the current state", reps)
	}
}

// TestConnector_AuthorNameAndPosterlessIDs: a message without
// author_name (or with an empty one) takes its author's current name
// from the poster records before it, so a message after a rename takes
// the new name while an earlier one keeps the old; an author with no
// poster record and no author_name gets none. Posterless authors and
// mentions are still reported on the message.
func TestConnector_AuthorNameAndPosterlessIDs(t *testing.T) {
	afterRename := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(1), testkit.JSONLBotOne, 20, testkit.JSONLTextFailure)
	posterless := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(2), testkit.JSONLAuthorOnlyPoster, 21, testkit.JSONLTextFailure)
	posterless.Mentions = []string{testkit.JSONLAuthorOnlyPoster, testkit.JSONLHuman}
	emptyName := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(3), testkit.JSONLHuman, 22, testkit.JSONLTextFailure)
	emptyName.Extra = map[string]any{"author_name": ""}
	data := append(testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain),
		testkit.RenderJSONLRecords(append(append([]testkit.JSONLRecord(nil), testkit.JSONLScriptRenameAway.Records...), afterRename, posterless, emptyName)...)...)

	v := mustCycle(t, newConnector(t, data), nil)
	byID := map[string]ingest.Message{}
	for _, m := range v.Msgs[testkit.JSONLChannelOne] {
		if m.Kind == ingest.MessageNew {
			byID[m.ID] = m
		}
	}
	cases := []struct {
		id, wantName string
	}{
		{testkit.JSONLMsgBotOneNoName, testkit.JSONLBotOneName},
		{testkit.JSONLScratchMessageID(1), testkit.JSONLBotOneRenamed},
		{testkit.JSONLScratchMessageID(2), ""},
		{testkit.JSONLScratchMessageID(3), testkit.JSONLHumanName},
		{testkit.JSONLMsgAuthorOnly, testkit.JSONLAuthorOnlyNameSeen},
	}
	for _, tc := range cases {
		m, ok := byID[tc.id]
		if !ok {
			t.Errorf("message %s not fetched", tc.id)
			continue
		}
		if m.AuthorName != tc.wantName {
			t.Errorf("message %s author name = %q, want %q", tc.id, m.AuthorName, tc.wantName)
		}
	}
	m := byID[testkit.JSONLScratchMessageID(2)]
	if m.AuthorID != testkit.JSONLAuthorOnlyPoster || !reflect.DeepEqual(m.MentionIDs, posterless.Mentions) {
		t.Errorf("posterless message author=%q mentions=%v, want %q and %v", m.AuthorID, m.MentionIDs, testkit.JSONLAuthorOnlyPoster, posterless.Mentions)
	}
}

// TestConnector_RefusesAnotherFormatOrVersion: an unknown version and a
// testingester corpus fail StartCycle with malformed_source at line 1,
// each with its own reason, and report nothing: no conversation, no
// poster, no change. A good file replaced by one drops the view read
// from it.
func TestConnector_RefusesAnotherFormatOrVersion(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		fixture testkit.JSONLFixtureName
		reason  string
	}{
		{testkit.JSONLFixtureUnknownVersion, jsonl.ReasonUnsupportedVersion},
		{testkit.JSONLFixtureTestingesterCorpus, jsonl.ReasonUnknownFormat},
	}
	for _, tc := range cases {
		t.Run(string(tc.fixture), func(t *testing.T) {
			path := sourcePath(t)
			writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
			c := connectorAt(t, path)
			mustCycle(t, c, nil)
			postersByID(t, c, ingest.PosterRequest{All: true})

			writeFile(t, path, testkit.JSONLFixtureBytes(t, tc.fixture))
			for _, conn := range []*jsonl.Connector{c, connectorAt(t, path)} {
				wantMalformed(t, "StartCycle", conn.StartCycle(ctx), 1, tc.reason)
				if convs, _ := conn.Conversations(ctx); len(convs) != 0 {
					t.Errorf("Conversations = %v, want none", convs)
				}
				if reps, _ := conn.Posters(ctx, ingest.PosterRequest{All: true}); len(reps) != 0 {
					t.Errorf("Posters = %v, want none", reps)
				}
				if got := conn.ChangedPosters(ctx); len(got) != 0 {
					t.Errorf("ChangedPosters = %v, want none", got)
				}
			}
		})
	}
}

// TestConnector_MissingOrUnreadableFileIsSourceUnavailable: a missing
// file, a directory and an unreadable file fail StartCycle with
// source_unavailable, so the runner refreshes no membership; the
// connector serves no Fetch, and reads again once the file is there.
func TestConnector_MissingOrUnreadableFileIsSourceUnavailable(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		breakFile func(t *testing.T, path string)
	}{
		{"missing", func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}},
		{"a directory", func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"unreadable", func(t *testing.T, path string) {
			if os.Geteuid() == 0 {
				t.Skip("root reads a mode-0 file")
			}
			if err := os.Chmod(path, 0); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := sourcePath(t)
			writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
			c := connectorAt(t, path)
			v := mustCycle(t, c, nil)

			tc.breakFile(t, path)
			wantClass(t, "StartCycle", c.StartCycle(ctx), ingest.ClassSourceUnavailable)
			_, err := c.Fetch(ctx, testkit.JSONLChannelOne, "")
			wantClass(t, "Fetch after a failed StartCycle", err, ingest.ClassInternal)
			_, err = runCycle(t, connectorAt(t, path), nil)
			wantClass(t, "StartCycle of a new connector", err, ingest.ClassSourceUnavailable)

			_ = os.Remove(path)
			writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
			again := mustCycle(t, c, v.Cursors)
			if !reflect.DeepEqual(again.Members, v.Members) {
				t.Errorf("membership once the file is back = %+v, want %+v", again.Members, v.Members)
			}
		})
	}
}

// TestConnector_PartialLastLine: a final line without its newline is
// read once it holds complete JSON, and is otherwise left for a later
// cycle; either way each record is served exactly once and the newline
// that later ends it starts no new line.
func TestConnector_PartialLastLine(t *testing.T) {
	first := testkit.JSONLMessage(testkit.JSONLChannelTwo, testkit.JSONLScratchMessageID(1), testkit.JSONLBotTwo, 20, testkit.JSONLTextFailure)
	second := testkit.JSONLMessage(testkit.JSONLChannelTwo, testkit.JSONLScratchMessageID(2), testkit.JSONLHuman, 21, testkit.JSONLTextFailure)
	line := first.Line()
	cut := len(line) / 2
	cases := []struct {
		name  string
		write string // appended before the first cycle
		rest  string // appended before the second cycle
		want1 []string
	}{
		{"incomplete JSON waits", line[:cut], line[cut:] + "\n" + second.Line() + "\n", nil},
		{"complete JSON without a newline is read", line, "\n" + second.Line() + "\n", newIDs(testkit.JSONLScratchMessageID(1))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := sourcePath(t)
			writeFile(t, path, append(testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain), tc.write...))
			c := connectorAt(t, path)
			base := mustCycle(t, c, nil)
			fixtureMsgs := 0
			for _, e := range testkit.JSONLExpectedItems {
				if e.Conversation == testkit.JSONLChannelTwo {
					fixtureMsgs++
				}
			}
			got := messageIDs(base.Msgs[testkit.JSONLChannelTwo])[fixtureMsgs:]
			if !reflect.DeepEqual(got, tc.want1) && !(len(got) == 0 && len(tc.want1) == 0) {
				t.Fatalf("first cycle new records = %v, want %v", got, tc.want1)
			}
			appendFile(t, path, []byte(tc.rest))
			next := mustCycle(t, c, base.Cursors)
			all := append(got, messageIDs(next.Msgs[testkit.JSONLChannelTwo])...)
			if want := newIDs(testkit.JSONLScratchMessageID(1), testkit.JSONLScratchMessageID(2)); !reflect.DeepEqual(all, want) {
				t.Fatalf("records across both cycles = %v, want each once %v", all, want)
			}

			// Line numbers stay physical: a bad record appended now is
			// the line after the header, the fixture and the two lines.
			bad := second
			bad.Extra = map[string]any{testkit.JSONLMalformedField: 1}
			appendFile(t, path, testkit.RenderJSONLRecords(bad))
			if err := c.StartCycle(context.Background()); err != nil {
				t.Fatalf("StartCycle: %v", err)
			}
			wantMalformed(t, "EndCycle", c.EndCycle(context.Background()), 1+len(testkit.JSONLMainRecords)+2+1, jsonl.ReasonUnknownField)
		})
	}
}

// TestConnector_FetchPagesAndCursors: Fetch serves at most the page
// size per page, reports caught up only on the last page, and a page
// sequence serves exactly the unpaged records; a cursor at the end
// serves nothing new, and a cursor the connector cannot match (garbage,
// or from content that changed) serves from the start.
func TestConnector_FetchPagesAndCursors(t *testing.T) {
	ctx := context.Background()
	data := testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain)
	whole := mustCycle(t, newConnector(t, data), nil)
	conv := testkit.JSONLChannelOne
	want := messageIDs(whole.Msgs[conv])

	c := newConnector(t, data, jsonl.WithPageSize(2))
	if err := c.StartCycle(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Conversations(ctx); err != nil {
		t.Fatal(err)
	}
	var got []string
	cur := ""
	for page := 1; ; page++ {
		res, err := c.Fetch(ctx, conv, cur)
		if err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if len(res.Messages) > 2 {
			t.Fatalf("page %d holds %d records, want at most 2", page, len(res.Messages))
		}
		got = append(got, messageIDs(res.Messages)...)
		last := len(got) == len(want)
		if res.CaughtUp != last {
			t.Fatalf("page %d caughtUp = %v after %d of %d records", page, res.CaughtUp, len(got), len(want))
		}
		cur = res.Cursor
		if last {
			break
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paged records = %v, want %v", got, want)
	}
	res, err := c.Fetch(ctx, conv, cur)
	if err != nil || len(res.Messages) != 0 || !res.CaughtUp || res.Cursor != cur {
		t.Errorf("Fetch at the end = %+v, %v; want nothing, caught up, same cursor", res, err)
	}
	res, err = c.Fetch(ctx, conv, "not-a-cursor")
	if err != nil || len(res.Messages) != 2 || res.Messages[0].ID != whole.Msgs[conv][0].ID {
		t.Errorf("Fetch(garbage cursor) = %+v, %v; want the first page from the start", res, err)
	}
	if err := c.EndCycle(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestConnector_ReReadFromTheStart: a restart (a new connector) rebuilds
// its view from the whole file and serves nothing before the stored
// cursors; a file that shrinks, or is rewritten or replaced without
// shrinking, is read again from the start, so stored cursors serve
// every record of the new file and its membership replaces the old.
func TestConnector_ReReadFromTheStart(t *testing.T) {
	t.Run("restart serves nothing before the stored cursors", func(t *testing.T) {
		path := sourcePath(t)
		writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMain))
		first := mustCycle(t, connectorAt(t, path), nil)
		v := mustCycle(t, connectorAt(t, path), first.Cursors)
		for conv, msgs := range v.Msgs {
			if len(msgs) != 0 {
				t.Errorf("%s re-served %v after a restart", conv, messageIDs(msgs))
			}
		}
		if !reflect.DeepEqual(v.Convs, first.Convs) || !reflect.DeepEqual(v.Members, first.Members) {
			t.Errorf("rebuilt view = %+v / %+v, want %+v / %+v", v.Convs, v.Members, first.Convs, first.Members)
		}
	})

	t.Run("same-length rewrite in place re-reads earlier records", func(t *testing.T) {
		conv := func(members ...string) testkit.JSONLRecord {
			return testkit.JSONLRecord{Kind: jsonl.KindConversation, ID: testkit.JSONLChannelOne, ConversationKind: string(ingest.ConversationPublicChannel), Members: members}
		}
		msg := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(1), testkit.JSONLBotOne, 1, testkit.JSONLTextFailure)
		more := testkit.JSONLMessage(testkit.JSONLChannelOne, testkit.JSONLScratchMessageID(2), testkit.JSONLBotOne, 2, testkit.JSONLTextFailure)
		path := sourcePath(t)
		writeFile(t, path, testkit.RenderJSONLFile(conv(testkit.JSONLBotOne, testkit.JSONLHuman), msg))
		c := connectorAt(t, path)
		before := mustCycle(t, c, nil)
		// Same byte length up to the old end, different members: only the
		// content fingerprint tells this rewrite from an append.
		changed := []string{testkit.JSONLBotOne, testkit.JSONLBotTwo}
		writeFile(t, path, testkit.RenderJSONLFile(conv(changed...), msg, more))
		after := mustCycle(t, c, before.Cursors)
		if got := after.Members[testkit.JSONLChannelOne].Members; !reflect.DeepEqual(got, changed) {
			t.Errorf("members after the rewrite = %v, want the rewritten %v", got, changed)
		}
		if got, want := messageIDs(after.Msgs[testkit.JSONLChannelOne]), newIDs(msg.ID, more.ID); !reflect.DeepEqual(got, want) {
			t.Errorf("records served after the rewrite = %v, want %v from the start", got, want)
		}
	})

	specMsgs := func(name testkit.JSONLFixtureName) []string {
		var ids []string
		for _, r := range testkit.JSONLFixture(name).Messages() {
			ids = append(ids, r.ID)
		}
		return newIDs(ids...)
	}
	cases := []struct {
		name        string
		to          testkit.JSONLFixtureName
		replace     bool
		wantMembers []string
	}{
		{"shrink in place", testkit.JSONLFixtureShrinkAfter, false, testkit.JSONLShrinkAfterMembers},
		{"shrink by replacement", testkit.JSONLFixtureShrinkAfter, true, testkit.JSONLShrinkAfterMembers},
		{"longer rewrite in place", testkit.JSONLFixtureReplaceLonger, false, testkit.JSONLReplaceLongerMembers},
		{"longer replacement", testkit.JSONLFixtureReplaceLonger, true, testkit.JSONLReplaceLongerMembers},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := sourcePath(t)
			writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureShrinkBefore))
			c := connectorAt(t, path)
			before := mustCycle(t, c, nil)
			changeFile(t, path, testkit.JSONLFixtureBytes(t, tc.to), tc.replace)
			after := mustCycle(t, c, before.Cursors)
			if got, want := messageIDs(after.Msgs[testkit.JSONLChannelOne]), specMsgs(tc.to); !reflect.DeepEqual(got, want) {
				t.Errorf("records served after the change = %v, want the new file's from the start %v", got, want)
			}
			if got := after.Members[testkit.JSONLChannelOne]; !got.Complete || !reflect.DeepEqual(got.Members, tc.wantMembers) {
				t.Errorf("membership after the change = %+v, want complete %v", got, tc.wantMembers)
			}
		})
	}
}

// TestConnector_FailedReReadKeepsListingWhatItDidNotReach: a good file,
// rewritten in place or replaced by one whose malformed line comes
// before a conversation's declaration, is re-read from the start and
// stops at that line. Conversations lists the conversation declared
// before the line, then the one the read did not reach, with its name
// and kind from the last successful read. The reached one's Membership
// is its report with the failure; the carried one's is the zero report
// with the failure, and its Fetch returns the failure; EndCycle returns
// the failure with its line. Further cycles on the same bad line keep
// carrying it, also across a header failure, which lists nothing. A
// new connector (a restart) has no previous read, so it lists only the
// reached one; a fixed file that no longer declares the carried one
// lists only what it declares.
func TestConnector_FailedReReadKeepsListingWhatItDidNotReach(t *testing.T) {
	ctx := context.Background()
	reached := ingest.Conversation{ID: testkit.JSONLChannelOne, Name: testkit.JSONLChannelOneName, Kind: ingest.ConversationPublicChannel}
	carried := ingest.Conversation{ID: testkit.JSONLChannelTwo, Name: testkit.JSONLChannelTwoName, Kind: ingest.ConversationPrivateChannel}
	line, reason := testkit.JSONLMalformedLineNumber, jsonl.ReasonUnknownField
	bad := testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMalformedLine)
	var withoutCarried []testkit.JSONLRecord
	for _, r := range testkit.JSONLFixture(testkit.JSONLFixtureMalformedLineFixed).Records {
		if r.Kind != jsonl.KindConversation || r.ID != carried.ID {
			withoutCarried = append(withoutCarried, r)
		}
	}

	// failedCycle runs one cycle over the bad file; carries says whether
	// the connector still lists the conversation the read did not reach.
	failedCycle := func(t *testing.T, c *jsonl.Connector, carriedCursor string, carries bool) {
		t.Helper()
		if err := c.StartCycle(ctx); err != nil {
			t.Fatalf("StartCycle: %v", err)
		}
		want := []ingest.Conversation{reached}
		if carries {
			want = append(want, carried)
		}
		if convs, _ := c.Conversations(ctx); !reflect.DeepEqual(convs, want) {
			t.Errorf("Conversations = %+v, want %+v", convs, want)
		}
		rep, err := c.Membership(ctx, reached.ID)
		wantMalformed(t, "Membership(reached)", err, line, reason)
		if !rep.Complete || !reflect.DeepEqual(rep.Members, testkit.JSONLMalformedMembersAtFailure) {
			t.Errorf("Membership(reached) = %+v, want complete %v", rep, testkit.JSONLMalformedMembersAtFailure)
		}
		res, err := c.Fetch(ctx, reached.ID, "")
		if got := messageIDs(res.Messages); err != nil || !reflect.DeepEqual(got, newIDs(testkit.JSONLMsgMalformedBefore)) {
			t.Errorf("Fetch(reached) = %v, %v; want the message before the bad line", got, err)
		}
		if carries {
			rep, err = c.Membership(ctx, carried.ID)
			wantMalformed(t, "Membership(carried)", err, line, reason)
			if !reflect.DeepEqual(rep, ingest.MembershipReport{}) {
				t.Errorf("Membership(carried) = %+v, want the zero report", rep)
			}
			res, err = c.Fetch(ctx, carried.ID, carriedCursor)
			wantMalformed(t, "Fetch(carried)", err, line, reason)
			if !reflect.DeepEqual(res, ingest.FetchResult{}) {
				t.Errorf("Fetch(carried) = %+v, want nothing", res)
			}
		}
		wantMalformed(t, "EndCycle", c.EndCycle(ctx), line, reason)
	}

	for _, replace := range []bool{false, true} {
		name := "rewritten in place"
		if replace {
			name = "replaced"
		}
		t.Run(name, func(t *testing.T) {
			path := sourcePath(t)
			writeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureMalformedLineFixed))
			c := connectorAt(t, path)
			good := mustCycle(t, c, nil)
			if want := []ingest.Conversation{reached, carried}; !reflect.DeepEqual(good.Convs, want) {
				t.Fatalf("good read lists %+v, want %+v", good.Convs, want)
			}
			cur := good.Cursors[carried.ID]

			changeFile(t, path, bad, replace)
			failedCycle(t, c, cur, true)
			failedCycle(t, c, cur, true)

			changeFile(t, path, testkit.JSONLFixtureBytes(t, testkit.JSONLFixtureUnknownVersion), replace)
			wantMalformed(t, "StartCycle of an unknown version", c.StartCycle(ctx), 1, jsonl.ReasonUnsupportedVersion)
			if convs, _ := c.Conversations(ctx); len(convs) != 0 {
				t.Errorf("Conversations after a header failure = %+v, want none", convs)
			}
			changeFile(t, path, bad, replace)
			failedCycle(t, c, cur, true)

			failedCycle(t, connectorAt(t, path), "", false)

			changeFile(t, path, testkit.RenderJSONLFile(withoutCarried...), replace)
			if v := mustCycle(t, c, good.Cursors); !reflect.DeepEqual(v.Convs, []ingest.Conversation{reached}) {
				t.Errorf("fixed file without the carried declaration lists %+v, want only %+v", v.Convs, reached)
			}
		})
	}
}
