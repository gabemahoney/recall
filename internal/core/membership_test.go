package core_test

// Scope: the core membership reads,
// the one implementation behind `recall poster conversations`,
// `recall conversation members` and their MCP tools, tested here with
// explicit decisions (testkit.OpenVisibility and the membership seed's
// restricted decisions), independent of the caller gate and the
// bindings, through both entry points of each operation
// (PosterConversations and PosterConversationsStateDir;
// ConversationMembers and ConversationMembersStateDir), over the testkit
// membership seed (testkit/membership_seed.go):
//
//   - poster conversations: only current memberships, within the
//     decision's visible set (open: all); every entry field, with
//     first- and last-seen as RFC 3339 UTC; bytewise reference order; an
//     unknown poster and a poster current nowhere give the empty page;
//   - conversation members: current members only, every entry field
//     with unfiltered is_bot and gone always present (tri-state), gone members
//     listed with gone true; bytewise poster-ID order; a conversation
//     outside the visible set, a nonexistent one and any read under the
//     empty visible set give equal structs and identical JSON;
//   - the shared pagination contract on both: k and max_total defaults
//     and bounds, has_more, more_beyond_budget, no cursor on the final
//     page, chains at small k that never repeat or skip, and counts and
//     has_more that never include an invisible entry; each page's cursor
//     carries its own operation tag, the positional, k, max_total, the
//     delivered count and the last delivered key;
//   - validation: a malformed or missing positional, k and max_total out
//     of bounds, fresh parameters beside a cursor (naming the offenders)
//     and an undecodable cursor, each before the state-dir entry point
//     opens the store;
//   - a call without a decision fails with no data, before validation
//     and before the store is opened.
//
// Not here: the caller checks and what each caller state sees
// (caller_visibility_test.go, the read path x caller state table); the
// cursor codec and its operation binding (cursor_test.go); the store's
// empty-set restriction (internal/store/memberships_read_test.go);
// surfaces, parity, cursors across surfaces and callers, and the
// end-to-end matrix (test/acceptance).
//
// Helpers use the MB suffix. jsonObjectPR and cursorWireBody are shared
// from their own files.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// The shared pagination contract's numbers, stated here rather than read
// from core, so a changed default or bound fails.
const (
	wantDefaultKMB        = 25
	wantDefaultMaxTotalMB = 100
	wantMaxKMB            = 1000
)

// maxChainPagesMB bounds a chain walk, so a cursor that never ends fails
// instead of hanging.
const maxChainPagesMB = 1000

func intPtrMB(v int) *int       { return &v }
func strPtrMB(v string) *string { return &v }

// seedMB opens an empty store holding the base membership seed.
func seedMB(t *testing.T) *testkit.Handle {
	t.Helper()
	h := testkit.OpenEmptyStore(t)
	testkit.SeedMemberships(t, h.Store)
	return h
}

// ---------------------------------------------------------------------------
// The two operations behind one shape
// ---------------------------------------------------------------------------

// reqMB is one membership request: a positional (nil when absent), k,
// max_total and a cursor.
type reqMB struct {
	positional *string
	humansOnly *bool
	k, max     *int
	cursor     string
}

// pageMB is one page of either operation: the entries' sort keys
// (reference or poster ID), the typed results, the page fields and the
// page's JSON.
type pageMB struct {
	keys        []string
	results     any
	hasMore     bool
	beyond      bool
	cursor      *string
	json        []byte
	resultsNull bool
}

// opMB is one entry point of one operation.
type opMB struct {
	// op is "poster conversations" or "conversation members"; entry is
	// the entry point's name.
	op, entry string
	// positional is the request's positional parameter.
	positional core.PosterParam
	// cursorOp is the operation tag of the op's cursors.
	cursorOp core.CursorOp
	// stateDir marks the state-dir entry point: it reads dir, not h.
	stateDir bool
	call     func(t *testing.T, h *testkit.Handle, dir string, r reqMB, vis core.Visibility) (*pageMB, error)
	// decode decodes one of the op's cursors to its positional, k,
	// max_total, delivered count and last key.
	decode func(tok string) (positional string, k, max, delivered int, after string, err error)
}

// pageOfMB converts a typed page; v is the page pointer, nil when the
// call failed.
func pageOfMB(t *testing.T, v any, results any, keys []string, hasMore, beyond bool, cursor *string) *pageMB {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	var raw struct{ Results json.RawMessage }
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatalf("unmarshal %s: %v", b, err)
	}
	return &pageMB{keys: keys, results: results, hasMore: hasMore, beyond: beyond, cursor: cursor, json: b, resultsNull: string(raw.Results) == "null"}
}

func posterConversationsPageMB(t *testing.T, p *core.PosterConversationsPage, err error) (*pageMB, error) {
	t.Helper()
	if p == nil {
		return nil, err
	}
	keys := make([]string, 0, len(p.Results))
	for _, r := range p.Results {
		keys = append(keys, r.Conversation)
	}
	return pageOfMB(t, p, p.Results, keys, p.HasMore, p.MoreBeyondBudget, p.NextCursor), err
}

func conversationMembersPageMB(t *testing.T, p *core.ConversationMembersPage, err error) (*pageMB, error) {
	t.Helper()
	if p == nil {
		return nil, err
	}
	keys := make([]string, 0, len(p.Results))
	for _, r := range p.Results {
		keys = append(keys, r.PosterID)
	}
	return pageOfMB(t, p, p.Results, keys, p.HasMore, p.MoreBeyondBudget, p.NextCursor), err
}

// opsMB are the four entry points: each operation on its store and its
// state-dir entry point.
func opsMB() []opMB {
	ctx := context.Background()
	pcReq := func(r reqMB) core.PosterConversationsRequest {
		return core.PosterConversationsRequest{PosterID: r.positional, K: r.k, MaxTotal: r.max, Cursor: r.cursor}
	}
	cmReq := func(r reqMB) core.ConversationMembersRequest {
		return core.ConversationMembersRequest{Conversation: r.positional, K: r.k, MaxTotal: r.max, Cursor: r.cursor, HumansOnly: r.humansOnly}
	}
	pcDecode := func(tok string) (string, int, int, int, string, error) {
		p, err := core.DecodePosterConversationsCursor(tok)
		if err != nil {
			return "", 0, 0, 0, "", err
		}
		return p.PosterID, p.K, p.MaxTotal, p.Delivered, p.After, nil
	}
	cmDecode := func(tok string) (string, int, int, int, string, error) {
		p, err := core.DecodeConversationMembersCursor(tok)
		if err != nil {
			return "", 0, 0, 0, "", err
		}
		return p.Conversation, p.K, p.MaxTotal, p.Delivered, p.After, nil
	}
	const pc, cm = "poster conversations", "conversation members"
	return []opMB{
		{pc, "PosterConversations", core.PosterParamPosterID, core.CursorOpPosterConversations, false,
			func(t *testing.T, h *testkit.Handle, _ string, r reqMB, vis core.Visibility) (*pageMB, error) {
				p, err := core.PosterConversations(ctx, h.Store, pcReq(r), vis)
				return posterConversationsPageMB(t, p, err)
			}, pcDecode},
		{pc, "PosterConversationsStateDir", core.PosterParamPosterID, core.CursorOpPosterConversations, true,
			func(t *testing.T, _ *testkit.Handle, dir string, r reqMB, vis core.Visibility) (*pageMB, error) {
				p, err := core.PosterConversationsStateDir(ctx, dir, pcReq(r), vis)
				return posterConversationsPageMB(t, p, err)
			}, pcDecode},
		{cm, "ConversationMembers", core.PosterParamConversation, core.CursorOpConversationMembers, false,
			func(t *testing.T, h *testkit.Handle, _ string, r reqMB, vis core.Visibility) (*pageMB, error) {
				p, err := core.ConversationMembers(ctx, h.Store, cmReq(r), vis)
				return conversationMembersPageMB(t, p, err)
			}, cmDecode},
		{cm, "ConversationMembersStateDir", core.PosterParamConversation, core.CursorOpConversationMembers, true,
			func(t *testing.T, _ *testkit.Handle, dir string, r reqMB, vis core.Visibility) (*pageMB, error) {
				p, err := core.ConversationMembersStateDir(ctx, dir, cmReq(r), vis)
				return conversationMembersPageMB(t, p, err)
			}, cmDecode},
	}
}

// opsOfMB is the entry points of the named operation.
func opsOfMB(op string) []opMB {
	var out []opMB
	for _, o := range opsMB() {
		if o.op == op {
			out = append(out, o)
		}
	}
	return out
}

// runMB calls o on h (its state directory for the state-dir entry point)
// and checks the page invariants of a successful call.
func (o opMB) runMB(t *testing.T, h *testkit.Handle, r reqMB, vis core.Visibility) *pageMB {
	t.Helper()
	p, err := o.call(t, h, h.StateDir, r, vis)
	if err != nil {
		t.Fatalf("%s: %v", o.entry, err)
	}
	checkPageMB(t, o.entry, p)
	return p
}

// checkPageMB asserts the shared page shape: results (a list, never
// null), has_more and more_beyond_budget on every page, a cursor exactly
// when has_more, more_beyond_budget only on a terminal page, nothing
// else.
func checkPageMB(t *testing.T, what string, p *pageMB) {
	t.Helper()
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(p.json, &obj); err != nil {
		t.Fatalf("%s: unmarshal page %s: %v", what, p.json, err)
	}
	want := []string{"has_more", "more_beyond_budget", "results"}
	if p.hasMore {
		want = []string{"cursor", "has_more", "more_beyond_budget", "results"}
	}
	if got := slices.Sorted(maps.Keys(obj)); !slices.Equal(got, want) {
		t.Errorf("%s: page keys %v, want %v", what, got, want)
	}
	if p.resultsNull {
		t.Errorf("%s: results is null, want a list", what)
	}
	if (p.cursor != nil) != p.hasMore {
		t.Errorf("%s: cursor present %v with has_more %v, want present iff has_more", what, p.cursor != nil, p.hasMore)
	}
	if p.beyond && p.hasMore {
		t.Errorf("%s: more_beyond_budget on a page with has_more", what)
	}
}

// positionalMB is the op's well-formed positional with entries in the
// base seed: the hub, or the commons.
func (o opMB) positionalMB() string {
	if o.positional == core.PosterParamPosterID {
		return testkit.MembershipSeedHubID
	}
	return testkit.MembershipSeedCommonsRef
}

// dirMB is where o runs a call that must not reach the store: an absent
// state directory for the state-dir entry point (it must stay absent),
// otherwise h's.
func (o opMB) dirMB(t *testing.T, h *testkit.Handle) string {
	if o.stateDir {
		return filepath.Join(t.TempDir(), "absent")
	}
	return h.StateDir
}

// assertAbsentMB checks dir was not created.
func assertAbsentMB(t *testing.T, o opMB, dir string) {
	t.Helper()
	if o.stateDir {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s created the state directory before failing (stat: %v)", o.entry, err)
		}
	}
}

// chainMB walks a chain from the fresh request r to its end and returns
// its pages. Every cursor is checked against the chain state: the op's
// own tag on the wire, the positional, the resolved k and max_total
// (wantK, wantMax), the count delivered so far and the last delivered
// key.
func (o opMB) chainMB(t *testing.T, h *testkit.Handle, r reqMB, vis core.Visibility, wantK, wantMax int) []*pageMB {
	t.Helper()
	positional := *r.positional
	var pages []*pageMB
	delivered := 0
	for {
		if len(pages) == maxChainPagesMB {
			t.Fatalf("%s: chain longer than %d pages", o.entry, maxChainPagesMB)
		}
		p := o.runMB(t, h, r, vis)
		pages = append(pages, p)
		delivered += len(p.keys)
		if p.cursor == nil {
			return pages
		}
		if len(p.keys) == 0 {
			t.Fatalf("%s: a page with has_more delivered nothing", o.entry)
		}
		last := p.keys[len(p.keys)-1]
		var wire struct{ Op string }
		if err := json.Unmarshal(cursorWireBody(t, *p.cursor), &wire); err != nil || wire.Op != string(o.cursorOp) {
			t.Fatalf("%s: cursor tag %q (%v), want %q", o.entry, wire.Op, err, o.cursorOp)
		}
		pos, k, max, del, after, err := o.decode(*p.cursor)
		if err != nil {
			t.Fatalf("%s: decode its own cursor: %v", o.entry, err)
		}
		if pos != positional || k != wantK || max != wantMax || del != delivered || after != last {
			t.Fatalf("%s: cursor carries (%q, k %d, max_total %d, delivered %d, after %q), want (%q, %d, %d, %d, %q)",
				o.entry, pos, k, max, del, after, positional, wantK, wantMax, delivered, last)
		}
		r = reqMB{cursor: *p.cursor}
	}
}

// ---------------------------------------------------------------------------
// Content
// ---------------------------------------------------------------------------

// entryKeysMB returns the key set of every entry of p's results.
func entryKeysMB(t *testing.T, p *pageMB) []map[string]json.RawMessage {
	t.Helper()
	var raw struct {
		Results []map[string]json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(p.json, &raw); err != nil {
		t.Fatalf("unmarshal %s: %v", p.json, err)
	}
	return raw.Results
}

// TestMembershipReads_PosterConversations: one page holding the whole answer,
// on both entry points: exactly the poster's current memberships within
// the decision's visible set, ascending bytewise by reference, each with
// its reference, current name (null when unknown), kind and the
// membership's first- and last-seen as RFC 3339 UTC.
func TestMembershipReads_PosterConversations(t *testing.T) {
	h := seedMB(t)
	refs := func(es []core.PosterConversation) []string {
		var out []string
		for _, e := range es {
			out = append(out, e.Conversation)
		}
		return out
	}
	// Premise: bytewise order is not the case-insensitive one, and the
	// overlap is a strict part of the hub's memberships.
	if slices.Equal(refs(testkit.MembershipSeedHubConversations), testkit.MembershipSeedHubConversationsCaseInsensitive) {
		t.Fatalf("premise: the hub's bytewise order equals its case-insensitive order")
	}
	if n := len(testkit.MembershipSeedHubOverlap); n == 0 || n == len(testkit.MembershipSeedHubConversations) {
		t.Fatalf("premise: the overlap holds %d of the hub's %d memberships", n, len(testkit.MembershipSeedHubConversations))
	}
	hub := testkit.MembershipSeedHubConversations
	cases := []struct {
		name   string
		poster string
		vis    core.Visibility
		want   []core.PosterConversation
	}{
		{"open: every current membership, not the one left nor another instance's", testkit.MembershipSeedHubID, testkit.OpenVisibility, hub},
		{"restricted: only the overlap with the visible set", testkit.MembershipSeedHubID, testkit.MembershipSeedOverlapVisibility, testkit.MembershipSeedHubOverlap},
		{"empty visible set: empty page", testkit.MembershipSeedHubID, testkit.MembershipSeedEmptyVisibility, nil},
		{"same native ID under the other instance: that poster's own", testkit.MembershipSeedOtherHubID, testkit.OpenVisibility, testkit.MembershipSeedOtherHubConversations},
		{"poster with no poster report", testkit.MembershipSeedUnreportedID, testkit.OpenVisibility, []core.PosterConversation{hub[0], hub[3]}},
		{"poster that left every conversation: empty page", testkit.MembershipSeedLeaverID, testkit.OpenVisibility, nil},
		{"unknown poster: empty page", testkit.MembershipSeedAbsentID, testkit.OpenVisibility, nil},
	}
	wantKeys := []string{"conversation", "current_name", "first_seen", "kind", "last_seen"}
	for _, o := range opsOfMB("poster conversations") {
		for _, tc := range cases {
			t.Run(o.entry+"/"+tc.name, func(t *testing.T) {
				p := o.runMB(t, h, reqMB{positional: strPtrMB(tc.poster), k: intPtrMB(wantMaxKMB)}, tc.vis)
				want := tc.want
				if want == nil {
					want = []core.PosterConversation{}
				}
				if got := p.results.([]core.PosterConversation); !reflect.DeepEqual(got, want) {
					t.Errorf("results:\ngot  %+v\nwant %+v", got, want)
				}
				if p.hasMore || p.beyond {
					t.Errorf("has_more %v, more_beyond_budget %v on the whole answer", p.hasMore, p.beyond)
				}
				for i, e := range entryKeysMB(t, p) {
					if got := slices.Sorted(maps.Keys(e)); !slices.Equal(got, wantKeys) {
						t.Errorf("entry %d keys %v, want %v", i, got, wantKeys)
					}
					if i >= len(want) {
						continue
					}
					for key, at := range map[string]time.Time{"first_seen": want[i].FirstSeen, "last_seen": want[i].LastSeen} {
						var s string
						if err := json.Unmarshal(e[key], &s); err != nil || !strings.HasSuffix(s, "Z") {
							t.Errorf("entry %d %s = %s, want an RFC 3339 UTC string", i, key, e[key])
						}
						if parsed, err := time.Parse(time.RFC3339, s); err != nil || !parsed.Equal(at) {
							t.Errorf("entry %d %s = %q (%v), want %s", i, key, s, err, at.Format(time.RFC3339))
						}
					}
					if want[i].CurrentName == nil && string(e["current_name"]) != "null" {
						t.Errorf("entry %d current_name = %s, want null for a nameless conversation", i, e["current_name"])
					}
				}
			})
		}
	}
}

// TestMembershipReads_ConversationMembers: one page holding the whole answer,
// on both entry points: exactly the conversation's current members when
// the decision's visible set holds it, ascending bytewise by poster ID,
// each with its poster ID, current name and the tri-state is_bot and
// gone, all four keys always present (null when unknown); a gone member
// is listed with gone true.
func TestMembershipReads_ConversationMembers(t *testing.T) {
	h := seedMB(t)
	members := testkit.MembershipSeedCommonsMembers
	ids := func(es []core.ConversationMember) []string {
		var out []string
		for _, e := range es {
			out = append(out, e.PosterID)
		}
		return out
	}
	// Premise: bytewise order is not the case-insensitive one; the
	// commons has a gone member and a member with both flags unknown.
	if slices.Equal(ids(members), testkit.MembershipSeedCommonsMembersCaseInsensitive) {
		t.Fatalf("premise: the commons' bytewise order equals its case-insensitive order")
	}
	gone := slices.IndexFunc(members, func(m core.ConversationMember) bool { return m.Gone != nil && *m.Gone })
	unknown := slices.IndexFunc(members, func(m core.ConversationMember) bool { return m.IsBot == nil && m.Gone == nil && m.CurrentName == nil })
	if gone < 0 || unknown < 0 {
		t.Fatalf("premise: the commons lacks a gone member (%d) or an all-unknown member (%d)", gone, unknown)
	}
	bot := members[slices.IndexFunc(members, func(m core.ConversationMember) bool { return m.PosterID == testkit.MembershipSeedBotID })]
	cases := []struct {
		name string
		ref  string
		vis  core.Visibility
		want []core.ConversationMember
	}{
		{"open: every current member, not the leaver", testkit.MembershipSeedCommonsRef, testkit.OpenVisibility, members},
		{"restricted, visible: every current member", testkit.MembershipSeedCommonsRef, testkit.MembershipSeedOverlapVisibility, members},
		{"restricted, visible DM: its two members", testkit.MembershipSeedDMRef, testkit.MembershipSeedOverlapVisibility, testkit.MembershipSeedDMMembers},
		{"a conversation the hub left: its remaining member", testkit.MembershipSeedFormerRef, testkit.OpenVisibility, []core.ConversationMember{bot}},
		{"restricted, invisible: empty page", testkit.MembershipSeedAnnexRef, testkit.MembershipSeedOverlapVisibility, nil},
		{"empty visible set: empty page", testkit.MembershipSeedCommonsRef, testkit.MembershipSeedEmptyVisibility, nil},
		{"nonexistent: empty page", testkit.MembershipSeedNonexistentRef, testkit.OpenVisibility, nil},
	}
	wantKeys := []string{"current_name", "gone", "is_bot", "poster_id"}
	for _, o := range opsOfMB("conversation members") {
		for _, tc := range cases {
			t.Run(o.entry+"/"+tc.name, func(t *testing.T) {
				p := o.runMB(t, h, reqMB{positional: strPtrMB(tc.ref), k: intPtrMB(wantMaxKMB)}, tc.vis)
				want := tc.want
				if want == nil {
					want = []core.ConversationMember{}
				}
				if got := p.results.([]core.ConversationMember); !reflect.DeepEqual(got, want) {
					t.Errorf("results:\ngot  %s\nwant %s", jsonMB(t, got), jsonMB(t, want))
				}
				if p.hasMore || p.beyond {
					t.Errorf("has_more %v, more_beyond_budget %v on the whole answer", p.hasMore, p.beyond)
				}
				for i, e := range entryKeysMB(t, p) {
					if got := slices.Sorted(maps.Keys(e)); !slices.Equal(got, wantKeys) {
						t.Errorf("entry %d keys %v, want %v", i, got, wantKeys)
					}
					if i < len(want) && want[i].PosterID == members[unknown].PosterID {
						for _, k := range []string{"current_name", "is_bot", "gone"} {
							if string(e[k]) != "null" {
								t.Errorf("entry %d %s = %s, want null while unknown", i, k, e[k])
							}
						}
					}
					if i < len(want) && want[i].PosterID == members[gone].PosterID && string(e["gone"]) != "true" {
						t.Errorf("entry %d gone = %s, want true for a gone member", i, e["gone"])
					}
				}
			})
		}
	}
}

// jsonMB renders v for failure text.
func jsonMB(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return string(b)
}

// TestMembershipReads_EmptyPagesIndistinguishable: on both entry points of
// each operation, every empty answer is the same value with the same
// bytes. Conversation members of a conversation the visible set lacks (it
// exists and has members), of a nonexistent one under the open,
// restricted and empty decisions, and of a populated one under the empty
// visible set; poster conversations of an unknown poster, of one current
// nowhere, and of the hub under the empty visible set.
func TestMembershipReads_EmptyPagesIndistinguishable(t *testing.T) {
	h := seedMB(t)
	type readMB struct {
		name       string
		positional string
		vis        core.Visibility
	}
	reads := map[string][]readMB{
		"conversation members": {
			{"invisible, existing", testkit.MembershipSeedAnnexRef, testkit.MembershipSeedOverlapVisibility},
			{"nonexistent, open", testkit.MembershipSeedNonexistentRef, testkit.OpenVisibility},
			{"nonexistent, restricted", testkit.MembershipSeedNonexistentRef, testkit.MembershipSeedOverlapVisibility},
			{"nonexistent, empty visible set", testkit.MembershipSeedNonexistentRef, testkit.MembershipSeedEmptyVisibility},
			{"populated, empty visible set", testkit.MembershipSeedCommonsRef, testkit.MembershipSeedEmptyVisibility},
		},
		"poster conversations": {
			{"unknown poster", testkit.MembershipSeedAbsentID, testkit.OpenVisibility},
			{"poster current nowhere", testkit.MembershipSeedLeaverID, testkit.OpenVisibility},
			{"hub, empty visible set", testkit.MembershipSeedHubID, testkit.MembershipSeedEmptyVisibility},
		},
	}
	for _, o := range opsMB() {
		t.Run(o.entry, func(t *testing.T) {
			// Premise: the invisible conversation and the hub have entries
			// under the open decision.
			if p := o.runMB(t, h, reqMB{positional: strPtrMB(reads[o.op][0].positional)}, testkit.OpenVisibility); o.op == "conversation members" && len(p.keys) == 0 {
				t.Fatalf("premise: %s has no members under the open decision", reads[o.op][0].positional)
			}
			if p := o.runMB(t, h, reqMB{positional: strPtrMB(testkit.MembershipSeedHubID)}, testkit.OpenVisibility); o.op == "poster conversations" && len(p.keys) == 0 {
				t.Fatalf("premise: the hub has no conversations under the open decision")
			}
			var first *pageMB
			for _, r := range reads[o.op] {
				p := o.runMB(t, h, reqMB{positional: strPtrMB(r.positional)}, r.vis)
				if len(p.keys) != 0 || p.hasMore || p.beyond {
					t.Errorf("%s: %d entries, has_more %v, more_beyond_budget %v; want the empty page", r.name, len(p.keys), p.hasMore, p.beyond)
				}
				if first == nil {
					first = p
					continue
				}
				if !reflect.DeepEqual(p.results, first.results) || string(p.json) != string(first.json) {
					t.Errorf("%s: page %s differs from %s's %s", r.name, p.json, reads[o.op][0].name, first.json)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Pagination
// ---------------------------------------------------------------------------

// TestMembershipReads_Pagination: chains on both entry points of each
// operation, from a fresh request to the end, against the whole answer
// (want): the chain delivers want's first min(len(want), max_total)
// entries in order, never repeating or skipping one, in pages of k (the
// last possibly shorter); has_more and a cursor on every page but the
// last; more_beyond_budget on the last exactly when the budget cut
// entries off. Under the restricted decision the hub has three visible of
// five memberships, so a page of three, or a budget of three, that saw
// an invisible entry would report more. The bulk rows pin the k and
// max_total defaults and the upper bounds.
func TestMembershipReads_Pagination(t *testing.T) {
	base := seedMB(t)
	bulk := testkit.OpenEmptyStore(t)
	testkit.SeedMembershipBulk(t, bulk.Store)
	refs := func(es []core.PosterConversation) []string {
		var out []string
		for _, e := range es {
			out = append(out, e.Conversation)
		}
		return out
	}
	var members []string
	for _, m := range testkit.MembershipSeedCommonsMembers {
		members = append(members, m.PosterID)
	}
	hubAll, hubOverlap := refs(testkit.MembershipSeedHubConversations), refs(testkit.MembershipSeedHubOverlap)
	if testkit.MembershipSeedBulkCount <= wantDefaultMaxTotalMB {
		t.Fatalf("premise: the bulk set has %d entries, not more than the default max_total", testkit.MembershipSeedBulkCount)
	}

	type rowMB struct {
		name       string
		op         string
		h          *testkit.Handle
		positional string
		vis        core.Visibility
		k, max     *int
		want       []string
	}
	const pc, cm = "poster conversations", "conversation members"
	var rows []rowMB
	for _, k := range []int{1, 2, 3} {
		kp := intPtrMB(k)
		for _, r := range []rowMB{
			{"hub, open", pc, base, testkit.MembershipSeedHubID, testkit.OpenVisibility, kp, nil, hubAll},
			{"hub, restricted", pc, base, testkit.MembershipSeedHubID, testkit.MembershipSeedOverlapVisibility, kp, nil, hubOverlap},
			{"commons, open", cm, base, testkit.MembershipSeedCommonsRef, testkit.OpenVisibility, kp, nil, members},
			{"commons, restricted", cm, base, testkit.MembershipSeedCommonsRef, testkit.MembershipSeedOverlapVisibility, kp, nil, members},
		} {
			r.name = fmt.Sprintf("%s, k %d", r.name, k)
			rows = append(rows, r)
		}
	}
	rows = append(rows,
		rowMB{"hub, restricted, k the visible count: one page", pc, base, testkit.MembershipSeedHubID, testkit.MembershipSeedOverlapVisibility, intPtrMB(len(hubOverlap)), nil, hubOverlap},
		rowMB{"hub, restricted, budget the visible count: not cut", pc, base, testkit.MembershipSeedHubID, testkit.MembershipSeedOverlapVisibility, intPtrMB(2), intPtrMB(len(hubOverlap)), hubOverlap},
		rowMB{"hub, restricted, budget below the visible count: cut", pc, base, testkit.MembershipSeedHubID, testkit.MembershipSeedOverlapVisibility, intPtrMB(2), intPtrMB(2), hubOverlap},
		rowMB{"hub, open, budget 1", pc, base, testkit.MembershipSeedHubID, testkit.OpenVisibility, intPtrMB(1), intPtrMB(1), hubAll},
		rowMB{"commons, open, k 3, budget 5: cut", cm, base, testkit.MembershipSeedCommonsRef, testkit.OpenVisibility, intPtrMB(3), intPtrMB(5), members},
		rowMB{"commons, open, budget the member count: not cut", cm, base, testkit.MembershipSeedCommonsRef, testkit.OpenVisibility, intPtrMB(3), intPtrMB(len(members)), members},
	)
	for _, b := range []struct {
		op, positional string
		want           []string
	}{
		{pc, testkit.MembershipSeedBulkPosterID, testkit.MembershipSeedBulkConversationRefs},
		{cm, testkit.MembershipSeedBulkConversationRef, testkit.MembershipSeedBulkPosterIDs},
	} {
		n := len(b.want)
		rows = append(rows,
			rowMB{"bulk, defaults: pages of 25 cut at 100", b.op, bulk, b.positional, testkit.OpenVisibility, nil, nil, b.want},
			rowMB{"bulk, k at the maximum, budget at max int: one page", b.op, bulk, b.positional, testkit.OpenVisibility, intPtrMB(wantMaxKMB), intPtrMB(math.MaxInt), b.want},
			rowMB{"bulk, budget the entry count: not cut", b.op, bulk, b.positional, testkit.OpenVisibility, intPtrMB(wantMaxKMB), intPtrMB(n), b.want},
			rowMB{"bulk, budget one below the entry count: cut", b.op, bulk, b.positional, testkit.OpenVisibility, intPtrMB(wantMaxKMB), intPtrMB(n - 1), b.want},
			rowMB{"bulk, k 40 with the default budget", b.op, bulk, b.positional, testkit.OpenVisibility, intPtrMB(40), nil, b.want},
		)
	}

	for _, o := range opsMB() {
		for _, r := range rows {
			if r.op != o.op {
				continue
			}
			t.Run(o.entry+"/"+r.name, func(t *testing.T) {
				k, max := wantDefaultKMB, wantDefaultMaxTotalMB
				if r.k != nil {
					k = *r.k
				}
				if r.max != nil {
					max = *r.max
				}
				pages := o.chainMB(t, r.h, reqMB{positional: strPtrMB(r.positional), k: r.k, max: r.max}, r.vis, k, max)

				deliverable := min(len(r.want), max)
				var got []string
				for i, p := range pages {
					want := min(k, deliverable-len(got))
					if len(p.keys) != want {
						t.Errorf("page %d holds %d entries, want %d", i+1, len(p.keys), want)
					}
					got = append(got, p.keys...)
				}
				if !slices.Equal(got, r.want[:deliverable]) {
					t.Errorf("chain delivered %v, want %v", got, r.want[:deliverable])
				}
				last := pages[len(pages)-1]
				if wantBeyond := len(r.want) > max; last.beyond != wantBeyond || last.hasMore {
					t.Errorf("last page: has_more %v, more_beyond_budget %v; want false, %v", last.hasMore, last.beyond, wantBeyond)
				}
				for i, p := range pages[:len(pages)-1] {
					if p.beyond {
						t.Errorf("page %d: more_beyond_budget before the last page", i+1)
					}
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// Validation and the missing decision
// ---------------------------------------------------------------------------

// TestMembershipReads_Validation: on both entry points of each operation, a
// request that breaks a pre-read rule fails with no page: a malformed or
// missing positional, k or max_total out of bounds and an undecodable
// cursor with a validation or cursor error naming what broke, and fresh
// parameters beside a cursor with the conflict naming every offender in
// canonical order. The state-dir entry point fails before opening the
// store: its absent state directory stays absent.
func TestMembershipReads_Validation(t *testing.T) {
	h := seedMB(t)
	for _, o := range opsMB() {
		first := o.runMB(t, h, reqMB{positional: strPtrMB(o.positionalMB()), k: intPtrMB(1)}, testkit.OpenVisibility)
		if first.cursor == nil {
			t.Fatalf("premise: %s at k 1 issued no cursor", o.entry)
		}
		cur := *first.cursor
		type caseMB struct {
			name      string
			req       reqMB
			param     core.PosterParam   // a validation error naming it
			offenders []core.PosterParam // a cursor conflict naming them
			cursorErr bool               // a cursor error
		}
		cases := []caseMB{
			{name: "fresh request without the positional", req: reqMB{}, param: o.positional},
			{name: "k 0", req: reqMB{positional: strPtrMB(o.positionalMB()), k: intPtrMB(0)}, param: core.PosterParamK},
			{name: "k negative", req: reqMB{positional: strPtrMB(o.positionalMB()), k: intPtrMB(-1)}, param: core.PosterParamK},
			{name: "k above the maximum", req: reqMB{positional: strPtrMB(o.positionalMB()), k: intPtrMB(wantMaxKMB + 1)}, param: core.PosterParamK},
			{name: "max_total 0", req: reqMB{positional: strPtrMB(o.positionalMB()), max: intPtrMB(0)}, param: core.PosterParamMaxTotal},
			{name: "max_total negative", req: reqMB{positional: strPtrMB(o.positionalMB()), max: intPtrMB(-1)}, param: core.PosterParamMaxTotal},
			{name: "cursor with the positional", req: reqMB{cursor: cur, positional: strPtrMB(o.positionalMB())}, offenders: []core.PosterParam{o.positional}},
			{name: "cursor with k", req: reqMB{cursor: cur, k: intPtrMB(1)}, offenders: []core.PosterParam{core.PosterParamK}},
			{name: "cursor with every fresh parameter", req: reqMB{cursor: cur, positional: strPtrMB(o.positionalMB()), k: intPtrMB(1), max: intPtrMB(1)},
				offenders: []core.PosterParam{o.positional, core.PosterParamK, core.PosterParamMaxTotal}},
			{name: "undecodable cursor", req: reqMB{cursor: "not*a*cursor"}, cursorErr: true},
		}
		for _, m := range testkit.MembershipSeedMalformedIDs {
			cases = append(cases, caseMB{name: "malformed positional: " + m.Name, req: reqMB{positional: strPtrMB(m.Value)}, param: o.positional})
		}
		for _, tc := range cases {
			t.Run(o.entry+"/"+tc.name, func(t *testing.T) {
				dir := o.dirMB(t, h)
				p, err := o.call(t, h, dir, tc.req, testkit.OpenVisibility)
				if p != nil {
					t.Errorf("a rejected request returned a page: %s", p.json)
				}
				var verr *core.PosterValidationError
				var conflict *core.PosterCursorConflictError
				var cerr *core.CursorError
				switch {
				case tc.param != "":
					if !errors.As(err, &verr) || verr.Param != tc.param || !errors.Is(err, core.ErrPosterValidation) {
						t.Errorf("err = %v (%T), want a validation error naming %q", err, err, tc.param)
					}
				case tc.offenders != nil:
					if !errors.As(err, &conflict) || !slices.Equal(conflict.Offenders, tc.offenders) {
						t.Errorf("err = %v (%T), want a cursor conflict naming %v", err, err, tc.offenders)
					}
				case tc.cursorErr:
					if !errors.As(err, &cerr) || !errors.Is(err, core.ErrCursor) {
						t.Errorf("err = %v (%T), want a cursor error", err, err)
					}
				}
				assertAbsentMB(t, o, dir)
			})
		}
	}
}

// TestMembershipReads_MissingDecision: on both entry points of each operation,
// a call with no decision (the zero Visibility) fails with the
// missing-decision error and no page, whatever the request: a valid fresh
// one, a continuation, or a malformed one (the decision is checked before
// validation). The state-dir entry point fails before opening the store.
func TestMembershipReads_MissingDecision(t *testing.T) {
	h := seedMB(t)
	for _, o := range opsMB() {
		first := o.runMB(t, h, reqMB{positional: strPtrMB(o.positionalMB()), k: intPtrMB(1)}, testkit.OpenVisibility)
		if first.cursor == nil || len(first.keys) == 0 {
			t.Fatalf("premise: %s at k 1 delivered %d entries and cursor %v", o.entry, len(first.keys), first.cursor)
		}
		for _, tc := range []struct {
			name string
			req  reqMB
		}{
			{"valid fresh request", reqMB{positional: strPtrMB(o.positionalMB())}},
			{"continuation", reqMB{cursor: *first.cursor}},
			{"malformed positional", reqMB{positional: strPtrMB(testkit.MembershipSeedMalformedIDs[1].Value)}},
		} {
			for _, dir := range []struct {
				name string
				dir  func() string
			}{{"seeded", func() string { return h.StateDir }}, {"absent", func() string { return o.dirMB(t, h) }}} {
				if !o.stateDir && dir.name == "absent" {
					continue
				}
				t.Run(o.entry+"/"+tc.name+"/"+dir.name, func(t *testing.T) {
					d := dir.dir()
					p, err := o.call(t, h, d, tc.req, core.Visibility{})
					var miss *core.MissingVisibilityError
					if !errors.As(err, &miss) || !errors.Is(err, core.ErrVisibilityMissing) {
						t.Errorf("err = %v (%T), want the missing-decision error", err, err)
					}
					if p != nil {
						t.Errorf("a call without a decision returned a page: %s", p.json)
					}
					if dir.name == "absent" {
						assertAbsentMB(t, o, d)
					}
				})
			}
		}
	}
}

// TestMembershipReads_HumansOnly checks selection before paging and budget
// accounting, cursor retention, exact JSON omission, and false as unfiltered.
func TestMembershipReads_HumansOnly(t *testing.T) {
	h := seedMB(t)
	yes, no := true, false
	want := testkit.MembershipSeedCommonsHumanIDs
	for _, o := range opsOfMB("conversation members") {
		t.Run(o.entry, func(t *testing.T) {
			for _, budget := range []int{3, len(want)} {
				pages := o.chainMB(t, h, reqMB{positional: strPtrMB(testkit.MembershipSeedCommonsRef), humansOnly: &yes, k: intPtrMB(2), max: &budget}, testkit.MembershipSeedOverlapVisibility, 2, budget)
				var got []string
				for i, p := range pages {
					if n := min(2, budget-len(got)); len(p.keys) != n {
						t.Errorf("page %d size %d; want %d", i, len(p.keys), n)
					}
					got = append(got, p.keys...)
					for _, entry := range entryKeysMB(t, p) {
						if keys := slices.Sorted(maps.Keys(entry)); !slices.Equal(keys, []string{"current_name", "gone", "poster_id"}) {
							t.Errorf("entry keys %v", keys)
						}
						if string(entry["poster_id"]) == jsonMB(t, testkit.MembershipSeedGoneID) && string(entry["gone"]) != "true" {
							t.Error("gone human lost gone=true")
						}
					}
					if p.cursor != nil {
						st, err := core.DecodeConversationMembersCursor(*p.cursor)
						if err != nil || !st.HumansOnly {
							t.Fatalf("filter missing from cursor: %+v, %v", st, err)
						}
					}
				}
				if !slices.Equal(got, want[:budget]) {
					t.Errorf("chain = %v; want %v", got, want[:budget])
				}
				if last := pages[len(pages)-1]; last.hasMore || last.beyond != (budget < len(want)) {
					t.Errorf("terminal paging: more=%v beyond=%v", last.hasMore, last.beyond)
				}
			}
			r := reqMB{positional: strPtrMB(testkit.MembershipSeedCommonsRef), k: intPtrMB(2)}
			defaultPage := o.runMB(t, h, r, testkit.OpenVisibility)
			r.humansOnly = &no
			falsePage := o.runMB(t, h, r, testkit.OpenVisibility)
			if string(defaultPage.json) != string(falsePage.json) {
				t.Error("explicit false changed default output")
			}
			for _, value := range []*bool{&yes, &no} {
				dir := o.dirMB(t, h)
				p, err := o.call(t, h, dir, reqMB{cursor: *defaultPage.cursor, humansOnly: value}, testkit.OpenVisibility)
				var conflict *core.PosterCursorConflictError
				if p != nil || !errors.As(err, &conflict) || !slices.Equal(conflict.Offenders, []core.PosterParam{core.PosterParamHumansOnly}) {
					t.Fatalf("cursor conflict: page=%v err=%v", p, err)
				}
				assertAbsentMB(t, o, dir)
			}
			var emptyJSON string
			for _, tc := range []struct {
				ref string
				vis core.Visibility
			}{
				{testkit.MembershipSeedFormerRef, testkit.OpenVisibility}, // bot only
				{testkit.MembershipSeedAnnexRef, testkit.MembershipSeedOverlapVisibility},
				{testkit.MembershipSeedNonexistentRef, testkit.OpenVisibility},
				{testkit.MembershipSeedCommonsRef, testkit.MembershipSeedEmptyVisibility},
			} {
				p := o.runMB(t, h, reqMB{positional: &tc.ref, humansOnly: &yes}, tc.vis)
				if len(p.keys) != 0 || p.hasMore || p.beyond {
					t.Fatalf("expected empty filtered page: %s", p.json)
				}
				if emptyJSON != "" && string(p.json) != emptyJSON {
					t.Error("empty filtered pages differ")
				}
				emptyJSON = string(p.json)
			}
		})
	}
}
