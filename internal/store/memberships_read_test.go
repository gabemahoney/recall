package store_test

// Scope: the conversation restriction of the membership reads
// (memberships_read.go; empty visible set), over the
// testkit membership seed: ListPosterConversations and
// ListConversationMembers return no row and no "more" under a restricted
// value whose set is empty (nil or not), names only a conversation that
// exists nowhere, names only conversations outside the read's answer
// (one the poster left, another poster's, the same native ID under the
// other instance) or holds only a key with an empty scope. The same read
// unrestricted, or restricted to a set holding its answer, returns every
// row, so a read that ignored the restriction fails. A conversation
// outside the set and one that exists nowhere give the same result.
//
// Not here: content, current-only rows, ordering and keyset paging, which
// internal/core/membership_test.go pins through the core operations; the
// predicate's mechanics on items and chunks (visibility_items_test.go,
// visibility_chunks_test.go).

import (
	"context"
	"reflect"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// readLimitMR is the page size of every read: one page holds any answer.
const readLimitMR = 100

// readMR is one membership read under a restriction, returning the keys
// of its rows (references or poster IDs) and whether more exist.
type readMR struct {
	name string
	run  func(t *testing.T, s *store.Store, r store.ConversationRestriction) ([]string, bool)
	// answer is the read's rows unrestricted; answerKeys a restriction
	// holding exactly the answer's conversations.
	answer     []string
	answerKeys []store.ConversationKey
}

func keyMR(instance, native string) store.ConversationKey {
	return store.ConversationKey{Source: instance, Scope: native}
}

func posterConversationsMR(poster string) func(t *testing.T, s *store.Store, r store.ConversationRestriction) ([]string, bool) {
	return func(t *testing.T, s *store.Store, r store.ConversationRestriction) ([]string, bool) {
		t.Helper()
		rows, more, err := s.ListPosterConversations(context.Background(), poster, r, "", readLimitMR)
		if err != nil {
			t.Fatalf("ListPosterConversations(%s): %v", poster, err)
		}
		out := []string{}
		for _, row := range rows {
			out = append(out, row.Ref)
		}
		return out, more
	}
}

func conversationMembersMR(ref string, humansOnly bool) func(t *testing.T, s *store.Store, r store.ConversationRestriction) ([]string, bool) {
	return func(t *testing.T, s *store.Store, r store.ConversationRestriction) ([]string, bool) {
		t.Helper()
		rows, more, err := s.ListConversationMembers(context.Background(), ref, r, humansOnly, "", readLimitMR)
		if err != nil {
			t.Fatalf("ListConversationMembers(%s): %v", ref, err)
		}
		out := []string{}
		for _, row := range rows {
			out = append(out, row.PosterID)
		}
		return out, more
	}
}

// TestMembershipReads_EmptySetRestriction: per read, the restrictions
// that admit none of its rows return nothing, and the two that admit all
// of them return every row.
func TestMembershipReads_EmptySetRestriction(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	testkit.SeedMemberships(t, h.Store)

	var hubRefs []string
	for _, c := range testkit.MembershipSeedHubConversations {
		hubRefs = append(hubRefs, c.Conversation)
	}
	var commonsMembers []string
	for _, m := range testkit.MembershipSeedCommonsMembers {
		commonsMembers = append(commonsMembers, m.PosterID)
	}
	w := testkit.MembershipSeedInstance
	reads := []readMR{
		{"poster conversations of the hub", posterConversationsMR(testkit.MembershipSeedHubID), hubRefs, []store.ConversationKey{
			keyMR(w, testkit.MembershipSeedCommons), keyMR(w, testkit.MembershipSeedAnnex), keyMR(w, testkit.MembershipSeedDM),
			keyMR(w, testkit.MembershipSeedGroupDM), keyMR(w, testkit.MembershipSeedLowlands),
		}},
		{"conversation members of the commons", conversationMembersMR(testkit.MembershipSeedCommonsRef, false), commonsMembers, []store.ConversationKey{
			keyMR(w, testkit.MembershipSeedCommons),
		}},
		{"human members of the commons", conversationMembersMR(testkit.MembershipSeedCommonsRef, true), testkit.MembershipSeedCommonsHumanIDs, []store.ConversationKey{keyMR(w, testkit.MembershipSeedCommons)}},
	}
	// None of these admits a row of either read: the hub left the former
	// channel, the harbor is the other instance's (with the commons'
	// native ID), and the nonexistent conversation exists nowhere.
	empty := []struct {
		name string
		r    store.ConversationRestriction
	}{
		{"nil set", store.RestrictToConversations(nil)},
		{"empty set", store.RestrictToConversations([]store.ConversationKey{})},
		{"only a nonexistent conversation", store.RestrictToConversations([]store.ConversationKey{keyMR(w, testkit.NonexistentConversation)})},
		{"only conversations outside the answer", store.RestrictToConversations([]store.ConversationKey{
			keyMR(w, testkit.MembershipSeedFormer), keyMR(testkit.MembershipSeedInstanceOther, testkit.MembershipSeedHarbor),
		})},
		{"only a key with an empty scope", store.RestrictToConversations([]store.ConversationKey{keyMR(w, "")})},
	}
	for _, rd := range reads {
		// Premise: the answer is not empty, so an empty result proves the
		// restriction applied.
		if len(rd.answer) == 0 {
			t.Fatalf("premise: %s has no rows", rd.name)
		}
		for _, tc := range []struct {
			name string
			r    store.ConversationRestriction
		}{{"unrestricted", store.Unrestricted()}, {"restricted to the answer", store.RestrictToConversations(rd.answerKeys)}} {
			t.Run(rd.name+"/"+tc.name, func(t *testing.T) {
				got, more := rd.run(t, h.Store, tc.r)
				if !reflect.DeepEqual(got, rd.answer) || more {
					t.Errorf("rows %v (more %v), want %v", got, more, rd.answer)
				}
			})
		}
		for _, tc := range empty {
			t.Run(rd.name+"/"+tc.name, func(t *testing.T) {
				if got, more := rd.run(t, h.Store, tc.r); len(got) != 0 || more {
					t.Errorf("rows %v (more %v), want none", got, more)
				}
			})
		}
	}
}

// TestMembershipReads_InvisibleMatchesNonexistent: the members of a
// populated conversation outside the restriction and of one that exists
// nowhere are the same value, rows and "more" alike, under a set, under
// the empty set, and (for the nonexistent one) unrestricted.
func TestMembershipReads_InvisibleMatchesNonexistent(t *testing.T) {
	h := testkit.OpenEmptyStore(t)
	testkit.SeedMemberships(t, h.Store)
	ctx := context.Background()
	commonsOnly := store.RestrictToConversations([]store.ConversationKey{keyMR(testkit.MembershipSeedInstance, testkit.MembershipSeedCommons)})
	type resultMR struct {
		rows []store.ConversationMemberRow
		more bool
	}
	read := func(ref string, r store.ConversationRestriction) resultMR {
		rows, more, err := h.Store.ListConversationMembers(ctx, ref, r, false, "", readLimitMR)
		if err != nil {
			t.Fatalf("ListConversationMembers(%s): %v", ref, err)
		}
		return resultMR{rows, more}
	}
	if got := read(testkit.MembershipSeedAnnexRef, store.Unrestricted()); len(got.rows) == 0 {
		t.Fatalf("premise: the annex has no members unrestricted")
	}
	want := read(testkit.MembershipSeedNonexistentRef, store.Unrestricted())
	for _, tc := range []struct {
		name string
		got  resultMR
	}{
		{"invisible, under a set", read(testkit.MembershipSeedAnnexRef, commonsOnly)},
		{"invisible, under the empty set", read(testkit.MembershipSeedAnnexRef, store.RestrictToConversations(nil))},
		{"nonexistent, under a set", read(testkit.MembershipSeedNonexistentRef, commonsOnly)},
		{"nonexistent, under the empty set", read(testkit.MembershipSeedNonexistentRef, store.RestrictToConversations(nil))},
	} {
		if !reflect.DeepEqual(tc.got, want) {
			t.Errorf("%s: %+v, want the nonexistent conversation's %+v", tc.name, tc.got, want)
		}
	}
}
