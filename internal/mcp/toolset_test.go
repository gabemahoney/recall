package mcp

// Scope: the canonical tool-name collection (toolNames) is the SINGLE
// source of truth for BOTH registration and membership (SR-4.1). This
// file is the drift guard that pins that invariant end-to-end:
//
//   - the set of names a real in-process server advertises via tools/list
//     equals the canonical collection EXACTLY, in both directions, so a
//     tool registered without joining the collection (or a name added to
//     the collection without a registration) fails here;
//   - the in-package membership predicate (isRegisteredTool) agrees with
//     the collection — every member is registered, a mutated spelling is
//     not;
//   - the collection holds exactly the current tools, named through the
//     queryToolName/annotateToolName/statusToolName/posterListToolName/
//     posterGetToolName/posterLookupToolName/posterConversationsToolName/
//     conversationMembersToolName constants.
//
// It deliberately references tool names ONLY through those constants — no
// tool-name string literal appears anywhere in this file, so the test
// cannot silently agree with a drifted literal. It consumes the
// enforcement_test.go construction helpers (newEnforcementSession) and
// adds no store, listener, or fixture of its own.

import (
	"context"
	"sort"
	"testing"
	"time"
)

// TestToolset_ListMatchesCanonicalCollection drives a real in-process
// server (the same newSDKServer path the HTTP transport uses) and asserts
// the tools/list name set is EXACTLY the canonical collection. Set
// equality is checked in both directions: a name advertised but not in
// toolNames, or a name in toolNames but not advertised, fails. This is the
// registration↔collection drift guard — a hypothetical new tool wired
// into registrations without joining toolNames would not be registered
// (newSDKServer iterates toolNames), and a name added to toolNames without
// a registrations entry would panic at construction; either way the
// advertised set can never quietly diverge from the collection.
func TestToolset_ListMatchesCanonicalCollection(t *testing.T) {
	session, _ := newEnforcementSession(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}

	advertised := make([]string, 0, len(res.Tools))
	for _, tool := range res.Tools {
		advertised = append(advertised, tool.Name)
	}

	if !equalStringSets(advertised, toolNames) {
		t.Fatalf("tools/list drift: advertised %v, canonical collection %v", sorted(advertised), sorted(toolNames))
	}
}

// TestToolset_MembershipPredicateMatchesCollection pins isRegisteredTool as
// a faithful membership check over the canonical collection: every member
// name is registered, and a mutated spelling of a member (a plausible LLM
// typo) is not. The predicate and the registration path both read
// toolNames, so this guards the pair from diverging.
func TestToolset_MembershipPredicateMatchesCollection(t *testing.T) {
	for _, name := range toolNames {
		if !isRegisteredTool(name) {
			t.Errorf("isRegisteredTool(%q) = false; canonical collection member must be registered", name)
		}
		// A mutated spelling (trailing byte appended) must NOT be a member —
		// derived from the constant, not written as a literal.
		mutated := name + "x"
		if isRegisteredTool(mutated) {
			t.Errorf("isRegisteredTool(%q) = true; a mutated spelling must not be a member", mutated)
		}
	}

	if isRegisteredTool("") {
		t.Error(`isRegisteredTool("") = true; the empty name must not be a member`)
	}
}

// TestToolset_CollectionIsExactlyTheToolConstants pins the collection's
// contents to exactly the current tools (SR-8.1 added the poster reads and
// the membership reads),
// named through the existing constants — no tool-name literals and no
// count literal. If a constant is added to the collection (or one is
// dropped) without updating this expectation, the set-equality assertion
// fails, forcing the change to be deliberate.
func TestToolset_CollectionIsExactlyTheToolConstants(t *testing.T) {
	expected := []string{
		queryToolName, annotateToolName, statusToolName,
		posterListToolName, posterGetToolName, posterLookupToolName,
		posterConversationsToolName, conversationMembersToolName,
	}

	if !equalStringSets(toolNames, expected) {
		t.Fatalf("canonical collection is %v; expected exactly the tool-name constants %v",
			sorted(toolNames), sorted(expected))
	}

	// The constants must themselves be distinct — a collection built from
	// two equal constants would pass a naive length check but break
	// registration. Set equality above already implies this, but assert it
	// directly so the failure names the collision.
	seen := make(map[string]struct{}, len(expected))
	for _, name := range expected {
		if _, dup := seen[name]; dup {
			t.Errorf("duplicate tool-name constant %q", name)
		}
		seen[name] = struct{}{}
	}
}

// equalStringSets reports whether a and b contain the same names as sets —
// order-independent and duplicate-sensitive on count (both are expected to
// be duplicate-free tool-name collections). It is the both-directions
// equality the drift guard needs: a name present in one but not the other
// on either side makes it false.
func equalStringSets(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	counts := make(map[string]int, len(a))
	for _, s := range a {
		counts[s]++
	}
	for _, s := range b {
		counts[s]--
		if counts[s] < 0 {
			return false
		}
	}
	for _, n := range counts {
		if n != 0 {
			return false
		}
	}
	return true
}

// sorted returns a sorted copy for stable, readable failure output.
func sorted(in []string) []string {
	out := append([]string(nil), in...)
	sort.Strings(out)
	return out
}
