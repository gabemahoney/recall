package mcp

// Scope: the canonical tool-name collection (toolNames) is the SINGLE
// source of truth for BOTH registration and membership. This
// file is the drift guard that pins that invariant end-to-end:
//
//   - Tools, the list a real in-process server registers and the stdio
//     bridge advertises without asking serve (cmd/recall/mcpstdio.go),
//     names the canonical collection in order, and the server's tools/list
//     is exactly Tools, descriptor for descriptor, so a tool registered
//     without joining the collection (or a name added to the collection
//     without a registration) fails here; each call of Tools returns fresh
//     descriptors;
//   - the in-package membership predicate (isRegisteredTool) agrees with
//     the collection — every member is registered, a mutated spelling is
//     not;
//   - the collection holds exactly the current tools, named through the
//     queryToolName/annotateToolName/statusToolName/posterListToolName/
//     posterGetToolName/posterLookupToolName/posterConversationsToolName/
//     conversationMembersToolName/topicUsageToolName/topicAddToolName/
//     topicRemoveToolName/topicDeleteToolName/topicGetToolName/topicListToolName/topicOwnersToolName/topicSearchToolName/
//     topicAliasAddToolName/topicAliasRemoveToolName/topicMergeToolName constants, the
//     Topic tools last in that order (appended after the message and poster
//     tools).
//
// It deliberately references tool names ONLY through those constants — no
// tool-name string literal appears anywhere in this file, so the test
// cannot silently agree with a drifted literal. It consumes the
// enforcement_test.go construction helpers (newEnforcementSession) and
// adds no store, listener, or fixture of its own.

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"sort"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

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
// contents to exactly the current tools (including the poster reads and
// the membership reads; the Topic usage read, the Topic add and the get, list and
// owners reads, the Topic search and the two alias writes and merge are the last eleven), named through the existing constants — no tool-name
// literals and no count literal. If a constant is added to the collection (or one is
// dropped) without updating this expectation, the set-equality assertion
// fails, forcing the change to be deliberate.
func TestToolset_CollectionIsExactlyTheToolConstants(t *testing.T) {
	expected := []string{
		queryToolName, annotateToolName, statusToolName,
		posterListToolName, posterGetToolName, posterLookupToolName,
		posterConversationsToolName, conversationMembersToolName, fetchToolName,
		topicUsageToolName, topicAddToolName, topicRemoveToolName, topicDeleteToolName,
		topicGetToolName, topicListToolName, topicOwnersToolName, topicSearchToolName,
		topicAliasAddToolName, topicAliasRemoveToolName, topicMergeToolName,
	}

	if !equalStringSets(toolNames, expected) {
		t.Fatalf("canonical collection is %v; expected exactly the tool-name constants %v",
			sorted(toolNames), sorted(expected))
	}

	if !slices.Equal(toolNames, expected) {
		t.Errorf("canonical tool order = %q; want %q", toolNames, expected)
	}

	// Topic tools are appended after every message and poster tool, in
	// this order.
	topicTools := []string{topicUsageToolName, topicAddToolName, topicRemoveToolName, topicDeleteToolName, topicGetToolName, topicListToolName, topicOwnersToolName, topicSearchToolName,
		topicAliasAddToolName, topicAliasRemoveToolName, topicMergeToolName}
	if got := toolNames[len(toolNames)-len(topicTools):]; !slices.Equal(got, topicTools) {
		t.Errorf("last %d tools are %q; want %q", len(topicTools), got, topicTools)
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

// TestToolset_ToolsIsWhatTheServerLists drives a real in-process server
// (the same newSDKServer path the HTTP transport uses) and pins Tools as
// the advertised list: its names are toolNames in order, and the server's
// tools/list holds exactly as many tools, each descriptor (name,
// description, input schema) byte for byte, after JSON normalisation, the
// one Tools returns. So the stdio bridge, which advertises Tools while
// serve is down, lists what serve lists, and the advertised set never
// quietly diverges from the collection: a tool wired in without joining
// toolNames is not registered (newSDKServer iterates Tools), and a name in
// toolNames without a descriptor or handler panics at construction. A
// change to one call's descriptors does not reach the next call's.
func TestToolset_ToolsIsWhatTheServerLists(t *testing.T) {
	session, _ := newEnforcementSession(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}

	tools := Tools()
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	if !slices.Equal(names, toolNames) {
		t.Fatalf("Tools names %v; want toolNames in order %v", names, toolNames)
	}
	if len(res.Tools) != len(tools) {
		t.Errorf("tools/list holds %d tools; want the %d of Tools", len(res.Tools), len(tools))
	}
	if got, want := normalisedTools(t, tools), normalisedTools(t, res.Tools); !maps.Equal(got, want) {
		t.Errorf("Tools differs from the server's tools/list\n--- Tools ---\n%v\n--- tools/list ---\n%v", got, want)
	}

	tools[0].Description += " (changed by the caller)"
	if again := Tools(); again[0].Description == tools[0].Description {
		t.Errorf("a change to one Tools result reached the next call's %q descriptor; want fresh descriptors", again[0].Name)
	}
}

// normalisedTools renders each tool as JSON decoded and re-encoded (so
// object keys are sorted and a raw schema compares with a decoded one),
// keyed by name.
func normalisedTools(t *testing.T, tools []*sdk.Tool) map[string]string {
	t.Helper()
	out := make(map[string]string, len(tools))
	for _, tool := range tools {
		raw, err := json.Marshal(tool)
		if err != nil {
			t.Fatalf("marshal tool %q: %v", tool.Name, err)
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			t.Fatalf("decode tool %q: %v", tool.Name, err)
		}
		norm, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("re-encode tool %q: %v", tool.Name, err)
		}
		out[tool.Name] = string(norm)
	}
	return out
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
