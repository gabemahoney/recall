package acceptance

// mcp_annotate_test.go — recall_annotate behavior over the MCP
// Streamable HTTP transport (E10 Task 2 subtask y1 / team task #4).
// Uses the shared MCP client helpers in mcp_helpers_test.go (owned by
// tw-query) to dial a real `recall serve` subprocess. Corpus items
// reach the test via the testkit Item* constants; no external-ID or
// corpus-body literals appear here.
//
// Scenarios pinned by the ticket (t3.o7w.w7.kw.y1):
//
//   (a) Positive: a recall_annotate call attaches a tag AND a
//       key/value entry to a corpus item referenced by
//       source + external_id. A subsequent recall_query on the SAME
//       session filtering on that annotation — first with the
//       bare-key predicate (SR-1.6 marker form) and then with the
//       {key, value} predicate — returns the annotated item.
//       A second sub-test proves the item_id reference form works by
//       reusing the internal ID returned from the first annotate.
//
//   (b) Error surfaces: missing item reference, both references at
//       once, and an empty payload each surface as CallToolResult
//       IsError=true with a non-empty error message — no panic, no
//       transport-level error. After every failing call the server
//       keeps serving; a follow-up valid call on the same session
//       succeeds to prove liveness (SR-7.2's "the transport keeps
//       accepting; a session error is not a lifecycle failure").

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// callAnnotate invokes recall_annotate with the given argument map
// and returns the raw CallToolResult. Kept local to this file — the
// shared MCP helpers own the HTTP dial + recall_query wrapper but do
// not (yet) export an annotate wrapper. Fatals on a transport-level
// error; a tool-level error (IsError=true) is returned to the caller
// so error-flow assertions can inspect it.
func callAnnotate(t *testing.T, mt *mcpTest, args map[string]any) *sdk.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := mt.Session.CallTool(ctx, &sdk.CallToolParams{
		Name:      "recall_annotate",
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("recall_annotate CallTool: %v\n--- subprocess output ---\n%s",
			err, mt.Output.String())
	}
	return res
}

// decodeAnnotate unmarshals the TextContent JSON block into a
// core.AnnotateResult, mirroring decodePage's fallback-path discipline
// in mcp_helpers_test.go. StructuredContent and TextContent carry the
// same MarshalIndent bytes per internal/mcp/render.go's dual write, so
// either yields the identical result; TextContent is what a minimal
// MCP client that ignores structuredContent would consume.
func decodeAnnotate(t *testing.T, res *sdk.CallToolResult) core.AnnotateResult {
	t.Helper()
	if res.IsError {
		t.Fatalf("recall_annotate returned IsError=true: %s", textOf(res))
	}
	body := textOf(res)
	if body == "" {
		t.Fatalf("recall_annotate: expected non-empty TextContent; got none")
	}
	var r core.AnnotateResult
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("decode annotate result: %v\n--- payload ---\n%s", err, body)
	}
	return r
}

// TestMCPAnnotate_TagAndEntryFilterableViaQuery is scenario (a): a
// valid annotate attaches a tag + a key/value entry to a corpus item
// referenced by source + external_id; a subsequent recall_query on
// the SAME session finds the item through both the bare-key predicate
// (SR-1.6 marker form) and the {key, value} pair predicate.
func TestMCPAnnotate_TagAndEntryFilterableViaQuery(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	// Names of the new annotations. Kept distinct from every fixture
	// constant so the query filters key only on rows this test wrote.
	const (
		tag      = "e10-mcp-annotate-tag"
		entryKey = "e10-mcp-annotate-key"
		entryVal = "e10-mcp-annotate-val"
	)

	res := callAnnotate(t, mt, map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": testkit.ItemInfraOncallBoot,
		"tags":        []string{tag},
		"entries": []map[string]any{
			{"key": entryKey, "value": entryVal},
		},
	})
	ann := decodeAnnotate(t, res)
	if ann.ItemID <= 0 {
		t.Fatalf("annotate item_id = %d; want > 0", ann.ItemID)
	}
	if len(ann.NewTags) != 1 || ann.NewTags[0] != tag {
		t.Errorf("NewTags = %v; want [%q]", ann.NewTags, tag)
	}
	if len(ann.NewEntries) != 1 ||
		ann.NewEntries[0].Key != entryKey ||
		ann.NewEntries[0].Value != entryVal {
		t.Errorf("NewEntries = %+v; want [{%q,%q}]",
			ann.NewEntries, entryKey, entryVal)
	}

	// Bare-key predicate: filters:[{key:<tag>}] with no value is the
	// SR-1.6 marker form (any-value key-exists). The tag we just wrote
	// is unique to this test so exactly one envelope should come back.
	pageBare := decodePage(t, callRecallQuery(t, mt, map[string]any{
		"filters": []map[string]any{{"key": tag}},
	}))
	if !pageContainsItem(pageBare, ann.ItemID) {
		t.Errorf("bare-key filter %q: page did not contain item_id=%d; got %s",
			tag, ann.ItemID, itemIDsOf(pageBare))
	}

	// Pair predicate: filters:[{key,value}] with a value is strict
	// equality against the kv-kind entry we just attached.
	pagePair := decodePage(t, callRecallQuery(t, mt, map[string]any{
		"filters": []map[string]any{{"key": entryKey, "value": entryVal}},
	}))
	if !pageContainsItem(pagePair, ann.ItemID) {
		t.Errorf("pair filter %q=%q: page did not contain item_id=%d; got %s",
			entryKey, entryVal, ann.ItemID, itemIDsOf(pagePair))
	}
}

// TestMCPAnnotate_ItemIDReferenceForm is the second half of scenario
// (a): the item_id reference form is honored. First annotate via
// source + external_id to discover the internal ID; then re-annotate
// the same item via item_id and query on the second tag.
func TestMCPAnnotate_ItemIDReferenceForm(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	const (
		anchorTag   = "e10-mcp-anchor-tag"
		followupTag = "e10-mcp-followup-tag"
	)

	first := decodeAnnotate(t, callAnnotate(t, mt, map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": testkit.ItemLaunchPRDSigned,
		"tags":        []string{anchorTag},
	}))
	if first.ItemID <= 0 {
		t.Fatalf("anchor annotate item_id = %d; want > 0", first.ItemID)
	}

	second := decodeAnnotate(t, callAnnotate(t, mt, map[string]any{
		"item_id": first.ItemID,
		"tags":    []string{followupTag},
	}))
	if second.ItemID != first.ItemID {
		t.Errorf("item_id-form annotate targeted item %d; want %d",
			second.ItemID, first.ItemID)
	}
	if len(second.NewTags) != 1 || second.NewTags[0] != followupTag {
		t.Errorf("followup NewTags = %v; want [%q]", second.NewTags, followupTag)
	}

	page := decodePage(t, callRecallQuery(t, mt, map[string]any{
		"filters": []map[string]any{{"key": followupTag}},
	}))
	if !pageContainsItem(page, first.ItemID) {
		t.Errorf("query for tag %q did not return item_id=%d; got %s",
			followupTag, first.ItemID, itemIDsOf(page))
	}
}

// TestMCPAnnotate_InvalidArgumentsSurfaceAsToolErrors is scenario (b):
// missing item reference, both-references, and empty-payload each
// surface as CallToolResult with IsError=true. After every failing
// call the server continues to serve — a follow-up valid call on the
// SAME session succeeds and proves the transport (and the server's
// per-session Run loop) did not panic or drop the session.
func TestMCPAnnotate_InvalidArgumentsSurfaceAsToolErrors(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	cases := []struct {
		name string
		args map[string]any
	}{
		{
			// No item_id and no source/external_id at all.
			name: "no_item_reference",
			args: map[string]any{
				"tags": []string{"e10-mcp-error-tag"},
			},
		},
		{
			// Both reference forms supplied — mutually exclusive.
			name: "both_item_references",
			args: map[string]any{
				"item_id":     int64(1),
				"source":      testkit.SourceSlackfake,
				"external_id": testkit.ItemInfraOncallBoot,
				"tags":        []string{"e10-mcp-error-tag"},
			},
		},
		{
			// Valid reference, but zero tags AND zero entries — the
			// core's EmptyAnnotateError branch, reshaped by
			// reshapeAnnotateError.
			name: "empty_payload",
			args: map[string]any{
				"source":      testkit.SourceSlackfake,
				"external_id": testkit.ItemInfraOncallBoot,
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			res := callAnnotate(t, mt, tc.args)
			if !res.IsError {
				t.Fatalf("expected IsError=true; got success payload: %s",
					textOf(res))
			}
			if textOf(res) == "" {
				t.Errorf("expected non-empty error text on IsError result; got none")
			}
		})
	}

	// Liveness: after three IsError responses the server must still
	// serve. A transport-level failure here would trip callAnnotate's
	// t.Fatalf inside CallTool; a per-session crash would surface as
	// either that or an unexpected IsError. The successful decode is
	// the pin.
	const liveTag = "e10-mcp-liveness-tag"
	ann := decodeAnnotate(t, callAnnotate(t, mt, map[string]any{
		"source":      testkit.SourceSlackfake,
		"external_id": testkit.ItemSecPhishReport,
		"tags":        []string{liveTag},
	}))
	if len(ann.NewTags) != 1 || ann.NewTags[0] != liveTag {
		t.Errorf("liveness annotate NewTags = %v; want [%q]",
			ann.NewTags, liveTag)
	}
}

// pageContainsItem is a linear scan for an internal ItemID over the
// page's envelopes. Kept a plain helper — the pages this test drives
// carry O(1) results and the extra indirection of a set would obscure
// the intent.
// pageContainsItem walks each envelope's Constituents (SR-5.5: the
// envelope's item identity lives on its constituent list, singletons
// carry exactly one) and returns true if any constituent matches id.
func pageContainsItem(p *core.Page, id int64) bool {
	for _, env := range p.Results {
		for _, c := range env.Constituents {
			if c.ItemID == id {
				return true
			}
		}
	}
	return false
}

// itemIDsOf produces a JSON array of every constituent ItemID in the
// page for use in a failure message. Ordering follows the page's
// ordering so the diagnostic mirrors what the operator would see.
func itemIDsOf(p *core.Page) string {
	ids := make([]int64, 0, len(p.Results))
	for _, env := range p.Results {
		for _, c := range env.Constituents {
			ids = append(ids, c.ItemID)
		}
	}
	b, _ := json.Marshal(ids)
	return string(b)
}
