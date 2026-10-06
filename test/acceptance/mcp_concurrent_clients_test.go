package acceptance

// Concurrent-clients isolation test for the MCP Streamable HTTP surface
// (SR-4.3 / SR-8.3, E10-successor Task t2.8ym.p5.k3, subtask
// t3.8ym.p5.k3.z2). The SDK's StreamableHTTPHandler multiplexes many
// client sessions against ONE shared in-process SDK server living inside
// a single resident `recall serve` subprocess. The requirement this file
// pins is result independence: each tool call's decoded result depends
// only on that call's arguments and shared process-global corpus state —
// never on any other concurrently-live session's traffic.
//
// Design:
//
//   - One real `recall serve` subprocess (startMCPServe) against a
//     testkit-prepared state dir. Its own initialized session is reused
//     as session #0; the remaining sessions are dialed independently via
//     dialMCPHTTP against the same MCPURL, so every session is a fully
//     separate Streamable-HTTP client connection + initialize handshake.
//
//   - Each session is bound to a DISTINCT corpus scope (a testkit channel
//     constant). A browse at k=core.MaxK over that scope returns the
//     scope's entire fixture population in a single page (MaxK exceeds
//     every scope's size), so the correct decoded item-ID SET for a
//     session is exactly that scope's testkit-derived population — and
//     differs from every other session's. Cross-session leakage (session
//     A observing B's items, or a truncated/foreign page) fails the set
//     comparison with a message naming the offending session and scope.
//
//   - N goroutines (one per session) each run ROUNDS interleaved rounds;
//     every few rounds a goroutine also issues a recall_status call to
//     interleave a second tool against the shared server. The rounds give
//     a would-be cross-session leak many chances to surface, while the
//     count stays CI-bounded and clean under -race.
//
// Deliberate exclusion (do NOT add): this file asserts on DECODED TOOL
// RESULTS ONLY. It makes zero assertions about SDK session IDs, the
// one-session-per-connection shape, or any StreamableHTTPHandler
// multiplexing internal — those are SDK implementation details out of
// scope per the ticket. If the SDK changes its session model but tool
// results stay independent and correct, this test must still pass.

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

// concurrentRounds is the number of interleaved query rounds each session
// goroutine runs. Chosen large enough that a per-request cross-session
// leak (which would be probabilistic under scheduling) has many chances
// to surface, yet small enough to stay well within the untagged-tier CI
// budget and to run clean under -race.
const concurrentRounds = 25

// concurrentCallTimeout bounds a single in-round CallTool. Generous
// relative to a loopback round-trip so a scheduler hiccup under -race
// with several goroutines contending does not flake the test.
const concurrentCallTimeout = 10 * time.Second

// TestMCPConcurrentClients_IndependentResults opens several simultaneous
// independent MCP HTTP sessions against one serve subprocess and, from
// concurrent goroutines, issues tool calls whose correct decoded results
// differ per session. Each session asserts it only ever sees its own
// scope's item population — proving no cross-session leakage through the
// shared SDK server (SR-4.3 / SR-8.3).
func TestMCPConcurrentClients_IndependentResults(t *testing.T) {
	t.Parallel()
	mt := startMCPServe(t)

	// Per-session binding: a distinct scope and its expected item-ID set.
	// Scopes are deliberately different sizes so a leak that swapped one
	// session's page for another's is caught by the set comparison. Each
	// expected set is derived from testkit fixtures (no corpus literals).
	type binding struct {
		name     string
		scope    string
		session  *sdk.ClientSession
		expected map[int64]struct{}
	}

	scopes := []string{
		testkit.ChannelSecTriageRing,
		testkit.ChannelProductLaunchpad,
		testkit.ChannelEngInfraEmberwatch,
		testkit.ChannelSearchQualityAlpha,
		testkit.ChannelSearchQualityBeta,
	}

	bindings := make([]*binding, 0, len(scopes))
	for i, scope := range scopes {
		expected := scopeItemIDs(t, scope)
		if len(expected) == 0 {
			t.Fatalf("no fixture items resolved for scope %q; testkit registry drift?", scope)
		}
		// Session #0 reuses the subprocess's already-initialized session
		// (from startMCPServe); the rest are independently dialed so every
		// binding drives a separate Streamable-HTTP client + handshake.
		var sess *sdk.ClientSession
		if i == 0 {
			sess = mt.Session
		} else {
			s, err := dialMCPHTTP(t, mt.MCPURL)
			if err != nil {
				t.Fatalf("dial session %d (%s): %v\n--- subprocess output ---\n%s",
					i, scope, err, mt.Output.String())
			}
			sess = s
			t.Cleanup(func() { _ = sess.Close() })
		}
		bindings = append(bindings, &binding{
			name:     fmt.Sprintf("session-%d[%s]", i, scope),
			scope:    scope,
			session:  sess,
			expected: expected,
		})
	}

	// Sanity: every session must expect a DIFFERENT population, else the
	// isolation assertion would be vacuous. Compare canonical signatures.
	seenSig := map[string]string{}
	for _, b := range bindings {
		sig := idSetSignature(b.expected)
		if prev, dup := seenSig[sig]; dup {
			t.Fatalf("bindings %s and %s share an expected population; "+
				"the isolation assertion would be vacuous", prev, b.name)
		}
		seenSig[sig] = b.name
	}

	// Fan out: one goroutine per session, each running concurrentRounds
	// interleaved rounds. Failures are recorded via t.Errorf (goroutine-
	// safe) so every session that leaks is reported, not just the first.
	var wg sync.WaitGroup
	for _, b := range bindings {
		b := b
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < concurrentRounds; round++ {
				got := browseScopeIDs(t, b.session, mt, b.name, b.scope)
				if !idSetsEqual(got, b.expected) {
					t.Errorf("%s round %d: decoded item-ID set = %s; want %s "+
						"(cross-session leakage or truncated page)",
						b.name, round, idSetSignature(got), idSetSignature(b.expected))
				}
				// Interleave a second tool against the shared server every
				// few rounds so recall_query and recall_status contend.
				if round%5 == 0 {
					callStatusOK(t, b.session, mt, b.name)
				}
			}
		}()
	}
	wg.Wait()
}

// browseScopeIDs issues a browse over scope at k=core.MaxK on the given
// session and returns the decoded set of internal item IDs. k=MaxK
// exceeds every scope's fixture population, so the whole scope arrives in
// a single page; a has_more page would itself be a leak/truncation signal
// and is failed here.
func browseScopeIDs(t *testing.T, sess *sdk.ClientSession, mt *mcpTest, who, scope string) map[int64]struct{} {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), concurrentCallTimeout)
	defer cancel()
	res, err := sess.CallTool(ctx, &sdk.CallToolParams{
		Name: toolQuery,
		Arguments: withDefaultMCPIntent(map[string]any{
			"mode":   "browse",
			"source": testkit.SourceSlackfake,
			"scope":  scope,
			"k":      core.MaxK,
		}),
	})
	if err != nil {
		t.Errorf("%s: recall_query CallTool: %v\n--- subprocess output ---\n%s",
			who, err, mt.Output.String())
		return nil
	}
	if res.IsError {
		t.Errorf("%s: recall_query IsError=true: %s", who, textOf(res))
		return nil
	}
	// Decode with t.Errorf discipline, NOT decodePage: this runs on a
	// worker goroutine and t.FailNow (which decodePage's t.Fatalf calls)
	// must only be invoked from the test goroutine (testing package
	// contract). t.Errorf is goroutine-safe; on any decode failure we
	// report it (naming this session) and return nil.
	page, ok := decodePageErr(t, who, res)
	if !ok {
		return nil
	}
	if page.HasMore {
		t.Errorf("%s: browse(k=%d) returned has_more=true; scope should fit one page",
			who, core.MaxK)
	}
	out := map[int64]struct{}{}
	for i, env := range page.Results {
		if len(env.Constituents) == 0 {
			t.Errorf("%s: results[%d] has no constituents", who, i)
			continue
		}
		out[env.Constituents[0].ItemID] = struct{}{}
	}
	return out
}

// decodePageErr decodes a successful recall_query result's TextContent
// JSON into a core.Page using t.Errorf (goroutine-safe) rather than the
// t.Fatalf-based decodePage helper (mcp_helpers_test.go), so it is safe
// to call from the worker goroutines this file fans out. It returns
// (page, true) on success; on any decode failure it reports via t.Errorf
// — naming the session — and returns (nil, false). This mirrors the file's
// own Errorf-off-goroutine discipline (testing forbids FailNow off the
// test goroutine).
func decodePageErr(t *testing.T, who string, res *sdk.CallToolResult) (*core.Page, bool) {
	t.Helper()
	body := textOf(res)
	if body == "" {
		t.Errorf("%s: recall_query: expected non-empty TextContent; got none", who)
		return nil, false
	}
	var page core.Page
	if err := json.Unmarshal([]byte(body), &page); err != nil {
		t.Errorf("%s: decode page JSON: %v\n--- payload ---\n%s", who, err, body)
		return nil, false
	}
	return &page, true
}

// callStatusOK issues a recall_status call on the given session to
// interleave a second tool against the shared SDK server. It asserts the
// call itself succeeds (non-error) but makes no assertion on the decoded
// status fields — this file's contract is result independence of the
// scoped queries; the status interleave only exists to add contention.
func callStatusOK(t *testing.T, sess *sdk.ClientSession, mt *mcpTest, who string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), concurrentCallTimeout)
	defer cancel()
	res, err := sess.CallTool(ctx, &sdk.CallToolParams{
		Name:      toolStatus,
		Arguments: map[string]any{},
	})
	if err != nil {
		t.Errorf("%s: recall_status CallTool: %v\n--- subprocess output ---\n%s",
			who, err, mt.Output.String())
		return
	}
	if res.IsError {
		t.Errorf("%s: recall_status IsError=true: %s", who, textOf(res))
	}
}

// idSetsEqual reports whether two internal item-ID sets are identical.
func idSetsEqual(a, b map[int64]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for id := range a {
		if _, ok := b[id]; !ok {
			return false
		}
	}
	return true
}

// idSetSignature renders an item-ID set as a stable sorted string for
// deterministic, readable failure messages.
func idSetSignature(s map[int64]struct{}) string {
	ids := make([]int64, 0, len(s))
	for id := range s {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return fmt.Sprintf("%v", ids)
}
