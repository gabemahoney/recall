package acceptance

// Topic usage parity, the shared help, the advertised schema, raw argument
// decoding and availability over the real binaries (Topics SRD SR-5.1,
// SR-5.9, SR-14.4, SR-14.6, SR-17.4, SR-8; PRD SD-2, SD-4, KV-5; Epic 5b):
// `recall topic usage` as a one-shot CLI child, recall_topic_usage over a
// real `recall serve`'s Streamable HTTP and through the `recall mcp-stdio`
// bridge. The caller's identity reaches serve only through the principal
// header of these runners (an accepted bot reads its own figures, admin
// names the owner), so every row also proves the header end to end.
//
// Groups, by top-level test:
//
//   - TestTopicParity_UsageFigures (default limits, then a custom caps
//     file written with testkit.TopicsConfigAllPlanted; serve and the CLI
//     both read it): the CLI's --json output equals the MCP text and both
//     equal core.EncodeTopicResult of the seeded figures against the
//     file's limits, the CLI's table shows the same six figures, and an
//     `intent` changes nothing.
//   - TestTopicParity_HelpAndSchema: SD-4, each Topic CLI long help is
//     the MCP tool description, which says Topics are unrelated to
//     topic_summary and the group help is reachable; tools/list
//     of serve and of the bridge both equal mcp.Tools(), nineteen tools with
//     the Topic tools last, in testkit.TopicOperations order; SD-2, each Topic tool's
//     advertised schema's properties are exactly its operation's
//     parameters (testkit.TopicOperations over TopicParamSpellings), an
//     unknown property and a non-object argument get their tier-1 schema
//     error, and a well-typed but malformed `owner` reaches core's
//     tier-5 text. The add operation's own behaviour over the real
//     binaries is the add acceptance tests'.
//   - TestTopicParity_RawOwnerDecoding (KV-5): every raw owner builder of
//     testkit.TopicRawOwnerCases, invalid UTF-8 and lone surrogate
//     escapes included, sent over Streamable HTTP and through the bridge
//     as admin, gives the CLI's outcome for the same bytes; a malformed
//     one gets the well-formedness text.
//   - TestTopicParity_ServedWhileQueriesAreNot (SR-8: served whenever the
//     database is readable): with the chunker down, and then with an
//     upgrade seeded after serve started, usage and add answer on both
//     surfaces (SR-7.5: serve's add closure carries neither the message
//     availability gate nor the ingest gate); while the upgrade runs,
//     queries on both surfaces report it.
//   - TestTopicParity_AddOutcomesAndRefusals (SD-1, KV-7, CE-5, CE-7, CE-8,
//     CE-23, CE-24, RS-9): a creating add, an appending add with every
//     outcome word, and refusals at tiers 3, 4, 5 and 7 (an oversized key
//     and an oversized value, the per-call limit before an oversized key, an
//     oversized key before an oversized value) with identical text on both
//     surfaces and the usage unchanged; a flag before the positionals gives
//     MCP's error; an `intent` changes no result.
//   - TestTopicParity_AddCapRefusals (CE-1, CE-7, CE-23, CE-24): each tier-9
//     cap, and the Topic cap winning over the value and storage caps, the
//     value cap over the storage cap, tier 7 over the Topic cap.
//   - TestTopicParity_AddDatabaseUnavailable (EA-15): the CLI's add with an
//     unreadable database.
//
//   - TestTopicParity_ReadRows (SD-1, RS-9; SR-14.1, SR-17.6): over a seeded
//     deployment, get found, get not found and a middle page, list a middle
//     and the final page, and owners as admin give the same result on both
//     surfaces; each first-page row also with an `intent`, which changes
//     nothing, and each continuation with one, which is refused alike on
//     both (a cursor is exclusive with fresh-query parameters).
//   - TestTopicParity_ReadDatabaseUnavailable (EA-15): the CLI's get, list
//     and owners with an unreadable database, whoever calls and however the
//     call is malformed.
//   - TestTopicParity_SearchRows (SD-1, RS-9, II-1, AD-4; Epic 9): search
//     within one Topic and across Topics, found false, a middle page and the
//     final page of a chain give the same result on both surfaces, each
//     first-page row also with an `intent` (which changes nothing) and each
//     continuation with one (refused alike); the caller-identity and admin
//     refusals of tiers 3 and 4, which come before the text's.
//   - TestTopicParity_SearchDatabaseUnavailable (EA-15, CE-23): the CLI's
//     search with an unreadable database, whoever calls, however the call is
//     malformed and whatever its mode, `browse` included.
//   - TestTopicParity_SearchEmbedderDown (CE-23, SR-7.5): with the embedder
//     down, a supplied empty key in a semantic search gets the key's text, a
//     well-formed one the embedding backend's, and lexical search answers.
//
// Not covered here: the identity matrix, refusal bytes and the secrets
// file's handling (topics_identity_test.go); the rejection rows
// (invocation_log_*_test.go, mcp_invocation_log_test.go,
// mcp_stdio_dispatch_test.go); serve's database probe going down (serve's
// closure, cmd/recall/serve_topic_closure_test.go, which covers the reads
// too: the real binary has no
// fault seam for it, so only the probe-up direction runs here, in every
// served row, and the add's tier 2 is driven through the CLI alone).

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/mcp"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/testkit"
)

// topicToolCount is how many tools serve and the bridge list: the eight
// earlier tools and the Topic tools, in testkit.TopicOperations order
// (usage, add, remove, delete, get, list, owners, search, alias add, alias
// remove and merge), last.
const topicToolCount = 19

// startTopicDeployment starts a static connector deployment, with caps
// written first when given, and seeds the owners after serve started. env
// entries are set before serve starts.
func startTopicDeployment(t *testing.T, caps *testkit.TopicsConfigFixture, env ...string) *testkit.MatrixDeployment {
	t.Helper()
	d := startUnseededTopicDeployment(t, caps, env...)
	seedTopicOwners(t, d.StateDir)
	return d
}

// startUnseededTopicDeployment is startTopicDeployment with every owner
// empty, for the add rows that count what they store. The caps file is
// written before the first start; with env set, serve starts after the
// environment is applied.
func startUnseededTopicDeployment(t *testing.T, caps *testkit.TopicsConfigFixture, env ...string) *testkit.MatrixDeployment {
	t.Helper()
	vis := testkit.VisibilityWithMembershipMaxAge(testkit.PosterFilterMembershipMaxAge)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{TopicsConfig: caps, Visibility: &vis, NoStart: len(env) > 0})
	if len(env) > 0 {
		d.SetEnv(t, env...)
		d.Start(t)
	}
	return d
}

func TestTopicParity_UsageFigures(t *testing.T) {
	t.Parallel()
	planted := testkit.TopicsConfigAllPlanted()
	for _, c := range []struct {
		name string
		file *testkit.TopicsConfigFixture
		caps testkit.TopicsCaps
	}{
		{"default limits", nil, testkit.TopicsConfigDefaults()},
		{"custom caps file", &planted, planted.Want},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			d := startTopicDeployment(t, c.file)
			tg := matrixTopicTarget(d)
			tg.caps = c.caps
			bot := testkit.TopicUsageBotOne.Owner
			for _, row := range []struct {
				name   string
				caller testkit.SurfaceCaller
				req    testkit.TopicRequest
				owner  string
			}{
				{"accepted bot", d.Caller(testkit.RosterBotFresh), topicUsageReq(), bot},
				{"admin naming a bot", d.Admin(), topicOwnerReq(testkit.TopicUsageBotTwo.Owner), testkit.TopicUsageBotTwo.Owner},
			} {
				t.Run(row.name, func(t *testing.T) {
					want := topicUsageOf(row.owner, c.caps)
					tg.usage(t, ctx, row.req, row.caller, want)

					// An intent changes nothing, byte for byte.
					withIntent := row.req
					withIntent.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
					tg.usage(t, ctx, withIntent, row.caller, want)

					// The --json bytes are core's encoding plus one newline,
					// the MCP text the same bytes without it.
					encoded, err := core.EncodeTopicResult(want)
					if err != nil {
						t.Fatalf("core.EncodeTopicResult: %v", err)
					}
					res := d.Topic(t, ctx, row.req, row.caller)
					if got := string(res[testkit.StatusSurfaceCLI].Output); got != string(encoded)+"\n" {
						t.Errorf("CLI --json output %q; want %q", got, string(encoded)+"\n")
					}
					if got := string(res[testkit.StatusSurfaceMCP].Output); got != string(encoded) {
						t.Errorf("MCP text %q; want %q", got, encoded)
					}

					// The table shows the same figures.
					out, err := testkit.RunCLITopicTable(ctx, d.CLI, row.req, row.caller)
					if err != nil {
						t.Fatalf("RunCLITopicTable: %v", err)
					}
					if out.ExitCode != 0 {
						t.Fatalf("table exit %d: %s", out.ExitCode, out.Stderr)
					}
					if got, err := testkit.ParseTopicUsageTable(out.Stdout); err != nil || got != want {
						t.Errorf("table figures %+v (%v); want %+v", got, err, want)
					}
				})
			}
		})
	}
}

// toolsJSON is tools reduced to comparable JSON values, as each side
// serialises them.
func toolsJSON(t *testing.T, tools []*sdk.Tool) []any {
	t.Helper()
	out := make([]any, 0, len(tools))
	for _, tool := range tools {
		b, err := json.Marshal(tool)
		if err != nil {
			t.Fatalf("marshal tool %q: %v", tool.Name, err)
		}
		var v any
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatalf("decode tool %q: %v", tool.Name, err)
		}
		out = append(out, v)
	}
	return out
}

func TestTopicParity_HelpAndSchema(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startTopicDeployment(t, nil)
	httpSession, bridgeSession := dialBothTransports(t, d.Serve)

	t.Run("tools/list on serve and the bridge", func(t *testing.T) {
		want := mcp.Tools()
		var topicTools []string
		for _, o := range testkit.TopicOperations {
			topicTools = append(topicTools, o.Tool)
		}
		lastNames := func(tools []*sdk.Tool) []string {
			var names []string
			for _, tool := range tools[max(0, len(tools)-len(topicTools)):] {
				names = append(names, tool.Name)
			}
			return names
		}
		if len(want) != topicToolCount || !slices.Equal(lastNames(want), topicTools) {
			t.Fatalf("mcp.Tools() has %d tools, last %q; want %d with %q last", len(want), lastNames(want), topicToolCount, topicTools)
		}
		for name, session := range map[string]*sdk.ClientSession{"serve": httpSession, "bridge": bridgeSession} {
			got := listTools(t, name, session)
			if len(got) != topicToolCount {
				t.Errorf("%s lists %d tools; want %d", name, len(got), topicToolCount)
			}
			// The list is name-ordered: membership, not position.
			listed := map[string]bool{}
			for _, tool := range got {
				listed[tool.Name] = true
			}
			for _, tn := range topicTools {
				if !listed[tn] {
					t.Errorf("%s does not list %s", name, tn)
				}
			}
			// Matched by name: the list is name-ordered, mcp.Tools() is
			// in registration order.
			byName := map[string]any{}
			for _, tool := range want {
				byName[tool.Name] = toolsJSON(t, []*sdk.Tool{tool})[0]
			}
			for _, tool := range got {
				if w, ok := byName[tool.Name]; !ok || !reflect.DeepEqual(toolsJSON(t, []*sdk.Tool{tool})[0], w) {
					t.Errorf("%s tool %q differs from mcp.Tools() (or is not in it)", name, tool.Name)
				}
			}
		}
	})

	t.Run("CLI long help is the MCP description", func(t *testing.T) {
		for _, o := range testkit.TopicOperations {
			var description string
			for _, tool := range listTools(t, "serve", httpSession) {
				if tool.Name == o.Tool {
					description = tool.Description
				}
			}
			if description == "" {
				t.Fatalf("serve lists no description for %s", o.Tool)
			}
			help, err := testkit.RunCLITopicHelp(ctx, d.CLI, o.Op)
			if err != nil {
				t.Fatalf("RunCLITopicHelp %s: %v", o.Op, err)
			}
			if !strings.Contains(description, "unrelated to the topic_summary") {
				t.Errorf("%s description does not say Topics are unrelated to topic_summary: %s", o.Op, description)
			}
			if !strings.HasPrefix(help, description+"\n") {
				t.Errorf("%s CLI help does not begin with the MCP description.\n--- description ---\n%s\n--- help ---\n%s", o.Op, description, help)
			}
		}
	})

	t.Run("group help is reachable", func(t *testing.T) {
		args := append(testkit.TopicGroupCommand(), "--help")
		out, err := testkit.RunCLICommandOutcome(ctx, d.CLI, testkit.SurfaceCaller{}, args...)
		if err != nil {
			t.Fatalf("group help: %v", err)
		}
		if out.ExitCode != 0 || !strings.HasPrefix(out.Stdout, core.TopicGroupHelp) {
			t.Errorf("group help: exit %d, stdout %q; want the group help", out.ExitCode, out.Stdout)
		}
		for _, o := range testkit.TopicOperations {
			if !strings.Contains(out.Stdout, o.Command[len(o.Command)-1]) {
				t.Errorf("group help does not name the %s command", o.Op)
			}
		}
	})

	t.Run("schema properties are the operation's parameters", func(t *testing.T) {
		for _, o := range testkit.TopicOperations {
			schema, err := testkit.TopicToolSchema(ctx, d.Serve, o.Op)
			if err != nil {
				t.Fatalf("TopicToolSchema %s: %v", o.Op, err)
			}
			var want []string
			for _, p := range o.Params {
				want = append(want, string(p))
			}
			slices.Sort(want)
			if !slices.Equal(schema.Properties, want) {
				t.Errorf("%s schema properties %q; want %q", o.Op, schema.Properties, want)
			}
			if len(schema.Required) != 0 || schema.AdditionalProperties == nil || *schema.AdditionalProperties {
				t.Errorf("%s schema required %q, additionalProperties %v; want none required and extra properties refused", o.Op, schema.Required, schema.AdditionalProperties)
			}
		}
		// Together the operations use exactly the parameter table.
		used := map[testkit.TopicParam]bool{}
		for _, o := range testkit.TopicOperations {
			for _, p := range o.Params {
				used[p] = true
			}
		}
		for _, s := range testkit.TopicParamSpellings {
			if !used[s.MCP] {
				t.Errorf("parameter %q is in TopicParamSpellings but no operation takes it", s.MCP)
			}
		}
	})

	t.Run("schema rejections and the tier-5 text", func(t *testing.T) {
		admin := d.Admin()
		raw := map[string]json.RawMessage{
			"unknown property": testkit.TopicRawArgsUnknownProperty(topicRuntimeValue(t, "p"), topicRuntimeValue(t, "v")),
		}
		for name, args := range testkit.TopicRawNonObjectArgs {
			raw["non-object "+name] = args
		}
		// The alias operations' schemas refuse the same shapes (SD-2).
		for _, op := range []testkit.TopicOp{testkit.TopicOpUsage, testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove, testkit.TopicOpMerge} {
			for name, args := range raw {
				t.Run(string(op)+" "+name, func(t *testing.T) {
					res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, args, admin)
					if err != nil {
						t.Fatalf("RunMCPTopicRaw: %v", err)
					}
					text, rejected, tier1, err := testkit.TopicCanonical(res)
					if err != nil || !rejected || !tier1 {
						t.Errorf("%q, rejected %v, tier 1 %v, err %v; want the tool's schema error", text, rejected, tier1, err)
					}
				})
			}
		}
		// Nothing else about the aliases is checked by the schema (SD-2): an
		// absent or an empty list and a malformed text reach core's tier 5.
		t.Run("the aliases are checked by core, not the schema", func(t *testing.T) {
			bot := d.Caller(testkit.RosterBotFresh)
			key := topicAddKey(t)
			for _, op := range topicAliasOps {
				for name, c := range map[string]struct {
					args json.RawMessage
					want string
				}{
					"absent":    {testkit.TopicRawArgsAlias(key, nil), core.TopicTextAliasesNoneGiven},
					"empty":     {testkit.TopicRawArgsAlias(key, []string{}), core.TopicTextAliasesNoneGiven},
					"malformed": {testkit.TopicRawArgsAlias(key, []string{testkit.TopicAliasBadTexts()[0].Alias}), testkit.TopicAliasBadTexts()[0].Err(0).Error()},
				} {
					res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, c.args, bot)
					if err != nil {
						t.Fatalf("%s %s: RunMCPTopicRaw: %v", op, name, err)
					}
					if text, rejected, tier1, err := testkit.TopicCanonical(res); err != nil || !rejected || tier1 || text != c.want {
						t.Errorf("%s %s: %q, rejected %v, tier 1 %v, err %v; want core's refusal %q", op, name, text, rejected, tier1, err, c.want)
					}
				}
			}
		})
		t.Run("well-typed malformed owner", func(t *testing.T) {
			tg := matrixTopicTarget(d)
			tg.refusal(t, ctx, topicOwnerReq(topicRuntimeValue(t, "")), admin, core.TopicTextOwnerMalformed)
		})
	})
}

// callBridgeRaw calls tool on a bridge session with the exact argument
// bytes raw and returns the result as a TopicResult.
func callBridgeRaw(t *testing.T, ctx context.Context, session *sdk.ClientSession, op testkit.TopicOperation, raw json.RawMessage) testkit.TopicResult {
	t.Helper()
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: op.Tool, Arguments: raw})
	if err != nil {
		t.Fatalf("bridge %s: %v", op.Tool, err)
	}
	r := testkit.TopicResult{Surface: testkit.StatusSurfaceMCP, Op: testkit.TopicOpUsage, IsError: res.IsError}
	if res.IsError {
		r.ErrorText = textOf(res)
	} else {
		r.Output = []byte(textOf(res))
	}
	return r
}

func TestTopicParity_RawOwnerDecoding(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startTopicDeployment(t, nil)
	op, err := testkit.TopicOperationFor(testkit.TopicOpUsage)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(d.Secrets.AdminSecret.Reveal()))
	admin := d.Admin()

	for _, c := range testkit.TopicRawOwnerCases {
		t.Run(c.Name, func(t *testing.T) {
			req := topicUsageReq()
			if c.Supplied {
				req.Owner = testkit.TopicOwnerArg(c.Want)
			}
			cli, err := testkit.RunCLITopic(ctx, d.CLI, req, admin)
			if err != nil {
				t.Fatalf("RunCLITopic: %v", err)
			}
			httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpUsage, c.Args, admin)
			if err != nil {
				t.Fatalf("RunMCPTopicRaw: %v", err)
			}
			results := map[string]testkit.TopicResult{
				"cli":    cli,
				"http":   httpRes,
				"bridge": callBridgeRaw(t, ctx, bridge.Session, op, c.Args),
			}
			if err := testkit.CheckTopicEquivalence(results); err != nil {
				t.Error(err)
			}
			if c.Malformed {
				for label, r := range results {
					if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != core.TopicTextOwnerMalformed {
						t.Errorf("%s: %q, rejected %v, err %v; want %q", label, text, rejected, err, core.TopicTextOwnerMalformed)
					}
				}
			}
		})
	}
}

func TestTopicParity_ServedWhileQueriesAreNot(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	// The chunker endpoint is a closed port, so the chunker is down from
	// serve's start.
	d := startTopicDeployment(t, nil, config.LLMEndpointEnvVar+"=http://127.0.0.1:"+strconv.Itoa(testkit.ReserveClosedPort(t)))
	tg := matrixTopicTarget(d)
	bot := d.Caller(testkit.RosterBotFresh)
	admin := d.Admin()

	served := func(t *testing.T) {
		t.Helper()
		tg.usage(t, ctx, topicUsageReq(), bot, topicUsageOf(testkit.TopicUsageBotOne.Owner, tg.caps))
		tg.usage(t, ctx, topicOwnerReq(testkit.TopicUsageBotTwo.Owner), admin, topicUsageOf(testkit.TopicUsageBotTwo.Owner, tg.caps))
		// Add is served the same way: serve's add closure carries neither
		// the message availability gate nor the ingest gate (SR-7.5). The
		// adds go to an owner of their own, so the seeded figures above
		// stay what they were.
		owner := topicFreshOwner(t)
		res, _ := tg.addEach(t, ctx, admin, testkit.TopicOwnerArg(owner), topicAddValues())
		requireCreated(t, res, topicAddValues())
		// Remove and delete are served the same way, writing to an owner of
		// their own.
		tg.topicWriteCycle(t, ctx, admin, testkit.TopicOwnerArg(topicFreshOwner(t)), topicAddValues())
		// Alias add and alias remove are served the same way (SR-7.5): a
		// recorded model upgrade and a down chunker refuse neither.
		tg.topicAliasCycle(t, ctx, admin, testkit.TopicOwnerArg(topicFreshOwner(t)), topicAddValues())
		// The reads are served the same way, and read what the add wrote.
		listed := tg.results(t, ctx, taNamed(testkit.TopicOpList, owner, 0), admin)
		for surface, r := range listed {
			if r.Rejected() || r.List == nil || len(r.List.Results) != len(tg.names) {
				t.Fatalf("%s list: rejected %v (%q), result %+v; want the %d Topics just added", surface, r.Rejected(), r.ErrorText, r.List, len(tg.names))
			}
		}
		get := testkit.TopicRequest{Op: testkit.TopicOpGet, Key: testkit.TopicKeyArg(listed[tg.names[0]].List.Results[0].DisplayKey), Owner: testkit.TopicOwnerArg(owner)}
		for surface, r := range tg.results(t, ctx, get, admin) {
			if r.Rejected() || r.Get == nil || !r.Get.Found {
				t.Errorf("%s get: rejected %v (%q), result %+v; want the Topic found", surface, r.Rejected(), r.ErrorText, r.Get)
			}
		}
		for surface, r := range tg.results(t, ctx, testkit.TopicRequest{Op: testkit.TopicOpOwners}, admin) {
			if r.Rejected() || r.Owners == nil || !slices.ContainsFunc(r.Owners.Results, func(row core.TopicOwnerRow) bool { return row.Owner == owner }) {
				t.Errorf("%s owners: rejected %v (%q); want the owner just added listed", surface, r.Rejected(), r.ErrorText)
			}
		}
		// Lexical search is served the same way (the availability rule: it
		// needs neither the chunker nor a finished upgrade) and finds what the
		// add wrote, as soon as it returned.
		lexical := tsLexical(testkit.TopicAddValueFirst)
		lexical.Owner = testkit.TopicOwnerArg(owner)
		if found := tsSearch(t, ctx, tg, lexical, admin); len(found.Search.Results) == 0 {
			t.Errorf("lexical search found nothing of the values just added")
		}
		testkit.WaitTopicEmbedded(t, d.StateDir)
		for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
			r := lexical
			r.Mode = testkit.TopicModeArg(mode)
			page := tsSearch(t, ctx, tg, r, admin)
			if page.Search.NotYetSearchable == nil || *page.Search.NotYetSearchable != 0 || len(page.Search.Results) == 0 {
				t.Fatalf("%s while message query unavailable: %+v", mode, page.Search)
			}
		}
	}
	// The upgrade's progress detail varies by surface, and an MCP refusal
	// carries a request_id line, so the first line is compared by prefix.
	queryRefused := func(t *testing.T) {
		t.Helper()
		for _, c := range []testkit.SurfaceCaller{bot, admin} {
			for surface, o := range d.Query(t, ctx, browseReq(c)) {
				first, _, _ := strings.Cut(o.Text, "\n")
				if !o.Refused || !strings.HasPrefix(first, availability.ReasonUpgradeInProgress) {
					t.Errorf("%s query: refused %v, text %q; want a refusal starting %q", surface, o.Refused, o.Text, availability.ReasonUpgradeInProgress)
				}
			}
		}
	}

	t.Run("chunker down", func(t *testing.T) {
		d.WaitIngestReasonPrefix(t, ctx, availability.ReasonChunkerDown)
		served(t)
	})
	d.SeedUpgrade(t, 1, 2)
	t.Run("upgrade in progress", func(t *testing.T) {
		served(t)
		queryRefused(t)
	})
}

// topicAddRefusal is one refused add of the parity table.
type topicAddRefusal struct {
	name   string
	req    testkit.TopicRequest
	caller testkit.SurfaceCaller
	want   string
}

// topicCLIFromArgs runs the raw argument list args as a CLI child declaring
// c and returns it as a Topic result.
func topicCLIFromArgs(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, op testkit.TopicOp, c testkit.SurfaceCaller, args []string) testkit.TopicResult {
	t.Helper()
	out, err := testkit.RunCLICommandOutcome(ctx, d.CLI, c, args...)
	if err != nil {
		t.Fatalf("CLI %v: %v", args, err)
	}
	return testkit.TopicResult{Surface: testkit.StatusSurfaceCLI, Op: op, Output: []byte(out.Stdout), ErrorText: strings.TrimSuffix(out.Stderr, "\n"), ExitCode: out.ExitCode}
}

// TestTopicParity_AddOutcomesAndRefusals (SD-1, KV-7, CE-5, CE-7, CE-8,
// CE-23, CE-24, RS-9): over the real CLI and serve, an add creates, appends
// with every outcome word, and refuses at tiers 3, 4, 5 and 7 with the same
// text on both surfaces and no change to the usage; the tier-7 pairs name
// the first fault, a flag before the positionals changes nothing and an
// `intent` changes nothing. The caps' tier-9 rows are
// TestTopicParity_AddCapRefusals, tier 2 TestTopicParity_AddDatabaseUnavailable.
func TestTopicParity_AddOutcomesAndRefusals(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startUnseededTopicDeployment(t, nil)
	tg := matrixTopicTarget(d)
	bot := d.Caller(testkit.RosterBotFresh)
	admin := d.Admin()
	owner := testkit.RosterBotFresh.Poster
	first, second, third := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird

	var topics [][]string
	newKeys := func() map[string]string {
		keys := map[string]string{}
		for _, name := range tg.names {
			keys[name] = topicAddKey(t)
		}
		return keys
	}
	addBoth := func(t *testing.T, keys map[string]string, req func(key string) testkit.TopicRequest, created bool, outcomes []string) {
		t.Helper()
		res := map[string]testkit.TopicResult{}
		for _, name := range tg.names {
			res[name] = tg.on(t, ctx, name, req(keys[name]), bot)
		}
		if err := testkit.CheckTopicEquivalence(res); err != nil {
			t.Errorf("add: %v", err)
		}
		for surface, r := range res {
			if r.Rejected() || r.Add == nil || r.Add.Created != created || !slices.Equal(r.Add.Outcomes, outcomes) {
				t.Errorf("%s: rejected %v (%q), add %+v; want created %v, outcomes %v", surface, r.Rejected(), r.ErrorText, r.Add, created, outcomes)
			}
		}
	}
	values := func(vs ...string) func(string) testkit.TopicRequest {
		return func(key string) testkit.TopicRequest { return topicAddReq(key, vs...) }
	}
	requireUsage := func(t *testing.T) {
		t.Helper()
		want := topicUsageAfter(tg.caps, topics...)
		if got := tg.usageOf(t, ctx, owner); got == nil || *got != want {
			t.Errorf("usage %+v; want %+v", got, want)
		}
	}

	keys := newKeys()
	t.Run("a creating add and an appending add", func(t *testing.T) {
		addBoth(t, keys, values(first, second), true, testkit.TopicAddedOutcomes(2))
		// A value already in the Topic at two positions, and a new value
		// repeated in the call.
		addBoth(t, keys, values(first, third, first, third), false,
			[]string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAdded, core.TopicOutcomeAlreadyPresent, core.TopicOutcomeDuplicateInCall})
		addBoth(t, keys, values(second, first), false, []string{core.TopicOutcomeAlreadyPresent, core.TopicOutcomeAlreadyPresent})
		for _, name := range tg.names {
			topics = append(topics, []string{keys[name], first, second, third})
		}
		requireUsage(t)
	})
	t.Run("a creating add with a repeated new value", func(t *testing.T) {
		repeat := newKeys()
		addBoth(t, repeat, values(first, first), true, []string{core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall})
		for _, name := range tg.names {
			topics = append(topics, []string{repeat[name], first})
		}
		requireUsage(t)
	})

	over := testkit.TopicAddOversizeOfDefaults()
	callItems := func(key string) testkit.TopicRequest {
		req := topicAddReq(key)
		req.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: over.CallItems}
		return req
	}
	rows := []topicAddRefusal{
		{"tier 3: not an accepted caller", topicAddReq(topicAddKey(t), first), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
		{"tier 4: owner from a bot", topicAddOwnerReq(topicAddKey(t), owner, first), bot, core.TopicTextAdminCallerRequired},
		{"tier 4: admin without an owner", topicAddReq(topicAddKey(t), first), admin, core.TopicTextOwnerRequired},
		{"tier 5: an empty value", topicAddReq(topicAddKey(t), first, ""), bot, core.TopicValueError(1, core.TopicValueEmpty).Error()},
		{"tier 7: an oversized key", topicAddReq(over.Key, first), bot, over.KeyError.Error()},
		{"tier 7: an oversized value", topicAddReq(topicAddKey(t), over.Value), bot, over.ValueError.Error()},
		{"tier 7: the per-call limit", callItems(topicAddKey(t)), bot, over.CallError.Error()},
		{"the per-call limit before an oversized key", callItems(over.Key), bot, over.CallError.Error()},
		{"an oversized key before an oversized value", topicAddReq(over.Key, over.Value), bot, over.KeyError.Error()},
	}
	t.Run("refusals", func(t *testing.T) {
		before := tg.snapshot(t, ctx, owner)
		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				tg.refusal(t, ctx, row.req, row.caller, row.want)
				tg.requireUnchanged(t, ctx, row.name, before)
			})
		}
	})

	t.Run("flags before and after the positionals", func(t *testing.T) {
		req := topicAddReq(topicAddKey(t), first, "")
		req.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		args, err := testkit.TopicCLIArgsFlagsAround(req)
		if err != nil {
			t.Fatalf("TopicCLIArgsFlagsAround: %v", err)
		}
		around := topicCLIFromArgs(t, ctx, d, testkit.TopicOpAdd, bot, args)
		mcp := tg.on(t, ctx, testkit.StatusSurfaceMCP, req, bot)
		if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: around, testkit.StatusSurfaceMCP: mcp}); err != nil {
			t.Errorf("flags around the positionals: %v", err)
		}
		want := core.TopicValueError(1, core.TopicValueEmpty).Error()
		if text, rejected, _, err := testkit.TopicCanonical(around); err != nil || !rejected || text != want {
			t.Errorf("CLI: %q, rejected %v, err %v; want the refusal %q", text, rejected, err, want)
		}
	})

	t.Run("intent changes nothing", func(t *testing.T) {
		intent := testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		for _, name := range tg.names {
			plainKey, intentKey := topicAddKey(t), topicAddKey(t)
			run := func(key string, withIntent bool, vs ...string) testkit.TopicResult {
				req := topicAddReq(key, vs...)
				if withIntent {
					req.Intent = intent
				}
				return tg.on(t, ctx, name, req, bot)
			}
			bytesOf := func(r testkit.TopicResult) string {
				text, _, _, err := testkit.TopicCanonical(r)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				return text
			}
			// Creating, then finding what is there, with the intent on
			// either side; then a refusal.
			if a, b := bytesOf(run(plainKey, false, first, second)), bytesOf(run(intentKey, true, first, second)); a != b {
				t.Errorf("%s: creating add %q without intent, %q with", name, a, b)
			}
			if a, b := bytesOf(run(plainKey, true, first, second)), bytesOf(run(intentKey, false, first, second)); a != b {
				t.Errorf("%s: repeated add %q with intent, %q without", name, a, b)
			}
			if a, b := bytesOf(run(plainKey, false, first, "")), bytesOf(run(plainKey, true, first, "")); a != b {
				t.Errorf("%s: refusal %q without intent, %q with", name, a, b)
			}
			topics = append(topics, []string{plainKey, first, second}, []string{intentKey, first, second})
		}
		requireUsage(t)
	})
}

// TestTopicParity_AddCapRefusals (CE-1, CE-7, CE-23, CE-24): each tier-9 cap
// refuses an add on both surfaces naming the cap, the usage and the limit
// and leaves the usage as it was; the Topic, value and storage caps broken
// together report the Topic cap, the value and storage caps the value cap,
// and a tier-7 value over a full Topic cap reports tier 7. Serve and the CLI
// read the cap file, so each case starts its own deployment.
func TestTopicParity_AddCapRefusals(t *testing.T) {
	t.Parallel()
	for _, c := range testkit.TopicAddCapCases() {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			cfg := testkit.TopicsConfigOfCaps(c.Caps)
			d := startUnseededTopicDeployment(t, &cfg)
			tg := matrixTopicTarget(d)
			tg.caps = c.Caps
			bot := d.Caller(testkit.RosterBotFresh)
			owner := testkit.RosterBotFresh.Poster

			var topics [][]string
			for _, s := range c.Fill {
				strs := testkit.TopicItemStrings(s.Values)
				requireAddOutcome(t, ctx, tg, testkit.StatusSurfaceCLI, topicAddReq(s.Key, strs...), bot, true, testkit.TopicAddedOutcomes(len(strs)))
				topics = append(topics, append([]string{s.Key}, strs...))
			}
			want := topicUsageAfter(c.Caps, topics...)
			before := tg.snapshot(t, ctx, owner)
			if got := before[owner]; got == nil || *got != want {
				t.Fatalf("usage after the fill %+v; want %+v", got, want)
			}
			tg.refusal(t, ctx, topicAddReq(c.Last.Key, testkit.TopicItemStrings(c.Last.Values)...), bot, c.Want.Error())
			tg.requireUnchanged(t, ctx, c.Name, before)
		})
	}
}

// TestTopicParity_AddDatabaseUnavailable (EA-15, the CLI side): with the
// database unreadable the CLI's add, remove and delete report `database unavailable` for a
// bot, for admin and for a caller that would otherwise be refused at a later
// tier. Serve's probe going down is covered in process by
// cmd/recall/serve_topic_closure_test.go: the real binary has no fault seam
// for it.
func TestTopicParity_AddDatabaseUnavailable(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	dbPath := config.DBPath(d.StateDir)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.RemoveAll(dbPath + suffix); err != nil {
			t.Fatalf("remove %s: %v", dbPath+suffix, err)
		}
	}
	if err := os.Mkdir(dbPath, 0o700); err != nil {
		t.Fatalf("make the database path unreadable: %v", err)
	}
	tg := matrixTopicTarget(d)
	key := topicAddKey(t)
	for name, row := range map[string]struct {
		req testkit.TopicRequest
		c   testkit.SurfaceCaller
	}{
		"bot":                    {topicAddReq(key, testkit.TopicAddValueFirst), d.Caller(testkit.RosterBotFresh)},
		"admin":                  {topicAddOwnerReq(key, topicFreshOwner(t), testkit.TopicAddValueFirst), d.Admin()},
		"unaccepted caller":      {topicAddReq(key, testkit.TopicAddValueFirst), d.Caller(testkit.RosterUnknownPoster)},
		"an invalid value":       {topicAddReq(key, ""), d.Caller(testkit.RosterBotFresh)},
		"an owner from a bot":    {topicAddOwnerReq(key, topicFreshOwner(t), testkit.TopicAddValueFirst), d.Caller(testkit.RosterBotFresh)},
		"admin without an owner": {topicAddReq(key, testkit.TopicAddValueFirst), d.Admin()},
		// Remove and delete answer the same, before any other check.
		"remove by a bot":                 {topicRemoveReq(key, testkit.TopicAddValueFirst), d.Caller(testkit.RosterBotFresh)},
		"remove by admin":                 {topicNaming(topicRemoveReq(key, testkit.TopicAddValueFirst), testkit.TopicOwnerArg(topicFreshOwner(t))), d.Admin()},
		"remove of an invalid value":      {topicRemoveReq(key, ""), d.Caller(testkit.RosterBotFresh)},
		"remove by an unaccepted caller":  {topicRemoveReq(key, testkit.TopicAddValueFirst), d.Caller(testkit.RosterUnknownPoster)},
		"delete by a bot":                 {topicDeleteReq(key), d.Caller(testkit.RosterBotFresh)},
		"delete by admin":                 {topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(topicFreshOwner(t))), d.Admin()},
		"delete by an unaccepted caller":  {topicDeleteReq(key), d.Caller(testkit.RosterUnknownPoster)},
		"delete naming an owner as a bot": {topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(topicFreshOwner(t))), d.Caller(testkit.RosterBotFresh)},
	} {
		t.Run(name, func(t *testing.T) {
			tg.refusal(t, ctx, row.req, row.c, core.TopicTextDatabaseUnavailable)
		})
	}
	// Alias add and alias remove answer the same, before any other check
	// (EA-15): whoever calls and however the call is malformed.
	for _, op := range topicAliasOps {
		aliasReq := func(items ...string) testkit.TopicRequest { return testkit.TopicAliasReq(op, key, items...) }
		for name, row := range map[string]struct {
			req testkit.TopicRequest
			c   testkit.SurfaceCaller
		}{
			"by a bot":                  {aliasReq(topicAddKey(t)), d.Caller(testkit.RosterBotFresh)},
			"by admin":                  {topicNaming(aliasReq(topicAddKey(t)), testkit.TopicOwnerArg(topicFreshOwner(t))), d.Admin()},
			"by an unaccepted caller":   {aliasReq(topicAddKey(t)), d.Caller(testkit.RosterUnknownPoster)},
			"of an invalid alias":       {aliasReq(testkit.TopicAliasBadTexts()[0].Alias), d.Caller(testkit.RosterBotFresh)},
			"with none given":           {aliasReq(), d.Caller(testkit.RosterBotFresh)},
			"naming an owner as a bot":  {topicNaming(aliasReq(topicAddKey(t)), testkit.TopicOwnerArg(topicFreshOwner(t))), d.Caller(testkit.RosterBotFresh)},
			"by admin without an owner": {aliasReq(topicAddKey(t)), d.Admin()},
		} {
			t.Run(string(op)+" "+name, func(t *testing.T) {
				tg.refusal(t, ctx, row.req, row.c, core.TopicTextDatabaseUnavailable)
			})
		}
	}
}

func TestTopicParity_ReadRows(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	n := testkit.TopicReadChainSize()
	set := testkit.TopicOwnerSeed{Owner: testkit.TopicUsageBotOne.Owner, Seeds: append(testkit.TopicReadTopicSeeds(n), testkit.TopicReadValueSeeds(testkit.TopicKeyPlaceholder, n)...)}
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), set)
	d.Start(t)
	tg := matrixTopicTarget(d)
	bot, admin := testkit.CallerLiteral(set.Owner), d.Admin()

	missing := pgFirst(testkit.TopicOpGet)
	missing.Key = testkit.TopicKeyArg(testkit.TopicAddKeys(n + 1)[n])
	// A middle page and a final page: the chains have three pages each.
	pages := func(op testkit.TopicOp) []testkit.TopicResult {
		return d.TopicPages(t, ctx, pgFirst(op), bot, 0, testkit.StatusSurfaceCLI)
	}
	getPages, listPages := pages(testkit.TopicOpGet), pages(testkit.TopicOpList)
	if len(getPages) != 3 || len(listPages) != 3 {
		t.Fatalf("test-setup: the get chain has %d pages and the list chain %d; want three each", len(getPages), len(listPages))
	}
	resume := func(op testkit.TopicOp, pages []testkit.TopicResult, i int) testkit.TopicRequest {
		return testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(pages[i-1].NextCursor())}
	}
	rows := []struct {
		name   string
		req    testkit.TopicRequest
		caller testkit.SurfaceCaller
	}{
		{"get found", pgFirst(testkit.TopicOpGet), bot},
		{"get not found", missing, bot},
		{"get middle page", resume(testkit.TopicOpGet, getPages, 1), bot},
		{"list middle page", resume(testkit.TopicOpList, listPages, 1), bot},
		{"list final page", resume(testkit.TopicOpList, listPages, 2), bot},
		{"owners", testkit.TopicRequest{Op: testkit.TopicOpOwners}, admin},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			plain := tg.results(t, ctx, row.req, row.caller)
			withIntent := row.req
			withIntent.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
			if row.req.Cursor != nil {
				// A continuation takes no fresh-query parameter, `intent`
				// among them, on either surface.
				tg.refusal(t, ctx, withIntent, row.caller, core.TopicCursorExclusiveError([]string{"intent"}).Error())
				if err := testkit.CheckTopicEquivalence(plainLabelled(plain)); err != nil {
					t.Error(err)
				}
				return
			}
			intent := tg.results(t, ctx, withIntent, row.caller)
			all := plainLabelled(plain)
			for surface, r := range intent {
				all[surface+" with intent"] = r
			}
			if err := testkit.CheckTopicEquivalence(all); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestTopicParity_SearchRows (SD-1, RS-9, II-1, AD-4): over a deployment
// whose bot holds the search world, lexical search within one Topic and across
// Topics, a Topic that is not there, and a middle page and the final page of a
// chain, answer the same on both surfaces; each first-page row also with an
// `intent`, which changes nothing, and each continuation with one, which both
// refuse alike. The caller-identity and admin refusals come before the text's.
func TestTopicParity_SearchRows(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	longKey := testkit.TopicAddKeys(1)[0]
	seeds := append(testkit.TopicSearchSeeds(), testkit.TopicSearchOverBudgetSeeds(longKey)...)
	d.SeedTopics(t, testkit.TopicsConfigDefaults(), testkit.TopicOwnerSeed{Owner: testkit.RosterBotFresh.Poster, Seeds: seeds})
	d.Start(t)
	tg := matrixTopicTarget(d)
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()

	// A key-only word within its Topic, and a word across every Topic.
	within, across := testkit.TopicSearchCases[3], testkit.TopicSearchCases[1]
	if within.Key == "" || across.Key != "" {
		t.Fatalf("test-setup: search cases %q and %q are not the within-Topic and across-Topics shapes", within.Name, across.Name)
	}
	chain := psFirst(longKey)
	chain.K = testkit.TopicKArg(core.DefaultK)
	chainPages := d.TopicPages(t, ctx, chain, bot, 0, testkit.StatusSurfaceCLI)
	if want := core.DefaultMaxTotal / core.DefaultK; len(chainPages) != want {
		t.Fatalf("test-setup: the chain has %d pages; want %d", len(chainPages), want)
	}
	resume := func(i int) testkit.TopicRequest {
		return testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(chainPages[i-1].NextCursor())}
	}
	missing := tsIn(tsLexical(testkit.TopicSearchWordA), testkit.TopicKeyPlaceholder)
	rows := []struct {
		name   string
		req    testkit.TopicRequest
		caller testkit.SurfaceCaller
	}{
		{"within one Topic", tsIn(tsLexical(within.Text), within.Key), bot},
		{"across Topics", tsLexical(across.Text), bot},
		{"Topic not found", missing, bot},
		{"middle page", resume(2), bot},
		{"final page", resume(len(chainPages) - 1), bot},
		{"admin naming the owner", func() testkit.TopicRequest {
			r := tsLexical(across.Text)
			r.Owner = testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
			return r
		}(), admin},
	}
	for _, row := range rows {
		t.Run(strings.ReplaceAll(row.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			plain := tg.results(t, ctx, row.req, row.caller)
			for surface, r := range plain {
				if r.Rejected() || r.Search == nil {
					t.Fatalf("%s: rejected %v (%q), %+v; want a search page", surface, r.Rejected(), r.ErrorText, r.Search)
				}
			}
			withIntent := row.req
			withIntent.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
			if row.req.Cursor != nil {
				tg.refusal(t, ctx, withIntent, row.caller, core.TopicCursorExclusiveError([]string{"intent"}).Error())
				if err := testkit.CheckTopicEquivalence(plainLabelled(plain)); err != nil {
					t.Error(err)
				}
				return
			}
			all := plainLabelled(plain)
			for surface, r := range tg.results(t, ctx, withIntent, row.caller) {
				all[surface+" with intent"] = r
			}
			if err := testkit.CheckTopicEquivalence(all); err != nil {
				t.Error(err)
			}
		})
	}

	// Tiers 3 and 4 come before the text's tier 5, whatever the text.
	owner := testkit.TopicOwnerArg(testkit.RosterBotFresh.Poster)
	blank := tsLexical("")
	named := tsLexical(testkit.TopicSearchWordA)
	named.Owner = owner
	refusals := []struct {
		name   string
		req    testkit.TopicRequest
		caller testkit.SurfaceCaller
		want   string
	}{
		{"not an accepted caller", tsLexical(testkit.TopicSearchWordA), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
		{"not an accepted caller, no text", blank, d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
		{"an owner from a bot", named, bot, core.TopicTextAdminCallerRequired},
		{"an owner from a bot, no text", func() testkit.TopicRequest { r := blank; r.Owner = owner; return r }(), bot, core.TopicTextAdminCallerRequired},
		{"admin without an owner", tsLexical(testkit.TopicSearchWordA), admin, core.TopicTextOwnerRequired},
		{"admin without an owner, no text", blank, admin, core.TopicTextOwnerRequired},
	}
	for _, row := range refusals {
		t.Run("refused: "+strings.ReplaceAll(row.name, " ", "_"), func(t *testing.T) {
			t.Parallel()
			tg.refusal(t, topicStepCtx(t), row.req, row.caller, row.want)
		})
	}
}

// TestTopicParity_SearchDatabaseUnavailable (EA-15, CE-23, the CLI side): with
// the database unreadable the CLI's search reports `database unavailable` for a
// bot, for admin and for a caller that would otherwise be refused at a later
// tier, however the call is malformed, and in every mode, `browse` (which is
// no Topic mode) included: tier 2 comes before tier 5. Serve's probe going
// down is covered in process by cmd/recall/serve_topic_closure_test.go.
func TestTopicParity_SearchDatabaseUnavailable(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	dbPath := config.DBPath(d.StateDir)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.RemoveAll(dbPath + suffix); err != nil {
			t.Fatalf("remove %s: %v", dbPath+suffix, err)
		}
	}
	if err := os.Mkdir(dbPath, 0o700); err != nil {
		t.Fatalf("make the database path unreadable: %v", err)
	}
	tg := matrixTopicTarget(d)
	word := testkit.TopicSearchWordA
	named := tsLexical(word)
	named.Owner = testkit.TopicOwnerArg(topicFreshOwner(t))
	for name, row := range map[string]struct {
		req testkit.TopicRequest
		c   testkit.SurfaceCaller
	}{
		"bot":                    {tsLexical(word), d.Caller(testkit.RosterBotFresh)},
		"admin":                  {named, d.Admin()},
		"unaccepted caller":      {tsLexical(word), d.Caller(testkit.RosterUnknownPoster)},
		"an owner from a bot":    {named, d.Caller(testkit.RosterBotFresh)},
		"admin without an owner": {tsLexical(word), d.Admin()},
		"no text":                {tsLexical(""), d.Caller(testkit.RosterBotFresh)},
		"the default mode":       {tsInMode(word, nil), d.Caller(testkit.RosterBotFresh)},
		"semantic":               {tsInMode(word, testkit.TopicModeArg(core.TopicSearchModeSemantic)), d.Caller(testkit.RosterBotFresh)},
		"hybrid":                 {tsInMode(word, testkit.TopicModeArg(core.TopicSearchModeHybrid)), d.Caller(testkit.RosterBotFresh)},
		"browse":                 {tsInMode(word, testkit.TopicModeArg("browse")), d.Caller(testkit.RosterBotFresh)},
		"browse and an empty key": {func() testkit.TopicRequest {
			r := tsInMode(word, testkit.TopicModeArg("browse"))
			r.Key = testkit.TopicKeyArg("")
			return r
		}(), d.Caller(testkit.RosterBotFresh)},
		"a cursor nobody issued": {testkit.TopicRequest{Op: testkit.TopicOpSearch, Cursor: testkit.TopicCursorArg(topicRuntimeValue(t, ""))}, d.Caller(testkit.RosterBotFresh)},
	} {
		t.Run(name, func(t *testing.T) {
			tg.refusal(t, ctx, row.req, row.c, core.TopicTextDatabaseUnavailable)
		})
	}
}

// TestTopicParity_SearchEmbedderDown (CE-23, SR-7.5): with the embedder down,
// a semantic search with a supplied empty key gets the key's text (tier 5
// before tier 6), one with a well-formed key gets `embedding backend
// unavailable`, and lexical search answers all the while.
func TestTopicParity_SearchEmbedderDown(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	tei := testkit.StartFakeTEIServer(t)
	tei.SetHealthy(false)
	d, bot := tsStart(t, config.EmbedderEnvVar+"=", config.TEIEndpointEnvVar+"="+tei.URL)
	tg := matrixTopicTarget(d)
	tei.SetEmbedOutage(true)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		for _, row := range []struct {
			name string
			req  testkit.TopicRequest
			want string
		}{
			{"key before unavailable", tsIn(tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), ""), core.ErrTopicKeyEmpty.Error()},
			{"k before unavailable", func() testkit.TopicRequest {
				r := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
				r.K = testkit.TopicKArg(0)
				return r
			}(), core.TopicKTooSmallError(0).Error()},
			{"byte limit before unavailable", tsInMode(tsOverBound(t), testkit.TopicModeArg(mode)), core.TopicSearchTextTooLargeError(int64(len(tsOverBound(t)))).Error()},
			{"unavailable before missing Topic", tsIn(tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), testkit.TopicKeyPlaceholder), core.TopicTextEmbedderUnavailable},
		} {
			t.Run(mode+"/"+row.name, func(t *testing.T) { tg.refusal(t, ctx, row.req, bot, row.want) })
		}
	}
	semantic := testkit.TopicModeArg(core.TopicSearchModeSemantic)

	emptyKey := tsInMode(testkit.TopicSearchWordA, semantic)
	emptyKey.Key = testkit.TopicKeyArg("")
	tg.refusal(t, ctx, emptyKey, bot, core.ErrTopicKeyEmpty.Error())
	tg.refusal(t, ctx, tsIn(tsInMode(testkit.TopicSearchWordA, semantic), testkit.TopicSearchKeyHarbor), bot, core.TopicTextEmbedderUnavailable)
	tg.refusal(t, ctx, tsInMode(testkit.TopicSearchWordA, nil), bot, core.TopicTextEmbedderUnavailable)
	tsRequireHits(t, "lexical", tsSearch(t, ctx, tg, tsLexical(testkit.TopicSearchWordC), bot), false, testkit.TopicSearchCases[2].Want)
}

// plainLabelled labels each surface's result, failing nothing: a rejected
// one differs from the rest in CheckTopicEquivalence.
func plainLabelled(results map[string]testkit.TopicResult) map[string]testkit.TopicResult {
	out := map[string]testkit.TopicResult{}
	for surface, r := range results {
		out[surface+" plain"] = r
	}
	return out
}

// TestTopicParity_ReadDatabaseUnavailable (EA-15, the CLI side): with the
// database unreadable the CLI's get, list and owners report `database
// unavailable` for a bot, for admin and for a caller that would otherwise be
// refused at a later tier. Serve's probe going down is covered in process by
// cmd/recall/serve_topic_closure_test.go.
func TestTopicParity_ReadDatabaseUnavailable(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	dbPath := config.DBPath(d.StateDir)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		if err := os.RemoveAll(dbPath + suffix); err != nil {
			t.Fatalf("remove %s: %v", dbPath+suffix, err)
		}
	}
	if err := os.Mkdir(dbPath, 0o700); err != nil {
		t.Fatalf("make the database path unreadable: %v", err)
	}
	tg := matrixTopicTarget(d)
	named := func(op testkit.TopicOp) testkit.TopicRequest { return taNamed(op, topicFreshOwner(t), 0) }
	for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList, testkit.TopicOpOwners} {
		for name, row := range map[string]struct {
			req testkit.TopicRequest
			c   testkit.SurfaceCaller
		}{
			"bot":                    {pgFirst(op), d.Caller(testkit.RosterBotFresh)},
			"admin":                  {named(op), d.Admin()},
			"unaccepted caller":      {pgFirst(op), d.Caller(testkit.RosterUnknownPoster)},
			"an owner from a bot":    {named(op), d.Caller(testkit.RosterBotFresh)},
			"admin without an owner": {pgFirst(op), d.Admin()},
			"a cursor nobody issued": {testkit.TopicRequest{Op: op, Cursor: testkit.TopicCursorArg(topicRuntimeValue(t, ""))}, d.Caller(testkit.RosterBotFresh)},
		} {
			t.Run(string(op)+" "+name, func(t *testing.T) {
				tg.refusal(t, ctx, row.req, row.c, core.TopicTextDatabaseUnavailable)
			})
		}
	}
}

// topicCanonText is r's canonical text, failing t on a convention breach.
func topicCanonText(t *testing.T, r testkit.TopicResult) string {
	t.Helper()
	text, _, _, err := testkit.TopicCanonical(r)
	if err != nil {
		t.Fatalf("%s: %v", r.Surface, err)
	}
	return text
}

// TestTopicParity_RemoveDeleteRefusals (SD-1, II-1, II-2, AD-4, CE-23, CE-24,
// RS-9): over the real CLI and serve, remove and delete refuse at tiers 3, 4
// and 5 with the same text on both surfaces and change nothing, tier 5 in the
// documented order (key, values, owner); a flag before the positionals changes
// nothing and an `intent` changes nothing, on a refusal and on a write.
func TestTopicParity_RemoveDeleteRefusals(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startUnseededTopicDeployment(t, nil)
	tg := matrixTopicTarget(d)
	bot, admin := d.Caller(testkit.RosterBotFresh), d.Admin()
	owner := testkit.RosterBotFresh.Poster
	first, second := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond
	malformed := testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)

	keys := map[string]string{}
	for _, name := range tg.names {
		keys[name] = topicAddKey(t)
	}
	requireCreated(t, tg.eachOn(t, ctx, bot, func(s string) testkit.TopicRequest { return topicAddReq(keys[s], first, second) }), []string{first, second})
	key := keys[tg.names[0]]
	empty := core.TopicValueError(1, core.TopicValueEmpty).Error()

	rows := []struct {
		name   string
		req    testkit.TopicRequest
		caller testkit.SurfaceCaller
		want   string
	}{
		{"remove tier 3: not an accepted caller", topicRemoveReq(key, first), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
		{"delete tier 3: not an accepted caller", topicDeleteReq(key), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
		{"remove tier 4: owner from a bot", topicNaming(topicRemoveReq(key, first), testkit.TopicOwnerArg(owner)), bot, core.TopicTextAdminCallerRequired},
		{"delete tier 4: owner from a bot", topicNaming(topicDeleteReq(key), testkit.TopicOwnerArg(owner)), bot, core.TopicTextAdminCallerRequired},
		{"tier 4 before tier 5: owner from a bot, an empty value", topicNaming(topicRemoveReq(key, ""), testkit.TopicOwnerArg(owner)), bot, core.TopicTextAdminCallerRequired},
		{"remove tier 4: admin without an owner", topicRemoveReq(key, first), admin, core.TopicTextOwnerRequired},
		{"delete tier 4: admin without an owner", topicDeleteReq(key), admin, core.TopicTextOwnerRequired},
		{"remove tier 5: an empty key", topicRemoveReq("", first), bot, core.ErrTopicKeyEmpty.Text()},
		{"delete tier 5: an empty key", topicDeleteReq(""), bot, core.ErrTopicKeyEmpty.Text()},
		{"remove tier 5: an empty value", topicRemoveReq(key, first, ""), bot, empty},
		{"remove tier 5: no values", topicRemoveReq(key), bot, core.TopicTextValuesNoneGiven},
		{"remove tier 5: the key before the values", topicRemoveReq("", ""), bot, core.ErrTopicKeyEmpty.Text()},
		{"remove tier 5: the values before the owner", topicNaming(topicRemoveReq(key, ""), malformed), admin, core.TopicValueError(0, core.TopicValueEmpty).Error()},
		{"remove tier 5: a malformed owner", topicNaming(topicRemoveReq(key, first), malformed), admin, core.TopicTextOwnerMalformed},
		{"delete tier 5: the key before the owner", topicNaming(topicDeleteReq(""), malformed), admin, core.ErrTopicKeyEmpty.Text()},
		{"delete tier 5: a malformed owner", topicNaming(topicDeleteReq(key), malformed), admin, core.TopicTextOwnerMalformed},
	}
	before := tg.snapshot(t, ctx, owner)
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			tg.refusal(t, ctx, row.req, row.caller, row.want)
			tg.requireUnchanged(t, ctx, row.name, before)
		})
	}

	t.Run("flags before and after the positionals", func(t *testing.T) {
		req := topicRemoveReq(key, first, "")
		req.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		args, err := testkit.TopicCLIArgsFlagsAround(req)
		if err != nil {
			t.Fatalf("TopicCLIArgsFlagsAround: %v", err)
		}
		around := topicCLIFromArgs(t, ctx, d, testkit.TopicOpRemove, bot, args)
		mcp := tg.on(t, ctx, testkit.StatusSurfaceMCP, req, bot)
		if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: around, testkit.StatusSurfaceMCP: mcp}); err != nil {
			t.Errorf("flags around the positionals: %v", err)
		}
		if text, rejected, _, err := testkit.TopicCanonical(around); err != nil || !rejected || text != empty {
			t.Errorf("CLI: %q, rejected %v, err %v; want the refusal %q", text, rejected, err, empty)
		}
	})

	t.Run("intent changes nothing", func(t *testing.T) {
		intent := testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		for _, name := range tg.names {
			plain, with := topicAddKey(t), topicAddKey(t)
			for _, k := range []string{plain, with} {
				requireAddOutcome(t, ctx, tg, name, topicAddReq(k, first, second), bot, true, testkit.TopicAddedOutcomes(2))
			}
			run := func(req testkit.TopicRequest, withIntent bool) string {
				if withIntent {
					req.Intent = intent
				}
				return topicCanonText(t, tg.on(t, ctx, name, req, bot))
			}
			if a, b := run(topicRemoveReq(plain, first), false), run(topicRemoveReq(with, first), true); a != b {
				t.Errorf("%s: remove %q without intent, %q with", name, a, b)
			}
			if a, b := run(topicRemoveReq(plain, first), false), run(topicRemoveReq(with, first), true); a != b {
				t.Errorf("%s: repeated remove %q without intent, %q with", name, a, b)
			}
			if a, b := run(topicRemoveReq(plain, first, ""), false), run(topicRemoveReq(plain, first, ""), true); a != b {
				t.Errorf("%s: refused remove %q without intent, %q with", name, a, b)
			}
			if a, b := run(topicDeleteReq(plain), false), run(topicDeleteReq(with), true); a != b {
				t.Errorf("%s: delete %q without intent, %q with", name, a, b)
			}
			if a, b := run(topicDeleteReq(plain), false), run(topicDeleteReq(with), true); a != b {
				t.Errorf("%s: repeated delete %q without intent, %q with", name, a, b)
			}
		}
	})
}

// TestTopicParity_RemoveDeleteRawText (KV-5, KV-8, KV-10): the raw
// arguments of testkit.TopicRawRemoveCases and TopicRawDeleteCases, over
// Streamable HTTP and through the bridge, give the CLI's outcome for the same
// bytes: invalid UTF-8 and unpaired surrogates in the key or a value refused
// with the same text, valid escapes reaching a Topic the owner does not have.
func TestTopicParity_RemoveDeleteRawText(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := startUnseededTopicDeployment(t, nil)
	bot := d.Caller(testkit.RosterBotFresh)
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(testkit.RosterBotFresh.Poster))
	owner := testkit.RosterBotFresh.Poster
	tg := matrixTopicTarget(d)

	for _, set := range []struct {
		op    testkit.TopicOp
		cases []testkit.TopicRawAddCase
		cli   map[string]testkit.TopicRequest
	}{
		{testkit.TopicOpRemove, testkit.TopicRawRemoveCases(), testkit.TopicRawRemoveCLIRequests()},
		{testkit.TopicOpDelete, testkit.TopicRawDeleteCases(), testkit.TopicRawDeleteCLIRequests()},
	} {
		op, err := testkit.TopicOperationFor(set.op)
		if err != nil {
			t.Fatalf("testkit.TopicOperationFor: %v", err)
		}
		for _, c := range set.cases {
			t.Run(string(set.op)+"/"+c.Name, func(t *testing.T) {
				req, ok := set.cli[c.Name]
				if !ok {
					t.Fatalf("no CLI request for the raw case %q", c.Name)
				}
				httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, set.op, c.Args, bot)
				if err != nil {
					t.Fatalf("RunMCPTopicRaw: %v", err)
				}
				cliRes, err := testkit.RunCLITopic(ctx, d.CLI, req, bot)
				if err != nil {
					t.Fatalf("RunCLITopic: %v", err)
				}
				results := map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes, "bridge": callBridgeRaw(t, ctx, bridge.Session, op, c.Args)}
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Error(err)
				}
				for label, r := range results {
					text, rejected, _, err := testkit.TopicCanonical(r)
					if err != nil {
						t.Fatalf("%s: %v", label, err)
					}
					if c.WantText != "" {
						if !rejected || text != c.WantText {
							t.Errorf("%s: %q, rejected %v; want the refusal %q", label, text, rejected, c.WantText)
						}
						continue
					}
					if rejected {
						t.Errorf("%s: refused %q; want an accepted call on a Topic the owner does not have", label, text)
					}
				}
				if c.WantText == "" {
					switch set.op {
					case testkit.TopicOpRemove:
						requireRemoveResult(t, map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes}, false, false, c.WantOutcomes)
					default:
						requireDeleteResult(t, map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes}, false, 0)
					}
				}
			})
		}
	}
	// Nothing in the table wrote anything.
	t.Run("nothing written", func(t *testing.T) {
		if got := tg.usageOf(t, ctx, owner); got == nil || *got != topicUsageAfter(tg.caps) {
			t.Errorf("usage %+v; want none stored", got)
		}
	})
}

// Alias add and alias remove rows (SD-1, SD-2, SD-4, KV-7, CE-23 to CE-25,
// RS-9, EA-15, II-1; Epic 10, Task t2.f43.fz.mb): the same tables as the add's,
// run for both alias operations through testkit.RunTopic and
// testkit.CheckTopicEquivalence. The cap rows are topics_caps_test.go's; the
// tiers' order is core's (topics_alias_errors_test.go), run here over the real
// binaries.
//
//   - TestTopicParity_AliasOutcomesAndRefusals: every outcome word of both
//     operations, found false, and a refusal at tiers 3, 4, 5, 7 and 8 (the
//     last-key refusal included), with identical text on both surfaces, the
//     usage unchanged, no submitted text (key, alias or owner) in any error
//     (CE-25), the lowest failing position reported (CE-24), and an `intent`
//     changing nothing (RS-9).
//   - TestTopicParity_AliasTierPairs (CE-23): the alias-bound scenario's
//     refused alias, then each testkit.TopicAliasPairs row, a call that two
//     refusals could report, gets the one error the tiers' order says.
//   - TestTopicParity_AliasRefusalsOnTheStagedRoute (CE-23): the same refusals
//     of testkit.TopicAliasRefusals on either side of the staging threshold.
//   - The database-unavailable rows are in TestTopicParity_AddDatabaseUnavailable,
//     the availability rows in TestTopicParity_ServedWhileQueriesAreNot, the
//     help, description and schema rows in TestTopicParity_HelpAndSchema.

// topicSubmittedTexts are the texts req submits that an error must not echo
// (CE-25): its key, aliases and owner, those that are more than white space.
func topicSubmittedTexts(req testkit.TopicRequest) []string {
	var out []string
	for _, s := range slices.Concat(req.Aliases, req.AliasInput.Items, []string{derefString(req.Key), derefString(req.Owner)}) {
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func TestTopicParity_AliasOutcomesAndRefusals(t *testing.T) {
	t.Parallel()
	d := startUnseededTopicDeployment(t, nil)
	tg := matrixTopicTarget(d)
	bot := d.Caller(testkit.RosterBotFresh)
	admin := d.Admin()
	owner := testkit.RosterBotFresh.Poster
	first := testkit.TopicAddValueFirst
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	added, already, dup := core.TopicOutcomeAdded, core.TopicOutcomeAlreadyKey, core.TopicOutcomeDuplicateInCall
	removed, notAKey := core.TopicOutcomeRemoved, core.TopicOutcomeNotAKey

	// Each surface gets Topics of its own, so the results are comparable.
	type world struct{ key, a, b, absent, missing string }
	worlds := map[string]world{}
	var topics [][]string
	for _, name := range tg.names {
		w := world{topicAddKey(t), topicAddKey(t), topicAddKey(t), topicAddKey(t), topicAddKey(t)}
		worlds[name] = w
		topics = append(topics, []string{w.key, first})
	}
	each := func(t *testing.T, ctx context.Context, op testkit.TopicOp, items func(world) []string, key func(world) string) map[string]testkit.TopicResult {
		t.Helper()
		return tg.eachOn(t, ctx, bot, func(s string) testkit.TopicRequest {
			return testkit.TopicAliasReq(op, key(worlds[s]), items(worlds[s])...)
		})
	}
	keyOf := func(w world) string { return w.key }
	missingOf := func(w world) string { return w.missing }

	t.Run("outcomes", func(t *testing.T) {
		ctx := topicStepCtx(t)
		requireCreated(t, tg.eachOn(t, ctx, bot, func(s string) testkit.TopicRequest { return topicAddReq(worlds[s].key, first) }), []string{first})
		requireAliasResults(t, each(t, ctx, add, func(w world) []string { return []string{w.a} }, keyOf), true, added)
		requireAliasResults(t, each(t, ctx, add, func(w world) []string { return []string{w.a} }, keyOf), true, already)
		requireAliasResults(t, each(t, ctx, add, func(w world) []string { return []string{strings.ToUpper(w.a), w.b, w.b, w.key} }, keyOf), true, already, added, dup, already)
		requireAliasResults(t, each(t, ctx, remove, func(w world) []string { return []string{w.a, w.absent} }, keyOf), true, removed, notAKey)
		requireAliasResults(t, each(t, ctx, remove, func(w world) []string { return []string{w.a} }, keyOf), true, notAKey)
		requireAliasResults(t, each(t, ctx, add, func(w world) []string { return []string{w.a} }, missingOf), false)
		requireAliasResults(t, each(t, ctx, remove, func(w world) []string { return []string{w.a} }, missingOf), false)
		// The Topic holds its key and the one alias still; the usage counts the
		// alias bytes once each.
		want := topicUsageAfter(tg.caps, topics...)
		for _, w := range worlds {
			want.BytesUsed += int64(len(w.b))
		}
		tg.usage(t, ctx, topicUsageReq(), bot, want)
	})

	// The refusals share one Topic of key holding the alias held, and a second
	// Topic taken, so every row's request can run on both surfaces.
	key, held, taken := topicAddKey(t), topicAddKey(t), topicAddKey(t)
	fresh := func() string { return topicAddKey(t) }
	bad, limits := testkit.TopicAliasBadTexts(), testkit.TopicAliasCallLimitCases()
	type refusal struct {
		name   string
		req    testkit.TopicRequest
		caller testkit.SurfaceCaller
		want   string
	}
	var rows []refusal
	for _, op := range []testkit.TopicOp{add, remove} {
		label := string(op) + ": "
		aliasReq := func(items ...string) testkit.TopicRequest { return testkit.TopicAliasReq(op, key, items...) }
		// The lists over the per-call limit are bigger than an argument list.
		stdinReq := func(items []string) testkit.TopicRequest {
			return capAliasInputReq(op, key, testkit.TopicInputStdin, items)
		}
		own := func(req testkit.TopicRequest) testkit.TopicRequest {
			return topicNaming(req, testkit.TopicOwnerArg(owner))
		}
		malformed := func(req testkit.TopicRequest) testkit.TopicRequest {
			return topicNaming(req, testkit.TopicOwnerArg(testkit.CallerMalformedPosterID))
		}
		rows = append(rows,
			refusal{label + "tier 3: not an accepted caller", aliasReq(fresh()), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
			refusal{label + "tier 3 before an invalid alias", aliasReq(bad[0].Alias), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
			refusal{label + "tier 4: owner from a bot", own(aliasReq(fresh())), bot, core.TopicTextAdminCallerRequired},
			refusal{label + "tier 4: admin without an owner", aliasReq(fresh()), admin, core.TopicTextOwnerRequired},
			refusal{label + "tier 5: aliases none given", aliasReq(), bot, core.TopicTextAliasesNoneGiven},
			refusal{label + "tier 5: a key that is empty", testkit.TopicAliasReq(op, "", fresh()), bot, core.ErrTopicKeyEmpty.Error()},
			refusal{label + "tier 5: a key with a format character", testkit.TopicAliasReq(op, bad[0].Alias, fresh()), bot, core.ErrTopicKeyControlOrFormat.Error()},
			refusal{label + "tier 5: the key before the aliases", testkit.TopicAliasReq(op, bad[0].Alias), bot, core.ErrTopicKeyControlOrFormat.Error()},
			refusal{label + "tier 5: the aliases before the owner", malformed(aliasReq()), admin, core.TopicTextAliasesNoneGiven},
			refusal{label + "tier 5: a malformed owner", malformed(aliasReq(fresh())), admin, core.TopicTextOwnerMalformed},
		)
		for _, b := range bad {
			rows = append(rows,
				refusal{label + "tier 5: an alias with " + b.Name, aliasReq(fresh(), b.Alias), bot, b.Err(1).Error()},
				// CE-24: the lowest failing position, beside valid aliases and a
				// later failure; and an invalid alias past the per-call limit.
				refusal{label + "tier 5: the lowest position of two failures, " + b.Name, aliasReq(fresh(), fresh(), b.Alias, fresh(), bad[len(bad)-1].Alias), bot, b.Err(2).Error()},
				refusal{label + "tier 5 before 7: " + b.Name + " past the per-call limit", stdinReq(append(slices.Clone(limits.Over), b.Alias)), bot, b.Err(int64(len(limits.Over))).Error()},
			)
		}
	}
	rows = append(rows,
		refusal{"alias add tier 8: another Topic's key", testkit.TopicAliasReq(add, key, taken), bot, core.TopicAliasConflictError(0).Error()},
		refusal{"alias add tier 8: the lowest conflicting position", testkit.TopicAliasReq(add, key, fresh(), strings.ToUpper(taken), taken), bot, core.TopicAliasConflictError(1).Error()},
		refusal{"alias remove tier 8: every key of the Topic", testkit.TopicAliasReq(remove, key, held, strings.ToUpper(key)), bot, core.ErrTopicAliasesLastKey.Error()},
	)

	t.Run("refusals", func(t *testing.T) {
		ctx := topicStepCtx(t)
		requireCreated(t, map[string]testkit.TopicResult{"mcp": tg.on(t, ctx, testkit.StatusSurfaceMCP, topicAddReq(key, first), bot)}, []string{first})
		requireCreated(t, map[string]testkit.TopicResult{"cli": tg.on(t, ctx, testkit.StatusSurfaceCLI, topicAddReq(taken, first), bot)}, []string{first})
		amWant(t, "the held alias", tg.on(t, ctx, testkit.StatusSurfaceCLI, testkit.TopicAliasReq(add, key, held), bot), true, added)
		before := tg.snapshot(t, ctx, owner)
		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				ctx := topicStepCtx(t)
				for surface, r := range tg.results(t, ctx, row.req, row.caller) {
					text, rejected, _, err := testkit.TopicCanonical(r)
					if err != nil || !rejected || text != row.want {
						t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", surface, text, rejected, err, row.want)
					}
					// CE-25: nothing the call submitted comes back in the error.
					for _, sub := range topicSubmittedTexts(row.req) {
						if strings.Contains(text, sub) || strings.Contains(r.ErrorText, sub) {
							t.Errorf("%s: the refusal %q echoes the submitted text %q", surface, text, sub)
						}
					}
				}
				tg.requireUnchanged(t, ctx, row.name, before)
			})
		}
		// None of the refusals changed the Topics' keys.
		amGetsKeys := func(k string, aliases ...string) {
			for surface, r := range tg.results(t, ctx, kvGetReq(k), bot) {
				if r.Rejected() || r.Get == nil || !r.Get.Found || !slices.Equal(r.Get.Aliases, aliases) {
					t.Errorf("%s: get of %q after the refusals: rejected %v (%q), get %+v; want aliases %q", surface, k, r.Rejected(), r.ErrorText, r.Get, aliases)
				}
			}
		}
		amGetsKeys(key, held)
		amGetsKeys(taken)
	})

	t.Run("intent changes nothing", func(t *testing.T) {
		ctx := topicStepCtx(t)
		intent := testkit.TopicIntentArg(topicRuntimeValue(t, ""))
		for _, name := range tg.names {
			plainKey, intentKey := topicAddKey(t), topicAddKey(t)
			for _, k := range []string{plainKey, intentKey} {
				requireAddOutcome(t, ctx, tg, name, topicAddReq(k, first), bot, true, testkit.TopicAddedOutcomes(1))
			}
			// An alias is unique among the owner's keys: each Topic has its own.
			aliasOf := map[string]string{plainKey: topicAddKey(t), intentKey: topicAddKey(t)}
			run := func(op testkit.TopicOp, k string, withIntent bool, items ...string) string {
				req := testkit.TopicAliasReq(op, k, items...)
				if items != nil {
					req = testkit.TopicAliasReq(op, k, aliasOf[k])
				}
				if withIntent {
					req.Intent = intent
				}
				text, _, _, err := testkit.TopicCanonical(tg.on(t, ctx, name, req, bot))
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				return text
			}
			// Each operation, with the intent on either side of the plain call:
			// creating a key, finding it, removing it, finding it gone, and a
			// refusal.
			for _, step := range []struct {
				label string
				op    testkit.TopicOp
				items []string
			}{
				// A non-nil list stands for the Topic's own alias.
				{"alias add", add, []string{""}},
				{"repeated alias add", add, []string{""}},
				{"alias remove", remove, []string{""}},
				{"repeated alias remove", remove, []string{""}},
				{"refused alias add", add, nil},
				{"refused alias remove", remove, nil},
			} {
				if a, b := run(step.op, plainKey, false, step.items...), run(step.op, intentKey, true, step.items...); a != b {
					t.Errorf("%s, %s: %q without intent, %q with", name, step.label, a, b)
				}
			}
		}
	})
}

func TestTopicParity_AliasTierPairs(t *testing.T) {
	t.Parallel()
	sc := testkit.TopicAliasBoundScenario()
	d := kvStart(t, nil)
	add := testkit.TopicOpAliasAdd
	value := string(testkit.TopicAddValueOfSize(0, sc.ValueSize))
	setup := topicStepCtx(t)

	// The bound scenario's Topic at the bound with its largest value, and another
	// Topic keyed with the fixture alias holding the long key.
	capCreate(t, setup, d, testkit.StatusSurfaceMCP, sc.Key, value)
	amWant(t, "the key set", amAliasOn(t, setup, d, testkit.StatusSurfaceCLI, add, sc.Key, sc.Aliases...), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(sc.Aliases))...)
	capCreate(t, setup, d, testkit.StatusSurfaceCLI, testkit.TopicAliasWombat, testkit.TopicAliasValue)
	amWant(t, "the other Topic's long key", amAliasOn(t, setup, d, testkit.StatusSurfaceMCP, add, testkit.TopicAliasWombat, sc.LongKey), true, core.TopicOutcomeAdded)
	before := kvUsage(t, setup, d)
	unchanged := func(t *testing.T, ctx context.Context, label string) {
		t.Helper()
		if got := kvUsage(t, ctx, d); got.BytesUsed != before.BytesUsed || got.TopicsUsed != before.TopicsUsed || got.ValuesUsed != before.ValuesUsed {
			t.Errorf("%s: usage %+v; want the bytes %d, Topics %d and values %d it had", label, got, before.BytesUsed, before.TopicsUsed, before.ValuesUsed)
		}
		amWantGet(t, ctx, d, label, sc.Key, sc.Key, sc.Aliases, []string{value})
	}

	t.Run("the refused alias of the bound scenario", func(t *testing.T) {
		ctx := topicStepCtx(t)
		capRefused(t, ctx, d, "the alias one byte over the bound", testkit.TopicAliasReq(add, sc.Key, sc.OverAlias), core.TopicAliasesBoundError(sc.OverSize))
		unchanged(t, ctx, "after the refusal")
	})
	for _, p := range testkit.TopicAliasPairs() {
		t.Run(p.Name, func(t *testing.T) {
			ctx := topicStepCtx(t)
			capRestart(t, d, p.Caps)
			capRefused(t, ctx, d, p.Name, testkit.TopicAliasReq(add, sc.Key, p.Aliases...), p.Want)
			unchanged(t, ctx, p.Name)
		})
	}
	t.Run("the alias that fits the bound exactly", func(t *testing.T) {
		ctx := topicStepCtx(t)
		capRestart(t, d, sc.Caps)
		amWant(t, "the fitting alias", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, add, sc.Key, sc.FitAlias), true, core.TopicOutcomeAdded)
		testkit.CheckTopicConsistency(t, d.StateDir)
	})
}

func TestTopicParity_AliasRefusalsOnTheStagedRoute(t *testing.T) {
	t.Parallel()
	key := testkit.TopicKeyPlaceholder
	add := testkit.TopicOpAliasAdd
	d := kvStart(t, nil)
	setup := topicStepCtx(t)
	capCreate(t, setup, d, testkit.StatusSurfaceMCP, key, testkit.TopicAliasValue)
	capCreate(t, setup, d, testkit.StatusSurfaceCLI, testkit.TopicAliasWombat, testkit.TopicAliasValue)
	used := int64(len(key) + len(testkit.TopicAliasValue) + len(testkit.TopicAliasWombat) + len(testkit.TopicAliasValue))
	capWantUsage(t, setup, d, testkit.TopicsConfigDefaults(), 2, 2, used)

	// A call either side of the staging threshold gets the same refusal.
	const small = 40
	counts := []int{small, core.TopicPerCallItemLimit - 2}
	var tables [][]testkit.TopicAliasRefusal
	for _, n := range counts {
		tables = append(tables, testkit.TopicAliasRefusals(key, n))
	}
	for i := range tables[0] {
		t.Run(tables[0][i].Name, func(t *testing.T) {
			ctx := topicStepCtx(t)
			capRestart(t, d, tables[0][i].Caps)
			for j, n := range counts {
				r := tables[j][i]
				capRefused(t, ctx, d, fmt.Sprintf("%d distinct keys", n), capAliasInputReq(add, key, testkit.TopicInputStdin, r.Items), r.Want(used))
			}
			if got := kvUsage(t, ctx, d); got.BytesUsed != used || got.TopicsUsed != 2 {
				t.Errorf("usage %+v after the refusals; want %d bytes in 2 Topics", got, used)
			}
		})
	}
	t.Run("nothing is held afterwards", func(t *testing.T) {
		ctx := topicStepCtx(t)
		capRestart(t, d, testkit.TopicsConfigDefaults())
		amWant(t, "an alias add once the refusals are over", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, add, key, testkit.TopicAliasCapybara), true, core.TopicOutcomeAdded)
		testkit.CheckTopicConsistency(t, d.StateDir)
	})
}

func TestTopicParity_MergeValidationRawTextAndIntent(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	tg := matrixTopicTarget(d)
	bot := kvBot(d)
	good := testkit.TopicMergeReq(testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
	cases := []struct {
		name string
		req  testkit.TopicRequest
		c    testkit.SurfaceCaller
		want *core.TopicError
	}{
		{"identity before missing keys", testkit.TopicRequest{Op: testkit.TopicOpMerge}, d.Caller(testkit.RosterNothingDeclared), core.ErrTopicCallerIdentityRequired},
		{"target before missing keys", testkit.TopicRequest{Op: testkit.TopicOpMerge, Owner: testkit.TopicOwnerArg("")}, bot, core.ErrTopicAdminCallerRequired},
		{"into before from", testkit.TopicRequest{Op: testkit.TopicOpMerge}, bot, core.ErrTopicIntoKeyRequired},
		{"from required", testkit.TopicRequest{Op: testkit.TopicOpMerge, IntoKey: good.IntoKey}, bot, core.ErrTopicFromKeyRequired},
		{"admin missing target before validation", testkit.TopicRequest{Op: testkit.TopicOpMerge}, d.Admin(), core.ErrTopicOwnerRequired},
		{"admin malformed owner", topicNaming(good, testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)), d.Admin(), core.ErrTopicOwnerMalformed},
	}
	for _, set := range []struct {
		items []testkit.TopicKeyRefusal
		rule  topickey.Rule
	}{
		{testkit.TopicKeyRefusedEmpty, topickey.RuleEmpty}, {testkit.TopicKeyRefusedInvalidUTF8, topickey.RuleInvalidUTF8}, {testkit.TopicKeyRefusedControlOrFormat, topickey.RuleControlOrFormat},
	} {
		for _, it := range set.items {
			// exec cannot carry U+0000 in an argv element. Other key rules
			// and raw invalid UTF-8 are compared on both surfaces below.
			if strings.ContainsRune(it.Input, 0) {
				continue
			}
			for _, param := range []testkit.TopicParam{testkit.TopicParamIntoKey, testkit.TopicParamFromKey} {
				req := good
				if param == testkit.TopicParamIntoKey {
					req.IntoKey = testkit.TopicKeyArg(it.Input)
					req.FromKey = nil
				} else {
					req.FromKey = testkit.TopicKeyArg(it.Input)
				}
				// The invalid first parameter wins over the absent second, and both
				// key parameters precede malformed admin targeting within tier five.
				for _, admin := range []bool{false, true} {
					c := bot
					r := req
					if admin {
						c = d.Admin()
						r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
					}
					cases = append(cases, struct {
						name string
						req  testkit.TopicRequest
						c    testkit.SurfaceCaller
						want *core.TopicError
					}{fmt.Sprint(param, "/", it.Name, "/admin-", admin), r, c, core.TopicMergeKeyError(string(param), set.rule)})
				}
			}
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tg.refusal(t, topicStepCtx(t), tc.req, tc.c, tc.want.Text())
		})
	}
	for _, tc := range testkit.TopicMergeRawCases() {
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			ctx := topicStepCtx(t)
			cli, err := testkit.RunCLITopic(ctx, d.CLI, tc.Request, bot)
			if err != nil {
				t.Fatal(err)
			}
			mcp, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpMerge, tc.Args, bot)
			if err != nil {
				t.Fatal(err)
			}
			if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cli, testkit.StatusSurfaceMCP: mcp}); err != nil {
				t.Error(err)
			}
			amRefusedOn(t, "raw malformed key", cli, tc.Want)
		})
	}
	t.Run("literal replacement character is a valid key", func(t *testing.T) {
		t.Parallel()
		req := testkit.TopicMergeReq(testkit.TopicLiteralReplacementKey, testkit.TopicStoreKeys[1].Written)
		for surface, result := range d.Topic(t, topicStepCtx(t), req, bot) {
			requireCanonical(t, surface, result, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth})
		}
	})
	baseline := d.Topic(t, topicStepCtx(t), good, bot)
	good.Intent = testkit.TopicIntentArg(topicRuntimeValue(t, ""))
	withIntent := d.Topic(t, topicStepCtx(t), good, bot)
	for _, surface := range amSurfaces {
		a, _, _, _ := testkit.TopicCanonical(baseline[surface])
		b, _, _, _ := testkit.TopicCanonical(withIntent[surface])
		if a != b {
			t.Error("intent changed merge")
		}
	}
}

func TestTopicParity_MergeWhileMessageQueriesUnavailable(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	req := testkit.TopicMergeReq(testkit.TopicStoreKeys[0].Written, testkit.TopicStoreKeys[1].Written)
	for _, upgrading := range []bool{false, true} {
		if upgrading {
			d.SeedUpgrade(t, 1, 2)
		}
		results := d.Topic(t, topicStepCtx(t), req, kvBot(d))
		if err := testkit.CheckTopicEquivalence(results); err != nil {
			t.Error(err)
		}
		for _, r := range results {
			requireCanonical(t, "merge with chunker down or upgrade", r, core.TopicMergeResult{Outcome: core.TopicOutcomeNotFound, Missing: core.TopicMissingBoth})
		}
	}
}

func TestTopicParity_MergeDatabaseUnavailable(t *testing.T) {
	t.Parallel()
	d := kvStart(t, nil)
	keys := testkit.TopicAddKeys(2)
	for _, k := range keys {
		kvAddOn(t, topicStepCtx(t), d, testkit.StatusSurfaceCLI, topicAddReq(k, testkit.TopicAddValueFirst))
	}
	testkit.HoldStoreWriteLock(t, d.StateDir)
	results := d.Topic(t, bulkCtx(t), testkit.TopicMergeReq(keys[0], keys[1]), kvBot(d))
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Error(err)
	}
	for _, r := range results {
		amRefusedOn(t, "merge cannot acquire write transaction", r, core.ErrTopicDatabaseUnavailable)
	}
}

func TestTopicParity_SemanticHybridIntentAndValidation(t *testing.T) {
	t.Parallel()
	d, bot := tsSemanticStart(t)
	tg, ctx := matrixTopicTarget(d), topicStepCtx(t)
	for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
		req := tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode))
		plain := tsSearch(t, ctx, tg, req, bot)
		req.Intent = testkit.TopicIntentArg(testkit.TopicLogMarker(t))
		if p := tsSearch(t, ctx, tg, req, bot); !bytes.Equal(bytes.TrimSpace(p.Output), bytes.TrimSpace(plain.Output)) {
			t.Fatal("intent changed embedding search")
		}
		for _, row := range []struct {
			name   string
			req    testkit.TopicRequest
			caller testkit.SurfaceCaller
			want   string
		}{
			{"identity before empty text", tsInMode("", testkit.TopicModeArg(mode)), d.Caller(testkit.RosterUnknownPoster), core.RefusalAcceptedCallerIdentityRequired},
			{"admin before empty text", tsInMode("", testkit.TopicModeArg(mode)), d.Admin(), core.TopicTextOwnerRequired},
			{"text", tsInMode("", testkit.TopicModeArg(mode)), bot, core.TopicTextTextRequired},
			{"mode", tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg("")), bot, core.TopicModeError("").Error()},
			{"B", tsInMode(tsOverBound(t), testkit.TopicModeArg(mode)), bot, core.TopicSearchTextTooLargeError(int64(len(tsOverBound(t)))).Error()},
			{"query length before malformed owner", func() testkit.TopicRequest {
				r := tsInMode(tsOverBound(t), testkit.TopicModeArg(mode))
				r.Owner = testkit.TopicOwnerArg(testkit.CallerMalformedPosterID)
				return r
			}(), d.Admin(), core.TopicSearchTextTooLargeError(int64(len(tsOverBound(t)))).Error()},
		} {
			t.Run(mode+"/"+row.name, func(t *testing.T) { tg.refusal(t, ctx, row.req, row.caller, row.want) })
		}
	}
}

// The shared cases cross all public bindings. A refusal snapshots get, list,
// usage, including missing-target and duplicate/no-op requests.
func TestTopicParity_SuppliedItemLimits(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d := startUnseededTopicDeployment(t, nil)
	bot := kvBot(d)
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareLiteral(testkit.RosterBotFresh.Poster))
	values, aliases := testkit.TopicAddCallLimitCases(), testkit.TopicAliasCallLimitCases()
	// Each transport gets its own keys, so successful mutations are comparable.
	for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP, "stdio"} {
		key := topicAddKey(t)
		call := func(req testkit.TopicRequest) testkit.TopicResult {
			if surface == "stdio" {
				operation, _ := testkit.TopicOperationFor(req.Op)
				return callBridgeRaw(t, ctx, bridge.Session, operation, testkit.TopicRawArgsOf(req))
			}
			return d.TopicOn(t, ctx, surface, req, bot)
		}
		add := call(capInputReq(key, testkit.TopicInputFile, values.KiBAt))
		requireAddResult(t, "500 KiB values", add, bulkAddWant(true, core.TopicOutcomeAdded, len(values.KiBAt)))
		added := call(capAliasInputReq(testkit.TopicOpAliasAdd, key, testkit.TopicInputFile, aliases.ItemAt))
		requireCanonical(t, "500 aliases", added, bulkAliasAddedOf(len(aliases.ItemAt)))
		repeat := call(capAliasInputReq(testkit.TopicOpAliasAdd, key, testkit.TopicInputStdin, aliases.RepeatedAt))
		expected := testkit.TopicOutcomes(core.TopicOutcomeDuplicateInCall, len(aliases.RepeatedAt))
		expected[0] = core.TopicOutcomeAdded
		requireCanonical(t, "500 repeated aliases", repeat, core.TopicAliasAddResult{Found: true, Outcomes: expected})
		removed := call(capAliasInputReq(testkit.TopicOpAliasRemove, key, testkit.TopicInputFile, aliases.ItemAt))
		requireCanonical(t, "500 removed aliases", removed, core.TopicAliasRemoveResult{Found: true, Outcomes: testkit.TopicRemovedOutcomes(len(aliases.ItemAt))})
		rm := call(capRemoveInputReq(key, testkit.TopicInputFile, values.KiBAt))
		requireCanonical(t, "500 removed values", rm, core.TopicRemoveResult{Found: true, Deleted: true, Outcomes: testkit.TopicRemovedOutcomes(len(values.KiBAt))})
	}

	key, missing := testkit.TopicAddKeys(2)[0], testkit.TopicAddKeys(2)[1]
	capCreate(t, ctx, d, testkit.StatusSurfaceMCP, key, testkit.TopicAddValueFirst)
	before := bulkSnapshot(t, ctx, d, bot, key, missing)
	for _, op := range []testkit.TopicOp{testkit.TopicOpAdd, testkit.TopicOpRemove, testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		operation, _ := testkit.TopicOperationFor(op)
		for _, target := range []string{key, missing} {
			for _, repeated := range []bool{false, true} {
				for _, mode := range []testkit.TopicInputMode{testkit.TopicInputFile, testkit.TopicInputStdin} {
					items := testkit.TopicItemStrings(values.ItemOver)
					want := core.TopicValuesOverItemLimitError(int64(len(items)))
					if repeated {
						items = testkit.TopicItemStrings(values.ItemRepeatedOver)
					}
					alias := op == testkit.TopicOpAliasAdd || op == testkit.TopicOpAliasRemove
					if alias {
						items = aliases.ItemOver
						if repeated {
							items = aliases.RepeatedOver
						}
						want = core.TopicAliasesOverItemLimitError(int64(len(items)))
					}
					req := testkit.TopicRequest{Op: op, Key: testkit.TopicKeyArg(target)}
					// One positional plus a file/stdin list of exactly the maximum: together
					// they exceed it, even when every item is the same.
					if alias {
						req.Aliases = items[:1]
						req.AliasInput = testkit.TopicInput{Mode: mode, Items: items[1:]}
					} else {
						req.Values = items[:1]
						req.Input = testkit.TopicInput{Mode: mode, Items: items[1:]}
					}
					results := d.Topic(t, ctx, req, bot)
					results["stdio"] = callBridgeRaw(t, ctx, bridge.Session, operation, testkit.TopicRawArgsOf(req))
					if err := testkit.CheckTopicEquivalence(results); err != nil {
						t.Fatal(err)
					}
					for surface, r := range results {
						text, rejected, _, err := testkit.TopicCanonical(r)
						if err != nil || !rejected || text != want.Error() {
							t.Fatalf("%s %s: %q %v %v", op, surface, text, rejected, err)
						}
					}
					plain, err := testkit.RunCLITopicTable(ctx, d.CLI, req, bot)
					if err != nil || plain.ExitCode == 0 || !strings.Contains(plain.Stderr, want.Error()) {
						t.Fatalf("CLI text refusal %+v %v", plain, err)
					}
					requireSnapshot(t, "count refusal", bulkSnapshot(t, ctx, d, bot, key, missing), before)
				}
			}
		}
	}
}
