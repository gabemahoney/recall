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
//     of serve and of the bridge both equal mcp.Tools(), sixteen tools with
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
	"context"
	"encoding/json"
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
	"github.com/gabemahoney/recall/testkit"
)

// topicToolCount is how many tools serve and the bridge list: the eight
// earlier tools and the Topic tools, in testkit.TopicOperations order
// (usage, add, remove, delete, get, list, owners, search), last.
const topicToolCount = 16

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
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{TopicsConfig: caps, NoStart: len(env) > 0})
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
		for name, args := range raw {
			t.Run(name, func(t *testing.T) {
				res, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpUsage, args, admin)
				if err != nil {
					t.Fatalf("RunMCPTopicRaw: %v", err)
				}
				text, rejected, tier1, err := testkit.TopicCanonical(res)
				if err != nil || !rejected || !tier1 {
					t.Errorf("%q, rejected %v, tier 1 %v, err %v; want the tool's schema error", text, rejected, tier1, err)
				}
			})
		}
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
