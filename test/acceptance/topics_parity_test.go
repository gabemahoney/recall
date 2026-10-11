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
//   - TestTopicParity_HelpAndSchema: SD-4, the CLI long help of usage is
//     the MCP tool description and the group help is reachable; tools/list
//     of serve and of the bridge both equal mcp.Tools(), ten tools with
//     the Topic tools last, usage then add; SD-2, each Topic tool's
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
//     upgrade seeded after serve started, usage answers on both surfaces;
//     while the upgrade runs, queries on both surfaces report it.
//
// Not covered here: the identity matrix, refusal bytes and the secrets
// file's handling (topics_identity_test.go); the rejection rows
// (invocation_log_*_test.go, mcp_invocation_log_test.go,
// mcp_stdio_dispatch_test.go); the database probe going down (serve's
// closure, cmd/recall/serve_topic_closure_test.go: the real binary has no
// fault seam for it, so only the probe-up direction runs here, in every
// served row).

import (
	"context"
	"encoding/json"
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
// earlier tools and the Topic tools, recall_topic_usage then
// recall_topic_add, last.
const topicToolCount = 10

// startTopicDeployment starts a static connector deployment, with caps
// written first when given, and seeds the owners after serve started. env
// entries are set before serve starts.
func startTopicDeployment(t *testing.T, caps *testkit.TopicsConfigFixture, env ...string) *testkit.MatrixDeployment {
	t.Helper()
	d := testkit.StartStatusDeployment(t, testkit.MatrixOptions{NoStart: true})
	if len(env) > 0 {
		d.SetEnv(t, env...)
	}
	if caps != nil {
		caps.Write(t, d.StateDir)
	}
	d.Start(t)
	seedTopicOwners(t, d.StateDir)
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
