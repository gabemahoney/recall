package acceptance

// Topic keys, values and input forms over the real binaries (Topics PRD
// KV-1, KV-2, KV-4, KV-5, CE-9, SD-3 and, below them, EA-16, SP-1, SP-2,
// SR-2.4 and SR-15.1; Epic 6b): `recall topic add` as a one-shot CLI child
// and recall_topic_add over a real `recall serve`, over Streamable HTTP and
// over the `mcp-stdio` bridge, every row compared with
// testkit.CheckTopicEquivalence and then with the figure worked out by hand.
//
// Groups, by top-level test:
//
//   - TestTopicAddKeys_FoldEqualSetsAddressOneTopic (KV-1, CE-9): every
//     fold-equal set, its members delivered alternately through CLI argv
//     and MCP JSON, addresses one Topic (`created` true once, then false),
//     and usage counts the first written form's bytes.
//   - TestTopicAddKeys_AccentPairIsTwoTopics (KV-2).
//   - TestTopicAddKeys_RefusedWithTheRulesText (KV-1, KV-2, KV-4): every
//     refused-key fixture on both surfaces with the rule's text, nothing
//     stored. A key holding U+0000 or invalid UTF-8 cannot ride a Go map
//     or argv, so those rows go over MCP as raw bytes and, when they hold
//     no U+0000, over the CLI.
//   - TestTopicAddValues_RefusedWithTheRulesText (KV-4): every
//     value-rule fixture, the same way, with the position of the lowest
//     failure.
//   - TestTopicAddValues_ValidValuesKeptByteForByte (KV-4): values the
//     rules accept are stored exactly as sent.
//   - TestTopicAddRaw_InvalidUTF8MatchesTheCLI (KV-5): the raw payloads of
//     topic_raw_args.go over HTTP and the bridge against the CLI given the
//     bytes they decode to, nothing stored.
//   - TestTopicAddInputForms_IdenticalResults and
//     TestTopicAddInputForms_TableAndJSON (SD-3, CE-9): arguments,
//     --values-file and standard input give identical results, the table
//     reads as documented and --json equals the MCP text.
//
// The read-back groups (Epic 7: get and list; KV-3, KV-6, KV-7, RS-1 part,
// RS-2, CE-26) read what the adds above stored, on both surfaces, every page
// compared with testkit.CheckTopicEquivalence:
//
//   - TestTopicReadBack_ValuesByteForByteInCallOrder: get returns every value
//     byte for byte, in the order the calls added them (an already-present
//     value keeps its first place, a duplicate in a call is stored once).
//   - TestTopicReadBack_DisplayKeyIsTheCreatingWrittenForm: the display key
//     get and list show is the creating add's written form, whatever casing
//     later adds and reads use, and any casing of the key finds the Topic.
//   - TestTopicReadBack_ListIsInFoldedKeyOrder: list order is the folded
//     display key's, not the written key's or the creation order.
//   - TestTopicReadBack_StagedAddIsInvisibleUntilPublish: while a staged add
//     is held before its publish, get, list and usage show none of it.
//
// Not covered here: the cap and size cases (topics_caps_test.go), the
// outcome words and `created` on both surfaces for every kind of call, and
// the parse-level CLI cases.
//
// Every test starts its own deployment and calls t.Parallel().

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/testkit"
)

// kvStart starts a static connector deployment with the caps written first
// when given. No owner is seeded: usage starts at zero.
func kvStart(t *testing.T, caps *testkit.TopicsCaps) *testkit.MatrixDeployment {
	t.Helper()
	var cfg *testkit.TopicsConfigFixture
	if caps != nil {
		f := testkit.TopicsConfigOfCaps(*caps)
		cfg = &f
	}
	return startUnseededTopicDeployment(t, cfg)
}

// kvBot is the accepted bot every add in this file is made by.
func kvBot(d *testkit.MatrixDeployment) testkit.SurfaceCaller {
	return d.Caller(testkit.RosterBotFresh)
}

// kvAddOn runs req on surface and requires an add result.
func kvAddOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.TopicRequest) core.TopicAddResult {
	t.Helper()
	r := d.TopicOn(t, ctx, surface, req, kvBot(d))
	if r.Rejected() || r.Add == nil {
		t.Fatalf("%s add: rejected %v (%q), result %+v; want an add result", surface, r.Rejected(), r.ErrorText, r.Add)
	}
	return *r.Add
}

// kvWantAdd requires res to be the add result created with outcomes.
func kvWantAdd(t *testing.T, label string, res core.TopicAddResult, created bool, outcomes []string) {
	t.Helper()
	if res.Created != created || strings.Join(res.Outcomes, ",") != strings.Join(outcomes, ",") {
		t.Errorf("%s: created %v, outcomes %v; want created %v, outcomes %v", label, res.Created, res.Outcomes, created, outcomes)
	}
}

// kvUsage reads the bot's usage on both surfaces, requires them to agree and
// returns it.
func kvUsage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment) core.TopicUsageResult {
	t.Helper()
	res := d.Topic(t, ctx, topicUsageReq(), kvBot(d))
	if err := testkit.CheckTopicEquivalence(res); err != nil {
		t.Errorf("usage: %v", err)
	}
	for surface, r := range res {
		if r.Rejected() || r.Usage == nil {
			t.Fatalf("%s usage: rejected %v (%q), usage %+v", surface, r.Rejected(), r.ErrorText, r.Usage)
		}
	}
	return *res[testkit.StatusSurfaceCLI].Usage
}

// kvWantUsage requires the bot's usage to be topics Topics, values values
// and bytes bytes under the default caps.
func kvWantUsage(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, topics, values, bytes int64) {
	t.Helper()
	caps := testkit.TopicsConfigDefaults()
	want := core.TopicUsageResult{
		TopicsUsed: topics, TopicsLimit: caps.MaxTopics,
		ValuesUsed: values, ValuesLimit: caps.MaxValues,
		BytesUsed: bytes, BytesLimit: caps.MaxStorageBytes,
	}
	if got := kvUsage(t, ctx, d); got != want {
		t.Errorf("usage %+v; want %+v", got, want)
	}
}

// kvKeyRefusalText is the catalogue text of the key rule named by the
// fixture's rule text.
func kvKeyRefusalText(t *testing.T, rule string) string {
	t.Helper()
	var err *core.TopicError
	switch rule {
	case testkit.TopicKeyRuleEmpty:
		err = core.ErrTopicKeyEmpty
	case testkit.TopicKeyRuleInvalidUTF8:
		err = core.ErrTopicKeyInvalidUTF8
	case testkit.TopicKeyRuleControlOrFormat:
		err = core.ErrTopicKeyControlOrFormat
	default:
		t.Fatalf("no catalogue text for the key rule %q", rule)
	}
	if text := err.Error(); !strings.HasSuffix(text, rule) {
		t.Fatalf("catalogue text %q does not end with the fixture's rule %q", text, rule)
	}
	return err.Error()
}

// kvRefusalRow is a refused add: what is sent as a request, as raw MCP
// arguments, whether the CLI can carry it and the text every surface returns.
type kvRefusalRow struct {
	name string
	key  string
	vals []string
	want string
}

// kvRunRefusalRow sends row over the CLI (when argv can carry it) and over
// Streamable HTTP as raw bytes, requires one refusal text from both and that
// it is want.
func kvRunRefusalRow(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, row kvRefusalRow) {
	t.Helper()
	results := map[string]testkit.TopicResult{}
	if !strings.ContainsRune(row.key+strings.Join(row.vals, ""), 0) {
		r, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(row.key, row.vals...), kvBot(d))
		if err != nil {
			t.Fatalf("RunCLITopic: %v", err)
		}
		results[testkit.StatusSurfaceCLI] = r
	}
	r, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpAdd, testkit.TopicRawArgsAddBytes(row.key, row.vals), kvBot(d))
	if err != nil {
		t.Fatalf("RunMCPTopicRaw: %v", err)
	}
	results[testkit.StatusSurfaceMCP] = r
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Error(err)
	}
	for surface, r := range results {
		if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != row.want {
			t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", surface, text, rejected, err, row.want)
		}
	}
}

// kvFirstWritten is the written form of the first member of a fold-equal set:
// the Topic's display key.
func kvFirstWritten(set testkit.TopicKeyFoldSet) string { return set.Members[0].Written }

func TestTopicAddKeys_FoldEqualSetsAddressOneTopic(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	value := testkit.TopicAddValueFirst
	var topics, bytes int64
	for _, set := range testkit.TopicKeyFoldSets {
		t.Run(set.Name, func(t *testing.T) {
			surfaces := []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP}
			for i, m := range set.Members {
				surface := surfaces[i%len(surfaces)]
				res := kvAddOn(t, ctx, d, surface, topicAddReq(m.Input, value))
				if i == 0 {
					kvWantAdd(t, m.Name+" ("+surface+")", res, true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
					continue
				}
				kvWantAdd(t, m.Name+" ("+surface+")", res, false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
			}
			// Every member also addresses the Topic from the other surface.
			for i, m := range set.Members {
				surface := surfaces[(i+1)%len(surfaces)]
				res := kvAddOn(t, ctx, d, surface, topicAddReq(m.Input, value))
				kvWantAdd(t, m.Name+" again ("+surface+")", res, false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
			}
			topics++
			bytes += int64(len(kvFirstWritten(set)) + len(value))
			kvWantUsage(t, ctx, d, topics, topics, bytes)
		})
	}
}

func TestTopicAddKeys_AccentPairIsTwoTopics(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	value := testkit.TopicAddValueFirst
	var bytes int64
	for i, key := range []string{testkit.TopicKeyAccentPairAccented, testkit.TopicKeyAccentPairUnaccented} {
		// The key's first add creates its Topic; the second, from the
		// other surface, finds it.
		kvWantAdd(t, "cli", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		kvWantAdd(t, "mcp", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, value)), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, 1))
		bytes += int64(len(key) + len(value))
		n := int64(i + 1)
		kvWantUsage(t, ctx, d, n, n, bytes)
	}
}

func TestTopicAddKeys_RefusedWithTheRulesText(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	for _, group := range [][]testkit.TopicKeyRefusal{
		testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat,
	} {
		for _, row := range group {
			t.Run(row.Name, func(t *testing.T) {
				kvRunRefusalRow(t, ctx, d, kvRefusalRow{
					name: row.Name, key: row.Input, vals: []string{testkit.TopicAddValueFirst},
					want: kvKeyRefusalText(t, row.Rule),
				})
			})
		}
	}
	// Nothing was created by any refusal.
	kvWantUsage(t, ctx, d, 0, 0, 0)
}

func TestTopicAddValues_RefusedWithTheRulesText(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	key := testkit.TopicKeyPlaceholder
	for _, row := range testkit.TopicAddValueRefusals() {
		t.Run(row.Name, func(t *testing.T) {
			vals := make([]string, len(row.Items))
			for i, it := range row.Items {
				vals[i] = string(it)
			}
			kvRunRefusalRow(t, ctx, d, kvRefusalRow{
				name: row.Name, key: key, vals: vals,
				want: core.TopicValueError(row.Pos, row.Rule).Error(),
			})
		})
	}
	// A refused add stores nothing, not even its valid leading values or
	// its Topic.
	kvWantUsage(t, ctx, d, 0, 0, 0)
}

func TestTopicAddValues_ValidValuesKeptByteForByte(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	key := testkit.TopicKeyPlaceholder
	cases := testkit.TopicAddValidValueCases()
	var vals, trimmed []string
	var valueBytes int64
	for _, c := range cases {
		vals = append(vals, string(c.Value))
		valueBytes += int64(len(c.Value))
		if c.Trimmed != nil {
			trimmed = append(trimmed, string(c.Trimmed))
		}
	}
	res := kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, vals...))
	kvWantAdd(t, "every valid value over MCP", res, true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(vals)))
	// The same bytes over the CLI are all present: stored untrimmed and
	// untouched.
	res = kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, vals...))
	kvWantAdd(t, "the same values over the CLI", res, false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(vals)))
	kvWantUsage(t, ctx, d, 1, int64(len(vals)), int64(len(key))+valueBytes)
	// Their trimmed forms are other values.
	res = kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, trimmed...))
	kvWantAdd(t, "the trimmed forms", res, false, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(trimmed)))
}

// kvBridgeAdd calls recall_topic_add on a bridge session with the exact
// argument bytes raw.
func kvBridgeAdd(t *testing.T, ctx context.Context, session *sdk.ClientSession, raw json.RawMessage) testkit.TopicResult {
	t.Helper()
	op, err := testkit.TopicOperationFor(testkit.TopicOpAdd)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: op.Tool, Arguments: raw})
	if err != nil {
		t.Fatalf("bridge %s: %v", op.Tool, err)
	}
	r := testkit.TopicResult{Surface: testkit.StatusSurfaceMCP, Op: testkit.TopicOpAdd, IsError: res.IsError}
	if res.IsError {
		r.ErrorText = textOf(res)
		return r
	}
	r.Output = []byte(textOf(res))
	var add core.TopicAddResult
	if err := json.Unmarshal(r.Output, &add); err != nil {
		t.Fatalf("bridge %s result %q: %v", op.Tool, r.Output, err)
	}
	r.Add = &add
	return r
}

func TestTopicAddRaw_InvalidUTF8MatchesTheCLI(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	poster := testkit.RosterBotFresh.Poster
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(poster))
	cli := testkit.TopicRawAddCLIRequests()
	var refused, stored []testkit.TopicRawAddCase
	for _, c := range testkit.TopicRawAddCases() {
		if _, ok := cli[c.Name]; !ok {
			t.Fatalf("no CLI request for the raw case %q", c.Name)
		}
		if c.WantText == "" {
			stored = append(stored, c)
		} else {
			refused = append(refused, c)
		}
	}
	for _, c := range refused {
		t.Run(c.Name, func(t *testing.T) {
			httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpAdd, c.Args, kvBot(d))
			if err != nil {
				t.Fatalf("RunMCPTopicRaw: %v", err)
			}
			cliRes, err := testkit.RunCLITopic(ctx, d.CLI, cli[c.Name], kvBot(d))
			if err != nil {
				t.Fatalf("RunCLITopic: %v", err)
			}
			results := map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes, "bridge": kvBridgeAdd(t, ctx, bridge.Session, c.Args)}
			if err := testkit.CheckTopicEquivalence(results); err != nil {
				t.Error(err)
			}
			for label, r := range results {
				if text, rejected, _, err := testkit.TopicCanonical(r); err != nil || !rejected || text != c.WantText {
					t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", label, text, rejected, err, c.WantText)
				}
			}
		})
	}
	// Nothing was stored by any refusal, not even the valid values that
	// led the refused ones.
	kvWantUsage(t, ctx, d, 0, 0, 0)
	for _, c := range stored {
		t.Run(c.Name, func(t *testing.T) {
			// Valid escapes decode to the bytes the CLI's argv spells: the
			// first add, over HTTP, creates the Topic; the bridge and the CLI
			// find every value present.
			req := cli[c.Name]
			httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, testkit.TopicOpAdd, c.Args, kvBot(d))
			if err != nil || httpRes.Rejected() || httpRes.Add == nil {
				t.Fatalf("http: %+v, err %v; want an add result", httpRes, err)
			}
			kvWantAdd(t, "http", *httpRes.Add, true, c.WantOutcomes)
			bridgeRes := kvBridgeAdd(t, ctx, bridge.Session, c.Args)
			if bridgeRes.Add == nil {
				t.Fatalf("bridge: %+v; want an add result", bridgeRes)
			}
			kvWantAdd(t, "bridge", *bridgeRes.Add, false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(c.WantOutcomes)))
			kvWantAdd(t, "cli", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, req), false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(req.Values)))
			var bytes int64
			for _, v := range req.Values {
				bytes += int64(len(v))
			}
			kvWantUsage(t, ctx, d, 1, int64(len(req.Values)), int64(len(*req.Key))+bytes)
		})
	}
}

// kvFormKeys returns one distinct key per input form.
func kvFormKeys() []string { return testkit.TopicAddKeys(4) }

func TestTopicAddInputForms_IdenticalResults(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	keys := kvFormKeys()
	first, rest := testkit.TopicAddValueFirst, []string{testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	forms := []struct {
		name string
		req  testkit.TopicRequest
	}{
		{"arguments", testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(keys[0]), Values: append([]string{first}, rest...)}},
		{"--values-file", testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(keys[1]), Values: []string{first},
			Input: testkit.TopicInput{Mode: testkit.TopicInputFile, Items: rest}}},
		{"standard input", testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(keys[2]), Values: []string{first},
			Input: testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: rest}}},
		{"standard input alone", testkit.TopicRequest{Op: testkit.TopicOpAdd, Key: testkit.TopicKeyArg(keys[3]),
			Input: testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: append([]string{first}, rest...)}}},
	}
	results := map[string]testkit.TopicResult{}
	var valueBytes int64
	for _, v := range append([]string{first}, rest...) {
		valueBytes += int64(len(v))
	}
	var keyBytes int64
	for _, f := range forms {
		r, err := testkit.RunCLITopic(ctx, d.CLI, f.req, kvBot(d))
		if err != nil {
			t.Fatalf("%s: RunCLITopic: %v", f.name, err)
		}
		results["cli "+f.name] = r
		keyBytes += int64(len(*f.req.Key))
	}
	// The same values over MCP, under a fifth key, reach the same result.
	mcpKey := testkit.TopicAddKeys(5)[4]
	mcp, err := testkit.RunMCPTopic(ctx, d.Serve, topicAddReq(mcpKey, append([]string{first}, rest...)...), kvBot(d))
	if err != nil {
		t.Fatalf("RunMCPTopic: %v", err)
	}
	results["mcp"] = mcp
	keyBytes += int64(len(mcpKey))
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Error(err)
	}
	want := core.TopicAddResult{Created: true, Outcomes: testkit.TopicOutcomes(core.TopicOutcomeAdded, 3)}
	for label, r := range results {
		if r.Rejected() || r.Add == nil || r.Add.Created != want.Created || strings.Join(r.Add.Outcomes, ",") != strings.Join(want.Outcomes, ",") {
			t.Errorf("%s: rejected %v (%q), result %+v; want %+v", label, r.Rejected(), r.ErrorText, r.Add, want)
		}
	}
	// CE-9: usage is the hand-computed sum for the five Topics.
	n := int64(len(results))
	kvWantUsage(t, ctx, d, n, n*3, keyBytes+n*valueBytes)
}

func TestTopicAddInputForms_TableAndJSON(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	keys := testkit.TopicAddKeys(3)
	vals := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueFirst}
	wantRows := []string{core.TopicOutcomeAdded, core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall}

	// The table: created, then one row per call position.
	out, err := testkit.RunCLITopicTable(ctx, d.CLI, topicAddReq(keys[0], vals...), kvBot(d))
	if err != nil || out.ExitCode != 0 {
		t.Fatalf("table add: exit %d, err %v, stderr %q", out.ExitCode, err, out.Stderr)
	}
	lines := strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n")
	if len(lines) != 2+len(wantRows) || strings.Join(strings.Fields(lines[0]), " ") != testkit.TopicAddTableCreatedYes ||
		strings.Join(strings.Fields(lines[1]), " ") != testkit.TopicAddTableHeader {
		t.Fatalf("table:\n%s\nwant the created line, the header and %d rows", out.Stdout, len(wantRows))
	}
	for i, want := range wantRows {
		if got := strings.Join(strings.Fields(lines[2+i]), " "); got != fmt.Sprintf("%d %s", i, want) {
			t.Errorf("table row %d: %q; want %q", i, got, fmt.Sprintf("%d %s", i, want))
		}
	}
	// A repeat reads `created: no` and already_present at every position.
	out, err = testkit.RunCLITopicTable(ctx, d.CLI, topicAddReq(keys[0], vals[:2]...), kvBot(d))
	if err != nil || out.ExitCode != 0 {
		t.Fatalf("table repeat: exit %d, err %v, stderr %q", out.ExitCode, err, out.Stderr)
	}
	lines = strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n")
	if len(lines) != 4 || strings.Join(strings.Fields(lines[0]), " ") != testkit.TopicAddTableCreatedNo ||
		strings.Join(strings.Fields(lines[2]), " ") != "0 "+core.TopicOutcomeAlreadyPresent ||
		strings.Join(strings.Fields(lines[3]), " ") != "1 "+core.TopicOutcomeAlreadyPresent {
		t.Errorf("repeat table:\n%s", out.Stdout)
	}

	// --json: stdout minus its newline is the MCP text, the same call under
	// another key.
	cli, err := testkit.RunCLITopic(ctx, d.CLI, topicAddReq(keys[1], vals...), kvBot(d))
	if err != nil {
		t.Fatalf("RunCLITopic: %v", err)
	}
	mcp, err := testkit.RunMCPTopic(ctx, d.Serve, topicAddReq(keys[2], vals...), kvBot(d))
	if err != nil {
		t.Fatalf("RunMCPTopic: %v", err)
	}
	if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{"cli": cli, "mcp": mcp}); err != nil {
		t.Error(err)
	}
	if got, want := strings.TrimSuffix(string(cli.Output), "\n"), string(mcp.Output); got != want {
		t.Errorf("--json %q; want the MCP text %q", got, want)
	}
	var keysOf map[string]json.RawMessage
	if err := json.Unmarshal(mcp.Output, &keysOf); err != nil || len(keysOf) != len(testkit.TopicAddResultKeys) {
		t.Errorf("MCP text %q: keys %v, err %v; want exactly %v", mcp.Output, keysOf, err, testkit.TopicAddResultKeys)
	}
}

// kvSurvivalSurface is the surface the i-th re-add of a durability check
// uses: Streamable HTTP while serve runs (alternating with the CLI), the
// one-shot CLI alone while it is stopped.
func kvSurvivalSurface(d *testkit.MatrixDeployment, i int) string {
	if d.Serve != nil && i%2 == 0 {
		return testkit.StatusSurfaceMCP
	}
	return testkit.StatusSurfaceCLI
}

// TestTopicDurability_ValuesSurviveRestartsKillsAndMessageSidePaths (EA-16,
// SR-2.4): values added through returned calls survive, observed without a
// read (re-adding reports already_present at every position and usage is
// unchanged), a connector cycle that ingests messages, message edit and
// delete propagation, a stopped serve (only one-shot CLI children answer), a
// serve restart, a serve killed with SIGKILL after an add returned and a
// completed message model upgrade.
//
// Not covered: message forget and the disallow-list prune, which have no
// command or code path in this build to drive (nothing deletes a message but
// the connector's delete records, covered here), and a CLI process killed
// after its add returned, which a one-shot child's exit makes the same as
// the stopped-serve step: the add is durable once the call returns.
func TestTopicDurability_ValuesSurviveRestartsKillsAndMessageSidePaths(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{})
	keys := testkit.TopicAddKeys(3)
	vals := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	var valueBytes int64
	for _, v := range vals {
		valueBytes += int64(len(v))
	}
	var added int64
	add := func(surface, key string) {
		t.Helper()
		kvWantAdd(t, surface+" add of "+key, kvAddOn(t, ctx, d, surface, topicAddReq(key, vals...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(vals)))
		added++
	}
	// The alias operations are durable too (EA-16): each Topic gets an alias of
	// its own, and one is removed before the kill, so a removal is checked as
	// well as an add.
	aliases := map[string]string{}
	var aliasBytes int64
	addAlias := func(surface, key string) {
		t.Helper()
		alias := topicAddKey(t)
		amWant(t, surface+" alias add to "+key, amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, key, alias), true, core.TopicOutcomeAdded)
		aliases[key] = alias
		aliasBytes += int64(len(alias))
	}
	add(testkit.StatusSurfaceMCP, keys[0])
	add(testkit.StatusSurfaceCLI, keys[1])
	addAlias(testkit.StatusSurfaceCLI, keys[0])
	addAlias(testkit.StatusSurfaceMCP, keys[1])

	// survives re-adds every added Topic's values and aliases and requires
	// usage to be exactly what the adds made.
	survives := func(step string) {
		t.Helper()
		for i, key := range keys[:added] {
			surface := kvSurvivalSurface(d, i)
			res := kvAddOn(t, ctx, d, surface, topicAddReq(key, vals...))
			kvWantAdd(t, step+": "+surface, res, false, testkit.TopicOutcomes(core.TopicOutcomeAlreadyPresent, len(vals)))
			if alias, ok := aliases[key]; ok {
				amWant(t, step+": alias add on "+surface, amAliasOn(t, ctx, d, surface, testkit.TopicOpAliasAdd, key, alias), true, core.TopicOutcomeAlreadyKey)
				amWantGet(t, ctx, d, step+": get by the alias", alias, key, []string{alias}, vals)
			} else {
				amWantGet(t, ctx, d, step+": get of a Topic with no alias", key, key, nil, vals)
			}
		}
		want := core.TopicUsageResult{
			TopicsUsed: added, ValuesUsed: added * int64(len(vals)), BytesUsed: added*valueBytes + kvKeyBytes(keys[:added]) + aliasBytes,
		}
		caps := testkit.TopicsConfigDefaults()
		want.TopicsLimit, want.ValuesLimit, want.BytesLimit = caps.MaxTopics, caps.MaxValues, caps.MaxStorageBytes
		if got := kvUsage(t, ctx, d); got != want {
			t.Errorf("%s: usage %+v; want %+v", step, got, want)
		}
	}
	survives("after the adds")

	d.AppendScript(t, ctx, testkit.TopicSeparationScriptNew)
	survives("after a connector cycle ingested new messages")
	d.AppendScript(t, ctx, testkit.TopicSeparationScriptEditDelete)
	survives("after a message edit and a message delete propagated")

	d.Stop(t)
	survives("with serve stopped")
	d.Start(t)
	survives("after a serve restart")

	// An alias removed over MCP stays removed through the kill below.
	amWant(t, "alias remove", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasRemove, keys[1], aliases[keys[1]]), true, core.TopicOutcomeRemoved)
	aliasBytes -= int64(len(aliases[keys[1]]))
	delete(aliases, keys[1])
	survives("after an alias remove")

	// A serve killed after an add returned: the add's result is durable.
	add(testkit.StatusSurfaceMCP, keys[2])
	addAlias(testkit.StatusSurfaceMCP, keys[2])
	testkit.Kill(t, d.Serve)
	d.Serve = nil
	survives("with serve killed")
	d.Start(t)
	survives("after a restart from a killed serve")

	// A completed message model upgrade: the new model's active row and no
	// upgrade in progress.
	d.Stop(t)
	testkit.WithConfigModel(t, d.StateDir, testkit.UpgradeFakeModelIDBeta)
	d.SetEnv(t,
		fake.EnvFakeModelID+"="+testkit.UpgradeFakeModelIDBeta,
		fake.EnvFakeBasisSeed+"="+fmt.Sprintf("0x%016x", testkit.UpgradeFakeSeedBeta))
	d.StartWithoutWait(t)
	waitForUpgradeAbsent(t, d.Serve, testkit.UpgradeFakeModelIDBeta)
	survives("after a completed model upgrade")
}

// kvKeyBytes is the bytes of keys, each written as given.
func kvKeyBytes(keys []string) int64 {
	var n int64
	for _, k := range keys {
		n += int64(len(k))
	}
	return n
}

// kvSeparationQueries are the message queries SP-1 and SP-2 run, each as
// the bot: lexical, semantic and hybrid on text, browse, and a filtered one.
func kvSeparationQueries(bot testkit.SurfaceCaller, text string) []testkit.SurfaceRequest {
	human := testkit.JSONLPosterID(testkit.JSONLHuman)
	var out []testkit.SurfaceRequest
	for _, mode := range []coretype.RetrievalMode{coretype.RetrievalModeLexical, coretype.RetrievalModeSemantic, coretype.RetrievalModeHybrid} {
		out = append(out, testkit.SurfaceRequest{Text: text, Mode: string(mode), Caller: bot})
		out = append(out, testkit.SurfaceRequest{Text: text, Mode: string(mode), Poster: &human, Caller: bot})
	}
	return append(out, testkit.SurfaceRequest{Mode: string(coretype.RetrievalModeBrowse), Caller: bot})
}

// kvQueryPages runs every query on both surfaces and returns each page as
// JSON without its request id, in run order.
func kvQueryPages(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, queries []testkit.SurfaceRequest) []string {
	t.Helper()
	var out []string
	for i, q := range queries {
		res := d.Query(t, ctx, q)
		for _, surface := range []string{testkit.StatusSurfaceCLI, testkit.StatusSurfaceMCP} {
			o := res[surface]
			if o.Refused || o.Page == nil {
				t.Fatalf("query %d on %s: refused %v (%q), page %v", i, surface, o.Refused, o.Text, o.Page)
			}
			page := *o.Page
			page.RequestID = nil
			b, err := json.Marshal(page)
			if err != nil {
				t.Fatalf("encode the page of query %d on %s: %v", i, surface, err)
			}
			out = append(out, string(b))
		}
	}
	return out
}

// kvLogRow is a query_log row without the columns that differ between two
// identical queries: id, request id, timestamp and latency.
func kvLogRow(e testkit.QueryLogEntry) testkit.QueryLogEntry {
	e.ID, e.RequestID, e.Timestamp, e.LatencyMS = 0, "", 0, sql.NullInt64{}
	return e
}

// TestTopicSeparation_MessageSearchNeverSeesTopics (SP-1, SP-2, SR-15.1): a
// Topic value never appears in message search results in any mode or with a
// filter, and a fixed set of message queries returns byte-identical results,
// ranking and scores, and writes identical query-log rows, before and after
// a series of Topic writes (whose companion rows distinguish them from message queries).
func TestTopicSeparation_MessageSearchNeverSeesTopics(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	hold := testkit.TopicCleanupHoldFile(t)
	t.Cleanup(func() { testkit.ReleaseTopicCleanupHold(t, hold) })
	d := testkit.StartVisibilityMatrix(t, testkit.MatrixOptions{QueryLog: true, NoStart: true})
	d.SetEnv(t, testkit.TopicCleanupHoldEnv(hold))
	d.Start(t)
	bot := kvBot(d)
	d.AppendScript(t, ctx, testkit.TopicSeparationScriptNew)

	// Wait until the new messages are embedded: a semantic query for the
	// first one returns it.
	queries := kvSeparationQueries(bot, testkit.TopicSeparationTextFirst)
	deadline := time.Now().Add(topicStepTimeout / 2)
	for {
		o := d.QueryMCP(t, ctx, testkit.SurfaceRequest{Text: testkit.TopicSeparationTextFirst, Mode: string(coretype.RetrievalModeSemantic), Caller: bot})
		if !o.Refused && o.Page != nil {
			if b, err := json.Marshal(o.Page); err == nil && strings.Contains(string(b), testkit.TopicSeparationTextFirst) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the semantic query found no message before the deadline: %+v", o)
		}
		time.Sleep(50 * time.Millisecond)
	}
	logBefore, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("ReadQueryLogStateDir: %v", err)
	}
	pagesBefore := kvQueryPages(t, ctx, d, queries)
	rowsBefore, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("ReadQueryLogStateDir: %v", err)
	}

	// The Topic adds: the distinctive word alone, with other text, and
	// values that are the messages' own texts.
	word := topicRuntimeValue(t, "")
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicAddKeys(3)[0], word))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(testkit.TopicAddKeys(3)[1], word+" "+word, testkit.TopicAddValueFirst))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(testkit.TopicAddKeys(3)[2], testkit.TopicSeparationTextFirst, testkit.TopicSeparationTextSecond))
	// Compare message pages only after every newly added Topic value has
	// a worker-produced current-model vector (SP-1/SP-2).
	testkit.WaitTopicEmbedded(t, d.StateDir)
	// SP-2: alias adds and an alias remove change no message result either,
	// whether the alias is a word or a message's own text.
	keys3 := testkit.TopicAddKeys(3)
	aliasWord, removedWord := topicRuntimeValue(t, ""), topicRuntimeValue(t, "")
	amWant(t, "alias add", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, testkit.TopicOpAliasAdd, keys3[0], aliasWord, removedWord), true, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
	amWant(t, "alias add of message text", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasAdd, keys3[1], testkit.TopicSeparationTextSecond), true, core.TopicOutcomeAdded)
	amWant(t, "alias remove", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, testkit.TopicOpAliasRemove, keys3[0], removedWord), true, core.TopicOutcomeRemoved)
	if got := kvUsage(t, ctx, d); got.TopicsUsed != 3 || got.ValuesUsed != 5 {
		t.Fatalf("usage after the adds: %+v; want 3 Topics and 5 values", got)
	}

	rowsMid, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("ReadQueryLogStateDir: %v", err)
	}
	for _, row := range rowsMid[len(rowsBefore):] {
		if !row.Operation.Valid || !row.TopicParamsJSON.Valid {
			t.Error("Topic write has no companion row")
		}
	}
	if len(rowsMid) == len(rowsBefore) {
		t.Error("Topic writes logged no rows")
	}
	pagesAfter := kvQueryPages(t, ctx, d, queries)
	if !slices.Equal(pagesBefore, pagesAfter) {
		for i := range pagesBefore {
			if pagesBefore[i] != pagesAfter[i] {
				t.Errorf("query run %d changed after the Topic adds:\nbefore %s\nafter  %s", i, pagesBefore[i], pagesAfter[i])
			}
		}
	}
	rowsAfter, err := testkit.ReadQueryLogStateDir(ctx, d.StateDir)
	if err != nil {
		t.Fatalf("ReadQueryLogStateDir: %v", err)
	}
	first, second := rowsBefore[len(logBefore):], rowsAfter[len(rowsMid):]
	if len(first) != len(pagesBefore) || len(second) != len(first) {
		t.Fatalf("query-log rows: %d for the first run and %d for the second; want %d each", len(first), len(second), len(pagesBefore))
	}
	for i := range first {
		if kvLogRow(first[i]) != kvLogRow(second[i]) {
			t.Errorf("query-log row %d differs after the Topic adds:\nbefore %+v\nafter  %+v", i, kvLogRow(first[i]), kvLogRow(second[i]))
		}
		a, err1 := testkit.ReadQueryResultsStateDir(ctx, d.StateDir, first[i].ID)
		b, err2 := testkit.ReadQueryResultsStateDir(ctx, d.StateDir, second[i].ID)
		if err1 != nil || err2 != nil {
			t.Fatalf("ReadQueryResultsStateDir: %v, %v", err1, err2)
		}
		for j := range a {
			a[j].QueryLogID = 0
		}
		for j := range b {
			b[j].QueryLogID = 0
		}
		if !slices.Equal(a, b) {
			t.Errorf("query-result rows of run %d differ after the Topic adds: %+v then %+v", i, a, b)
		}
	}

	// SP-2: inline merge, an outstanding deferred move and its completion
	// preserve every message result, ranking, score and cursor byte.
	requireCanonical(t, "message separation inline merge", amMergeOn(t, d, testkit.StatusSurfaceCLI, keys3[0], keys3[1]), core.TopicMergeResult{Outcome: core.TopicOutcomeMerged, ValuesMoved: 2, KeysMoved: 2})
	requireSnapshot(t, "message pages after inline merge", kvQueryPages(t, topicStepCtx(t), d, queries), pagesBefore)
	deferred := topicAddKey(t)
	add := topicAddReq(deferred)
	add.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: testkit.TopicItemStrings(testkit.TopicStoreBulkValues(testkit.TopicMergeDeferredCount))}
	kvAddOn(t, topicStepCtx(t), d, testkit.StatusSurfaceCLI, add)
	merged := amMergeOn(t, d, testkit.StatusSurfaceMCP, keys3[0], deferred)
	if merged.Rejected() || merged.Merge == nil || merged.Merge.Outcome != core.TopicOutcomeMerged {
		t.Fatal("deferred separation merge failed")
	}
	if _, outstanding := testkit.TopicCleanupOutstanding(t, d.StateDir); !outstanding {
		t.Fatal("merge did not leave deferred work while cleanup held")
	}
	requireSnapshot(t, "message pages with outstanding move", kvQueryPages(t, topicStepCtx(t), d, queries), pagesBefore)
	testkit.ReleaseTopicCleanupHold(t, hold)
	testkit.WaitTopicCleanupDone(t, d.StateDir)
	requireSnapshot(t, "message pages after completion", kvQueryPages(t, topicStepCtx(t), d, queries), pagesBefore)

	// SP-1: the distinctive word, searched in every mode and with the
	// filter, appears in no result.
	for i, page := range kvQueryPages(t, ctx, d, kvSeparationQueries(bot, word)) {
		if strings.Contains(page, word) {
			t.Errorf("query %d for the Topic value's word returned it in a result: %s", i, page)
		}
	}
	// The same for the words of the alias operations, held or removed.
	for _, w := range []string{aliasWord, removedWord} {
		for i, page := range kvQueryPages(t, ctx, d, kvSeparationQueries(bot, w)) {
			if strings.Contains(page, w) {
				t.Errorf("query %d for the alias %q returned it in a result: %s", i, w, page)
			}
		}
	}
}

// kvChain runs req's whole chain as c on each surface, requires the two to
// agree page by page, and returns the CLI's pages.
func kvChain(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, req testkit.TopicRequest, c testkit.SurfaceCaller) []testkit.TopicResult {
	t.Helper()
	cli := d.TopicPages(t, ctx, req, c, 0, testkit.StatusSurfaceCLI)
	mcp := d.TopicPages(t, ctx, req, c, 0, testkit.StatusSurfaceMCP)
	if len(cli) != len(mcp) {
		t.Fatalf("the CLI chain has %d pages and MCP's %d", len(cli), len(mcp))
	}
	for i := range cli {
		if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{testkit.StatusSurfaceCLI: cli[i], testkit.StatusSurfaceMCP: mcp[i]}); err != nil {
			t.Errorf("page %d: %v", i+1, err)
		}
		if cli[i].Rejected() {
			t.Fatalf("page %d rejected: %q", i+1, cli[i].ErrorText)
		}
	}
	return cli
}

// kvRequireItems requires the whole chain of req to deliver exactly want, in
// order.
func kvRequireItems(t *testing.T, label string, pages []testkit.TopicResult, want []string) {
	t.Helper()
	if got := testkit.TopicChainItems(pages); !slices.Equal(got, want) {
		t.Errorf("%s: %d items %q; want %d items %q", label, len(got), got, len(want), want)
	}
}

// kvGetReq is a get of key.
func kvGetReq(key string) testkit.TopicRequest {
	return testkit.TopicRequest{Op: testkit.TopicOpGet, Key: testkit.TopicKeyArg(key)}
}

// kvSearchHits runs the whole lexical search chain of text as the bot, within
// the Topic addressed by within when it is not empty, on both surfaces (page
// by page equivalent), at the largest page and with no budget; the hits come
// back in a fixed order. Within one Topic a hit carries no display key.
func kvSearchHits(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, text, within string) []testkit.TopicSearchHit {
	t.Helper()
	req := tsLexical(text)
	if within != "" {
		req = tsIn(req, within)
	}
	req.K, req.MaxTotal = testkit.TopicKArg(core.MaxK), testkit.TopicMaxTotalArg(math.MaxInt64)
	var hits []testkit.TopicSearchHit
	for _, p := range kvChain(t, ctx, d, req, kvBot(d)) {
		hits = append(hits, testkit.TopicSearchHits(p)...)
	}
	slices.SortFunc(hits, tsHitOrder)
	return hits
}

// kvHits is the hits of one Topic holding values, in the fixed order.
func kvHits(displayKey string, values ...string) []testkit.TopicSearchHit {
	var out []testkit.TopicSearchHit
	for _, v := range values {
		out = append(out, testkit.TopicSearchHit{DisplayKey: displayKey, Value: v})
	}
	return out
}

// kvRequireSearch requires the lexical search of text (within one Topic when
// within is not empty) to find exactly want.
func kvRequireSearch(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, label, text, within string, want ...testkit.TopicSearchHit) {
	t.Helper()
	want = slices.Clone(want)
	if within != "" {
		for i := range want {
			want[i].DisplayKey = ""
		}
	}
	slices.SortFunc(want, tsHitOrder)
	if got := kvSearchHits(t, ctx, d, text, within); !slices.Equal(got, want) {
		t.Errorf("%s: search of %q (within %q) found %d hits %q; want %d hits %q", label, text, within, len(got), clipStrings(got), len(want), clipStrings(want))
	}
}

// clipStrings is hits cut to a handful for a failure message.
func clipStrings(hits []testkit.TopicSearchHit) []testkit.TopicSearchHit {
	const shown = 5
	return hits[:min(len(hits), shown)]
}

// RS-11: a value is searchable as soon as the add that stored it returns,
// whichever surface added it, across Topics and within its Topic, and
// whichever Topic of the owner it joined.
func TestTopicSearch_AddedValuesAreFoundAtOnce(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	first, second := topicAddKey(t), topicAddKey(t)
	steps := []struct {
		surface, key, prefix string
	}{
		{testkit.StatusSurfaceMCP, first, testkit.TopicValuePrefixFourth},
		{testkit.StatusSurfaceCLI, first, testkit.TopicValuePrefixKept},
		{testkit.StatusSurfaceCLI, second, testkit.TopicValuePrefixFourth},
		{testkit.StatusSurfaceMCP, second, testkit.TopicValuePrefixKept},
	}
	type stored struct{ key, value string }
	var added []stored
	for i, s := range steps {
		v := topicRuntimeValue(t, s.prefix)
		kvWantAdd(t, fmt.Sprintf("add %d", i+1), kvAddOn(t, ctx, d, s.surface, topicAddReq(s.key, v)), i%2 == 0, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		added = append(added, stored{s.key, v})
		// The value just added, and every one added before it, is found now.
		for _, a := range added {
			label := fmt.Sprintf("after add %d", i+1)
			kvRequireSearch(t, ctx, d, label, a.value, "", kvHits(a.key, a.value)...)
			kvRequireSearch(t, ctx, d, label, a.value, a.key, kvHits(a.key, a.value)...)
		}
	}
	// Nothing was found that was not added: the other Topic holds none of
	// the first Topic's values.
	kvRequireSearch(t, ctx, d, "the other Topic", added[0].value, second)
}

func TestTopicReadBack_ValuesByteForByteInCallOrder(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	key := testkit.TopicKeyPlaceholder
	var all []string
	for _, c := range testkit.TopicAddValidValueCases() {
		all = append(all, string(c.Value))
	}
	if len(all) < 5 {
		t.Fatalf("premise: %d valid value cases, want at least 5", len(all))
	}
	a, b, c, rest := all[0], all[1], all[2], all[3:]

	// The first call has a duplicate in it; the second repeats a value the
	// first stored and adds the rest.
	kvWantAdd(t, "first call", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, a, b, b, c)), true,
		[]string{core.TopicOutcomeAdded, core.TopicOutcomeAdded, core.TopicOutcomeDuplicateInCall, core.TopicOutcomeAdded})
	second := append([]string{b}, rest...)
	kvWantAdd(t, "second call", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, second...)), false,
		append([]string{core.TopicOutcomeAlreadyPresent}, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(rest))...))

	want := append([]string{a, b, c}, rest...)
	pages := kvChain(t, ctx, d, kvGetReq(key), bot)
	kvRequireItems(t, "get", pages, want)
	for _, p := range pages {
		if p.Get == nil || !p.Get.Found || p.Get.DisplayKey != key {
			t.Errorf("get page: %+v; want a found Topic displayed as the written key", p.Get)
		}
	}
	// The same chain at the largest page size is the same values.
	big := kvGetReq(key)
	big.K = testkit.TopicKArg(int64(core.MaxK))
	kvRequireItems(t, "get at the largest page", kvChain(t, ctx, d, big, bot), want)
}

func TestTopicReadBack_DisplayKeyIsTheCreatingWrittenForm(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	values := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	for _, set := range testkit.TopicKeyFoldSets {
		t.Run(set.Name, func(t *testing.T) {
			display := kvFirstWritten(set)
			// Every member adds one value, so a later add in another casing
			// is made after the creating one.
			for i, m := range set.Members {
				kvAddOn(t, ctx, d, capSurface(i), topicAddReq(m.Input, values[i%len(values)]))
			}
			var want []string
			seen := map[string]bool{}
			for i := range set.Members {
				if v := values[i%len(values)]; !seen[v] {
					seen[v] = true
					want = append(want, v)
				}
			}
			for _, m := range set.Members {
				pages := kvChain(t, ctx, d, kvGetReq(m.Input), bot)
				kvRequireItems(t, "get through "+m.Name, pages, want)
				if g := pages[0].Get; g == nil || !g.Found || g.DisplayKey != display {
					t.Errorf("get through %s: %+v; want the display key %q", m.Name, g, display)
				}
			}
		})
	}
	// List shows each Topic once, under its creating write.
	var wantList []string
	for _, set := range testkit.TopicKeyFoldSets {
		seen := map[string]bool{}
		for i := range set.Members {
			seen[values[i%len(values)]] = true
		}
		wantList = append(wantList, fmt.Sprintf("%q %q %d", kvFirstWritten(set), []string(nil), len(seen)))
	}
	got := testkit.TopicChainItems(kvChain(t, ctx, d, testkit.TopicRequest{Op: testkit.TopicOpList}, bot))
	slices.Sort(got)
	slices.Sort(wantList)
	if !slices.Equal(got, wantList) {
		t.Errorf("list: %q; want %q", got, wantList)
	}
}

func TestTopicReadBack_ListIsInFoldedKeyOrder(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	written := testkit.TopicReadOrderKeyWritten()
	// Created in the reverse of the read order: neither the creation order
	// nor the written keys' byte order is the read order.
	for i := len(written) - 1; i >= 0; i-- {
		kvAddOn(t, ctx, d, capSurface(i), topicAddReq(written[i], testkit.TopicAddValueFirst))
	}
	var want []string
	for _, k := range written {
		want = append(want, testkit.TopicListItem(k, nil, 1))
	}
	kvRequireItems(t, "list", kvChain(t, ctx, d, testkit.TopicRequest{Op: testkit.TopicOpList}, bot), want)
}

func TestTopicReadBack_StagedAddIsInvisibleUntilPublish(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	caps := testkit.TopicsConfigDefaults()
	existing := testkit.TopicAddKeys(1)[0]
	stored := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
	staged := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
	key := testkit.TopicKeyPlaceholder
	kvWantAdd(t, "the existing Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(existing, stored...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(stored)))

	list := testkit.TopicRequest{Op: testkit.TopicOpList}
	wantBefore := []string{testkit.TopicListItem(existing, nil, int64(len(stored)))}
	usage := testkit.TopicBulkUsage(caps)
	usage.TopicsUsed, usage.ValuesUsed, usage.BytesUsed = 1, int64(len(stored)), int64(len(existing)+len(stored[0])+len(stored[1]))

	call := bulkHold(t, ctx, d, bot, key, staged)
	// While the stage is held: the new Topic is not found and not listed,
	// the existing one is whole, and usage counts neither.
	notFound := d.Topic(t, ctx, kvGetReq(key), bot)
	if err := testkit.CheckTopicEquivalence(notFound); err != nil {
		t.Errorf("get of the staged key: %v", err)
	}
	for surface, r := range notFound {
		if r.Rejected() || r.Get == nil || r.Get.Found || len(r.Get.Results) != 0 {
			t.Errorf("get of the staged key on %s: rejected %v (%q), %+v; want Topic not found", surface, r.Rejected(), r.ErrorText, r.Get)
		}
	}
	kvRequireItems(t, "list during the hold", kvChain(t, ctx, d, list, bot), wantBefore)
	kvRequireItems(t, "get of the existing Topic during the hold", kvChain(t, ctx, d, kvGetReq(existing), bot), stored)
	requireUsage(t, ctx, d, bot, "usage during the hold", usage)
	// Search sees the same: none of the staged values, the stored ones whole.
	word := testkit.TopicStoreValueWord()
	kvRequireSearch(t, ctx, d, "search of the staged values during the hold", word, "")
	kvRequireSearch(t, ctx, d, "search within the staged key during the hold", word, key)
	kvRequireSearch(t, ctx, d, "search of a stored value during the hold", stored[0], "", kvHits(existing, stored[0])...)

	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil || out.Result.Rejected() {
		t.Fatalf("the held add after release: err %v, rejected %v (%q)", out.Err, out.Result.Rejected(), out.Result.ErrorText)
	}

	// After the publish every value is there, in the order sent.
	var want []string
	for _, v := range staged {
		want = append(want, string(v))
	}
	kvRequireItems(t, "get after the publish", kvChain(t, ctx, d, kvGetReq(key), bot), want)
	kvRequireSearch(t, ctx, d, "search after the publish", word, "", kvHits(key, want...)...)
	kvRequireSearch(t, ctx, d, "search within the key after the publish", word, key, kvHits(key, want...)...)
	kvRequireSearch(t, ctx, d, "search of a stored value after the publish", stored[0], "", kvHits(existing, stored[0])...)
	// The list is sorted by folded key: the placeholder key, then the numbered.
	kvRequireItems(t, "list after the publish", kvChain(t, ctx, d, list, bot),
		[]string{testkit.TopicListItem(key, nil, int64(len(staged))), testkit.TopicListItem(existing, nil, int64(len(stored)))})
}

// A staged add to a Topic that already exists is as invisible as one that
// creates it: until the publish a get and a list show only the old values,
// after it the old values and then the appended ones in the order sent.
func TestTopicReadBack_StagedAppendIsInvisibleUntilPublish(t *testing.T) {
	t.Parallel()
	ctx := bulkCtx(t)
	d, pause := startHeldDeployment(t, testkit.TopicBulkLongLeasePeriod)
	bot := d.Caller(testkit.RosterBotFresh)
	key := testkit.TopicAddKeys(1)[0]
	stored := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
	staged := testkit.TopicBulkValues(testkit.TopicStoreOverThreshold, 0)
	kvWantAdd(t, "the existing Topic", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, stored...)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, len(stored)))
	list := testkit.TopicRequest{Op: testkit.TopicOpList}

	call := bulkHold(t, ctx, d, bot, key, staged)
	kvRequireItems(t, "get during the hold", kvChain(t, ctx, d, kvGetReq(key), bot), stored)
	kvRequireItems(t, "list during the hold", kvChain(t, ctx, d, list, bot), []string{testkit.TopicListItem(key, nil, int64(len(stored)))})
	word := testkit.TopicStoreValueWord()
	kvRequireSearch(t, ctx, d, "search of the staged values during the hold", word, "")
	kvRequireSearch(t, ctx, d, "search of a stored value during the hold", stored[0], key, kvHits(key, stored[0])...)

	testkit.ReleaseTopicPause(t, pause)
	out := testkit.WaitTopicCall(t, call)
	if out.Err != nil || out.Result.Rejected() {
		t.Fatalf("the held append after release: err %v, rejected %v (%q)", out.Err, out.Result.Rejected(), out.Result.ErrorText)
	}

	want := slices.Clone(stored)
	for _, v := range staged {
		want = append(want, string(v))
	}
	kvRequireItems(t, "get after the publish", kvChain(t, ctx, d, kvGetReq(key), bot), want)
	kvRequireItems(t, "list after the publish", kvChain(t, ctx, d, list, bot), []string{testkit.TopicListItem(key, nil, int64(len(want)))})
	kvRequireSearch(t, ctx, d, "search of the staged values after the publish", word, "", kvHits(key, want[len(stored):]...)...)
	kvRequireSearch(t, ctx, d, "search of a stored value after the publish", stored[0], "", kvHits(key, stored[0])...)
}

// Remove and delete (Epic 6c; KV-3, KV-8, KV-9, KV-10, RS-10), end to end on
// both surfaces. Every row is compared with testkit.CheckTopicEquivalence
// and then with the figure worked out by hand:
//
//   - TestTopicRemove_ExactTextFromEveryInputForm (KV-8): a remove matches a
//     value by its exact text, whether it came from arguments, a
//     NUL-separated file, standard input or MCP; outcomes are by position; a
//     repeat is `not_present`; the values a --json get reads back remove
//     exactly.
//   - TestTopicRemove_TablesReadAsDocumented: the documented tables.
//   - TestTopicRemove_LastValueDeletesTheTopic (KV-9, KV-3, RS-10).
//   - TestTopicDelete_ReportsValuesAndFreesUsage (KV-10, RS-10).

// kvRemoveOn runs req on surface and requires a remove result.
func kvRemoveOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.TopicRequest) core.TopicRemoveResult {
	t.Helper()
	r := d.TopicOn(t, ctx, surface, req, kvBot(d))
	if r.Rejected() || r.Remove == nil {
		t.Fatalf("%s remove: rejected %v (%q), result %+v; want a remove result", surface, r.Rejected(), r.ErrorText, r.Remove)
	}
	return *r.Remove
}

// kvWantRemove requires res to be the remove result found, deleted, outcomes.
func kvWantRemove(t *testing.T, label string, res core.TopicRemoveResult, found, deleted bool, outcomes []string) {
	t.Helper()
	if res.Found != found || res.Deleted != deleted || !slices.Equal(res.Outcomes, outcomes) {
		t.Errorf("%s: %+v; want found %v, deleted %v, outcomes %v", label, res, found, deleted, outcomes)
	}
}

// kvDeleteOn runs req on surface and requires a delete result.
func kvDeleteOn(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, surface string, req testkit.TopicRequest) core.TopicDeleteResult {
	t.Helper()
	r := d.TopicOn(t, ctx, surface, req, kvBot(d))
	if r.Rejected() || r.Delete == nil {
		t.Fatalf("%s delete: rejected %v (%q), result %+v; want a delete result", surface, r.Rejected(), r.ErrorText, r.Delete)
	}
	return *r.Delete
}

// kvWantGone requires a get of every key to find no Topic, on both surfaces.
func kvWantGone(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, keys ...string) {
	t.Helper()
	for _, k := range keys {
		res := d.Topic(t, ctx, kvGetReq(k), kvBot(d))
		if err := testkit.CheckTopicEquivalence(res); err != nil {
			t.Errorf("get %q: %v", k, err)
		}
		for surface, r := range res {
			if r.Rejected() || r.Get == nil || r.Get.Found || len(r.Get.Results) != 0 {
				t.Errorf("%s get %q: rejected %v (%q), result %+v; want found false and no values", surface, k, r.Rejected(), r.ErrorText, r.Get)
			}
		}
	}
}

// kvWantList requires the bot's list to hold exactly want (as
// testkit.TopicListItem strings), in any order.
func kvWantList(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, want ...string) {
	t.Helper()
	got := testkit.TopicChainItems(kvChain(t, ctx, d, testkit.TopicRequest{Op: testkit.TopicOpList}, kvBot(d)))
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("list: %q; want %q", got, want)
	}
}

// kvValueBytes is the bytes of values.
func kvValueBytes(values ...string) int64 {
	var n int64
	for _, v := range values {
		n += int64(len(v))
	}
	return n
}

func TestTopicRemove_ExactTextFromEveryInputForm(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bot := kvBot(d)
	keeper := "keeper " + topicRuntimeValue(t, "")
	var stored, nearMisses []string
	for _, c := range testkit.TopicAddValidValueCases() {
		stored = append(stored, string(c.Value))
		if c.Trimmed != nil {
			nearMisses = append(nearMisses, string(c.Trimmed))
		}
	}
	if len(nearMisses) == 0 {
		t.Fatal("premise: no value whose trimmed form differs")
	}
	absent := "never added " + topicRuntimeValue(t, "")
	// Positions: every stored value exactly, then each trimmed form (a
	// different text), a value never added, and the first value again.
	call := slices.Concat(stored, nearMisses, []string{absent, stored[0]})
	wantOutcomes := slices.Concat(testkit.TopicRemovedOutcomes(len(stored)),
		testkit.TopicNotPresentOutcomes(len(nearMisses)+2))
	wantAfter := testkit.TopicNotPresentOutcomes(len(call))

	forms := []struct {
		name string
		req  func(key string) testkit.TopicRequest
		cli  bool
	}{
		{"arguments", func(k string) testkit.TopicRequest { return topicRemoveReq(k, call...) }, true},
		{"--values-file", func(k string) testkit.TopicRequest {
			r := topicRemoveReq(k, call[0])
			r.Input = testkit.TopicInput{Mode: testkit.TopicInputFile, Items: call[1:]}
			return r
		}, true},
		{"standard input", func(k string) testkit.TopicRequest {
			r := topicRemoveReq(k, call[0])
			r.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: call[1:]}
			return r
		}, true},
		{"standard input alone", func(k string) testkit.TopicRequest {
			r := topicRemoveReq(k)
			r.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: call}
			return r
		}, true},
		{"MCP", func(k string) testkit.TopicRequest { return topicRemoveReq(k, call...) }, false},
	}
	first := map[string]testkit.TopicResult{}
	again := map[string]testkit.TopicResult{}
	keys := map[string]string{}
	for _, f := range forms {
		key := topicAddKey(t)
		keys[f.name] = key
		kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, slices.Concat([]string{keeper}, stored)...))
		run := func(into map[string]testkit.TopicResult) {
			var r testkit.TopicResult
			var err error
			if f.cli {
				r, err = testkit.RunCLITopic(ctx, d.CLI, f.req(key), bot)
			} else {
				r, err = testkit.RunMCPTopic(ctx, d.Serve, f.req(key), bot)
			}
			if err != nil {
				t.Fatalf("%s: %v", f.name, err)
			}
			into[f.name] = r
		}
		run(first)
		// The values a remove removed are gone and the keeper is not.
		kvRequireItems(t, f.name+" get after", kvChain(t, ctx, d, kvGetReq(key), bot), []string{keeper})
		run(again)
	}
	for _, set := range []struct {
		label string
		res   map[string]testkit.TopicResult
		want  []string
	}{{"first remove", first, wantOutcomes}, {"repeat", again, wantAfter}} {
		if err := testkit.CheckTopicEquivalence(set.res); err != nil {
			t.Errorf("%s: %v", set.label, err)
		}
		for name, r := range set.res {
			if r.Rejected() || r.Remove == nil {
				t.Errorf("%s %s: rejected %v (%q), result %+v", set.label, name, r.Rejected(), r.ErrorText, r.Remove)
				continue
			}
			kvWantRemove(t, set.label+" "+name, *r.Remove, true, false, set.want)
		}
	}
	// Every Topic keeps exactly its keeper: the near-miss texts removed
	// nothing.
	n := int64(len(forms))
	kvWantUsage(t, ctx, d, n, n, kvKeyBytes(slices.Collect(func(yield func(string) bool) {
		for _, k := range keys {
			if !yield(k) {
				return
			}
		}
	}))+n*kvValueBytes(keeper))

	// --json read-back: the values a get prints, fed back to remove, remove
	// exactly those and delete the Topic.
	key := topicAddKey(t)
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, slices.Concat([]string{keeper}, stored)...))
	items := testkit.TopicChainItems(d.TopicPages(t, ctx, kvGetReq(key), bot, 0, testkit.StatusSurfaceCLI))
	if len(items) != 1+len(stored) {
		t.Fatalf("read-back: %d values %q; want %d", len(items), items, 1+len(stored))
	}
	res := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(key, items...))
	kvWantRemove(t, "read-back remove", res, true, true, testkit.TopicRemovedOutcomes(len(items)))
	kvWantGone(t, ctx, d, key)
}

func TestTopicRemove_TablesReadAsDocumented(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	key := topicAddKey(t)
	vals := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird}
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(key, vals...))

	table := func(req testkit.TopicRequest) []string {
		t.Helper()
		out, err := testkit.RunCLITopicTable(ctx, d.CLI, req, kvBot(d))
		if err != nil || out.ExitCode != 0 {
			t.Fatalf("table: exit %d, err %v, stderr %q", out.ExitCode, err, out.Stderr)
		}
		var lines []string
		for _, l := range strings.Split(strings.TrimSuffix(out.Stdout, "\n"), "\n") {
			lines = append(lines, strings.Join(strings.Fields(l), " "))
		}
		return lines
	}
	wantTable := func(label string, got []string, want ...string) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s:\n%q\nwant\n%q", label, got, want)
		}
	}
	// One of three removed, one absent: found yes, deleted no.
	wantTable("remove", table(topicRemoveReq(key, vals[0], topicRuntimeValue(t, testkit.TopicValuePrefixAbsent))),
		"found: yes", "deleted: no", "POSITION OUTCOME", "0 "+core.TopicOutcomeRemoved, "1 "+core.TopicOutcomeNotPresent)
	// The same call again: nothing left to remove, the Topic still found.
	wantTable("repeat", table(topicRemoveReq(key, vals[0])),
		"found: yes", "deleted: no", "POSITION OUTCOME", "0 "+core.TopicOutcomeNotPresent)
	// The last two: the Topic is deleted.
	wantTable("last values", table(topicRemoveReq(key, vals[1], vals[2])),
		"found: yes", "deleted: yes", "POSITION OUTCOME", "0 "+core.TopicOutcomeRemoved, "1 "+core.TopicOutcomeRemoved)
	// A Topic that is gone: found no, every position not present.
	wantTable("gone", table(topicRemoveReq(key, vals[1])),
		"found: no", "deleted: no", "POSITION OUTCOME", "0 "+core.TopicOutcomeNotPresent)

	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, vals...))
	wantTable("delete", table(topicDeleteReq(key)), "found: yes", "values removed: 3")
	wantTable("delete again", table(topicDeleteReq(key)), "found: no", "values removed: 0")
}

func TestTopicRemove_LastValueDeletesTheTopic(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	set := testkit.TopicKeyFoldSets[0]
	other := topicAddKey(t)
	v1, v2, otherValue := testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(set.Members[0].Input, v1, v2))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(other, otherValue))
	keyBytes := int64(len(set.Members[0].Written)) + int64(len(other))
	kvWantUsage(t, ctx, d, 2, 3, keyBytes+kvValueBytes(v1, v2, otherValue))

	// One of two values: the Topic stays, and usage drops by that value.
	res := kvRemoveOn(t, ctx, d, testkit.StatusSurfaceMCP, topicRemoveReq(set.Members[1].Input, v1))
	kvWantRemove(t, "first value", res, true, false, testkit.TopicRemovedOutcomes(1))
	kvRequireItems(t, "get", kvChain(t, ctx, d, kvGetReq(set.Members[2].Input), kvBot(d)), []string{v2})
	kvWantUsage(t, ctx, d, 2, 2, keyBytes+kvValueBytes(v2, otherValue))
	kvRequireSearch(t, ctx, d, "the removed value", v1, "")
	kvRequireSearch(t, ctx, d, "the value left", v2, "", kvHits(set.Members[0].Written, v2)...)

	// The last value, through yet another member of the set: the Topic is
	// deleted with it, and at once absent from get and list, under every key.
	res = kvRemoveOn(t, ctx, d, testkit.StatusSurfaceCLI, topicRemoveReq(set.Members[2].Input, v2))
	kvWantRemove(t, "last value", res, true, true, testkit.TopicRemovedOutcomes(1))
	var inputs []string
	for _, m := range set.Members {
		inputs = append(inputs, m.Input)
	}
	kvWantGone(t, ctx, d, inputs...)
	kvWantList(t, ctx, d, testkit.TopicListItem(other, nil, 1))
	kvWantUsage(t, ctx, d, 1, 1, int64(len(other))+kvValueBytes(otherValue))
	kvRequireSearch(t, ctx, d, "the last value", v2, "")
	kvRequireSearch(t, ctx, d, "the last value, within the gone Topic", v2, set.Members[1].Input)
	kvRequireSearch(t, ctx, d, "the other Topic", otherValue, "", kvHits(other, otherValue)...)

	// Its former keys address nothing: a remove and a delete find no Topic.
	for i, surface := range []string{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI} {
		kvWantRemove(t, "remove on a gone key", kvRemoveOn(t, ctx, d, surface, topicRemoveReq(set.Members[i].Input, v1)),
			false, false, testkit.TopicNotPresentOutcomes(1))
		if got := kvDeleteOn(t, ctx, d, surface, topicDeleteReq(set.Members[i].Input)); got.Found || got.ValuesRemoved != 0 {
			t.Errorf("%s delete on a gone key: %+v; want not found, 0 values", surface, got)
		}
	}

	// KV-3: created again under another casing, the Topic is new and that
	// casing is its display key.
	re := set.Members[2]
	kvWantAdd(t, "re-create", kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(re.Input, v1)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	pages := kvChain(t, ctx, d, kvGetReq(set.Members[0].Input), kvBot(d))
	if g := pages[0].Get; g == nil || !g.Found || g.DisplayKey != re.Written {
		t.Errorf("get after re-create: %+v; want the display key %q", g, re.Written)
	}
	kvRequireItems(t, "get after re-create", pages, []string{v1})
	kvRequireSearch(t, ctx, d, "the re-created Topic", v1, "", kvHits(re.Written, v1)...)
	kvWantList(t, ctx, d, testkit.TopicListItem(other, nil, 1), testkit.TopicListItem(re.Written, nil, 1))
	kvWantUsage(t, ctx, d, 2, 2, int64(len(other))+int64(len(re.Written))+kvValueBytes(otherValue, v1))
}

func TestTopicDelete_ReportsValuesAndFreesUsage(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	set := testkit.TopicKeyFoldSets[0]
	keep := topicAddKey(t)
	vals := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond, testkit.TopicAddValueThird, topicRuntimeValue(t, testkit.TopicValuePrefixFourth)}
	keepValue := topicRuntimeValue(t, testkit.TopicValuePrefixKept)
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(set.Members[0].Input, vals[:2]...))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(set.Members[1].Input, vals[2:]...))
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(keep, keepValue))
	keepBytes := int64(len(keep)) + kvValueBytes(keepValue)
	for _, v := range vals {
		kvRequireSearch(t, ctx, d, "before the delete", v, "", kvHits(set.Members[0].Written, v)...)
	}
	kvWantUsage(t, ctx, d, 2, 5, int64(len(set.Members[0].Written))+kvValueBytes(vals...)+keepBytes)

	// Missing key: not found, nothing changes.
	for _, surface := range []string{testkit.StatusSurfaceMCP, testkit.StatusSurfaceCLI} {
		if got := kvDeleteOn(t, ctx, d, surface, topicDeleteReq(topicAddKey(t))); got.Found || got.ValuesRemoved != 0 {
			t.Errorf("%s delete of a missing key: %+v; want not found", surface, got)
		}
	}
	kvWantUsage(t, ctx, d, 2, 5, int64(len(set.Members[0].Written))+kvValueBytes(vals...)+keepBytes)

	// Delete through another casing: every value reported, usage drops by
	// the Topic's values and key bytes at once, and the Topic is gone.
	if got := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceMCP, topicDeleteReq(set.Members[3].Input)); !got.Found || got.ValuesRemoved != int64(len(vals)) {
		t.Errorf("delete: %+v; want found, %d values removed", got, len(vals))
	}
	kvWantUsage(t, ctx, d, 1, 1, keepBytes)
	var inputs []string
	for _, m := range set.Members {
		inputs = append(inputs, m.Input)
	}
	kvWantGone(t, ctx, d, inputs...)
	kvWantList(t, ctx, d, testkit.TopicListItem(keep, nil, 1))
	for _, v := range vals {
		kvRequireSearch(t, ctx, d, "after the delete", v, "")
	}
	kvRequireSearch(t, ctx, d, "the kept Topic after the delete", keepValue, "", kvHits(keep, keepValue)...)

	// A second delete, from the other surface, finds nothing.
	if got := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceCLI, topicDeleteReq(set.Members[0].Input)); got.Found || got.ValuesRemoved != 0 {
		t.Errorf("second delete: %+v; want not found", got)
	}
	// The other Topic is untouched and, deleted, leaves the owner at zero.
	kvRequireItems(t, "kept Topic", kvChain(t, ctx, d, kvGetReq(keep), kvBot(d)), []string{keepValue})
	if got := kvDeleteOn(t, ctx, d, testkit.StatusSurfaceCLI, topicDeleteReq(keep)); !got.Found || got.ValuesRemoved != 1 {
		t.Errorf("delete of the kept Topic: %+v", got)
	}
	kvWantUsage(t, ctx, d, 0, 0, 0)
	kvWantList(t, ctx, d)
}

// Alias add and alias remove (SD-3, KV-2, KV-4, KV-5, EA-16, SP-2; Epic 10,
// Task t2.f43.fz.mb), over the same CLI and MCP surfaces:
//
//   - TestTopicAliasInputForms_IdenticalResults (SD-3): aliases from arguments,
//     --aliases-file and standard input, alone and beside arguments, give the
//     MCP array's result for both operations, and the keys the Topic then
//     holds are exactly those of the call, in call order.
//   - TestTopicAliasInputForms_TableAndJSON (SD-3): the tables read as
//     documented, found false has a header and no rows, and --json equals the
//     MCP text.
//   - TestTopicAliasKeys_TrimmedWrittenForm (KV-2, KV-4): an alias with
//     non-ASCII White_Space around it is stored and shown trimmed, and found by
//     the trimmed and the untrimmed text.
//   - TestTopicAliasKeys_RefusedWithTheRulesText (KV-4): every refused-key
//     fixture, as the second alias of both operations, on both surfaces with
//     the rule's text at its position, nothing stored.
//   - TestTopicAliasRaw_InvalidUTF8MatchesTheCLI (KV-5): the raw payloads of
//     testkit.TopicRawAliasCases over HTTP and the bridge against the CLI
//     given the bytes they decode to.
//
// EA-16 (aliases survive) is in the durability test below and SP-2 (alias
// changes touch no message result) in the separation test below, each extended
// with the alias operations.

// kvAliasItems returns n fresh aliases for one Topic of one call.
func kvAliasItems(t *testing.T, n int) []string {
	t.Helper()
	items := make([]string, n)
	for i := range items {
		items[i] = topicAddKey(t)
	}
	return items
}

// kvAliasFormReq builds op's request on key naming items in one input form of
// the CLI: arguments, the first item as an argument and the rest from the
// file or from standard input, or every item from standard input.
func kvAliasFormReq(op testkit.TopicOp, key string, items []string, mode testkit.TopicInputMode, alone bool) testkit.TopicRequest {
	if mode == testkit.TopicInputArgs {
		return testkit.TopicAliasReq(op, key, items...)
	}
	if alone {
		return capAliasInputReq(op, key, mode, items)
	}
	req := testkit.TopicAliasReq(op, key, items[0])
	req.AliasInput = testkit.TopicInput{Mode: mode, Items: items[1:]}
	return req
}

func TestTopicAliasInputForms_IdenticalResults(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	first := testkit.TopicAddValueFirst
	forms := []struct {
		name  string
		mode  testkit.TopicInputMode
		alone bool
	}{
		{"arguments", testkit.TopicInputArgs, false},
		{"--aliases-file", testkit.TopicInputFile, false},
		{"standard input", testkit.TopicInputStdin, false},
		{"standard input alone", testkit.TopicInputStdin, true},
		{"--aliases-file alone", testkit.TopicInputFile, true},
	}
	const count = 3
	type topic struct {
		key   string
		items []string
	}
	var topics []topic
	for range forms {
		k := topicAddKey(t)
		kvWantAdd(t, "create "+k, kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(k, first)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
		topics = append(topics, topic{k, kvAliasItems(t, count)})
	}
	// The MCP array's Topic is the one to compare the forms with.
	mcpTopic := topic{topicAddKey(t), kvAliasItems(t, count)}
	kvWantAdd(t, "create "+mcpTopic.key, kvAddOn(t, ctx, d, testkit.StatusSurfaceMCP, topicAddReq(mcpTopic.key, first)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))

	var keyBytes, aliasBytes int64
	for _, tp := range append(slices.Clone(topics), mcpTopic) {
		keyBytes += int64(len(tp.key))
		for _, a := range tp.items {
			aliasBytes += int64(len(a))
		}
	}
	n := int64(len(topics) + 1)
	kvWant := func(label string, aliased bool) {
		t.Helper()
		want := keyBytes + n*int64(len(first))
		if aliased {
			want += aliasBytes
		}
		kvWantUsage(t, ctx, d, n, n, want)
	}

	for _, step := range []struct {
		op   testkit.TopicOp
		word string
	}{{add, core.TopicOutcomeAdded}, {remove, core.TopicOutcomeRemoved}} {
		results := map[string]testkit.TopicResult{}
		for i, f := range forms {
			r, err := testkit.RunCLITopic(ctx, d.CLI, kvAliasFormReq(step.op, topics[i].key, topics[i].items, f.mode, f.alone), kvBot(d))
			if err != nil {
				t.Fatalf("%s %s: RunCLITopic: %v", step.op, f.name, err)
			}
			results["cli "+f.name] = r
		}
		mcp, err := testkit.RunMCPTopic(ctx, d.Serve, testkit.TopicAliasReq(step.op, mcpTopic.key, mcpTopic.items...), kvBot(d))
		if err != nil {
			t.Fatalf("%s: RunMCPTopic: %v", step.op, err)
		}
		results["mcp"] = mcp
		if err := testkit.CheckTopicEquivalence(results); err != nil {
			t.Errorf("%s: %v", step.op, err)
		}
		for label, r := range results {
			amWant(t, string(step.op)+" "+label, r, true, testkit.TopicOutcomes(step.word, count)...)
		}
		if step.op == add {
			// Every Topic holds its key and the aliases, in call order, found by
			// any of them.
			for _, tp := range append(slices.Clone(topics), mcpTopic) {
				amWantGet(t, ctx, d, "after the alias add", tp.items[count-1], tp.key, tp.items, []string{first})
			}
			kvWant("after the alias add", true)
		}
	}
	kvWant("after the alias remove", false)
}

func TestTopicAliasInputForms_TableAndJSON(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	keys := []string{topicAddKey(t), topicAddKey(t), topicAddKey(t)}
	for _, k := range keys {
		kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(k, testkit.TopicAddValueFirst))
	}
	a, b := topicAddKey(t), topicAddKey(t)
	absent, missing := topicAddKey(t), topicAddKey(t)
	header := testkit.TopicAliasTableHeader
	row := func(i int, word string) string { return fmt.Sprintf("%d %s", i, word) }

	amWantTable(t, ctx, d, "alias add", testkit.TopicAliasReq(add, keys[0], a, strings.ToUpper(a), b, b),
		testkit.TopicAliasTableFoundYes, header,
		row(0, core.TopicOutcomeAdded), row(1, core.TopicOutcomeDuplicateInCall), row(2, core.TopicOutcomeAdded), row(3, core.TopicOutcomeDuplicateInCall))
	amWantTable(t, ctx, d, "the repeat in other casing", testkit.TopicAliasReq(add, strings.ToUpper(keys[0]), strings.ToUpper(a)),
		testkit.TopicAliasTableFoundYes, header, row(0, core.TopicOutcomeAlreadyKey))
	amWantTable(t, ctx, d, "alias remove", testkit.TopicAliasReq(remove, keys[0], a, absent),
		testkit.TopicAliasTableFoundYes, header, row(0, core.TopicOutcomeRemoved), row(1, core.TopicOutcomeNotAKey))
	// found no: the header and no row, and nothing is written.
	for _, op := range []testkit.TopicOp{add, remove} {
		lines := amWantTable(t, ctx, d, string(op)+" of a key that names no Topic", testkit.TopicAliasReq(op, missing, a),
			testkit.TopicAliasTableFoundNo, header)
		if len(lines) != 2 {
			t.Errorf("%s found no: %d table lines %q; want the found line and the header only", op, len(lines), lines)
		}
	}
	// Standard input and the file give the same table.
	amWantTable(t, ctx, d, "alias add from standard input", capAliasInputReq(add, keys[1], testkit.TopicInputStdin, []string{topicAddKey(t), topicAddKey(t)}),
		testkit.TopicAliasTableFoundYes, header, row(0, core.TopicOutcomeAdded), row(1, core.TopicOutcomeAdded))
	amWantTable(t, ctx, d, "alias add from a file", capAliasInputReq(add, keys[2], testkit.TopicInputFile, []string{topicAddKey(t), topicAddKey(t)}),
		testkit.TopicAliasTableFoundYes, header, row(0, core.TopicOutcomeAdded), row(1, core.TopicOutcomeAdded))

	// --json: stdout minus its newline is the MCP text, for each operation, on
	// two Topics with aliases of their own (an alias is one Topic's alone).
	for _, op := range []testkit.TopicOp{add, remove} {
		cliTopic, mcpTopic := keys[1], keys[2]
		cliItems, mcpItems := kvAliasItems(t, 2), kvAliasItems(t, 2)
		if op == remove {
			amWant(t, "set up the alias remove", d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, testkit.TopicAliasReq(add, cliTopic, cliItems...), kvBot(d)), true, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
			amWant(t, "set up the alias remove", d.TopicOn(t, ctx, testkit.StatusSurfaceCLI, testkit.TopicAliasReq(add, mcpTopic, mcpItems...), kvBot(d)), true, core.TopicOutcomeAdded, core.TopicOutcomeAdded)
		}
		cli, err := testkit.RunCLITopic(ctx, d.CLI, testkit.TopicAliasReq(op, cliTopic, cliItems...), kvBot(d))
		if err != nil {
			t.Fatalf("RunCLITopic: %v", err)
		}
		mcp, err := testkit.RunMCPTopic(ctx, d.Serve, testkit.TopicAliasReq(op, mcpTopic, mcpItems...), kvBot(d))
		if err != nil {
			t.Fatalf("RunMCPTopic: %v", err)
		}
		if err := testkit.CheckTopicEquivalence(map[string]testkit.TopicResult{"cli": cli, "mcp": mcp}); err != nil {
			t.Errorf("%s: %v", op, err)
		}
		if got, want := strings.TrimSuffix(string(cli.Output), "\n"), string(mcp.Output); got != want {
			t.Errorf("%s --json %q; want the MCP text %q", op, got, want)
		}
		var keysOf []string
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(mcp.Output, &obj); err != nil {
			t.Fatalf("%s MCP text %q: %v", op, mcp.Output, err)
		}
		for k := range obj {
			keysOf = append(keysOf, k)
		}
		slices.Sort(keysOf)
		if want := slices.Sorted(slices.Values(testkit.TopicAliasResultKeys)); !slices.Equal(keysOf, want) {
			t.Errorf("%s MCP text %q: keys %v; want exactly %v", op, mcp.Output, keysOf, want)
		}
	}
}

func TestTopicAliasKeys_TrimmedWrittenForm(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	add, remove := testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove
	key, value := topicAddKey(t), testkit.TopicAddValueFirst
	kvWantAdd(t, "create", kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, value)), true, testkit.TopicOutcomes(core.TopicOutcomeAdded, 1))
	trimmed := testkit.TopicAliasWombat

	// Added with the White_Space around it on one surface, it is stored without.
	amWant(t, "padded alias add", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, add, key, testkit.TopicAliasPadded), true, core.TopicOutcomeAdded)
	amWantGet(t, ctx, d, "the written form is the trimmed text", trimmed, key, []string{trimmed}, []string{value})
	amWantGet(t, ctx, d, "found by the padded text", testkit.TopicAliasPadded, key, []string{trimmed}, []string{value})
	kvWantUsage(t, ctx, d, 1, 1, int64(len(key)+len(trimmed)+len(value)))
	// The trimmed text is the same key: adding it is already_key.
	amWant(t, "trimmed alias add", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, add, key, trimmed), true, core.TopicOutcomeAlreadyKey)
	// Removed by the padded text on the other surface.
	amWant(t, "padded alias remove", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, remove, key, testkit.TopicAliasPadded), true, core.TopicOutcomeRemoved)
	amWantGet(t, ctx, d, "after the remove", key, key, nil, []string{value})
	// And the other way round: added on the CLI, removed by the trimmed text
	// over MCP.
	amWant(t, "padded alias add on the CLI", amAliasOn(t, ctx, d, testkit.StatusSurfaceCLI, add, key, testkit.TopicAliasPadded), true, core.TopicOutcomeAdded)
	amWant(t, "trimmed alias remove over MCP", amAliasOn(t, ctx, d, testkit.StatusSurfaceMCP, remove, key, trimmed), true, core.TopicOutcomeRemoved)
	kvWantUsage(t, ctx, d, 1, 1, int64(len(key)+len(value)))
}

// kvRunAliasRefusalRow sends op naming a valid second position's alias row over
// the CLI (when argv can carry it) and over Streamable HTTP as raw bytes,
// requires one refusal text from both and that it is want.
func kvRunAliasRefusalRow(t *testing.T, ctx context.Context, d *testkit.MatrixDeployment, op testkit.TopicOp, key, alias string, want *core.TopicError) {
	t.Helper()
	items := []string{topicAddKey(t), alias}
	results := map[string]testkit.TopicResult{}
	if !strings.ContainsRune(alias, 0) {
		r, err := testkit.RunCLITopic(ctx, d.CLI, testkit.TopicAliasReq(op, key, items...), kvBot(d))
		if err != nil {
			t.Fatalf("RunCLITopic: %v", err)
		}
		results[testkit.StatusSurfaceCLI] = r
	}
	r, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, testkit.TopicRawArgsAliasBytes(key, items), kvBot(d))
	if err != nil {
		t.Fatalf("RunMCPTopicRaw: %v", err)
	}
	results[testkit.StatusSurfaceMCP] = r
	if err := testkit.CheckTopicEquivalence(results); err != nil {
		t.Error(err)
	}
	for surface, r := range results {
		amRefusedOn(t, string(op)+" on "+surface, r, want)
	}
}

func TestTopicAliasKeys_RefusedWithTheRulesText(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	key, value := topicAddKey(t), testkit.TopicAddValueFirst
	kvAddOn(t, ctx, d, testkit.StatusSurfaceCLI, topicAddReq(key, value))
	for _, group := range [][]testkit.TopicKeyRefusal{
		testkit.TopicKeyRefusedEmpty, testkit.TopicKeyRefusedInvalidUTF8, testkit.TopicKeyRefusedControlOrFormat,
	} {
		for _, row := range group {
			want := testkit.TopicAliasRefusalOfRule(1, row.Rule)
			if want == nil {
				t.Fatalf("no alias refusal for the rule %q", row.Rule)
			}
			for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
				t.Run(string(op)+" "+row.Name, func(t *testing.T) {
					kvRunAliasRefusalRow(t, ctx, d, op, key, row.Input, want)
				})
			}
		}
	}
	// Nothing was stored by any refusal, not even the valid alias that led.
	kvWantUsage(t, ctx, d, 1, 1, int64(len(key)+len(value)))
	amWantGet(t, ctx, d, "after the refusals", key, key, nil, []string{value})
}

// kvBridgeCall calls op's tool on a bridge session with the exact argument
// bytes raw and returns the refusal it gets; an alias result is a failure.
func kvBridgeRefusal(t *testing.T, ctx context.Context, session *sdk.ClientSession, op testkit.TopicOp, raw json.RawMessage) testkit.TopicResult {
	t.Helper()
	o, err := testkit.TopicOperationFor(op)
	if err != nil {
		t.Fatalf("testkit.TopicOperationFor: %v", err)
	}
	res, err := session.CallTool(ctx, &sdk.CallToolParams{Name: o.Tool, Arguments: raw})
	if err != nil {
		t.Fatalf("bridge %s: %v", o.Tool, err)
	}
	if !res.IsError {
		t.Fatalf("bridge %s: %q; want a refusal", o.Tool, textOf(res))
	}
	return testkit.TopicResult{Surface: testkit.StatusSurfaceMCP, Op: op, IsError: true, ErrorText: textOf(res)}
}

func TestTopicAliasRaw_InvalidUTF8MatchesTheCLI(t *testing.T) {
	t.Parallel()
	ctx := topicStepCtx(t)
	d := kvStart(t, nil)
	bridge := spawnBridgeDeclaring(t, d.StateDir, d.Serve.MCPPort, declareNamedVar(testkit.RosterBotFresh.Poster))
	for _, op := range []testkit.TopicOp{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove} {
		for _, c := range testkit.TopicRawAliasCases(op) {
			t.Run(string(op)+" "+c.Name, func(t *testing.T) {
				httpRes, err := testkit.RunMCPTopicRaw(ctx, d.Serve, op, c.Args, kvBot(d))
				if err != nil {
					t.Fatalf("RunMCPTopicRaw: %v", err)
				}
				cliRes, err := testkit.RunCLITopic(ctx, d.CLI, c.CLI, kvBot(d))
				if err != nil {
					t.Fatalf("RunCLITopic: %v", err)
				}
				results := map[string]testkit.TopicResult{"cli": cliRes, "http": httpRes, "bridge": kvBridgeRefusal(t, ctx, bridge.Session, op, c.Args)}
				if err := testkit.CheckTopicEquivalence(results); err != nil {
					t.Error(err)
				}
				for label, r := range results {
					text, rejected, _, err := testkit.TopicCanonical(r)
					if err != nil || !rejected || text != c.WantText {
						t.Errorf("%s: text %q, rejected %v, err %v; want the refusal %q", label, text, rejected, err, c.WantText)
					}
					// No replacement character stands in for the bad bytes.
					if strings.ContainsRune(text+r.ErrorText, '�') {
						t.Errorf("%s: the refusal %q holds U+FFFD", label, text)
					}
				}
			})
		}
	}
	// Nothing was stored by any refusal.
	kvWantUsage(t, ctx, d, 0, 0, 0)
}

func TestTopicSearch_SemanticHybridLivenessAfterEachWrite(t *testing.T) {
	t.Parallel()
	for _, surface := range pgSurfaces {
		t.Run(surface, func(t *testing.T) {
			t.Parallel()
			d, bot := tsSemanticStart(t)
			ctx, tg := topicStepCtx(t), matrixTopicTarget(d)
			for _, step := range []struct {
				name      string
				request   testkit.TopicRequest
				remaining []string
			}{
				{"remove nearest vector", topicRemoveReq(testkit.TopicSemanticKeyA, testkit.TopicSemanticMeaning), []string{testkit.TopicSemanticNeither}},
				{"delete remaining vector Topic", topicDeleteReq(testkit.TopicSemanticKeyA), nil},
			} {
				r := d.TopicOn(t, ctx, surface, step.request, bot)
				if r.Rejected() {
					t.Fatalf("%s refused: %s", step.name, r.ErrorText)
				}
				for _, mode := range []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
					p := tsSearch(t, ctx, tg, tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), bot)
					want := kvHits(testkit.TopicSemanticKeyA, step.remaining...)
					{
						want = append(want, testkit.TopicSearchHit{DisplayKey: testkit.TopicSemanticKeyB, Value: testkit.TopicSemanticFirst}, testkit.TopicSearchHit{DisplayKey: testkit.TopicSemanticKeyB, Value: testkit.TopicSemanticSecond})
						if step.request.Op != testkit.TopicOpDelete {
							want = append(want, testkit.TopicSearchHit{DisplayKey: testkit.TopicSemanticKeyA, Value: testkit.TopicSemanticBoth})
						}
					}
					tsRequireHits(t, step.name+"/"+mode, p, false, want)
					within := tsSearch(t, ctx, tg, tsIn(tsInMode(testkit.TopicSemanticQuery, testkit.TopicModeArg(mode)), testkit.TopicSemanticKeyA), bot)
					if step.request.Op == testkit.TopicOpDelete && (within.Search.Found == nil || *within.Search.Found || len(within.Search.Results) != 0 || within.Search.NotYetSearchable == nil || *within.Search.NotYetSearchable != 0) {
						t.Fatalf("deleted Topic still visible: %+v", within.Search)
					}
				}
			}
		})
	}
}
