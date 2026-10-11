package testkit

// Self-checks of the Topic runners' MCP argument mapping and of
// CheckTopicEquivalence (topicrunner.go). The acceptance tests only ever
// see the checker pass, so this file proves it accepts exactly the
// documented per-surface conventions (the CLI's one trailing newline, the
// leading admin-secret line, a tier-1 text difference) and reports
// everything else: a differing stdout or error text, an extra stderr
// line, a one-surface rejection. The executors are exercised by the
// acceptance tests that use them.

import (
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
)

// topicRunnerBody is a stand-in success body; the checker compares bytes
// and never decodes them.
const topicRunnerBody = `{"stand":"in"}`

func topicCLIOK(stdout, stderr string) TopicResult {
	return TopicResult{Surface: StatusSurfaceCLI, Op: TopicOpUsage, Output: []byte(stdout), ErrorText: stderr}
}

func topicCLIRefused(stdout, stderr string) TopicResult {
	r := topicCLIOK(stdout, stderr)
	r.ExitCode = 1
	return r
}

func topicMCPOK(text string) TopicResult {
	return TopicResult{Surface: StatusSurfaceMCP, Op: TopicOpUsage, Output: []byte(text)}
}

func topicMCPRefused(text string) TopicResult {
	return TopicResult{Surface: StatusSurfaceMCP, Op: TopicOpUsage, IsError: true, ErrorText: text}
}

// adminSecretLines are the two fixed admin-secret messages a secrets
// reader writes, CLI-prefixed.
func adminSecretLines() map[string]string {
	loadFailure := (&config.SecretsFileError{Path: "/state/secrets", Problem: config.SecretsFileGroupOrOtherAccess}).Error()
	return map[string]string{
		"insecure": CLIRefusalPrefix + config.AdminSecretInsecureMessage,
		"rejected": CLIRefusalPrefix + loadFailure,
	}
}

func TestTopicMCPArgs_SupplyEachSetParameterOnly(t *testing.T) {
	if got, _ := topicMCPArgs(TopicRequest{Op: TopicOpUsage}); len(got) != 0 {
		t.Fatalf("empty request MCP arguments = %v; want none", got)
	}
	got, _ := topicMCPArgs(TopicRequest{Op: TopicOpUsage, Owner: TopicOwnerArg(""), Intent: TopicIntentArg("")})
	if v, ok := got[string(TopicParamOwner)]; !ok || v != "" {
		t.Errorf("an empty owner must be sent as supplied, got %v", got)
	}
	if v, ok := got[string(TopicParamIntent)]; !ok || v != "" {
		t.Errorf("an empty intent must be sent as supplied, got %v", got)
	}
}

func TestCheckTopicEquivalence_Accepts(t *testing.T) {
	refusal := core.TopicTextAdminCallerRequired
	tool, _ := TopicOperationFor(TopicOpUsage)
	cases := map[string]map[string]TopicResult{
		"identical success, CLI newline dropped": {
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(topicRunnerBody),
		},
		"identical refusal": {
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		},
		"tier-1 texts differ": {
			"cli": topicCLIRefused("", CLIRefusalPrefix+"a parse text"),
			"mcp": topicMCPRefused(tool.Tool + ": invalid arguments: a schema text"),
		},
		"one result": {"cli": topicCLIOK(topicRunnerBody+"\n", "")},
	}
	for name, line := range adminSecretLines() {
		cases["admin-secret line first on a refusal ("+name+")"] = map[string]TopicResult{
			"cli": topicCLIRefused("", line+"\n"+CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}
		cases["admin-secret line first on a success ("+name+")"] = map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", line),
			"mcp": topicMCPOK(topicRunnerBody),
		}
	}
	for name, results := range cases {
		t.Run(name, func(t *testing.T) {
			if err := CheckTopicEquivalence(results); err != nil {
				t.Fatalf("CheckTopicEquivalence rejected a conforming set: %v", err)
			}
		})
	}
}

func TestCheckTopicEquivalence_Rejects(t *testing.T) {
	refusal := core.TopicTextAdminCallerRequired
	insecure := adminSecretLines()["insecure"]
	tool, _ := TopicOperationFor(TopicOpUsage)
	cases := []struct {
		name    string
		results map[string]TopicResult
		want    string
	}{
		{"differing stdout", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(`{"stand":"out"}`),
		}, "diverges"},
		{"differing error text", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(core.TopicTextOwnerRequired),
		}, "diverges"},
		{"extra stderr line on a refusal", map[string]TopicResult{
			"cli": topicCLIRefused("", "a warning\n"+CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}, "not exactly one line"},
		{"admin-secret line after the refusal", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal+"\n"+insecure),
			"mcp": topicMCPRefused(refusal),
		}, "not exactly one line"},
		{"stderr on a CLI success", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", "a warning"),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "stderr beyond"},
		{"stdout on a CLI refusal", map[string]TopicResult{
			"cli": topicCLIRefused(topicRunnerBody+"\n", CLIRefusalPrefix+refusal),
			"mcp": topicMCPRefused(refusal),
		}, "wrote stdout"},
		{"CLI refusal without its prefix", map[string]TopicResult{
			"cli": topicCLIRefused("", refusal),
			"mcp": topicMCPRefused(refusal),
		}, "prefix"},
		{"CLI success without its newline", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody, ""),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "exactly one newline"},
		{"CLI success with two newlines", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n\n", ""),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "exactly one newline"},
		{"MCP success with a newline", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPOK(topicRunnerBody + "\n"),
		}, "trailing newline"},
		{"only the CLI rejects", map[string]TopicResult{
			"cli": topicCLIRefused("", CLIRefusalPrefix+refusal),
			"mcp": topicMCPOK(topicRunnerBody),
		}, "was rejected"},
		{"only MCP rejects", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPRefused(refusal),
		}, "was rejected"},
		{"only MCP rejects with a tier-1 text", map[string]TopicResult{
			"cli": topicCLIOK(topicRunnerBody+"\n", ""),
			"mcp": topicMCPRefused(tool.Tool + ": invalid arguments: x"),
		}, "was rejected"},
		{"no results", nil, "no results"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := CheckTopicEquivalence(c.results)
			if err == nil {
				t.Fatal("CheckTopicEquivalence accepted a non-conforming set")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("error does not mention %q: %v", c.want, err)
			}
		})
	}
}

// TestParseTopicUsageTable reads the table the CLI prints and rejects
// every other shape.
func TestParseTopicUsageTable(t *testing.T) {
	want := core.TopicUsageResult{TopicsUsed: 1, TopicsLimit: 2, ValuesUsed: 3, ValuesLimit: 4, BytesUsed: 5, BytesLimit: 6}
	good := "USAGE   USED  LIMIT\ntopics  1     2\nvalues  3     4\nbytes   5     6\n"
	got, err := ParseTopicUsageTable(good)
	if err != nil || got != want {
		t.Fatalf("ParseTopicUsageTable(good) = %+v, %v; want %+v", got, err, want)
	}
	for name, bad := range map[string]string{
		"empty":         "",
		"header only":   "USAGE USED LIMIT\n",
		"wrong header":  strings.Replace(good, "USAGE", "NAME", 1),
		"wrong row":     strings.Replace(good, "values", "keys", 1),
		"non-numeric":   strings.Replace(good, "3", "x", 1),
		"extra row":     good + "topics 1 2\n",
		"missing limit": strings.Replace(good, "  2\n", "\n", 1),
	} {
		if _, err := ParseTopicUsageTable(bad); err == nil {
			t.Errorf("%s: ParseTopicUsageTable accepted %q", name, bad)
		}
	}
}

// TestTopicCLIArgs_Add: the key and values are positionals, in order, then
// the flags; a value that begins with "-" moves the positionals after "--";
// file mode names the path and standard-input mode "-"; the MCP arguments
// carry the combined array.
func TestTopicCLIArgs_Add(t *testing.T) {
	op := TopicCommand(TopicOpAdd)
	valuesFlag := TopicFlag(TopicParamValues)
	ownerFlag := TopicFlag(TopicParamOwner)
	base := append([]string{"--state-dir", "d"}, op...)
	req := TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{"v1", "v2"}}
	cases := []struct {
		name string
		req  func(TopicRequest) TopicRequest
		json bool
		want []string
	}{
		{"positionals", func(r TopicRequest) TopicRequest { return r }, false, append(slicesClone(base), "k", "v1", "v2")},
		{"with --json and an owner", func(r TopicRequest) TopicRequest { r.Owner = TopicOwnerArg("o"); return r }, true,
			append(slicesClone(base), "k", "v1", "v2", ownerFlag, "o", TopicJSONFlag)},
		{"a dash-leading value", func(r TopicRequest) TopicRequest { r.Values = []string{"-v"}; return r }, true,
			append(slicesClone(base), TopicJSONFlag, "--", "k", "-v")},
		{"file mode", func(r TopicRequest) TopicRequest {
			r.Input = TopicInput{Mode: TopicInputFile, Items: []string{"f"}}
			return r
		}, false,
			append(slicesClone(base), "k", "v1", "v2", valuesFlag, "P")},
		{"stdin mode", func(r TopicRequest) TopicRequest { r.Input = TopicInput{Mode: TopicInputStdin}; return r }, false,
			append(slicesClone(base), "k", "v1", "v2", valuesFlag, "-")},
		{"an empty key", func(r TopicRequest) TopicRequest { r.Key, r.Values = TopicKeyArg(""), nil; return r }, false,
			append(slicesClone(base), "")},
	}
	for _, c := range cases {
		got, err := TopicCLIArgsFile("d", c.req(req), c.json, "P")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !slicesEqual(got, c.want) {
			t.Errorf("%s: argv %q; want %q", c.name, got, c.want)
		}
	}
	if _, err := TopicCLIArgsFile("d", TopicRequest{Op: TopicOpAdd, Values: []string{"v"}}, false, ""); err == nil {
		t.Errorf("values without a key must be refused")
	}
	mcp, err := topicMCPArgs(TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{"a"}, Input: TopicInput{Mode: TopicInputFile, Items: []string{"b"}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := mcp[string(TopicParamValues)].([]string); !slicesEqual(got, []string{"a", "b"}) {
		t.Errorf("MCP values = %q; want the arguments then the streamed items", got)
	}
	if _, ok := mcp[string(TopicParamOwner)]; ok {
		t.Errorf("an unset owner was sent")
	}
	if got, _ := topicMCPArgs(TopicRequest{Op: TopicOpAdd, Key: TopicKeyArg("k"), Values: []string{}}); got[string(TopicParamValues)] == nil {
		t.Errorf("an empty non-nil Values must be sent as an empty array")
	}
}

func slicesClone(s []string) []string { return append([]string(nil), s...) }

func slicesEqual(a, b []string) bool {
	return len(a) == len(b) && strings.Join(a, "\x00") == strings.Join(b, "\x00")
}

// TestTopicInputContent: items join with U+0000 and no trailing one; Raw is
// the exact content.
func TestTopicInputContent(t *testing.T) {
	got := TopicInputContent(TopicRequest{Input: TopicInput{Items: []string{"a", "b"}}})
	if string(got) != "a\x00b" {
		t.Errorf("content %q; want a, U+0000, b", got)
	}
	if got := TopicInputContent(TopicRequest{Input: TopicInput{Items: []string{"a"}, Raw: []byte("r\x00")}}); string(got) != "r\x00" {
		t.Errorf("raw content %q; want the raw bytes", got)
	}
}
