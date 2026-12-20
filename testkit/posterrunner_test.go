package testkit

// Self-checks of the poster runners' name table and equivalence checker
// (posterrunner.go). The acceptance tests only ever see the checker
// pass and the table produce working calls, so this file proves the
// table covers every request field with the spelling rules, and
// that the checker accepts exactly the documented per-surface
// conventions and reports anything beyond them. The executors are
// exercised by the acceptance tests that use them, apart from a CLI
// child killed because the caller's context or a per-call bound ended,
// which this file proves is an error and not a rejection.

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
)

// TestPosterParamSpellings_CoverEveryRequestField sets each
// PosterRequest field alone and checks it reaches each surface as
// exactly one parameter, under a name that follows the conventions
// (kebab-case flag, snake_case parameter, positional as the parameter's
// usage form, or the usage the table states: conversation's
// <conversation-ref>), and that the operations' parameter lists, taken
// together, name exactly the table's parameters.
func TestPosterParamSpellings_CoverEveryRequestField(t *testing.T) {
	const stateDir = "/state"
	base, err := posterCLIArgs(stateDir, PosterRequest{Op: PosterOpList})
	if err != nil {
		t.Fatalf("posterCLIArgs(empty list request): %v", err)
	}
	if want := []string{"--state-dir", stateDir, "poster", "list", "--json"}; !slices.Equal(base, want) {
		t.Fatalf("empty list request argv = %q; want %q", base, want)
	}
	if got := posterMCPArgs(PosterRequest{Op: PosterOpList}); len(got) != 0 {
		t.Fatalf("empty list request MCP arguments = %v; want none", got)
	}

	seenMCP := map[string]bool{}
	rt := reflect.TypeOf(PosterRequest{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		if f.Name == "Op" {
			continue
		}
		t.Run(f.Name, func(t *testing.T) {
			req := PosterRequest{Op: PosterOpList}
			setNonZero(t, reflect.ValueOf(&req).Elem().Field(i))

			mcpArgs := posterMCPArgs(req)
			if len(mcpArgs) != 1 {
				t.Fatalf("MCP arguments = %v; want exactly one", mcpArgs)
			}
			var name string
			for name = range mcpArgs {
			}
			if seenMCP[name] {
				t.Errorf("MCP parameter %q is produced by two fields", name)
			}
			seenMCP[name] = true

			argv, err := posterCLIArgs(stateDir, req)
			if err != nil {
				t.Fatalf("posterCLIArgs: %v", err)
			}
			extra := argv[len(base):]
			spelling := spellingOf(t, core.PosterParam(name))
			kebab := strings.ReplaceAll(name, "_", "-")
			if spelling.Positional {
				usage := "<" + kebab + ">"
				if u, ok := posterPositionalUsage[name]; ok {
					usage = u
				}
				if spelling.CLI != usage || len(extra) != 1 || strings.HasPrefix(extra[0], "-") {
					t.Errorf("positional %q (usage %q) reached the CLI as %q; want one bare argument shown as %q",
						name, spelling.CLI, extra, usage)
				}
				return
			}
			if spelling.CLI != "--"+kebab {
				t.Errorf("MCP parameter %q has CLI flag %q; want %q", name, spelling.CLI, "--"+kebab)
			}
			if len(extra) == 0 || !strings.HasPrefix(extra[0], spelling.CLI) {
				t.Errorf("field %s reached the CLI as %q; want flag %q", f.Name, extra, spelling.CLI)
			}
		})
	}

	// Operations share parameters (k, max_total and cursor are list's
	// and lookup's), so the union of their lists is compared; each list
	// names a parameter once.
	var opParams []string
	for _, op := range PosterOperations {
		if dup := len(op.Params) - len(slices.Compact(slices.Sorted(slices.Values(op.Params)))); dup != 0 {
			t.Errorf("operation %q names a parameter twice: %v", op.Op, op.Params)
		}
		for _, p := range op.Params {
			opParams = append(opParams, string(p))
		}
	}
	var tableParams []string
	for _, p := range PosterParamSpellings {
		tableParams = append(tableParams, string(p.MCP))
	}
	slices.Sort(opParams)
	opParams = slices.Compact(opParams)
	slices.Sort(tableParams)
	if !slices.Equal(opParams, tableParams) {
		t.Errorf("operation parameters %v differ from the spelling table %v", opParams, tableParams)
	}
	var fields []string
	for name := range seenMCP {
		fields = append(fields, name)
	}
	slices.Sort(fields)
	if !slices.Equal(fields, tableParams) {
		t.Errorf("request fields reach %v; the spelling table names %v", fields, tableParams)
	}
}

// posterPositionalUsage are the positionals whose usage form the
// spelling table states other than as the parameter name: `recall conversation
// members <conversation-ref>`.
var posterPositionalUsage = map[string]string{string(core.PosterParamConversation): "<conversation-ref>"}

// TestPosterCLIArgs_FullRequest pins the argv and arguments of a
// request that sets everything: booleans in --flag=value form (the only
// form that can say false), the positionals last in table order; and of
// a lookup whose name is empty, which is sent, not dropped.
func TestPosterCLIArgs_FullRequest(t *testing.T) {
	f, src, tr, k, mt, name := false, "home", true, 3, 7, NameLookupQueryMycc
	req := PosterRequest{Op: PosterOpGet, PosterID: "work:U0EXAMPLE01", Name: &name, Exact: &f, HumansOnly: &f, Bot: &f, Source: &src, IncludeGone: &tr, K: &k, MaxTotal: &mt, Cursor: "tok"}
	argv, err := posterCLIArgs("/state", req)
	if err != nil {
		t.Fatalf("posterCLIArgs: %v", err)
	}
	want := []string{"--state-dir", "/state", "poster", "get", "--json",
		"--exact=false", "--humans-only=false", "--bot=false", "--source", "home", "--include-gone=true", "--k", "3", "--max-total", "7", "--cursor", "tok",
		"work:U0EXAMPLE01", NameLookupQueryMycc}
	if !slices.Equal(argv, want) {
		t.Errorf("argv = %q\nwant   %q", argv, want)
	}
	wantMCP := map[string]any{"poster_id": "work:U0EXAMPLE01", "name": NameLookupQueryMycc, "exact": false, "humans_only": false, "bot": false, "source": "home", "include_gone": true, "k": 3, "max_total": 7, "cursor": "tok"}
	if got := posterMCPArgs(req); !reflect.DeepEqual(got, wantMCP) {
		t.Errorf("MCP arguments = %v; want %v", got, wantMCP)
	}

	empty := NameLookupEmptyQueryBlank
	lookup := PosterRequest{Op: PosterOpLookup, Name: &empty, Exact: &tr}
	argv, err = posterCLIArgs("/state", lookup)
	if err != nil {
		t.Fatalf("posterCLIArgs(lookup): %v", err)
	}
	if want := []string{"--state-dir", "/state", "poster", "lookup", "--json", "--exact=true", empty}; !slices.Equal(argv, want) {
		t.Errorf("empty-name lookup argv = %q\nwant   %q", argv, want)
	}
	if got, want := posterMCPArgs(lookup), map[string]any{"name": "", "exact": true}; !reflect.DeepEqual(got, want) {
		t.Errorf("empty-name lookup MCP arguments = %v; want %v", got, want)
	}

	if _, err := posterCLIArgs("/state", PosterRequest{Op: "unknown"}); err == nil {
		t.Error("posterCLIArgs accepted an unknown operation")
	}
}

// TestCheckPosterEquivalence_AcceptsOnlyTheConventions: matching pairs
// under each convention pass; each injected divergence is reported,
// naming the result.
func TestCheckPosterEquivalence_AcceptsOnlyTheConventions(t *testing.T) {
	const body = `{
  "results": [],
  "has_more": false,
  "more_beyond_budget": false
}`
	success := func() map[string]PosterResult {
		return map[string]PosterResult{
			"cli": {Surface: StatusSurfaceCLI, Op: PosterOpList, Output: []byte(body + "\n")},
			"mcp": {Surface: StatusSurfaceMCP, Op: PosterOpList, Output: []byte(body)},
		}
	}
	rejection := func(op PosterOp, cliText, mcpText string) map[string]PosterResult {
		return map[string]PosterResult{
			"cli": {Surface: StatusSurfaceCLI, Op: op, ErrText: CLIRefusalPrefix + cliText, ExitCode: 1},
			"mcp": {Surface: StatusSurfaceMCP, Op: op, ErrText: mcpText, IsError: true},
		}
	}
	// reissue is the codec's wrong-operation reason without its "cursor: "
	// word: each surface names the parameter once, the CLI as --cursor, MCP
	// as the codec's own "cursor: ".
	const reissue = "issued by a different operation; re-issue the query from page 1"

	passing := []struct {
		name    string
		results map[string]PosterResult
	}{
		{"success: CLI adds one newline", success()},
		{"bound: --k: vs k", rejection(PosterOpList, "--k: must be >= 1 (got 0)", "recall_poster_list: k must be >= 1 (got 0)")},
		{"bound: --max-total: vs max_total", rejection(PosterOpList, "--max-total: must be >= 1 (got 0)", "recall_poster_list: max_total must be >= 1 (got 0)")},
		{"bound: --include-gone is one word", rejection(PosterOpList, "--include-gone: bad", "recall_poster_list: include_gone bad")},
		{"cursor conflict names offenders", rejection(PosterOpList,
			"--cursor is exclusive with fresh-query parameters; remove: --bot, --max-total",
			"recall_poster_list: cursor is exclusive with fresh-query parameters; remove: bot, max_total")},
		{"wrong-operation cursor", rejection(PosterOpList, "--cursor: "+reissue, "recall_poster_list: cursor: "+reissue)},
		{"malformed ID: <poster-id> vs poster_id", rejection(PosterOpGet,
			`<poster-id>: malformed poster ID "x": missing ':'`, `recall_poster_get: poster_id: malformed poster ID "x": missing ':'`)},
		{"not found", rejection(PosterOpGet, "poster not found: work:U0EXAMPLE38", "recall_poster_get: poster not found: work:U0EXAMPLE38")},
		{"one result", map[string]PosterResult{"cli": success()["cli"]}},
		{"membership: malformed reference, <conversation-ref> vs conversation", rejection(PosterOpMembers,
			`<conversation-ref>: malformed conversation reference "x": missing ':'`,
			`recall_conversation_members: conversation: malformed conversation reference "x": missing ':'`)},
		{"membership: positional and bounds named as offenders", rejection(PosterOpConversations,
			"--cursor is exclusive with fresh-query parameters; remove: <poster-id>, --k, --max-total",
			"recall_poster_conversations: cursor is exclusive with fresh-query parameters; remove: poster_id, k, max_total")},
		{"membership: bound", rejection(PosterOpMembers, "--k: must be >= 1 (got 0)", "recall_conversation_members: k must be >= 1 (got 0)")},
		{"membership: caller refusal is bare on MCP", rejection(PosterOpConversations, core.RefusalCallerNotRecognized, core.RefusalCallerNotRecognized)},
		{"membership: missing declaration is bare on MCP", rejection(PosterOpMembers, core.RefusalCallerIdentityMissing, core.RefusalCallerIdentityMissing)},
		{"membership: missing visibility.yaml is bare on MCP", rejection(PosterOpMembers, core.RefusalVisibilityConfigMissing, core.RefusalVisibilityConfigMissing)},
		{"membership: disabled-mode warning before a CLI page", func() map[string]PosterResult {
			r := success()
			c, m := r["cli"], r["mcp"]
			c.Op, m.Op, c.ErrText = PosterOpConversations, PosterOpConversations, PosterDisabledModeWarning
			r["cli"], r["mcp"] = c, m
			return r
		}()},
		{"membership: disabled-mode warning before a CLI rejection", func() map[string]PosterResult {
			r := rejection(PosterOpMembers, "--cursor: "+reissue, "recall_conversation_members: cursor: "+reissue)
			c := r["cli"]
			c.ErrText = PosterDisabledModeWarning + "\n" + c.ErrText
			r["cli"] = c
			return r
		}()},
	}
	for _, tc := range passing {
		t.Run("passes/"+tc.name, func(t *testing.T) {
			if err := CheckPosterEquivalence(tc.results); err != nil {
				t.Errorf("CheckPosterEquivalence: %v", err)
			}
		})
	}

	flip := func(s string, i int) []byte {
		b := []byte(s)
		b[i] ^= 1
		return b
	}
	failing := []struct {
		name    string
		results map[string]PosterResult
		label   string
		report  string
	}{
		{"one JSON byte differs", func() map[string]PosterResult {
			r := success()
			m := r["mcp"]
			m.Output = flip(body, len(body)/2)
			r["mcp"] = m
			return r
		}(), "mcp", "first difference at byte"},
		{"CLI lacks its newline", func() map[string]PosterResult {
			r := success()
			c := r["cli"]
			c.Output = []byte(body)
			r["cli"] = c
			return r
		}(), "cli", "exactly one newline"},
		{"CLI has two newlines", func() map[string]PosterResult {
			r := success()
			c := r["cli"]
			c.Output = []byte(body + "\n\n")
			r["cli"] = c
			return r
		}(), "cli", "exactly one newline"},
		{"MCP has a newline", func() map[string]PosterResult {
			r := success()
			m := r["mcp"]
			m.Output = []byte(body + "\n")
			r["mcp"] = m
			return r
		}(), "mcp", "newline"},
		{"CLI success wrote stderr", func() map[string]PosterResult {
			r := success()
			c := r["cli"]
			c.ErrText = "warning"
			r["cli"] = c
			return r
		}(), "cli", "stderr"},
		{"one surface rejected", func() map[string]PosterResult {
			r := success()
			r["mcp"] = PosterResult{Surface: StatusSurfaceMCP, Op: PosterOpList, ErrText: "recall_poster_list: k must be >= 1 (got 0)", IsError: true}
			return r
		}(), "mcp", "was rejected"},
		{"error reason differs", rejection(PosterOpList, "--k: must be >= 1 (got 0)", "recall_poster_list: k must be >= 2 (got 0)"), "mcp", "first difference"},
		{"offender list differs", rejection(PosterOpList,
			"--cursor is exclusive with fresh-query parameters; remove: --bot, --k",
			"recall_poster_list: cursor is exclusive with fresh-query parameters; remove: bot"), "mcp", "first difference"},
		{"cursor guidance prefix differs", rejection(PosterOpList, "--cursor: "+reissue, "recall_poster_list: "+reissue), "mcp", "first difference"},
		{"CLI lacks recall: prefix", func() map[string]PosterResult {
			r := rejection(PosterOpGet, "x", "recall_poster_get: x")
			c := r["cli"]
			c.ErrText = "x"
			r["cli"] = c
			return r
		}(), "cli", "prefix"},
		{"MCP prefix names another tool", rejection(PosterOpGet, "x", "recall_poster_list: x"), "mcp", "prefix"},
		{"CLI rejection also printed stdout", func() map[string]PosterResult {
			r := rejection(PosterOpGet, "x", "recall_poster_get: x")
			c := r["cli"]
			c.Output = []byte("{}\n")
			r["cli"] = c
			return r
		}(), "cli", "stdout"},
		{"flag inside a longer word is not a name", rejection(PosterOpList, "--kx: bad", "recall_poster_list: kx: bad"), "mcp", "first difference"},
		{"JSON divergence names the field", func() map[string]PosterResult {
			page := func(name string) string {
				return `{"results": [{"poster_id": "work:U0EXAMPLE01", "current_name": "` + name + `", "is_bot": true, "gone": null}], "has_more": false, "more_beyond_budget": false}`
			}
			return map[string]PosterResult{
				"cli": {Surface: StatusSurfaceCLI, Op: PosterOpMembers, Output: []byte(page("a") + "\n")},
				"mcp": {Surface: StatusSurfaceMCP, Op: PosterOpMembers, Output: []byte(page("b"))},
			}
		}(), "mcp", `at field "results[0].current_name"`},
		{"bare caller refusal on an open record read", rejection(PosterOpList, core.RefusalCallerNotRecognized, core.RefusalCallerNotRecognized), "mcp", "prefix"},
		{"bare text that is no caller refusal", rejection(PosterOpMembers, "k: must be >= 1 (got 0)", "k: must be >= 1 (got 0)"), "mcp", "prefix"},
		{"disabled-mode warning on an open record read", func() map[string]PosterResult {
			r := success()
			c := r["cli"]
			c.ErrText = PosterDisabledModeWarning
			r["cli"] = c
			return r
		}(), "cli", "stderr"},
		{"membership CLI page with another stderr line", func() map[string]PosterResult {
			r := success()
			c, m := r["cli"], r["mcp"]
			c.Op, m.Op, c.ErrText = PosterOpConversations, PosterOpConversations, PosterDisabledModeWarning+"\nwarning"
			r["cli"], r["mcp"] = c, m
			return r
		}(), "cli", "stderr"},
	}
	for _, tc := range failing {
		t.Run("reports/"+tc.name, func(t *testing.T) {
			err := CheckPosterEquivalence(tc.results)
			if err == nil {
				t.Fatal("CheckPosterEquivalence returned nil; want a report")
			}
			if msg := err.Error(); !strings.Contains(msg, `"`+tc.label+`"`) || !strings.Contains(msg, tc.report) {
				t.Errorf("report %q does not name %q with %q", msg, tc.label, tc.report)
			}
		})
	}

	if err := CheckPosterEquivalence(nil); err == nil {
		t.Error("CheckPosterEquivalence(nil) returned nil; want an error")
	}
}

// setNonZero sets v, a PosterRequest field, to a non-zero value of its
// type.
func setNonZero(t *testing.T, v reflect.Value) {
	t.Helper()
	switch v.Kind() {
	case reflect.String:
		v.SetString("work:U0EXAMPLE01")
	case reflect.Pointer:
		p := reflect.New(v.Type().Elem())
		switch p.Elem().Kind() {
		case reflect.Bool:
			p.Elem().SetBool(true)
		case reflect.Int:
			p.Elem().SetInt(2)
		case reflect.String:
			p.Elem().SetString("home")
		default:
			t.Fatalf("unsupported pointer field type %s", v.Type())
		}
		v.Set(p)
	default:
		t.Fatalf("unsupported field type %s", v.Type())
	}
}

// spellingOf returns p's row of PosterParamSpellings.
func spellingOf(t *testing.T, p core.PosterParam) PosterParamSpelling {
	t.Helper()
	for _, s := range PosterParamSpellings {
		if s.MCP == p {
			return s
		}
	}
	t.Fatalf("no spelling for %q", p)
	return PosterParamSpelling{}
}

// sleepBinary writes a stand-in that exits successfully after d. exec
// replaces the shell, so killing the child closes its output at once.
func sleepBinary(t *testing.T, d time.Duration) string {
	t.Helper()
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatalf("look up sleep: %v", err)
	}
	path := filepath.Join(t.TempDir(), "recall-sleep")
	writeStandIn(t, path, "#!/bin/sh\nexec "+sleep+" "+strconv.FormatFloat(d.Seconds(), 'f', -1, 64)+"\n")
	return path
}

// Serial: SetSurfaceCallTimeout changes the process-wide runner bound.
func TestCLICommandOutcome_PerCallTimeout(t *testing.T) {
	t.Run("hung_child_without_caller_deadline", func(t *testing.T) {
		const bound = 100 * time.Millisecond
		const slack = time.Minute
		SetSurfaceCallTimeout(t, bound)
		h := &ServeHarness{StateDir: t.TempDir(), BinPath: sleepBinary(t, 5*time.Minute)}
		ctx := t.Context()
		if _, ok := ctx.Deadline(); ok {
			t.Fatal("caller context must have no deadline")
		}
		done := make(chan struct{})
		var err error
		start := time.Now()
		go func() {
			_, err = RunCLICommandOutcome(ctx, h, SurfaceCaller{}, "poster", "list")
			close(done)
		}()
		// t.Context is cancelled before cleanup, including when the guard fails.
		t.Cleanup(func() {
			select {
			case <-done:
			case <-time.After(slack):
				t.Error("CLI child did not exit after test cancellation")
			}
		})
		select {
		case <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("hung child: err %v; want an error wrapping context.DeadlineExceeded", err)
			}
			t.Logf("hung child returned after %s: %v", time.Since(start), err)
		case <-time.After(bound + slack):
			t.Fatalf("hung CLI call did not return within %s bound plus %s slack", bound, slack)
		}
		if err := ctx.Err(); err != nil {
			t.Fatalf("caller context ended after the hung call: %v", err)
		}

		// An expired call must not spend the next call's bound or cancel its caller.
		const successBound = time.Minute
		SetSurfaceCallTimeout(t, successBound)
		h.BinPath = filepath.Join(t.TempDir(), "recall-success")
		writeStandIn(t, h.BinPath, "#!/bin/sh\nexit 0\n")
		start = time.Now()
		for call := 1; call <= 2; call++ {
			out, err := RunCLICommandOutcome(ctx, h, SurfaceCaller{}, "poster", "list")
			if err != nil || out != (CLIOutcome{}) {
				t.Fatalf("call %d after timeout: outcome %+v, err %v; want a successful empty result", call, out, err)
			}
		}
		t.Logf("two immediate calls with the same caller context succeeded after the earlier deadline expired (elapsed %s, per-call bound %s)", time.Since(start), successBound)
	})
}

// TestCLIPosterRunners_ContextEndIsAnError proves both CLI poster
// runners report a child killed because ctx ended as an error wrapping
// ctx's error, not as a rejection (exec's exit -1 with nothing on
// stderr), while a child that exits non-zero under a live ctx is still
// a rejection result.
func TestCLIPosterRunners_ContextEndIsAnError(t *testing.T) {
	t.Parallel()
	req := PosterRequest{Op: PosterOpConversations, PosterID: "p"}
	runners := map[string]func(context.Context, *ServeHarness, PosterRequest) (PosterResult, error){
		"RunCLIPoster": RunCLIPoster,
		"RunCLIPosterCaller": func(ctx context.Context, h *ServeHarness, req PosterRequest) (PosterResult, error) {
			return RunCLIPosterCaller(ctx, h, req, SurfaceCaller{})
		},
	}
	for name, run := range runners {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			r, err := run(ctx, &ServeHarness{StateDir: t.TempDir(), BinPath: sleepBinary(t, 5*time.Minute)}, req)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("child killed at the deadline: result %+v, err %v; want an error wrapping %v", r, err, context.DeadlineExceeded)
			}

			live, cancelLive := context.WithTimeout(context.Background(), time.Minute)
			defer cancelLive()
			r, err = run(live, &ServeHarness{StateDir: t.TempDir(), BinPath: echoBinary(t, "RECALL_TESTKIT_UNSET_"+randomCallerHex(t, 4))}, req)
			if err != nil || !r.Rejected() || r.ExitCode != 3 || r.ErrText == "" {
				t.Errorf("child exiting 3 under a live ctx: exit %d, text %q, err %v; want a rejection result with exit 3 and its stderr", r.ExitCode, r.ErrText, err)
			}
		})
	}
}
