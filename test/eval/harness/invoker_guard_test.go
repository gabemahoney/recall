package harness

// Hermetic unit tests for the planner guard (see
// invoker_guard.go) and for ClaudeInvoker.Invoke's use of it.
//
// The pure half (ParsePlannerTranscript, CheckPlannerTranscript,
// PlannerDenial.String, resultErrors, plannerRunError,
// pipeDrainOverrun) is driven by canned stream-json stdout and stderr
// or by plain values. The event shapes are trimmed from a real `claude
// -p --output-format stream-json --verbose` run: only the fields the
// guard reads, with made-up session and tool-use IDs.
//
// The Invoke half runs ClaudeInvoker.Invoke against a stand-in shell
// script in place of the claude CLI (ClaudeInvoker.claudeBin), so
// nothing here dials Claude. The stand-in records its argv, prints a
// canned transcript and can leave a child holding its output pipes
// open, as a process the CLI started might.
//
// The argv BuildCommand constructs is pinned in invoker_test.go; how
// the batch seam classifies an invoker error is covered in
// batch_test.go. Neither is re-asserted here.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/testkit"
)

const (
	// guardSession is the session_id every canned event carries.
	guardSession = "guard-test-session"
	// guardBadModel is the unpinned CLI default the planner ran on in
	// the run that raised the CLI did not recognize it.
	guardBadModel = "claude-sonnet-5-5[1m]"
	// guardDeniedCmd is the shape of call the planner made in that run:
	// `recall` behind an `export`, which Bash(recall:*) does not cover.
	guardDeniedCmd = "export RECALL_EMBEDDER=fake; recall --help"
	// guardPipedCmd truncates the evidence even when the CLI permits it.
	guardPipedCmd = `recall query "release notes" | head -c 100`
	// guardDeniedReason is the CLI's permission_denied message for it.
	guardDeniedReason = "This Bash command contains multiple operations. The following part requires approval: export RECALL_EMBEDDER=fake"
	// guardStdinWarning is a non-JSON line the CLI prints on its own.
	guardStdinWarning = "Warning: no stdin data received in 3s, proceeding without it."
	// guardLoginError is the reason an error result gives in its errors
	// field, with no result text, when the CLI is not signed in.
	guardLoginError = "Invalid API key · Please run /login"
	// guardLoginSubtype is that error result's subtype.
	guardLoginSubtype = "error_during_execution"
)

// guardMarkerLine is the CLI's unrecognized-model stderr line.
var guardMarkerLine = UnrecognizedModelMarker + ` {"model":"` + guardBadModel + `","query_source":"sdk"}`

func initEvent(model string) map[string]any {
	return map[string]any{"type": "system", "subtype": "init", "session_id": guardSession, "model": model}
}

func assistantEvent(text string, blocks ...any) map[string]any {
	content := []any{map[string]any{"type": "text", "text": text}}
	content = append(content, blocks...)
	return map[string]any{"type": "assistant", "session_id": guardSession,
		"message": map[string]any{"content": content}}
}

// toolResultEvent is a user-message tool response, not the closing result.
func toolResultEvent(toolUseID string, isError bool) map[string]any {
	return map[string]any{"type": "user", "session_id": guardSession,
		"message": map[string]any{"content": []any{map[string]any{
			"type": "tool_result", "tool_use_id": toolUseID, "is_error": isError, "content": "canned tool output",
		}}}}
}

func deniedEvent(toolUseID, tool, reason string) map[string]any {
	return map[string]any{"type": "system", "subtype": "permission_denied", "session_id": guardSession,
		"tool_name": tool, "tool_use_id": toolUseID, "message": reason}
}

// resultEvent is the closing event; denials are resultDenial values. An
// empty subtype or result is left out of the event.
func resultEvent(subtype string, isError bool, result string, denials ...map[string]any) map[string]any {
	if denials == nil {
		denials = []map[string]any{}
	}
	ev := map[string]any{"type": "result", "is_error": isError, "session_id": guardSession,
		"permission_denials": denials}
	if subtype != "" {
		ev["subtype"] = subtype
	}
	if result != "" {
		ev["result"] = result
	}
	return ev
}

// errorResultEvent is an error result with no result text whose errors
// field is errs, marshaled as given (nil leaves the field out), the
// shape CLI 2.1.280 closes a failed run with.
func errorResultEvent(subtype string, errs any) map[string]any {
	ev := resultEvent(subtype, true, "")
	if errs != nil {
		ev["errors"] = errs
	}
	return ev
}

// loginErrorStream is a run that ended in an error result giving its
// reason only in the errors field.
func loginErrorStream(t *testing.T) string {
	return streamOf(t, initEvent(PlannerModel), errorResultEvent(guardLoginSubtype, []string{guardLoginError}))
}

func resultDenial(toolUseID, tool string, input map[string]any) map[string]any {
	return map[string]any{"tool_name": tool, "tool_use_id": toolUseID, "tool_input": input}
}

func bashInput(command string) map[string]any {
	return map[string]any{"command": command, "description": "canned"}
}

// streamOf renders events as stream-json stdout: one line per event, a
// map marshaled to JSON, a string written verbatim (a non-JSON line).
func streamOf(t *testing.T, events ...any) string {
	t.Helper()
	var b strings.Builder
	for _, ev := range events {
		switch ev := ev.(type) {
		case string:
			b.WriteString(ev)
		default:
			line, err := json.Marshal(ev)
			if err != nil {
				t.Fatalf("marshal canned event %v: %v", ev, err)
			}
			b.Write(line)
		}
		b.WriteByte('\n')
	}
	return b.String()
}

// healthyStream is a clean planner run on the pinned model.
func healthyStream(t *testing.T) string {
	return bashStream(t, `recall query 'release notes | head -c 100'`)
}

// bashStream reports an allowed Bash call and a successful result, so
// only inspecting the assistant tool_use input can catch a bad command.
func bashStream(t *testing.T, command string) string {
	t.Helper()
	return streamOf(t,
		initEvent(PlannerModel),
		assistantEvent("checking recall results", map[string]any{
			"type": "tool_use", "id": "toolu_bash", "name": "Bash", "input": bashInput(command),
		}),
		resultEvent("success", false, "wrote the output file"),
	)
}

// bugStream is the run: the planner ran on the unrecognized
// CLI default, its export-prefixed recall call was denied, and it still
// finished "successfully".
func bugStream(t *testing.T) string {
	return streamOf(t,
		initEvent(guardBadModel),
		deniedEvent("toolu_a", "Bash", guardDeniedReason),
		assistantEvent("exploration was blocked; guessing designations"),
		resultEvent("success", false, "wrote the output file",
			resultDenial("toolu_a", "Bash", bashInput(guardDeniedCmd))),
	)
}

// TestCheckPlannerTranscript covers the guard's verdict on parsed
// planner output: nil for a healthy run, else an ErrPlannerDegraded
// error naming the problem and the CLI session.
func TestCheckPlannerTranscript(t *testing.T) {
	cases := []struct {
		name   string
		stdout string
		stderr string
		// want lists stable substrings of the error; nil means the run
		// must pass.
		want []string
		// notWant lists substrings the error must not contain.
		notWant []string
	}{
		{
			name:   "healthy run on the pinned model passes",
			stdout: healthyStream(t),
		},
		{
			name: "non-JSON and undecodable lines are skipped",
			stdout: streamOf(t, guardStdinWarning, initEvent(PlannerModel), `{"type":"assistant",`,
				resultEvent("success", false, "done")),
			stderr: guardStdinWarning + "\n",
		},
		{
			name:   "planner ran on a model other than the pinned one",
			stdout: streamOf(t, initEvent(guardBadModel), resultEvent("success", false, "done")),
			// Quoted, as the error prints them: PlannerModel bare is a
			// substring of guardBadModel.
			want: []string{fmt.Sprintf("%q", guardBadModel), fmt.Sprintf("%q", PlannerModel)},
		},
		{
			name:   "unrecognized-model marker on stderr",
			stdout: healthyStream(t),
			stderr: guardStdinWarning + "\n" + guardMarkerLine + "\n",
			want:   []string{guardMarkerLine},
		},
		{
			name:   "unrecognized-model marker on a non-JSON stdout line",
			stdout: streamOf(t, guardMarkerLine, initEvent(PlannerModel), resultEvent("success", false, "done")),
			want:   []string{guardMarkerLine},
		},
		{
			name:   "no init event leaves the model unverified",
			stdout: streamOf(t, resultEvent("success", false, "done")),
			want:   []string{"init event"},
		},
		{
			name:   "no result event means the run was cut short",
			stdout: streamOf(t, initEvent(PlannerModel), assistantEvent("working")),
			want:   []string{"result event"},
		},
		{
			name:   "result event is an error",
			stdout: streamOf(t, initEvent(PlannerModel), resultEvent("error_max_turns", true, "turn limit reached")),
			want:   []string{"error_max_turns", "turn limit reached"},
		},
		{
			name:    "error result giving its reason only in errors is reported with it",
			stdout:  loginErrorStream(t),
			want:    []string{guardLoginSubtype, guardLoginError},
			notWant: []string{"no result event"},
		},
		{
			name: "errors of an unexpected shape still decode the result event and are quoted as JSON",
			stdout: streamOf(t, initEvent(PlannerModel),
				errorResultEvent(guardLoginSubtype, map[string]any{"code": 7})),
			want:    []string{`{"code":7}`},
			notWant: []string{"no result event"},
		},
		{
			name:    "error result with no subtype, errors or result says it gives no reason",
			stdout:  streamOf(t, initEvent(PlannerModel), errorResultEvent("", nil)),
			want:    []string{"gives no reason"},
			notWant: []string{"no result event"},
		},
		{
			name: "unrecovered denial fails the run",
			stdout: streamOf(t, initEvent(PlannerModel), deniedEvent("toolu_a", "Bash", guardDeniedReason),
				resultEvent("success", false, "done")),
			want: []string{"Bash", guardDeniedReason},
		},
		{
			name:   "run reports every problem",
			stdout: bugStream(t),
			stderr: guardMarkerLine + "\n",
			want:   []string{guardBadModel, guardMarkerLine, guardDeniedCmd, guardDeniedReason},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckPlannerTranscript(ParsePlannerTranscript([]byte(tc.stdout), []byte(tc.stderr)), PlannerModel)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("CheckPlannerTranscript = %v, want nil for a healthy run", err)
				}
				return
			}
			if !errors.Is(err, ErrPlannerDegraded) {
				t.Fatalf("CheckPlannerTranscript = %v, want an error wrapping ErrPlannerDegraded", err)
			}
			for _, sub := range append(tc.want, guardSession) {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error does not mention %q:\n%v", sub, err)
				}
			}
			for _, sub := range tc.notWant {
				if strings.Contains(err.Error(), sub) {
					t.Errorf("error mentions %q, want it not to:\n%v", sub, err)
				}
			}
		})
	}
}

// Recovery needs a later successful plain query with the same mapped parameters,
// ignoring JSON output and K. A successful closing result alone is insufficient.
func TestCheckPlannerTranscript_QueryRecovery(t *testing.T) {
	const plain = `recall query "lardo" --mode lexical --k 10`
	const piped = plain + ` --json | head -c 3000`
	const filtered = `recall query "movie recommendation" --author guard-author --mode hybrid --k 10 --json | head -c 3000`
	const independent = `recall query "unretried-query" --mode lexical --k 10`
	call := func(id, command string) any {
		return assistantEvent("checking recall results", map[string]any{
			"type": "tool_use", "id": id, "name": "Bash", "input": bashInput(command),
		})
	}
	bad := call("toolu_bad", piped)
	denial := deniedEvent("toolu_bad", "Bash", "Permission to use Bash with command head -c 3000 has been denied.")
	closing := resultEvent("success", false, "wrote the output file",
		resultDenial("toolu_bad", "Bash", bashInput(piped)))
	retry := call("toolu_retry", plain)
	success := toolResultEvent("toolu_retry", false)
	cleanClosing := resultEvent("success", false, "wrote the output file")
	cases := []struct {
		name   string
		events []any
		// want is a stable diagnostic substring; empty means the run passes.
		want      string
		wantSlips int
	}{
		{
			name:      "reproduced pipeline recovers after dropping JSON",
			events:    []any{bad, denial, retry, success, closing},
			wantSlips: 1,
		},
		{
			name:      "reproduced filtered pipeline recovers with smaller K",
			wantSlips: 1,
			events: []any{call("toolu_bad", filtered), denial,
				call("toolu_retry", `recall query "movie recommendation" --author guard-author --mode hybrid --k 5`), success,
				resultEvent("success", false, "done", resultDenial("toolu_bad", "Bash", bashInput(filtered)))},
		},
		{
			name:      "later retry recovers with intervening calls",
			wantSlips: 1,
			events: []any{bad, denial, call("toolu_other", `recall query unrelated --mode lexical`),
				toolResultEvent("toolu_other", false), retry, success, closing},
		},
		{
			name:      "denied plain query recovers with identical retry",
			wantSlips: 1,
			events: []any{call("toolu_bad", plain), deniedEvent("toolu_bad", "Bash", "query denied"), retry, success,
				resultEvent("success", false, "done", resultDenial("toolu_bad", "Bash", bashInput(plain)))},
		},
		{
			name:      "shape violation without permission denial recovers",
			events:    []any{bad, retry, success, cleanClosing},
			wantSlips: 1,
		},
		{
			name:      "closing result only denial recovers",
			events:    []any{bad, retry, success, closing},
			wantSlips: 1,
		},
		{
			name: "two distinct bad calls each count once",
			events: []any{bad, denial, retry, success,
				call("toolu_bad2", filtered), deniedEvent("toolu_bad2", "Bash", "head denied"),
				call("toolu_retry2", `recall query "movie recommendation" --author guard-author --mode hybrid --k 5`),
				toolResultEvent("toolu_retry2", false),
				resultEvent("success", false, "done",
					resultDenial("toolu_bad", "Bash", bashInput(piped)),
					resultDenial("toolu_bad2", "Bash", bashInput(filtered)))},
			wantSlips: 2,
		},
		{
			name: "no retry stays fatal alongside recovered query",
			events: []any{bad, denial, retry, success,
				call("toolu_unretried", independent), deniedEvent("toolu_unretried", "Bash", "query denied"),
				resultEvent("success", false, "done",
					resultDenial("toolu_bad", "Bash", bashInput(piped)),
					resultDenial("toolu_unretried", "Bash", bashInput(independent)))},
			want: "unretried-query",
		},
		{
			name:   "changed query text cannot recover",
			events: []any{bad, denial, call("toolu_retry", `recall query "other food" --mode lexical --k 10`), success, closing},
			want:   "Bash",
		},
		{
			name:   "changed mode cannot recover",
			events: []any{bad, denial, call("toolu_retry", `recall query "lardo" --mode hybrid --k 10`), success, closing},
			want:   "Bash",
		},
		{
			name: "changed author filter cannot recover",
			events: []any{call("toolu_bad", filtered), denial,
				call("toolu_retry", `recall query "movie recommendation" --author other-author --mode hybrid --k 5`), success,
				resultEvent("success", false, "done", resultDenial("toolu_bad", "Bash", bashInput(filtered)))},
			want: "Bash",
		},
		{
			name:   "retry tool error cannot recover",
			events: []any{bad, denial, retry, toolResultEvent("toolu_retry", true), closing},
			want:   "Bash",
		},
		{
			name:   "retry with missing tool result cannot recover",
			events: []any{bad, denial, retry, closing},
			want:   "Bash",
		},
		{
			name:   "result for another call cannot recover",
			events: []any{bad, denial, retry, toolResultEvent("toolu_other", false), closing},
			want:   "Bash",
		},
		{
			name:   "earlier successful query cannot recover later slip",
			events: []any{retry, success, bad, denial, closing},
			want:   "Bash",
		},
		{
			name: "file denial stays fatal alongside recovered query",
			events: []any{bad, denial, retry, success,
				assistantEvent("reading", map[string]any{"type": "tool_use", "id": "toolu_read", "name": "Read",
					"input": map[string]any{"file_path": "/outside/notes.txt"}}),
				deniedEvent("toolu_read", "Read", "outside the allowed directories"),
				resultEvent("success", false, "done",
					resultDenial("toolu_bad", "Bash", bashInput(piped)),
					resultDenial("toolu_read", "Read", map[string]any{"file_path": "/outside/notes.txt"}))},
			want: "Read",
		},
	}
	for _, suffix := range []string{" | head -n 5", " | grep lardo", " | head -c 3000 | head -c 100", " > results.json", " && recall --help"} {
		command := independent + " --json" + suffix
		cases = append(cases, struct {
			name      string
			events    []any
			want      string
			wantSlips int
		}{
			name: "unsafe shape cannot recover:" + suffix,
			// Only the independent call's shape can fail this run: the first
			// query recovers, and the unsafe call has no permission denial.
			events: []any{bad, denial, retry, success, call("toolu_unsafe", command),
				call("toolu_unsafe_retry", independent), toolResultEvent("toolu_unsafe_retry", false), closing},
			want: "unretried-query",
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout := streamOf(t, append([]any{initEvent(PlannerModel)}, tc.events...)...)
			tr := ParsePlannerTranscript([]byte(stdout), nil)
			err := CheckPlannerTranscript(tr, PlannerModel)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("CheckPlannerTranscript = %v, want nil after successful plain retry", err)
				}
				if got := len(tr.ProtocolSlips); got != tc.wantSlips {
					t.Errorf("protocol slips = %d, want %d (one per original bad call)", got, tc.wantSlips)
				}
				return
			}
			if !errors.Is(err, ErrPlannerDegraded) {
				t.Fatalf("CheckPlannerTranscript = %v, want ErrPlannerDegraded", err)
			}
			for _, sub := range []string{tc.want, guardSession} {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error does not mention %q:\n%v", sub, err)
				}
			}
		})
	}
}

// TestCheckPlannerTranscript_BashCommands exercises the stream boundary:
// shell composition degrades a run even without a permission denial.
func TestCheckPlannerTranscript_BashCommands(t *testing.T) {
	cases := []struct {
		name     string
		command  string
		degraded bool
	}{
		{name: "bare recall", command: `recall --help`},
		{name: "recall without arguments", command: `recall`},
		{name: "horizontal whitespace", command: " \trecall\t--help \t"},
		{name: "single quoted shell characters are literal", command: "recall query 'pipes | and ; redirects > $(date) `date`'"},
		{name: "double quoted and escaped arguments", command: `recall query "release \"notes\" | a; b > c" --k 5`},
		{name: "quoted newlines are literal", command: "recall query 'release\nnotes' --scope \"team\nnotes\""},
		{name: "escaped newline continues command", command: "recall \\\nquery notes"},
		{name: "escaped newline inside double quotes", command: "recall query \"release\\\nnotes\""},
		{name: "escaped shell operators are literal", command: `recall query notes\|head\;more\>out\$value`},
		{name: "quoted hashes are literal", command: `recall query '# notes' --scope "# team"`},
		{name: "escaped hash is literal", command: `recall query \#notes`},
		{name: "embedded hash is literal", command: `recall query release#notes`},
		{name: "empty command", command: "", degraded: true},
		{name: "whitespace only", command: " \t", degraded: true},
		{name: "quoted executable is not bare", command: `'recall' --help`, degraded: true},
		{name: "recall prefix is not recall", command: `recall-other --help`, degraded: true},
		{name: "unterminated quote", command: `recall query 'notes`, degraded: true},
		{name: "dangling escape", command: "recall query notes\\", degraded: true},
		{name: "NUL inside quoted argument", command: "recall query 'release\x00notes'", degraded: true},
		{name: "pipeline truncates successful output", command: guardPipedCmd, degraded: true},
		{name: "conditional command", command: `recall query notes && recall --help`, degraded: true},
		{name: "semicolon command", command: `recall query notes; recall --help`, degraded: true},
		{name: "newline command", command: "recall query notes\nrecall --help", degraded: true},
		{name: "comment backslash does not continue command", command: "recall --help # comment \\\nhead -c 100", degraded: true},
		{name: "comment quote does not hide pipeline", command: "recall --help # '\nrecall --help | head -c 100 # '", degraded: true},
		{name: "leading newline", command: "\nrecall --help", degraded: true},
		{name: "trailing newline", command: "recall --help\n", degraded: true},
		{name: "unquoted carriage return", command: "recall query notes\rrecall --help", degraded: true},
		{name: "escaped backslash leaves newline unquoted", command: "recall query notes\\\\\nrecall --help", degraded: true},
		{name: "output redirection", command: `recall query notes > results.json`, degraded: true},
		{name: "substitution inside double quotes", command: `recall query "$(printf notes)"`, degraded: true},
		{name: "backtick substitution", command: "recall query `printf notes`", degraded: true},
		{name: "environment prefix", command: `RECALL_EMBEDDER=fake recall query notes`, degraded: true},
		{name: "absolute executable bypasses wrapper", command: `/usr/bin/recall query notes`, degraded: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr := ParsePlannerTranscript([]byte(bashStream(t, tc.command)), nil)
			err := CheckPlannerTranscript(tr, PlannerModel)
			if !tc.degraded {
				if err != nil {
					t.Fatalf("CheckPlannerTranscript = %v, want nil for %q", err, tc.command)
				}
				return
			}
			if !errors.Is(err, ErrPlannerDegraded) {
				t.Fatalf("CheckPlannerTranscript = %v, want ErrPlannerDegraded for %q despite success and no denial", err, tc.command)
			}
			for _, sub := range []string{"Bash", guardSession} {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error does not mention %q:\n%v", sub, err)
				}
			}
		})
	}
}

func TestCheckPlannerTranscript_MalformedBashInput(t *testing.T) {
	for _, raw := range []string{
		`{"type":"tool_use","name":"Bash"}`,
		`{"type":"tool_use","name":"Bash","input":null}`,
		`{"type":"tool_use","name":"Bash","input":"recall --help"}`,
		`{"type":"tool_use","name":"Bash","input":{}}`,
		`{"type":"tool_use","name":"Bash","input":{"command":null}}`,
		`{"type":"tool_use","name":"Bash","input":{"command":42}}`,
	} {
		t.Run(raw, func(t *testing.T) {
			stdout := streamOf(t, initEvent(PlannerModel), assistantEvent("checking", json.RawMessage(raw)),
				resultEvent("success", false, "done"))
			tr := ParsePlannerTranscript([]byte(stdout), nil)
			if len(tr.BashProblems) != 1 {
				t.Fatalf("BashProblems = %v, want one malformed-input problem", tr.BashProblems)
			}
			if err := CheckPlannerTranscript(tr, PlannerModel); !errors.Is(err, ErrPlannerDegraded) {
				t.Fatalf("CheckPlannerTranscript = %v, want ErrPlannerDegraded", err)
			}
		})
	}
}

// Unrelated content must neither hide a bad Bash call nor fail a clean one.
func TestCheckPlannerTranscript_MixedContent(t *testing.T) {
	for _, command := range []string{`recall --help`, guardPipedCmd} {
		t.Run(command, func(t *testing.T) {
			stdout := streamOf(t, initEvent(PlannerModel), assistantEvent("checking",
				42,
				map[string]any{"type": "tool_use", "name": "Read", "input": 42},
				map[string]any{"type": "tool_use", "name": "Bash", "input": bashInput("recall --help")},
				map[string]any{"type": "tool_use", "name": "Bash", "input": bashInput(command)},
				map[string]any{"type": "text", "name": "Bash", "input": 42},
				map[string]any{"type": "tool_use", "name": "Bash", "input": bashInput("recall --help")}),
				resultEvent("success", false, "done"))
			tr := ParsePlannerTranscript([]byte(stdout), nil)
			wantProblems := 0
			if command == guardPipedCmd {
				wantProblems = 1
			}
			if len(tr.BashProblems) != wantProblems {
				t.Fatalf("BashProblems = %v, want %d problems", tr.BashProblems, wantProblems)
			}
			err := CheckPlannerTranscript(tr, PlannerModel)
			if (wantProblems == 0 && err != nil) || (wantProblems > 0 && !errors.Is(err, ErrPlannerDegraded)) {
				t.Fatalf("CheckPlannerTranscript = %v, want degraded=%v", err, wantProblems > 0)
			}
		})
	}
}

// TestResultErrors pins how the result event's errors field is rendered
// for an error message: a list of strings Go-quoted, any other shape as
// compact JSON (a bare string keeps its quotes), and nothing when the
// field is absent, null or empty in any shape.
func TestResultErrors(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "absent", raw: "", want: ""},
		{name: "null", raw: `null`, want: ""},
		{name: "empty list", raw: `[]`, want: ""},
		{name: "empty list with spaces", raw: `[ ]`, want: ""},
		{name: "empty object", raw: `{}`, want: ""},
		{name: "empty object with spaces", raw: `{ }`, want: ""},
		{name: "empty string", raw: `""`, want: ""},
		{name: "list of strings is Go-quoted", raw: `["a", "b"]`, want: `["a" "b"]`},
		{name: "bare string keeps its quotes", raw: `"boom"`, want: `"boom"`},
		{name: "list of numbers is compact JSON", raw: `[1, 2]`, want: `[1,2]`},
		{name: "object is compact JSON", raw: `{ "code": 7 }`, want: `{"code":7}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var raw json.RawMessage
			if tc.raw != "" {
				raw = json.RawMessage(tc.raw)
			}
			if got := resultErrors(raw); got != tc.want {
				t.Fatalf("resultErrors(%s) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

// TestPlannerRunError covers how a failed planner process's error is
// annotated with what its output says. Every row keeps the
// *exec.ExitError reachable and never reads as a guard verdict: a
// failed process is a CLI failure.
func TestPlannerRunError(t *testing.T) {
	runErr := exec.Command("/bin/sh", "-c", "exit 1").Run()
	var exitErr *exec.ExitError
	if !errors.As(runErr, &exitErr) {
		t.Fatalf("exit 1 run returned %v, want an *exec.ExitError", runErr)
	}
	cases := []struct {
		name   string
		stdout string
		stderr string
		// want lists substrings of the error; nil means runErr must come
		// back unchanged.
		want []string
	}{
		{
			name: "no event and no marker returns the error unchanged",
		},
		{
			name:   "a session without a result event says so",
			stdout: streamOf(t, initEvent(PlannerModel), assistantEvent("working")),
			want:   []string{guardSession, "no result event"},
		},
		{
			name:   "an error result is quoted with its subtype and errors",
			stdout: loginErrorStream(t),
			want:   []string{guardSession, guardLoginSubtype, guardLoginError},
		},
		{
			name:   "a result event with nothing to quote adds only the session",
			stdout: streamOf(t, initEvent(PlannerModel), errorResultEvent("", nil)),
			want:   []string{guardSession},
		},
		{
			name:   "an unrecognized-model marker is reported",
			stderr: guardMarkerLine + "\n",
			want:   []string{guardMarkerLine, "no result event"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := plannerRunError(runErr, ParsePlannerTranscript([]byte(tc.stdout), []byte(tc.stderr)))
			var gotExit *exec.ExitError
			if !errors.As(err, &gotExit) || gotExit.ExitCode() != 1 {
				t.Fatalf("plannerRunError = %v, want an error wrapping the *exec.ExitError with code 1", err)
			}
			if errors.Is(err, ErrPlannerDegraded) {
				t.Fatalf("plannerRunError = %v, want a CLI failure, not ErrPlannerDegraded", err)
			}
			if tc.want == nil {
				if err != runErr {
					t.Fatalf("plannerRunError = %v, want runErr %v unchanged", err, runErr)
				}
				return
			}
			for _, sub := range append(tc.want, runErr.Error()) {
				if !strings.Contains(err.Error(), sub) {
					t.Errorf("error does not mention %q:\n%v", sub, err)
				}
			}
		})
	}
}

// TestPipeDrainOverrun pins which run errors count as a clean exit: only
// exec.ErrWaitDelay, wrapped or not, after the CLI exited 0.
func TestPipeDrainOverrun(t *testing.T) {
	exitErr := exec.Command("/bin/sh", "-c", "exit 1").Run()
	cases := []struct {
		name     string
		runErr   error
		exitedOK bool
		want     bool
	}{
		{name: "drain overrun after exit 0", runErr: exec.ErrWaitDelay, exitedOK: true, want: true},
		{name: "wrapped drain overrun after exit 0", runErr: fmt.Errorf("wait: %w", exec.ErrWaitDelay), exitedOK: true, want: true},
		{name: "drain overrun without exit 0", runErr: exec.ErrWaitDelay, exitedOK: false, want: false},
		{name: "nonzero exit", runErr: exitErr, exitedOK: false, want: false},
		{name: "clean run is no overrun", runErr: nil, exitedOK: true, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pipeDrainOverrun(tc.runErr, tc.exitedOK); got != tc.want {
				t.Fatalf("pipeDrainOverrun(%v, %v) = %v, want %v", tc.runErr, tc.exitedOK, got, tc.want)
			}
		})
	}
}

// TestParsePlannerTranscript_Denials pins how denied calls are
// collected: in stream order, one PlannerDenial per tool_use_id with
// the in-stream reason and the result event's input merged, a Bash
// input rendered as its command and any other input as compact JSON.
func TestParsePlannerTranscript_Denials(t *testing.T) {
	readInput := map[string]any{"file_path": "/outside/notes.txt"}
	cases := []struct {
		name   string
		events []any
		want   []PlannerDenial
	}{
		{
			name:   "in-stream only keeps the reason",
			events: []any{deniedEvent("toolu_a", "Bash", guardDeniedReason), resultEvent("success", false, "done")},
			want:   []PlannerDenial{{ToolName: "Bash", ToolUseID: "toolu_a", Reason: guardDeniedReason}},
		},
		{
			name: "result only keeps the command",
			events: []any{resultEvent("success", false, "done",
				resultDenial("toolu_a", "Bash", bashInput(guardDeniedCmd)))},
			want: []PlannerDenial{{ToolName: "Bash", ToolUseID: "toolu_a", Input: guardDeniedCmd}},
		},
		{
			name: "both merge into one denial",
			events: []any{deniedEvent("toolu_a", "Bash", guardDeniedReason), resultEvent("success", false, "done",
				resultDenial("toolu_a", "Bash", bashInput(guardDeniedCmd)))},
			want: []PlannerDenial{{ToolName: "Bash", ToolUseID: "toolu_a", Input: guardDeniedCmd, Reason: guardDeniedReason}},
		},
		{
			name: "distinct calls stay apart and a non-Bash input is compact JSON",
			events: []any{
				deniedEvent("toolu_a", "Bash", guardDeniedReason),
				deniedEvent("toolu_b", "Read", "outside the allowed directories"),
				resultEvent("success", false, "done",
					resultDenial("toolu_a", "Bash", bashInput(guardDeniedCmd)),
					resultDenial("toolu_b", "Read", readInput)),
			},
			want: []PlannerDenial{
				{ToolName: "Bash", ToolUseID: "toolu_a", Input: guardDeniedCmd, Reason: guardDeniedReason},
				{ToolName: "Read", ToolUseID: "toolu_b", Input: `{"file_path":"/outside/notes.txt"}`, Reason: "outside the allowed directories"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdout := streamOf(t, append([]any{initEvent(PlannerModel)}, tc.events...)...)
			got := ParsePlannerTranscript([]byte(stdout), nil).Denials
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Denials =\n %#v\nwant\n %#v", got, tc.want)
			}
		})
	}
}

// TestPlannerDenial_String covers how a denial is quoted in the guard's
// error: a long input is cut at plannerDenialInputMax runes (not bytes,
// so a multibyte command is never split mid-character), and an empty
// input is left out rather than quoted as "".
func TestPlannerDenial_String(t *testing.T) {
	const r = "日" // three bytes in UTF-8
	atMax := strings.Repeat(r, plannerDenialInputMax)
	cases := []struct {
		name    string
		d       PlannerDenial
		want    []string
		notWant []string
	}{
		{
			name:    "input over the cap is truncated by rune",
			d:       PlannerDenial{ToolName: "Bash", Input: atMax + strings.Repeat(r, 50), Reason: guardDeniedReason},
			want:    []string{"Bash", `"` + atMax + `..."`, guardDeniedReason},
			notWant: []string{atMax + r},
		},
		{
			name:    "input at the cap is kept whole",
			d:       PlannerDenial{ToolName: "Bash", Input: atMax},
			want:    []string{`"` + atMax + `"`},
			notWant: []string{"..."},
		},
		{
			name:    "empty input is omitted",
			d:       PlannerDenial{ToolName: "Bash", Reason: guardDeniedReason},
			want:    []string{"Bash", guardDeniedReason},
			notWant: []string{`""`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.d.String()
			for _, sub := range tc.want {
				if !strings.Contains(got, sub) {
					t.Errorf("String() = %q, want it to contain %q", got, sub)
				}
			}
			for _, sub := range tc.notWant {
				if strings.Contains(got, sub) {
					t.Errorf("String() = %q, want it not to contain %q", got, sub)
				}
			}
		})
	}
}

const (
	// guardPipeDrain stands in for plannerPipeDrain (30s) in the Invoke
	// tests, so a drain overrun costs half a second.
	guardPipeDrain = 500 * time.Millisecond
	// guardLeftoverLife is how long leftoverChild's child would hold the
	// stand-in's pipes if nothing killed it.
	guardLeftoverLife = 60 * time.Second
	// guardInvokeDeadline bounds each Invoke call. It is well under
	// guardLeftoverLife, so an Invoke that returns by it did not wait for
	// a leftover child to close the pipes.
	guardInvokeDeadline = 30 * time.Second
)

// leftoverChild returns a stand-in script line that starts a child
// holding the stand-in's stdout and stderr open after the stand-in
// exits, as a process the CLI started might. A cleanup kills the child
// by the PID it recorded; it would exit on its own after
// guardLeftoverLife.
func leftoverChild(t *testing.T) string {
	t.Helper()
	pidFile := filepath.Join(t.TempDir(), "leftover.pid")
	t.Cleanup(func() {
		raw, err := os.ReadFile(pidFile)
		if err != nil {
			return // the stand-in never started the child
		}
		if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return fmt.Sprintf("sleep %d & echo $! > '%s'", int(guardLeftoverLife/time.Second), pidFile)
}

// stubClaude writes an executable stand-in for the claude CLI into a
// fresh temp dir. It records its argv one per line in the returned
// argvFile, prints stdout and stderr verbatim, runs the script line
// extra when it is not empty, and exits with code. The script is
// written with testkit.WriteExecutable, so running it at once never
// fails with ETXTBSY.
func stubClaude(t *testing.T, stdout, stderr string, code int, extra string) (bin, argvFile string) {
	t.Helper()
	dir := t.TempDir()
	outFile, errFile := filepath.Join(dir, "stdout"), filepath.Join(dir, "stderr")
	argvFile = filepath.Join(dir, "argv")
	for path, content := range map[string]string{outFile: stdout, errFile: stderr} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatalf("write canned %s: %v", filepath.Base(path), err)
		}
	}
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > '%s'\ncat '%s'\ncat '%s' >&2\n%s\nexit %d\n",
		argvFile, outFile, errFile, extra, code)
	bin = filepath.Join(dir, "claude")
	if err := testkit.WriteExecutable(bin, []byte(script), 0o700); err != nil {
		t.Fatalf("write stand-in claude: %v", err)
	}
	return bin, argvFile
}

// TestInvoke_PlannerGuard runs Invoke against a stand-in CLI. The
// row is the regression: before the guard, Invoke returned
// nil for any exit-0 run, so a planner on an unrecognized model whose
// exploration was denied still produced a gradeable batch. Every row
// also checks the stand-in received exactly BuildCommand's argv, so the
// --model pin reaches the CLI, and that Invoke returned by
// guardInvokeDeadline, so a leftover child never held it up.
func TestInvoke_PlannerGuard(t *testing.T) {
	cases := []struct {
		name   string
		stdout func(*testing.T) string
		stderr string
		code   int
		// leftover leaves a child holding the stand-in's pipes open after
		// it exits (leftoverChild).
		leftover  bool
		check     func(t *testing.T, err error)
		wantSlips int
	}{
		{
			name:      "denied pipeline with successful plain retry passes",
			wantSlips: 1,
			stdout: func(t *testing.T) string {
				const command = `recall query "lardo" --mode lexical --k 10 --json | head -c 3000`
				return streamOf(t, initEvent(PlannerModel),
					assistantEvent("exploring", map[string]any{
						"type": "tool_use", "id": "toolu_bad", "name": "Bash", "input": bashInput(command),
					}),
					deniedEvent("toolu_bad", "Bash", "head -c 3000 denied"),
					assistantEvent("retrying plainly", map[string]any{
						"type": "tool_use", "id": "toolu_retry", "name": "Bash",
						"input": bashInput(`recall query "lardo" --mode lexical --k 10`),
					}),
					toolResultEvent("toolu_retry", false),
					resultEvent("success", false, "wrote the output file", resultDenial("toolu_bad", "Bash", bashInput(command))))
			},
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Invoke = %v, want nil after successful plain retry", err)
				}
			},
		},
		{
			name: "piped recall fails despite success and no permission denial",
			stdout: func(t *testing.T) string {
				return bashStream(t, guardPipedCmd)
			},
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrPlannerDegraded) {
					t.Fatalf("Invoke = %v, want an error wrapping ErrPlannerDegraded", err)
				}
				for _, sub := range []string{"Bash", "head -c 100", guardSession} {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error does not mention %q:\n%v", sub, err)
					}
				}
			},
		},
		{
			name:   "unrecognized default model and denied exploration fail the run despite exit 0",
			stdout: bugStream,
			stderr: guardStdinWarning + "\n" + guardMarkerLine + "\n",
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrPlannerDegraded) {
					t.Fatalf("Invoke = %v, want an error wrapping ErrPlannerDegraded", err)
				}
				for _, sub := range []string{guardBadModel, guardDeniedCmd} {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error does not mention %q:\n%v", sub, err)
					}
				}
			},
		},
		{
			name:   "healthy run on the pinned model succeeds",
			stdout: healthyStream,
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Invoke = %v, want nil for a healthy run", err)
				}
			},
		},
		{
			// The stream alone would fail the guard, so an exit error
			// that came back as ErrPlannerDegraded would show here.
			name:   "nonzero exit is a CLI failure, not a guard verdict",
			stdout: bugStream,
			code:   3,
			check: func(t *testing.T, err error) {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 3 {
					t.Fatalf("Invoke = %v, want an *exec.ExitError with code 3", err)
				}
				if errors.Is(err, ErrPlannerDegraded) {
					t.Fatalf("Invoke = %v, want the exit error alone, not ErrPlannerDegraded", err)
				}
			},
		},
		{
			name:   "nonzero exit carries the reason the CLI's error result gives",
			stdout: loginErrorStream,
			code:   1,
			check: func(t *testing.T, err error) {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
					t.Fatalf("Invoke = %v, want an *exec.ExitError with code 1", err)
				}
				if errors.Is(err, ErrPlannerDegraded) {
					t.Fatalf("Invoke = %v, want a CLI failure, not ErrPlannerDegraded", err)
				}
				if !strings.Contains(err.Error(), guardLoginError) {
					t.Fatalf("error does not mention the CLI's reason %q:\n%v", guardLoginError, err)
				}
			},
		},
		{
			name:     "a child left holding the pipes after a healthy exit 0 does not fail the run",
			stdout:   healthyStream,
			leftover: true,
			check: func(t *testing.T, err error) {
				if err != nil {
					t.Fatalf("Invoke = %v, want nil: the CLI exited 0 and its run was healthy", err)
				}
			},
		},
		{
			name:     "a child left holding the pipes does not hide a degraded run",
			stdout:   bugStream,
			leftover: true,
			check: func(t *testing.T, err error) {
				if !errors.Is(err, ErrPlannerDegraded) {
					t.Fatalf("Invoke = %v, want an error wrapping ErrPlannerDegraded", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var extra string
			if tc.leftover {
				extra = leftoverChild(t)
			}
			bin, argvFile := stubClaude(t, tc.stdout(t), tc.stderr, tc.code, extra)
			inv := newTestInvoker(t, "/usr/bin:/bin")
			inv.claudeBin = bin
			inv.pipeDrain = guardPipeDrain
			dir := t.TempDir()
			in, out := filepath.Join(dir, "in.json"), filepath.Join(dir, "out.json")

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			type invokeResult struct {
				report PlannerRunReport
				err    error
			}
			done := make(chan invokeResult, 1)
			go func() {
				report, err := inv.Invoke(ctx, in, out)
				done <- invokeResult{report, err}
			}()
			select {
			case result := <-done:
				tc.check(t, result.err)
				if result.report.ProtocolSlips != tc.wantSlips {
					t.Errorf("Invoke protocol slips = %d, want %d", result.report.ProtocolSlips, tc.wantSlips)
				}
			case <-time.After(guardInvokeDeadline):
				t.Fatalf("Invoke has not returned after %s; a child the CLI left behind must not hold it up past the %s pipe drain",
					guardInvokeDeadline, guardPipeDrain)
			}

			raw, err := os.ReadFile(argvFile)
			if err != nil {
				t.Fatalf("stand-in claude never ran (no argv record): %v", err)
			}
			gotArgv := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
			if wantArgv := inv.BuildCommand(in, out).Argv[1:]; !reflect.DeepEqual(gotArgv, wantArgv) {
				t.Fatalf("stand-in claude argv =\n %q\nwant BuildCommand's\n %q", gotArgv, wantArgv)
			}
		})
	}
}
