package harness

// Planner guard. `claude -p` exits 0 even when the planner
// ran degraded, and a degraded planner can still write a valid output
// file: in the run that raised the bug the CLI resolved an unrecognized
// default model, every exploration call the planner made was denied,
// and the planner guessed all its designations, yet eval-live passed.
// The guard reads the planner's stream-json stdout and its stderr after
// a clean exit and fails the run when the planner cannot be trusted.
//
// ParsePlannerTranscript, CheckPlannerTranscript, plannerRunError and
// pipeDrainOverrun are pure (values in, value or error out), so they
// are unit-testable without a CLI. Invoke in invoker.go calls them.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
)

// ErrPlannerDegraded marks a planner run that exited 0 but must not be
// graded: wrong or unrecognized model, a run that ended in error or
// was cut short, or unrecovered permission denials or Bash violations.
// A denied plain query or a query piped only to head -c N is recoverable
// by a later successful plain query with the same parameters except K/JSON.
var ErrPlannerDegraded = errors.New("eval-planner run degraded")

// UnrecognizedModelMarker is the prefix the Claude CLI writes to stderr
// when the model it is about to call is missing from its own model
// table (seen as `[claude-code:unrecognized_model] {"model":...}`).
const UnrecognizedModelMarker = "[claude-code:unrecognized_model]"

// plannerDenialInputMax caps how much of a denied call's input the
// guard quotes in its error, in runes.
const plannerDenialInputMax = 200

// plannerResultDetailMax caps how much of the result event's errors
// field, and of its closing result text, an error message quotes, in
// runes.
const plannerResultDetailMax = 1000

// PlannerTranscript is what the guard reads from one planner run.
type PlannerTranscript struct {
	// SessionID is the CLI session ID; the CLI keeps the run's full
	// transcript under it.
	SessionID string
	// InitModels is the model of every init event, in stream order.
	// A single `claude -p` run emits exactly one.
	InitModels []string
	// ResultSeen reports whether the closing result event arrived.
	ResultSeen bool
	// IsError and Subtype come from the result event.
	IsError bool
	Subtype string
	// Errors is the result event's errors field, rendered by
	// resultErrors; empty when the field is absent, null or empty. CLI
	// 2.1.280 puts the reason for an error result here (an error result
	// may have no result text at all).
	Errors string
	// Result is the planner's closing text answer.
	Result string
	// Denials lists every tool call the permission model denied, in
	// stream order.
	Denials []PlannerDenial
	// BashProblems lists malformed or non-bare recall Bash tool-use inputs
	// from assistant messages, independently of permission denials.
	BashProblems []PlannerBashProblem
	// ProtocolSlips records recovered original calls once each, even when
	// both the permission model and the Bash shape guard flagged the call.
	ProtocolSlips []PlannerProtocolSlip
	// UnrecognizedModel holds each UnrecognizedModelMarker line seen on
	// stderr or on a non-JSON stdout line.
	UnrecognizedModel []string
}

// PlannerBashProblem keeps the call identity alongside its diagnostic.
type PlannerBashProblem struct {
	ToolUseID string
	Detail    string
}

// PlannerProtocolSlip links a bad call to its successful plain retry.
type PlannerProtocolSlip struct {
	ToolUseID      string
	RetryToolUseID string
}

// plannerBashCall holds only the facts needed to prove recovery. Calls
// without reliable IDs or with conflicting records cannot recover.
type plannerBashCall struct {
	id, sessionID, command string
	order                  int
	query                  Plan
	queryOK, plain         bool
	resultSeen, failed     bool
}

// PlannerDenial is one denied planner tool call.
type PlannerDenial struct {
	ToolName  string
	ToolUseID string
	// Input is the denied call's input: the command text for Bash,
	// compact JSON otherwise. Empty when the result event did not list
	// the call.
	Input string
	// Reason is the CLI's explanation from the permission_denied event.
	// Empty when only the result event listed the call.
	Reason string
}

// String renders the denial for an error message.
func (d PlannerDenial) String() string {
	s := d.ToolName
	if d.Input != "" {
		s += fmt.Sprintf(" %q", truncateRunes(d.Input, plannerDenialInputMax))
	}
	if d.Reason != "" {
		s += ": " + d.Reason
	}
	return s
}

// streamEnvelope is the part of every stream-json event the parser
// routes on.
type streamEnvelope struct {
	Type      string `json:"type"`
	Subtype   string `json:"subtype"`
	SessionID string `json:"session_id"`
}

// streamInit is the system/init event.
type streamInit struct {
	Model string `json:"model"`
}

// streamPermissionDenied is the system/permission_denied event the CLI
// emits when it refuses a tool call.
type streamPermissionDenied struct {
	ToolName  string `json:"tool_name"`
	ToolUseID string `json:"tool_use_id"`
	Message   string `json:"message"`
}

// Decode content blocks independently so an unrelated block cannot hide a
// Bash call. Keep input raw: malformed Bash inputs must fail the guard.
type streamMessage struct {
	Message struct {
		Content []json.RawMessage `json:"content"`
	} `json:"message"`
}

// streamResult is the closing result event. Errors stays raw so that
// an unexpected shape cannot fail the whole event's decode, which the
// guard would misreport as a missing result event.
type streamResult struct {
	Subtype           string          `json:"subtype"`
	IsError           bool            `json:"is_error"`
	Result            string          `json:"result"`
	Errors            json.RawMessage `json:"errors"`
	PermissionDenials []struct {
		ToolName  string          `json:"tool_name"`
		ToolUseID string          `json:"tool_use_id"`
		ToolInput json.RawMessage `json:"tool_input"`
	} `json:"permission_denials"`
}

// ParsePlannerTranscript reads the planner's stream-json stdout (one
// JSON event per line) and its stderr. Lines that are not JSON, or
// events whose shape does not decode, are skipped apart from the
// unrecognized-model scan; CheckPlannerTranscript then reports a
// missing init or result event. Recognized Bash tool calls with malformed
// inputs are recorded as problems, never skipped. A denied call reported both by a
// permission_denied event and by the result event is merged into one
// PlannerDenial by tool_use_id. User tool results establish successful
// retries before the closing result; classification waits until all
// denials have been collected so result-only denials also recover.
func ParsePlannerTranscript(stdout, stderr []byte) PlannerTranscript {
	var tr PlannerTranscript
	var calls []plannerBashCall
	callByID := map[string]int{}
	invalidIDs := map[string]bool{}
	byID := map[string]int{} // tool_use_id -> index in tr.Denials
	addDenial := func(d PlannerDenial) {
		if d.ToolUseID != "" {
			if i, ok := byID[d.ToolUseID]; ok {
				old := tr.Denials[i]
				if old.ToolName != d.ToolName || (old.Input != "" && d.Input != "" && old.Input != d.Input) {
					invalidIDs[d.ToolUseID] = true
				}
				if tr.Denials[i].Input == "" {
					tr.Denials[i].Input = d.Input
				}
				if tr.Denials[i].Reason == "" {
					tr.Denials[i].Reason = d.Reason
				}
				return
			}
			byID[d.ToolUseID] = len(tr.Denials)
		}
		tr.Denials = append(tr.Denials, d)
	}

	for order, line := range bytes.Split(stdout, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var env streamEnvelope
		if err := json.Unmarshal(line, &env); err != nil {
			tr.UnrecognizedModel = appendMarkerLine(tr.UnrecognizedModel, line)
			continue
		}
		if tr.SessionID == "" {
			tr.SessionID = env.SessionID
		}
		switch {
		case env.Type == "assistant":
			var ev streamMessage
			if json.Unmarshal(line, &ev) != nil {
				continue
			}
			for _, raw := range ev.Message.Content {
				var block struct {
					Type  string          `json:"type"`
					ID    json.RawMessage `json:"id"`
					Name  string          `json:"name"`
					Input json.RawMessage `json:"input"`
				}
				if json.Unmarshal(raw, &block) != nil || block.Type != "tool_use" {
					continue
				}
				var toolUseID string
				if json.Unmarshal(block.ID, &toolUseID) != nil {
					toolUseID = ""
				}
				if block.Name != "Bash" {
					invalidIDs[toolUseID] = true
					continue
				}
				if err := checkPlannerBash(block.Input); err != nil {
					tr.BashProblems = append(tr.BashProblems, PlannerBashProblem{
						ToolUseID: toolUseID,
						Detail: fmt.Sprintf("Bash %q: %s",
							truncateRunes(denialInput(block.Input), plannerDenialInputMax), err),
					})
				}
				if tr.ResultSeen {
					invalidIDs[toolUseID] = true
					continue
				}
				if toolUseID == "" {
					continue
				}
				command := denialInput(block.Input)
				if i, ok := callByID[toolUseID]; ok {
					if calls[i].command != command || calls[i].sessionID != env.SessionID {
						invalidIDs[toolUseID] = true
					}
					continue
				}
				query, plain, ok := plannerRecoveryQuery(command)
				callByID[toolUseID] = len(calls)
				calls = append(calls, plannerBashCall{
					id: toolUseID, sessionID: env.SessionID, command: command, order: order,
					query: query, plain: plain, queryOK: ok,
				})
			}
		case env.Type == "user" && !tr.ResultSeen:
			var ev streamMessage
			if json.Unmarshal(line, &ev) != nil {
				continue
			}
			for _, raw := range ev.Message.Content {
				var block struct {
					Type      string          `json:"type"`
					ToolUseID string          `json:"tool_use_id"`
					IsError   json.RawMessage `json:"is_error"`
				}
				if json.Unmarshal(raw, &block) != nil || block.Type != "tool_result" {
					continue
				}
				i, ok := callByID[block.ToolUseID]
				if !ok {
					continue
				}
				call := &calls[i]
				// Absent is_error means success in the tool-result schema;
				// null or a non-boolean cannot prove a successful retry.
				failed := false
				if len(block.IsError) > 0 {
					if bytes.Equal(block.IsError, []byte("null")) || json.Unmarshal(block.IsError, &failed) != nil {
						failed = true
					}
				}
				call.resultSeen = true
				call.failed = call.failed || failed || call.sessionID != env.SessionID || order <= call.order
			}
		case env.Type == "system" && env.Subtype == "init":
			var ev streamInit
			if json.Unmarshal(line, &ev) == nil {
				tr.InitModels = append(tr.InitModels, ev.Model)
			}
		case env.Type == "system" && env.Subtype == "permission_denied":
			var ev streamPermissionDenied
			if json.Unmarshal(line, &ev) == nil {
				addDenial(PlannerDenial{ToolName: ev.ToolName, ToolUseID: ev.ToolUseID, Reason: ev.Message})
			}
		case env.Type == "result":
			var ev streamResult
			if json.Unmarshal(line, &ev) != nil {
				continue
			}
			tr.ResultSeen = true
			tr.IsError = ev.IsError
			tr.Subtype = ev.Subtype
			tr.Errors = resultErrors(ev.Errors)
			tr.Result = ev.Result
			for _, d := range ev.PermissionDenials {
				addDenial(PlannerDenial{ToolName: d.ToolName, ToolUseID: d.ToolUseID, Input: denialInput(d.ToolInput)})
			}
		}
	}
	for _, line := range bytes.Split(stderr, []byte("\n")) {
		tr.UnrecognizedModel = appendMarkerLine(tr.UnrecognizedModel, line)
	}
	tr.ProtocolSlips = recoveredPlannerQueries(calls, tr.Denials, invalidIDs)
	return tr
}

// plannerRecoveryQuery recognizes only the two approved recovery shapes.
// It never executes shell text or broadens checkPlannerBash's acceptance.
func plannerRecoveryQuery(command string) (query Plan, plain, ok bool) {
	command = strings.TrimLeft(command, " \t")
	if !strings.HasPrefix(command, "recall ") && !strings.HasPrefix(command, "recall\t") {
		return Plan{}, false, false
	}
	argv, err := tokenizeWords(command, true)
	plain = err == nil
	if err != nil {
		var meta *shellMetacharacterError
		if !errors.As(err, &meta) || meta.character != '|' {
			return Plan{}, false, false
		}
		suffix := strings.TrimLeft(command[meta.offset+1:], " \t")
		if !strings.HasPrefix(suffix, "head ") && !strings.HasPrefix(suffix, "head\t") {
			return Plan{}, false, false
		}
		head, err := tokenizeWords(suffix, true)
		if err != nil || len(head) != 3 || head[0] != "head" || head[1] != "-c" || !positiveDecimal(head[2]) {
			return Plan{}, false, false
		}
		argv, err = tokenizeWords(command[:meta.offset], true)
		if err != nil {
			return Plan{}, false, false
		}
	}
	if len(argv) < 2 || argv[0] != "recall" || argv[1] != "query" {
		return Plan{}, false, false
	}
	parsed := MapArgv(argv[2:])
	if parsed.Class != CaptureOK {
		return Plan{}, false, false
	}
	query = parsed.Plan
	query.K = 0 // JSON is already stripped by MapArgv; all other parameters match.
	return query, plain, true
}

func positiveDecimal(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(s)
	return err == nil && n > 0
}

func recoveredPlannerQueries(calls []plannerBashCall, denials []PlannerDenial, invalidIDs map[string]bool) []PlannerProtocolSlip {
	denied := map[string]bool{}
	for _, d := range denials {
		denied[d.ToolUseID] = true
		if d.ToolName != "Bash" {
			invalidIDs[d.ToolUseID] = true
		}
		for _, call := range calls {
			if call.id == d.ToolUseID && d.Input != "" && d.Input != call.command {
				invalidIDs[d.ToolUseID] = true
			}
		}
	}
	var slips []PlannerProtocolSlip
	for _, call := range calls {
		if !call.queryOK || invalidIDs[call.id] || (call.plain && !denied[call.id]) {
			continue
		}
		for _, retry := range calls {
			if retry.order <= call.order || retry.sessionID != call.sessionID || !retry.queryOK || !retry.plain ||
				!retry.resultSeen || retry.failed || denied[retry.id] || invalidIDs[retry.id] {
				continue
			}
			if reflect.DeepEqual(call.query, retry.query) {
				slips = append(slips, PlannerProtocolSlip{ToolUseID: call.id, RetryToolUseID: retry.id})
				break
			}
		}
	}
	return slips
}

// checkPlannerBash accepts one plain recall command using the same quoting
// subset as captured invocations. This is a transcript guard, not a shell or
// a pre-execution permission check.
func checkPlannerBash(raw json.RawMessage) error {
	var input struct {
		Command *string `json:"command"`
	}
	if json.Unmarshal(raw, &input) != nil || input.Command == nil {
		return errors.New("input must contain a string command")
	}
	command := strings.TrimLeft(*input.Command, " \t")
	if command != "recall" && !strings.HasPrefix(command, "recall ") && !strings.HasPrefix(command, "recall\t") {
		return errors.New("command must start with the bare word recall")
	}
	_, err := tokenizeWords(command, true)
	return err
}

// CheckPlannerTranscript returns nil when the run is trustworthy, else
// an error wrapping ErrPlannerDegraded that names every problem found:
// no init event, an init model other than wantModel, an
// unrecognized-model marker, no result event, a result that is an
// error (quoting the event's subtype, errors and result text; see
// resultDetail), or any unrecovered denial or Bash problem. Only denied
// plain queries and single head -c pipelines can recover, with a later
// successful plain query matching all MapArgv parameters except K/JSON.
func CheckPlannerTranscript(tr PlannerTranscript, wantModel string) error {
	var problems []string
	if len(tr.InitModels) == 0 {
		problems = append(problems, "the CLI's stream-json output has no init event, so the planner model is unverified")
	}
	for _, m := range tr.InitModels {
		if m != wantModel {
			problems = append(problems, fmt.Sprintf("the planner ran on model %q, not the pinned %q", m, wantModel))
			break
		}
	}
	if len(tr.UnrecognizedModel) > 0 {
		problems = append(problems, unrecognizedModelProblem(tr.UnrecognizedModel))
	}
	switch {
	case !tr.ResultSeen:
		problems = append(problems, "the CLI's stream-json output has no result event, so the planner run ended early")
	case tr.IsError:
		detail := tr.resultDetail()
		if detail == "" {
			detail = "the result event gives no reason"
		}
		problems = append(problems, "the planner run ended in error ("+detail+")")
	}
	recovered := map[string]bool{}
	for _, slip := range tr.ProtocolSlips {
		recovered[slip.ToolUseID] = true
	}
	var parts []string
	for _, d := range tr.Denials {
		if d.ToolName != "Bash" || !recovered[d.ToolUseID] {
			parts = append(parts, d.String())
		}
	}
	if n := len(parts); n > 0 {
		problems = append(problems, fmt.Sprintf(
			"the permission model denied %d planner tool call(s); the eval-planner skill must run only plain `recall` commands and touch only its input and output files: %s",
			n, strings.Join(parts, "; ")))
	}
	parts = nil
	for _, problem := range tr.BashProblems {
		if !recovered[problem.ToolUseID] {
			parts = append(parts, problem.Detail)
		}
	}
	if len(parts) > 0 {
		problems = append(problems, "the eval-planner must run exactly one plain recall command per Bash call: "+strings.Join(parts, "; "))
	}
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("%w (CLI session %s): %s", ErrPlannerDegraded, sessionLabel(tr.SessionID), strings.Join(problems, "; "))
}

// plannerRunError annotates runErr, the error cmd.Run returned for a
// planner process that did not exit cleanly (it failed to start, exited
// nonzero or was killed), with what the planner's output says about
// why: the CLI session, then the result event's detail (resultDetail)
// or the fact that no result event arrived, then any unrecognized-model
// marker. CLI 2.1.280 reports login, entitlement and execution failures
// in the result event's errors field, so without this the batch abort
// would read only "exit status 1".
//
// The returned error wraps runErr, so errors.As still finds an
// *exec.ExitError. It never wraps ErrPlannerDegraded: a failed process
// is a CLI failure, not a guard verdict. When the process wrote no
// event and no marker (a launch failure, or a kill before any output)
// there is nothing to add and runErr is returned as is.
func plannerRunError(runErr error, tr PlannerTranscript) error {
	if tr.SessionID == "" && !tr.ResultSeen && len(tr.UnrecognizedModel) == 0 {
		return runErr
	}
	var detail []string
	if !tr.ResultSeen {
		detail = append(detail, "the CLI wrote no result event; its stderr, mirrored to this process's stderr, may say why")
	} else if d := tr.resultDetail(); d != "" {
		detail = append(detail, "result event: "+d)
	}
	if len(tr.UnrecognizedModel) > 0 {
		detail = append(detail, unrecognizedModelProblem(tr.UnrecognizedModel))
	}
	if len(detail) == 0 {
		return fmt.Errorf("%w (CLI session %s)", runErr, sessionLabel(tr.SessionID))
	}
	return fmt.Errorf("%w (CLI session %s): %s", runErr, sessionLabel(tr.SessionID), strings.Join(detail, "; "))
}

// pipeDrainOverrun reports whether runErr says only that Wait stopped
// draining the planner's stdout and stderr pipes (exec.ErrWaitDelay)
// after the CLI itself exited with status 0 (exitedOK). That happens
// when a process the CLI started outlives it and keeps the inherited
// pipes open past cmd.WaitDelay. The CLI finished on its own, so
// Invoke treats such a run as a clean exit (with a warning) and lets
// the guard judge what was captured. Any other runErr, and
// ErrWaitDelay without a successful exit, is a failed run.
func pipeDrainOverrun(runErr error, exitedOK bool) bool {
	return exitedOK && errors.Is(runErr, exec.ErrWaitDelay)
}

// resultDetail renders the result event's account of how the run
// ended, for an error message: its subtype, errors and closing result
// text, each only when present, and the last two capped at
// plannerResultDetailMax runes, e.g.
//
//	subtype error_during_execution, errors ["Model not found"], result "..."
//
// It is "" when the transcript has no result event or the event
// carries none of the three.
func (tr PlannerTranscript) resultDetail() string {
	if !tr.ResultSeen {
		return ""
	}
	var parts []string
	if tr.Subtype != "" {
		parts = append(parts, "subtype "+tr.Subtype)
	}
	if tr.Errors != "" {
		parts = append(parts, "errors "+truncateRunes(tr.Errors, plannerResultDetailMax))
	}
	if tr.Result != "" {
		parts = append(parts, fmt.Sprintf("result %q", truncateRunes(tr.Result, plannerResultDetailMax)))
	}
	return strings.Join(parts, ", ")
}

// resultErrors renders the result event's errors field for an error
// message: the CLI's list of strings as a Go-quoted list
// (["first" "second"]), any other shape as compact JSON, and "" when
// the field is absent, null or empty.
func resultErrors(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var list []string
	if json.Unmarshal(raw, &list) == nil {
		if len(list) == 0 {
			return ""
		}
		return fmt.Sprintf("%q", list)
	}
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return string(raw)
	}
	switch s := buf.String(); s {
	case "{}", `""`:
		return ""
	default:
		return s
	}
}

// unrecognizedModelProblem describes the CLI's unrecognized-model
// marker lines for an error message.
func unrecognizedModelProblem(lines []string) string {
	return fmt.Sprintf(
		"the Claude CLI does not recognize the planner model (%s); pin a model the installed CLI knows in PlannerModel",
		strings.Join(lines, "; "))
}

// sessionLabel is the CLI session ID for an error message.
func sessionLabel(id string) string {
	if id == "" {
		return "unknown"
	}
	return id
}

// appendMarkerLine appends line, trimmed, when it carries the
// unrecognized-model marker.
func appendMarkerLine(lines []string, line []byte) []string {
	if !bytes.Contains(line, []byte(UnrecognizedModelMarker)) {
		return lines
	}
	return append(lines, string(bytes.TrimSpace(line)))
}

// denialInput renders a denied call's tool_input: the "command" field
// when it is a string (Bash), else the compact JSON.
func denialInput(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var in struct {
		Command *string `json:"command"`
	}
	if json.Unmarshal(raw, &in) == nil && in.Command != nil {
		return *in.Command
	}
	var buf bytes.Buffer
	if json.Compact(&buf, raw) != nil {
		return string(raw)
	}
	return buf.String()
}

// truncateRunes shortens s to at most n runes, marking a cut with "...".
func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "..."
}
