package harness

// Hermetic unit tests for the real `claude -p` invoker construction
// seam (see invoker.go). These tests NEVER spawn claude; they only
// assert on the InvokerCommand shape BuildCommand returns.
//
// Failure messages describe the pinned permission model, model pin
// and stream-json guard, so a refactor that changes any flag
// fails loudly with the contract that must be preserved.
//
// No overlap with batch_test.go (which covers the seam semantics
// around the invoker, not the constructed argv/env/cwd) or with
// invoker_guard_test.go (which covers the planner guard and Invoke
// against a stub CLI).

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// pinnedContract is embedded verbatim in every failure message so
// reviewers see the source of the pin, not just the diff.
const pinnedContract = `pinned contract (amended permission model, CLI 2.1.187),
plus the model pin and stream-json guard (CLI 2.1.280):
  claude -p "/eval-planner input=<abs> output=<abs>" \
      --permission-mode acceptEdits \
      --setting-sources project \
      --allowedTools "Bash(recall:*)" \
      --disallowedTools "Bash(head:*)" \
      --append-system-prompt "<bare-recall command policy>" \
      --model claude-sonnet-5 \
      --output-format stream-json \
      --verbose
  cwd = repo root; PATH wrapper-dir-first; no ANTHROPIC_* introduced.
  --model is PlannerModel: never the CLI's account default.
  Append the command policy; preserve the CLI's native system prompt.
  Bash(recall:*) is the BARE command name — NEVER an absolute path.
  Deny head explicitly (CLI 2.1.309); the guard still rejects compound recall.
  No bare Read/Write grant (in-cwd Read is free; in-cwd Write is
  auto-accepted under acceptEdits).`

// newTestInvoker constructs a ClaudeInvoker with the fields the
// production constructor would set. We call NewClaudeInvoker so the
// repoRoot discovery matches the real code path (go.mod walk).
func newTestInvoker(t *testing.T, pathEnv string) *ClaudeInvoker {
	t.Helper()
	inv, err := NewClaudeInvoker(pathEnv)
	if err != nil {
		t.Fatalf("NewClaudeInvoker(%q): %v", pathEnv, err)
	}
	return inv
}

// absUnderRepo returns a whitespace-free absolute path under the repo
// root, matching the placement rule the harness uses in production.
func absUnderRepo(t *testing.T, root, name string) string {
	t.Helper()
	p := filepath.Join(root, "test", "eval", ".batch-tmp", name)
	if !filepath.IsAbs(p) {
		t.Fatalf("expected absolute path, got %q", p)
	}
	if strings.ContainsAny(p, " \t\n") {
		t.Fatalf("expected whitespace-free path, got %q", p)
	}
	return p
}

// findFlagValue returns the value token that immediately follows the
// first occurrence of flag in argv, and true if found.
func findFlagValue(argv []string, flag string) (string, bool) {
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == flag {
			return argv[i+1], true
		}
	}
	return "", false
}

// TestInvoker_ArgvExactShape pins every flag and value in the exact
// order the production invoker constructs them. It is also the
// regression for the argv: unpinned, the CLI ran the planner on
// its account default, a model it did not recognize, and without
// stream-json (which `claude -p` takes only with --verbose) the planner
// guard has nothing to parse. The model is a literal, not PlannerModel,
// so changing the pinned planner model (which changes live grades) also
// has to change this test.
// The literal command policy must be appended at system level; a skill-only
// instruction or --system-prompt replacement does not satisfy this contract.
func TestInvoker_ArgvExactShape(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	in := absUnderRepo(t, inv.repoRoot, "in-abc123.json")
	out := absUnderRepo(t, inv.repoRoot, "out-abc123.json")

	spec := inv.BuildCommand(in, out)

	want := []string{
		"claude",
		"-p", "/eval-planner input=" + in + " output=" + out,
		"--permission-mode", "acceptEdits",
		"--setting-sources", "project",
		"--allowedTools", "Bash(recall:*)",
		"--disallowedTools", "Bash(head:*)",
		"--append-system-prompt", "Use exactly one bare recall command per Bash tool call. Run additional recall commands in separate tool calls. Never pipe, redirect, or use compound shell commands or output processing. Limit fresh query results with --k instead.",
		"--model", "claude-sonnet-5",
		"--output-format", "stream-json",
		"--verbose",
	}
	if !reflect.DeepEqual(spec.Argv, want) {
		t.Fatalf("argv mismatch\n got: %#v\nwant: %#v\n\n%s", spec.Argv, want, pinnedContract)
	}
	if spec.Path != "claude" {
		t.Fatalf("Path = %q, want %q\n\n%s", spec.Path, "claude", pinnedContract)
	}
	if spec.Argv[0] != "claude" {
		t.Fatalf("argv[0] = %q, want %q\n\n%s", spec.Argv[0], "claude", pinnedContract)
	}
}

// TestInvoker_PromptFormat asserts the -p prompt is a single string
// containing the slash-command and exactly two key=value tokens with
// absolute, whitespace-free paths. This is the argument
// convention the invoker requires.
func TestInvoker_PromptFormat(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	in := absUnderRepo(t, inv.repoRoot, "input.json")
	out := absUnderRepo(t, inv.repoRoot, "output.json")

	spec := inv.BuildCommand(in, out)

	prompt, ok := findFlagValue(spec.Argv, "-p")
	if !ok {
		t.Fatalf("-p flag missing from argv=%v\n\n%s", spec.Argv, pinnedContract)
	}
	if !strings.HasPrefix(prompt, "/eval-planner ") {
		t.Fatalf("prompt %q must start with %q\n\n%s", prompt, "/eval-planner ", pinnedContract)
	}
	rest := strings.TrimPrefix(prompt, "/eval-planner ")
	tokens := strings.Split(rest, " ")
	if len(tokens) != 2 {
		t.Fatalf("prompt has %d whitespace tokens after slash-command, want 2 (input=<abs> output=<abs>): %q\n\n%s",
			len(tokens), prompt, pinnedContract)
	}
	sawInput, sawOutput := false, false
	for _, tok := range tokens {
		key, val, ok := strings.Cut(tok, "=")
		if !ok {
			t.Fatalf("prompt token %q is not key=value\n\n%s", tok, pinnedContract)
		}
		switch key {
		case "input":
			sawInput = true
			if val != in {
				t.Fatalf("prompt input=%q, want %q\n\n%s", val, in, pinnedContract)
			}
		case "output":
			sawOutput = true
			if val != out {
				t.Fatalf("prompt output=%q, want %q\n\n%s", val, out, pinnedContract)
			}
		default:
			t.Fatalf("prompt has unexpected key %q\n\n%s", key, pinnedContract)
		}
		if !filepath.IsAbs(val) {
			t.Fatalf("prompt %s=%q is not absolute\n\n%s", key, val, pinnedContract)
		}
		if strings.ContainsAny(val, " \t\n") {
			t.Fatalf("prompt %s=%q contains whitespace\n\n%s", key, val, pinnedContract)
		}
	}
	if !sawInput || !sawOutput {
		t.Fatalf("prompt missing input= or output= token: %q\n\n%s", prompt, pinnedContract)
	}
}

// TestInvoker_PermissionModeFlag pins --permission-mode=acceptEdits.
// The original planning specified `default`; the amended model
// (probed on CLI 2.1.187) requires acceptEdits so the in-cwd output
// file is writable.
func TestInvoker_PermissionModeFlag(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	got, ok := findFlagValue(spec.Argv, "--permission-mode")
	if !ok {
		t.Fatalf("--permission-mode missing from argv=%v\n\n%s", spec.Argv, pinnedContract)
	}
	if got != "acceptEdits" {
		t.Fatalf("--permission-mode = %q, want %q (amended, supersedes \"default\")\n\n%s",
			got, "acceptEdits", pinnedContract)
	}
}

// TestInvoker_SettingSourcesProject pins --setting-sources=project so
// user/machine settings cannot leak into the effective permission
// set.
func TestInvoker_SettingSourcesProject(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	got, ok := findFlagValue(spec.Argv, "--setting-sources")
	if !ok {
		t.Fatalf("--setting-sources missing from argv=%v\n\n%s", spec.Argv, pinnedContract)
	}
	if got != "project" {
		t.Fatalf("--setting-sources = %q, want %q\n\n%s", got, "project", pinnedContract)
	}
}

// TestInvoker_AllowedToolsBareRecall pins --allowedTools to exactly
// `Bash(recall:*)` with the BARE command name. Substituting an
// absolute path (a plausible refactor mistake) would make the allow
// rule miss at runtime because the CLI matches literal command text.
// Also asserts NO bare Read/Write grant appears anywhere in argv
// (in-cwd Read is free; acceptEdits handles in-cwd Write).
func TestInvoker_AllowedToolsBareRecall(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	got, ok := findFlagValue(spec.Argv, "--allowedTools")
	if !ok {
		t.Fatalf("--allowedTools missing from argv=%v\n\n%s", spec.Argv, pinnedContract)
	}
	const want = "Bash(recall:*)"
	if got != want {
		t.Fatalf("--allowedTools = %q, want %q\n\n%s", got, want, pinnedContract)
	}
	// False-positive trap: the bare command name must NOT be an
	// absolute path. The rule matches literal typed text, and the
	// wrapper resolves via PATH at exec time.
	inside := strings.TrimSuffix(strings.TrimPrefix(got, "Bash("), ":*)")
	if strings.HasPrefix(inside, "/") {
		t.Fatalf("--allowedTools rule targets absolute path %q; the allow rule matches PRE-resolve command text so it MUST be the bare name %q\n\n%s",
			inside, "recall", pinnedContract)
	}
	// No bare Read or Write grant anywhere in argv. The amended
	// permission model relies on in-cwd acceptEdits instead.
	for _, tok := range spec.Argv {
		if tok == "Read" || tok == "Write" ||
			strings.Contains(tok, "Read,") || strings.Contains(tok, ",Read") ||
			strings.Contains(tok, "Write,") || strings.Contains(tok, ",Write") ||
			strings.HasPrefix(tok, "Read(") || strings.HasPrefix(tok, "Write(") ||
			strings.Contains(tok, " Read ") || strings.Contains(tok, " Write ") ||
			strings.Contains(tok, " Read(") || strings.Contains(tok, " Write(") {
			t.Fatalf("argv contains a bare Read/Write grant token %q; amended model forbids these (in-cwd Read is free; acceptEdits handles in-cwd Write)\n\n%s",
				tok, pinnedContract)
		}
	}
}

// TestInvoker_DirIsRepoRoot asserts Dir equals the repo root (the
// go.mod-bearing directory), matching exec.go's findModuleRoot.
func TestInvoker_DirIsRepoRoot(t *testing.T) {
	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	root, err := findModuleRoot()
	if err != nil {
		t.Fatalf("findModuleRoot: %v", err)
	}
	if spec.Dir != root {
		t.Fatalf("Dir = %q, want repo root %q (from findModuleRoot / go.mod walk)\n\n%s",
			spec.Dir, root, pinnedContract)
	}
	if _, err := os.Stat(filepath.Join(spec.Dir, "go.mod")); err != nil {
		t.Fatalf("Dir %q does not contain go.mod: %v\n\n%s", spec.Dir, err, pinnedContract)
	}
}

// TestInvoker_PathWrapperFirst asserts PATH is present in Env with
// exactly one entry and its first element equals the wrapper dir
// passed to NewClaudeInvoker.
func TestInvoker_PathWrapperFirst(t *testing.T) {
	const wrapperDir = "/tmp/wrapper-dir-fake"
	pathEnv := wrapperDir + ":/usr/local/bin:/usr/bin"
	inv := newTestInvoker(t, pathEnv)
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	pathCount := 0
	var gotPath string
	for _, kv := range spec.Env {
		if strings.HasPrefix(kv, "PATH=") {
			pathCount++
			gotPath = strings.TrimPrefix(kv, "PATH=")
		}
	}
	if pathCount != 1 {
		t.Fatalf("Env has %d PATH entries, want exactly 1\n\n%s", pathCount, pinnedContract)
	}
	if gotPath != pathEnv {
		t.Fatalf("PATH = %q, want %q (wrapper-first, verbatim from constructor)\n\n%s",
			gotPath, pathEnv, pinnedContract)
	}
	parts := strings.Split(gotPath, string(os.PathListSeparator))
	if len(parts) == 0 || parts[0] != wrapperDir {
		t.Fatalf("PATH[0] = %q, want wrapper dir %q first\n\n%s",
			parts[0], wrapperDir, pinnedContract)
	}
}

// TestInvoker_UnrelatedEnvPassthrough is a controlled comparison
// asserting the invoker DOES pass through unrelated parent-env vars
// unchanged (only PATH is rewritten). If a refactor were to blank the
// env, tests that rely on e.g. HOME or a probe var would silently
// break.
func TestInvoker_UnrelatedEnvPassthrough(t *testing.T) {
	const probeKey = "APIARY_INVOKER_TEST_PROBE"
	const probeVal = "keep-me-alive-abc"
	t.Setenv(probeKey, probeVal)

	inv := newTestInvoker(t, "/tmp/wrapper-dir:/usr/bin")
	spec := inv.BuildCommand(
		absUnderRepo(t, inv.repoRoot, "in.json"),
		absUnderRepo(t, inv.repoRoot, "out.json"),
	)
	found := false
	for _, kv := range spec.Env {
		if kv == probeKey+"="+probeVal {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("probe env var %q not passed through; invoker must inherit parent env (rewriting only PATH)\n\n%s",
			probeKey, pinnedContract)
	}
}

// TestInvoker_ConstructorRejectsEmptyPath is a small guard on the
// construction seam that pairs with the pinned PATH-first contract:
// without a wrapper dir the bare-recall allow rule would resolve to
// the user's real binary, defeating isolation.
func TestInvoker_ConstructorRejectsEmptyPath(t *testing.T) {
	if _, err := NewClaudeInvoker(""); err == nil {
		t.Fatalf("NewClaudeInvoker(\"\") returned nil error; empty pathEnv must be rejected so wrapper-first PATH is guaranteed\n\n%s",
			pinnedContract)
	}
	if _, err := NewClaudeInvoker("   "); err == nil {
		t.Fatalf("NewClaudeInvoker(\"   \") returned nil error; whitespace-only pathEnv must be rejected\n\n%s",
			pinnedContract)
	}
}
