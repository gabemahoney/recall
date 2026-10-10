package harness

// PATH-shadowing `recall` wrapper for the eval agent (SR-8.1/8.2).
//
// The eval agent runs a Bash tool that may invoke `recall ...`. To
// guarantee the agent's calls can never touch the user's real recall
// state, we drop a POSIX shell script named exactly `recall` into a
// dedicated temp dir and prepend that dir onto the PATH the agent sees.
// The script:
//
//   - Strips every agent-supplied `--state-dir <val>` (two-token) and
//     `--state-dir=<val>` (one-token) occurrence from argv, uniformly
//     (even past a `--` positional terminator — fail-closed isolation
//     beats plan fidelity, per SR-8.2 scope note). A trailing bare
//     `--state-dir` with no value is dropped without consuming past
//     end of argv.
//   - Appends the eval's `--state-dir <eval-state-dir>` AFTER all
//     surviving agent args, so the LAST `--state-dir` reaching the real
//     binary is the eval's (verified precedence: LAST wins in
//     internal/config.pickStateDir semantics for repeated flags).
//     EXCEPTION: for help-intent invocations (`--help`/`-h` anywhere in
//     argv, or first token `help`), the append is skipped. Cobra treats
//     any positional token AFTER `--help` as an unknown subcommand and
//     exits 1, so appending `--state-dir <path>` would break `recall
//     --help`. Skipping is fail-closed: cobra short-circuits execution
//     when help is requested and never consults state-dir.
//   - Force-exports RECALL_EMBEDDER=fake and RECALL_FAKE_CONCEPT_TABLE
//     so the fake-tier drain path is used even if the caller pre-set
//     conflicting values.
//   - Force-exports RECALL_STATE_DIR=<eval-state-dir> UNCONDITIONALLY
//     as a fail-closed backstop. Per internal/config.pickStateDir the
//     precedence is flag > RECALL_STATE_DIR env > XDG/HOME default, so:
//       * On the normal path, the appended `--state-dir <eval>` flag
//         still wins — env is a floor, not a ceiling.
//       * On the help-skip path (append omitted), env still pins the
//         resolver away from XDG_DATA_HOME / $HOME defaults, so even
//         if cobra/pflag mis-tokenizes `--help` (e.g. it gets consumed
//         as the VALUE of a preceding flag like `--scope --help`, so
//         help does NOT short-circuit and a real command runs), the
//         resolver still lands inside the eval state dir. This closes
//         the whole "smuggled --help/-h" class regardless of how the
//         help-intent heuristic classifies the argv.
//   - Force-exports RECALL_TEI_ENDPOINT and RECALL_LLM_ENDPOINT set to
//     sidecarpin.ClosedEndpoint, the executor's own pins (sanitizedEnv in
//     exec.go) and testkit.ClosedSidecarEndpoint's value, so the
//     agent's `recall` never reaches a live sidecar even if the caller
//     pre-set either variable. A one-shot `recall query` probes the
//     chunker whatever the embedder tier, and with the variable unset it
//     would probe the production default, the host's live chunker. A
//     query never needs the chunker, so the closed endpoint changes no
//     result.
//   - Force-exports XDG_CONFIG_HOME=<Dir>/config-home (inside the
//     harness-owned wrapper dir; nothing creates it) and
//     RECALL_SECRETS_FILE empty, the executor's config isolation pins, so
//     the secrets file and supervisor.yaml resolve where no file exists
//     and no `recall` the agent runs (`recall secrets check-exposure`, or
//     `recall query` against a connector deployment) reads the
//     developer's real ones. XDG_DATA_HOME is not pinned: its only reader
//     is the default state-dir resolver, which the exported
//     RECALL_STATE_DIR already outranks.
//   - Delegates to the real binary by absolute BinPath via `exec`,
//     preserving exit status, stdout, stderr, and whitespace-containing
//     argument values.
//
// The Go Executor.Run path calls the real binary directly by BinPath
// and does NOT go through this wrapper (SR-8.2 scope note).

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/testkit/sidecarpin"
)

// wrapperConfigHomeName is the name, inside the wrapper dir, of the
// config home the wrapper pins XDG_CONFIG_HOME to. Nothing creates it, so
// the secrets file and supervisor.yaml resolve to paths that do not
// exist.
const wrapperConfigHomeName = "config-home"

// wrapperConfigHome returns the config home the wrapper written into dir
// exports as XDG_CONFIG_HOME: dir/config-home.
func wrapperConfigHome(dir string) string {
	return filepath.Join(dir, wrapperConfigHomeName)
}

// WrapperSpec describes the wrapper the harness needs to materialize.
type WrapperSpec struct {
	// BinPath is the absolute path to the real recall binary
	// (typically BuildRecallBinary's output).
	BinPath string
	// EvalStateDir is the absolute path to the eval's state directory,
	// appended to every delegated invocation as `--state-dir <dir>`.
	EvalStateDir string
	// ConceptsPath is the absolute path to the fake-embedder concept
	// table, exported as RECALL_FAKE_CONCEPT_TABLE.
	ConceptsPath string
	// Dir is the directory the wrapper script will be written into.
	// It must NOT be the directory containing BinPath — BuildRecallBinary
	// also names its output `recall` and would collide.
	Dir string
}

// MaterializeWrapper writes the generated `recall` shell script to
// spec.Dir/recall (mode 0o755) and returns the absolute path to the
// written script and the PATH value the eval invocation should see
// (spec.Dir first, then the inherited PATH).
//
// It hard-fails when spec.Dir equals filepath.Dir(spec.BinPath) — the
// two `recall` files would collide — and when any of BinPath,
// EvalStateDir, ConceptsPath, or Dir (the script embeds its config-home
// subdirectory) contains whitespace or shell metacharacters. All four
// are harness-controlled, so failing loud is
// preferable to producing a script whose behavior depends on how the
// shell tokenizes an embedded path (mirrors SR-2.2's whitespace-free
// path rule).
func MaterializeWrapper(spec WrapperSpec) (wrapperPath, pathEnv string, err error) {
	if spec.BinPath == "" {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: BinPath is empty")
	}
	if !filepath.IsAbs(spec.BinPath) {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: BinPath %q not absolute", spec.BinPath)
	}
	if spec.EvalStateDir == "" {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: EvalStateDir is empty")
	}
	if !filepath.IsAbs(spec.EvalStateDir) {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: EvalStateDir %q not absolute", spec.EvalStateDir)
	}
	if spec.ConceptsPath == "" {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: ConceptsPath is empty")
	}
	if !filepath.IsAbs(spec.ConceptsPath) {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: ConceptsPath %q not absolute", spec.ConceptsPath)
	}
	if spec.Dir == "" {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: Dir is empty")
	}
	if !filepath.IsAbs(spec.Dir) {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: Dir %q not absolute", spec.Dir)
	}
	binDir := filepath.Dir(spec.BinPath)
	// Compare canonically so /a and /a/ don't slip past the collision check.
	if filepath.Clean(spec.Dir) == filepath.Clean(binDir) {
		return "", "", fmt.Errorf(
			"harness: MaterializeWrapper: wrapper dir %q collides with real binary dir (both hold a file named `recall`)",
			spec.Dir,
		)
	}

	for _, p := range []struct{ label, val string }{
		{"BinPath", spec.BinPath},
		{"EvalStateDir", spec.EvalStateDir},
		{"ConceptsPath", spec.ConceptsPath},
		{"Dir", spec.Dir},
	} {
		if err := checkShellSafe(p.label, p.val); err != nil {
			return "", "", err
		}
	}

	if err := os.MkdirAll(spec.Dir, 0o755); err != nil {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: mkdir %s: %w", spec.Dir, err)
	}

	script := generateWrapperScript(spec)
	wrapperPath = filepath.Join(spec.Dir, "recall")
	if err := writeExecutable(wrapperPath, []byte(script), 0o755); err != nil {
		return "", "", fmt.Errorf("harness: MaterializeWrapper: write %s: %w", wrapperPath, err)
	}

	pathEnv = spec.Dir
	if inherited := os.Getenv("PATH"); inherited != "" {
		pathEnv = spec.Dir + string(os.PathListSeparator) + inherited
	}
	return wrapperPath, pathEnv, nil
}

// writeExecutable writes content to path with mode perm, as os.WriteFile
// does, while holding syscall.ForkLock for reading, so the file can be run
// at once. A process this one forks while the write descriptor is open
// holds a copy of it until it execs, and exec of the file fails with
// ETXTBSY ("text file busy", golang/go#22315) until then. It mirrors
// testkit.WriteExecutable, which this package cannot import: the eval
// programs (test/eval/cmd/eval, test/eval/cmd/loadstate) link it, and no
// program may link testkit (TestProctmp_LinkedOnlyIntoTests).
func writeExecutable(path string, content []byte, perm os.FileMode) error {
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	return os.WriteFile(path, content, perm)
}

// checkShellSafe rejects strings whose embedding in single quotes would
// require escaping. Concretely: any character outside a conservative
// path-safe allowlist fails. Since all four inputs are absolute paths
// under harness-controlled temp dirs (or the built binary's abs path),
// this bar is easy to meet and easy to reason about — no quoting bugs
// possible if we simply refuse anything exotic.
func checkShellSafe(label, val string) error {
	if val == "" {
		return fmt.Errorf("harness: %s is empty", label)
	}
	for i, r := range val {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '/' || r == '.' || r == '_' || r == '-' || r == '+' || r == '=':
		default:
			return fmt.Errorf("harness: %s %q contains unsafe character %q at offset %d", label, val, r, i)
		}
	}
	return nil
}

// generateWrapperScript renders the POSIX shell script. The embedded
// paths have been vetted by checkShellSafe (the config home is the
// vetted Dir plus a safe name) and sidecarpin.ClosedEndpoint is a constant,
// so single-quoting is sufficient (none contains a single quote or
// backslash).
func generateWrapperScript(spec WrapperSpec) string {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	b.WriteString("# Generated by test/eval/harness/wrapper.go — do not edit.\n")
	b.WriteString("# PATH-shadowing `recall` wrapper: strips agent --state-dir, appends\n")
	b.WriteString("# the eval's, forces fake-tier env, closed sidecar endpoints and an\n")
	b.WriteString("# empty config home, execs the real binary.\n")
	b.WriteString("set -u\n")
	b.WriteString("\n")
	b.WriteString("__recall_bin='" + spec.BinPath + "'\n")
	b.WriteString("__recall_eval_state='" + spec.EvalStateDir + "'\n")
	b.WriteString("__recall_concepts='" + spec.ConceptsPath + "'\n")
	b.WriteString("__recall_closed_sidecar='" + sidecarpin.ClosedEndpoint + "'\n")
	b.WriteString("__recall_config_home='" + wrapperConfigHome(spec.Dir) + "'\n")
	b.WriteString("\n")
	// Force fake-tier env — export AFTER reading caller values so we win.
	b.WriteString("RECALL_EMBEDDER=fake\n")
	b.WriteString("export RECALL_EMBEDDER\n")
	b.WriteString("RECALL_FAKE_CONCEPT_TABLE=\"$__recall_concepts\"\n")
	b.WriteString("export RECALL_FAKE_CONCEPT_TABLE\n")
	// Fail-closed state-dir backstop: unconditionally pin RECALL_STATE_DIR
	// so that even if the help-skip below omits the --state-dir append AND
	// cobra/pflag doesn't actually short-circuit on the `--help`/`-h` token
	// (e.g. when it's consumed as the VALUE of a preceding flag like
	// `--scope --help`), the real binary's resolver (flag > env > XDG/HOME)
	// still lands inside the eval state dir instead of the user's real one.
	// The append below still wins on the normal path because flag beats env.
	b.WriteString("RECALL_STATE_DIR=\"$__recall_eval_state\"\n")
	b.WriteString("export RECALL_STATE_DIR\n")
	// Closed sidecar endpoints: the executor's pins (sanitizedEnv in
	// exec.go), exported after the caller's values so we win. Unset, a
	// one-shot query would probe the host's live chunker at the
	// production default (see the file header).
	b.WriteString(config.TEIEndpointEnvVar + "=\"$__recall_closed_sidecar\"\n")
	b.WriteString("export " + config.TEIEndpointEnvVar + "\n")
	b.WriteString(config.LLMEndpointEnvVar + "=\"$__recall_closed_sidecar\"\n")
	b.WriteString("export " + config.LLMEndpointEnvVar + "\n")
	// Config isolation: the executor's pins. The config home is a path
	// nothing creates and the secrets-file override is empty, so the
	// secrets file and supervisor.yaml resolve where no file exists.
	b.WriteString(config.ConfigHomeEnvVar + "=\"$__recall_config_home\"\n")
	b.WriteString("export " + config.ConfigHomeEnvVar + "\n")
	b.WriteString(config.SecretsFileEnvVar + "=\n")
	b.WriteString("export " + config.SecretsFileEnvVar + "\n")
	b.WriteString("\n")
	// Argv rewrite: iterate with shift, rebuild via set -- .
	// We seed the new list with a sentinel we then drop, because
	// POSIX has no clean "empty" set -- (set -- with no args resets
	// to the script's original argv on some old shells; the sentinel
	// trick is portable). We also apply stripping uniformly — no
	// `--` special-case — because SR-8.2 explicitly chooses
	// fail-closed isolation over `--`-terminator plan fidelity.
	// Detect help-intent invocations: any `--help`/`-h` present, or first
	// token is `help` (cobra's built-in help subcommand). For help-intent
	// argv, cobra prints usage and runs no command action — the real
	// binary never reads or writes state. So we must NOT append the
	// eval's `--state-dir <path>` in that case: cobra would parse the
	// path as an unknown subcommand (e.g. `recall --help <path>` →
	// `unknown command "<path>" for "recall"`, exit 1), breaking help
	// passthrough. Isolation is not weakened: because --help short-
	// circuits execution before Run, no state-dir is ever consulted, so
	// omitting our append cannot leak into the user's real state — even
	// if the agent smuggles other flags alongside --help, cobra still
	// renders help and performs no action. Agent-supplied `--state-dir`
	// values are stripped BEFORE this detection, unconditionally, per
	// SR-8.2 (fail-closed isolation).
	b.WriteString("# Rebuild argv without any --state-dir / --state-dir=... occurrences,\n")
	b.WriteString("# and note whether the invocation is help-intent (see comment in wrapper.go).\n")
	b.WriteString("__recall_help=0\n")
	b.WriteString("if [ $# -gt 0 ] && [ \"$1\" = \"help\" ]; then\n")
	b.WriteString("  __recall_help=1\n")
	b.WriteString("fi\n")
	b.WriteString("__recall_sentinel='__recall_sentinel_9c3f__'\n")
	b.WriteString("set -- \"$@\" \"$__recall_sentinel\"\n")
	// Now the sentinel marks end-of-original-argv. Loop until we see it.
	b.WriteString("while [ $# -gt 0 ]; do\n")
	b.WriteString("  __recall_arg=\"$1\"\n")
	b.WriteString("  shift\n")
	b.WriteString("  if [ \"$__recall_arg\" = \"$__recall_sentinel\" ]; then\n")
	b.WriteString("    break\n")
	b.WriteString("  fi\n")
	b.WriteString("  case \"$__recall_arg\" in\n")
	b.WriteString("    --state-dir)\n")
	// Two-token form: consume the value if present AND not the sentinel.
	// A trailing bare --state-dir (next token is the sentinel) is dropped
	// alone without consuming past end-of-argv.
	b.WriteString("      if [ $# -gt 0 ] && [ \"$1\" != \"$__recall_sentinel\" ]; then\n")
	b.WriteString("        shift\n")
	b.WriteString("      fi\n")
	b.WriteString("      ;;\n")
	b.WriteString("    --state-dir=*)\n")
	b.WriteString("      ;;\n")
	b.WriteString("    --help|-h)\n")
	b.WriteString("      __recall_help=1\n")
	b.WriteString("      set -- \"$@\" \"$__recall_arg\"\n")
	b.WriteString("      ;;\n")
	b.WriteString("    *)\n")
	b.WriteString("      set -- \"$@\" \"$__recall_arg\"\n")
	b.WriteString("      ;;\n")
	b.WriteString("  esac\n")
	b.WriteString("done\n")
	// After the loop, "$@" holds exactly the surviving original args
	// in order (each arg was shifted off once, then re-appended if it
	// survived; the sentinel bounded the walk).
	b.WriteString("\n")
	b.WriteString("# Append the eval's --state-dir last so it wins the LAST-flag race.\n")
	b.WriteString("# Skip when help-intent: cobra parses trailing values after --help as an\n")
	b.WriteString("# unknown subcommand, and no state-dir is consulted during help rendering.\n")
	b.WriteString("# Even if this heuristic misclassifies (e.g. `--help` was consumed as a\n")
	b.WriteString("# flag VALUE upstream and cobra actually runs a command), the exported\n")
	b.WriteString("# RECALL_STATE_DIR above keeps the resolver inside the eval state dir.\n")
	b.WriteString("if [ \"$__recall_help\" -eq 0 ]; then\n")
	b.WriteString("  set -- \"$@\" --state-dir \"$__recall_eval_state\"\n")
	b.WriteString("fi\n")
	b.WriteString("\n")
	b.WriteString("exec \"$__recall_bin\" \"$@\"\n")
	return b.String()
}
