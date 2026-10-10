package main

// CLI flag surface of the caller declaration flags `--principal <id>` and
// `--principal-env <VAR>` (SR-11.1, SR-17), driven in-process through
// Execute under isolate(), like query_flags_test.go.
//
// Covers:
//   - acceptance: query, annotate, status, poster list, poster get,
//     poster lookup, the ingest subcommands and mcp-stdio take `--principal V`,
//     `--principal=V` and `--principal-env VAR`, before or after the
//     command, and in open mode give exactly the exit code, stdout and
//     stderr of the same invocation with no flag. An unset or empty
//     variable, an empty variable name and an empty --principal value
//     are no declaration and give the same bytes too. `conversation …`
//     joins the table when Epic 14 adds it;
//   - SR-17 on a loaded corpus: a declared `query` (browse and semantic,
//     table and --json, and a cursor continuation) is byte-identical to
//     an undeclared one;
//   - both flags together: the fixed errCallerFlagsExclusive on every
//     accepting command, whatever the values;
//   - `recall serve`, `recall supervise …`, `recall secrets …` and the
//     hidden `recall install …` refuse either flag with the fixed
//     errCallerFlagsNotAccepted before doing anything (install's refusal
//     also creates no state directory or database);
//   - `--cursor` exemption on `query`, `poster list` and `poster lookup`:
//     the flags are allowed alongside --cursor and never named as
//     offenders.
//
// Not here: the cli_validation row class and argv redaction
// (test/acceptance/invocation_log_cli_rows_test.go), the bridge's header
// forwarding and its refusal of an unsendable value
// (test/acceptance/mcp_stdio_test.go), and the root usage pin
// (rejection_byte_identity_test.go).
//
// Declared values are generated at run time and are not secrets; no
// stderr may contain them.

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// declarationPF is one test's run-time declaration: a generated value, a
// generated variable holding it, and generated names of an unset and an
// empty variable.
type declarationPF struct {
	value, envVar, unsetVar, emptyVar string
}

// newDeclarationPF generates the values and sets envVar (to value) and
// emptyVar (to "") for the test.
func newDeclarationPF(t *testing.T) declarationPF {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("generate declaration: %v", err)
	}
	tag := strings.ToUpper(hex.EncodeToString(b))
	d := declarationPF{
		value:    testkit.ContractInstance + ":U0PF" + tag,
		envVar:   "RECALL_TEST_PRINCIPAL_" + tag,
		unsetVar: "RECALL_TEST_PRINCIPAL_UNSET_" + tag,
		emptyVar: "RECALL_TEST_PRINCIPAL_EMPTY_" + tag,
	}
	t.Setenv(d.envVar, d.value)
	t.Setenv(d.emptyVar, "")
	if _, ok := os.LookupEnv(d.unsetVar); ok {
		t.Fatalf("test-setup: %s is set", d.unsetVar)
	}
	return d
}

// declaringForms are the argv fragments that declare d.value.
func (d declarationPF) declaringForms() map[string][]string {
	return map[string][]string{
		"--principal V":       {"--" + principalFlagName, d.value},
		"--principal=V":       {"--" + principalFlagName + "=" + d.value},
		"--principal-env VAR": {"--" + principalEnvFlagName, d.envVar},
	}
}

// emptyForms are the argv fragments that supply a flag but declare
// nothing.
func (d declarationPF) emptyForms() map[string][]string {
	return map[string][]string{
		"--principal-env UNSET": {"--" + principalEnvFlagName, d.unsetVar},
		"--principal-env EMPTY": {"--" + principalEnvFlagName, d.emptyVar},
		"--principal-env=":      {"--" + principalEnvFlagName + "="},
		"--principal=":          {"--" + principalFlagName + "="},
	}
}

// outcomePF is one invocation's observable result.
type outcomePF struct {
	code           int
	stdout, stderr string
}

// requestIDPF matches the per-invocation request_id (a UUID) that query
// prints; it differs on every run, declared or not.
var requestIDPF = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)

// runPF runs argv bounded (runBounded, so a command that wrongly starts
// serving fails loud) with the request_id masked.
func runPF(t *testing.T, args ...string) outcomePF {
	t.Helper()
	code, stdout, stderr := runBounded(t, args...)
	return outcomePF{code, requestIDPF.ReplaceAllString(stdout, "<request-id>"), stderr}
}

// cursorTokenPF matches a printed resume cursor, in the table trailer
// (`--cursor X`) or the JSON page (`"cursor": "X"`).
var cursorTokenPF = regexp.MustCompile(`(--cursor |"cursor": ")([A-Za-z0-9_+/=-]+)`)

// cursorMaskPF replaces each printed cursor in maskCursorPF's result.
const cursorMaskPF = "<cursor>"

// maskCursorPF masks every printed cursor: each one embeds the run's
// reference time and request_id, so it differs on every run, declared or
// not. Before masking, it fails the test if a decoded cursor carries
// value: the declaration must never enter a cursor.
func maskCursorPF(t *testing.T, o outcomePF, value string) outcomePF {
	t.Helper()
	o.stdout = cursorTokenPF.ReplaceAllStringFunc(o.stdout, func(m string) string {
		sub := cursorTokenPF.FindStringSubmatch(m)
		decoded, ok := decodeCursorPF(sub[2])
		if !ok {
			t.Fatalf("printed cursor %q is not base64", sub[2])
		}
		if strings.Contains(decoded, value) {
			t.Errorf("printed cursor carries the declared value")
		}
		return sub[1] + cursorMaskPF
	})
	return o
}

// decodeCursorPF base64-decodes an opaque cursor token in any of the
// standard alphabets.
func decodeCursorPF(tok string) (string, bool) {
	for _, enc := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		if b, err := enc.DecodeString(tok); err == nil {
			return string(b), true
		}
	}
	return "", false
}

// withFlagPF inserts flag into args right after the leading
// `--state-dir DIR` (before the command) when before is set, and appends
// it otherwise.
func withFlagPF(args, flag []string, before bool) []string {
	if !before {
		return append(append([]string(nil), args...), flag...)
	}
	out := append([]string(nil), args[:2]...)
	out = append(out, flag...)
	return append(out, args[2:]...)
}

// acceptingCommandsPF lists every command that accepts the flags, as argv
// after `--state-dir DIR`. port is a loopback port nothing listens on, for
// mcp-stdio: runPF runs it with stdin at EOF, so the bridge writes its
// startup line and exits 0 without dialling (it dials only for a tool
// call), and the outcome compared is that start and exit.
func acceptingCommandsPF(port int) map[string][]string {
	return map[string][]string{
		"query":                   {"query"},
		"annotate":                {"annotate", "1", "--tag", "pf"},
		"status":                  {"status"},
		"poster list":             {"poster", "list"},
		"poster get":              {"poster", "get", testkit.ContractPosterID},
		"poster lookup":           {"poster", "lookup", testkit.NameLookupQueryMycc},
		"ingest slack forget":     {"ingest", "slack", "forget", testkit.NonexistentConversation},
		"mcp-stdio, stdin at EOF": {"mcp-stdio", "--mcp-port", fmt.Sprint(port)},
	}
}

// TestPrincipalFlags_AcceptedAndInertInOpenMode: every accepting command
// takes every flag form in either position and, in open mode, the
// outcome is the undeclared one byte for byte.
func TestPrincipalFlags_AcceptedAndInertInOpenMode(t *testing.T) {
	isolate(t)
	d := newDeclarationPF(t)
	port := testkit.ReserveClosedPort(t)
	stateDir := filepath.Join(t.TempDir(), "s")

	forms := d.declaringForms()
	for name, f := range d.emptyForms() {
		forms[name] = f
	}
	for cmdName, cmdArgs := range acceptingCommandsPF(port) {
		t.Run(cmdName, func(t *testing.T) {
			base := append([]string{"--state-dir", stateDir}, cmdArgs...)
			want := runPF(t, base...)
			for formName, form := range forms {
				for _, before := range []bool{true, false} {
					args := withFlagPF(base, form, before)
					got := runPF(t, args...)
					if got != want {
						t.Errorf("%s (before command: %v): outcome differs from undeclared\n got %+v\nwant %+v",
							formName, before, got, want)
					}
					if strings.Contains(got.stderr, d.value) {
						t.Errorf("%s: stderr echoes the declared value: %q", formName, got.stderr)
					}
				}
			}
		})
	}
}

// TestPrincipalFlags_DeclaredQueryByteIdenticalOnCorpus is SR-17 on real
// results: browse and semantic queries, table and --json, page 1 and the
// cursor continuation, with each declaring form, against the undeclared
// run, with the per-run request_id and cursor masked (a cursor must
// never carry the declaration).
func TestPrincipalFlags_DeclaredQueryByteIdenticalOnCorpus(t *testing.T) {
	isolate(t)
	primeFakeEmbedderEnvM(t)
	h := loadFakeDrainedForCLI(t)
	d := newDeclarationPF(t)
	forms := d.declaringForms()
	forms["placeholder poster ID"] = []string{"--" + principalFlagName, testkit.ContractPosterID}

	queries := map[string][]string{
		"browse table":   {"query", "--k", "3"},
		"browse json":    {"query", "--k", "3", "--json"},
		"semantic table": {"query", testkit.ConceptQueryCostSurprise, "--k", "3"},
		"semantic json":  {"query", testkit.ConceptQueryCostSurprise, "--k", "3", "--json"},
	}
	for qName, qArgs := range queries {
		t.Run(qName, func(t *testing.T) {
			base := append([]string{"--state-dir", h.StateDir}, qArgs...)
			want := maskCursorPF(t, runPF(t, base...), d.value)
			if want.code != 0 || !strings.Contains(want.stdout, cursorMaskPF) {
				t.Fatalf("test-setup: undeclared query failed or printed no cursor: %+v", want)
			}
			for formName, form := range forms {
				got := maskCursorPF(t, runPF(t, withFlagPF(base, form, false)...), d.value)
				if got != want {
					t.Errorf("%s: declared query differs from undeclared\n got %+v\nwant %+v", formName, got, want)
				}
			}
		})
	}

	t.Run("cursor continuation", func(t *testing.T) {
		page1 := runPF(t, "--state-dir", h.StateDir, "query", "--k", "2", "--max-total", "4", "--json")
		var p struct {
			Cursor *string `json:"cursor"`
		}
		if err := json.Unmarshal([]byte(page1.stdout), &p); err != nil || p.Cursor == nil {
			t.Fatalf("test-setup: page 1 has no cursor (err=%v): %+v", err, page1)
		}
		base := []string{"--state-dir", h.StateDir, "query", "--cursor", *p.Cursor, "--json"}
		want := runPF(t, base...)
		if want.code != 0 {
			t.Fatalf("test-setup: undeclared continuation failed: %+v", want)
		}
		for formName, form := range forms {
			if got := runPF(t, withFlagPF(base, form, false)...); got != want {
				t.Errorf("%s with --cursor: continuation differs from undeclared\n got %+v\nwant %+v", formName, got, want)
			}
		}
	})
}

// TestPrincipalFlags_BothFlagsRejected: both flags on any accepting
// command is the fixed exclusivity error, whatever the values (an empty
// --principal or an unset variable still counts as supplied), and
// nothing runs.
func TestPrincipalFlags_BothFlagsRejected(t *testing.T) {
	isolate(t)
	d := newDeclarationPF(t)
	port := testkit.ReserveClosedPort(t)
	stateDir := filepath.Join(t.TempDir(), "s")
	wantStderr := "recall: " + errCallerFlagsExclusive.Error() + "\n"

	pairs := map[string][]string{
		"value and set variable":   {"--" + principalFlagName, d.value, "--" + principalEnvFlagName, d.envVar},
		"= form, variable first":   {"--" + principalEnvFlagName, d.envVar, "--" + principalFlagName + "=" + d.value},
		"empty value":              {"--" + principalFlagName, "", "--" + principalEnvFlagName, d.envVar},
		"value and unset variable": {"--" + principalFlagName, d.value, "--" + principalEnvFlagName, d.unsetVar},
	}
	for cmdName, cmdArgs := range acceptingCommandsPF(port) {
		for pairName, pair := range pairs {
			t.Run(cmdName+"/"+pairName, func(t *testing.T) {
				args := withFlagPF(append([]string{"--state-dir", stateDir}, cmdArgs...), pair, false)
				got := runPF(t, args...)
				want := outcomePF{code: 1, stderr: wantStderr}
				if got != want {
					t.Fatalf("got %+v\nwant %+v", got, want)
				}
			})
		}
	}
}

// TestPrincipalFlags_ServeRefuses: `recall serve` refuses either flag,
// alone or with the other, before it does anything. The state directory
// is a regular file, so a serve that got past the check would fail
// resolving it with a different error instead of starting.
func TestPrincipalFlags_ServeRefuses(t *testing.T) {
	isolate(t)
	d := newDeclarationPF(t)
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("seed regular file: %v", err)
	}
	base := []string{"--state-dir", notADir, "serve", "--mcp-port", fmt.Sprint(testkit.ReserveClosedPort(t))}
	want := outcomePF{code: 1, stderr: "recall: " + errCallerFlagsNotAccepted.Error() + "\n"}

	for formName, form := range refusedFormsPF(d) {
		t.Run(formName, func(t *testing.T) {
			if got := runPF(t, withFlagPF(base, form, false)...); got != want {
				t.Fatalf("got %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestPrincipalFlags_SuperviseRefuses: the bare `supervise` group and
// every action refuse either flag before doing anything. The supervisor
// config is missing, so an action that got past the check would print
// the config refusal instead; no control directory is created.
func TestPrincipalFlags_SuperviseRefuses(t *testing.T) {
	commands := map[string][]string{
		"supervise":         {"supervise"},
		"supervise run":     {"supervise", "run"},
		"supervise stop":    {"supervise", "stop"},
		"supervise restart": {"supervise", "restart", "serve"},
	}
	want := outcomePF{code: 1, stderr: "recall: " + errCallerFlagsNotAccepted.Error() + "\n"}
	for cmdName, cmdArgs := range commands {
		t.Run(cmdName, func(t *testing.T) {
			env := isolateSupervise(t)
			testkit.WriteSupervisorConfig(t, testkit.SupervisorVariantMissing).Setenv(t)
			d := newDeclarationPF(t)
			for formName, form := range refusedFormsPF(d) {
				for _, before := range []bool{true, false} {
					var args []string
					if before {
						args = append(append([]string(nil), form...), cmdArgs...)
					} else {
						args = append(append([]string(nil), cmdArgs...), form...)
					}
					if got := runPF(t, args...); got != want {
						t.Errorf("%s (before command: %v): got %+v\nwant %+v", formName, before, got, want)
					}
				}
			}
			assertAbsent(t, "control directory", env.controlDir)
		})
	}
}

// TestPrincipalFlags_SecretsRefuses: the bare `secrets` group and
// `secrets check-exposure` refuse either flag before doing anything. A
// valid secrets file and an empty state directory are in place, so a
// check that got past the refusal would print its report on stdout.
func TestPrincipalFlags_SecretsRefuses(t *testing.T) {
	commands := map[string][]string{
		"secrets":                {"secrets"},
		"secrets check-exposure": {"secrets", "check-exposure"},
	}
	want := outcomePF{code: 1, stderr: "recall: " + errCallerFlagsNotAccepted.Error() + "\n"}
	for cmdName, cmdArgs := range commands {
		t.Run(cmdName, func(t *testing.T) {
			isolate(t)
			w := testkit.WriteSecretsFile(t, testkit.SecretsFixture{})
			w.Setenv(t)
			stateDir := t.TempDir()
			d := newDeclarationPF(t)
			for formName, form := range refusedFormsPF(d) {
				for _, before := range []bool{true, false} {
					args := []string{"--state-dir", stateDir}
					if before {
						args = append(append(args, form...), cmdArgs...)
					} else {
						args = append(append(args, cmdArgs...), form...)
					}
					got := runPF(t, args...)
					testkit.AssertNoSecrets(t, formName+" output", []byte(got.stdout+got.stderr), w.AdminSecret)
					if got != want {
						t.Errorf("%s (before command: %v): got %+v\nwant %+v", formName, before, got, want)
					}
				}
			}
		})
	}
}

// TestPrincipalFlags_InstallRefuses: the hidden `install` group and
// `install visibility-config` refuse either flag before doing anything.
// The state directory is absent, so a helper that got past the refusal
// would create it with an empty visibility.yaml; and the refusal is not
// recorded in the invocation log (the funnel exemption), so neither the
// state directory nor its database appears.
func TestPrincipalFlags_InstallRefuses(t *testing.T) {
	commands := map[string][]string{
		"install":                   {"install"},
		"install visibility-config": {"install", "visibility-config"},
	}
	want := outcomePF{code: 1, stderr: "recall: " + errCallerFlagsNotAccepted.Error() + "\n"}
	for cmdName, cmdArgs := range commands {
		t.Run(cmdName, func(t *testing.T) {
			isolate(t)
			stateDir := filepath.Join(t.TempDir(), "state")
			d := newDeclarationPF(t)
			for formName, form := range refusedFormsPF(d) {
				for _, before := range []bool{true, false} {
					args := []string{"--state-dir", stateDir}
					if before {
						args = append(append(args, form...), cmdArgs...)
					} else {
						args = append(append(args, cmdArgs...), form...)
					}
					if got := runPF(t, args...); got != want {
						t.Errorf("%s (before command: %v): got %+v\nwant %+v", formName, before, got, want)
					}
				}
			}
			assertAbsent(t, "state directory", stateDir)
		})
	}
}

// refusedFormsPF are the argv fragments serve, supervise, secrets and
// install refuse: every supplied flag, declaring or not, and both
// together.
func refusedFormsPF(d declarationPF) map[string][]string {
	forms := d.declaringForms()
	for name, f := range d.emptyForms() {
		forms[name] = f
	}
	forms["both flags"] = []string{"--" + principalFlagName, d.value, "--" + principalEnvFlagName, d.envVar}
	return forms
}

// TestPrincipalFlags_AllowedWithCursor: on `query`, `poster list` and
// `poster lookup` the flags are allowed alongside --cursor (the outcome is the undeclared
// one), and with a fresh-query flag also present the offender list names
// only that flag.
func TestPrincipalFlags_AllowedWithCursor(t *testing.T) {
	isolate(t)
	d := newDeclarationPF(t)
	stateDir := filepath.Join(t.TempDir(), "s")

	commands := map[string][]string{
		"query":         {"query"},
		"poster list":   {"poster", "list"},
		"poster lookup": {"poster", "lookup"},
	}
	for cmdName, cmdArgs := range commands {
		t.Run(cmdName, func(t *testing.T) {
			// An undecodable cursor: the undeclared run fails on decoding
			// it, after exclusivity was checked.
			cursorOnly := append(append([]string{"--state-dir", stateDir}, cmdArgs...), "--cursor", "pf")
			withFresh := append(append([]string(nil), cursorOnly...), "--k", "3")
			wantCursorOnly := runPF(t, cursorOnly...)
			wantFresh := runPF(t, withFresh...)
			if _, offenders, ok := strings.Cut(wantFresh.stderr, "remove: "); !ok || strings.TrimSpace(offenders) != "--k" {
				t.Fatalf("test-setup: undeclared --cursor --k should name only --k, got %+v", wantFresh)
			}
			for formName, form := range d.declaringForms() {
				if got := runPF(t, withFlagPF(cursorOnly, form, false)...); got != wantCursorOnly {
					t.Errorf("%s with --cursor: got %+v\nwant %+v", formName, got, wantCursorOnly)
				}
				if got := runPF(t, withFlagPF(withFresh, form, false)...); got != wantFresh {
					t.Errorf("%s with --cursor --k: offender list changed\n got %+v\nwant %+v", formName, got, wantFresh)
				}
			}
		})
	}
}
