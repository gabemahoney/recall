package testkit

// Self-check of CLIQueryCommandLine (cli_command_line.go): the rendered
// line, read back by a POSIX shell, is exactly the runners' argv, and a
// caller declared through a variable never shows its value. What the
// CLI does with that argv is the acceptance tests' subject.

import (
	"context"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestCLIQueryCommandLine_ShellRoundTrip renders requests whose values
// need quoting (a space, a single quote, an empty value) and checks
// that `sh` splits each line back into `recall` plus buildCLIArgs.
func TestCLIQueryCommandLine_ShellRoundTrip(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skipf("no sh on PATH: %v", err)
	}
	k := 3
	quoted := PosterFilterRenamedBotNameB + "'s"
	empty := PosterFilterQueryEmpty
	secret := NewAdminSecret(t)
	const varName = "RECALL_TEST_COMMAND_LINE_CALLER"
	cases := []struct {
		name string
		req  SurfaceRequest
	}{
		{"literal caller, name with a space", SurfaceRequest{Mode: "browse", Poster: ptrTo(PosterFilterRenamedBotNameB), K: &k, Caller: CallerLiteral(PosterFilterCallerOneID)}},
		{"single quote in a value", SurfaceRequest{Poster: &quoted, Text: PosterFilterTokenAll}},
		{"empty poster value", SurfaceRequest{Mode: "browse", Poster: &empty}},
		{"caller through a variable", SurfaceRequest{Mode: "browse", Caller: CallerEnv(varName, secret.Reveal())}},
		{"cursor", SurfaceRequest{Cursor: "abc+/=", Caller: CallerLiteral(PosterFilterCallerTwoID)}},
	}
	const stateDir = "/state dir/x"
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			line := CLIQueryCommandLine(stateDir, tc.req)
			if strings.Contains(line, secret.Reveal()) {
				t.Fatalf("command line contains the declared variable's value")
			}
			rest, ok := strings.CutPrefix(line, "recall ")
			if !ok {
				t.Fatalf("command line %q does not start with `recall `", line)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			out, err := exec.CommandContext(ctx, sh, "-c", `set -- `+rest+`; for a in "$@"; do printf '%s\0' "$a"; done`).Output()
			if err != nil {
				t.Fatalf("sh: %v", err)
			}
			got := strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00")
			if want := buildCLIArgs(stateDir, tc.req); !slices.Equal(got, want) {
				t.Errorf("sh reads %q as %q; want %q", line, got, want)
			}
		})
	}
}

func ptrTo(s string) *string { return &s }
