package testkit

// The command line of a CLI query, for demo transcripts: what a user
// would type to run the same `recall query` the runners run. It is
// rendered from the runners' own argv (buildCLIArgs), so a transcript
// never drifts from what was executed.

import (
	"regexp"
	"strings"
)

// CLIQueryCommandLine returns `recall` followed by the argv RunCLI and
// RunCLIQueryOutcome pass for req against stateDir, each argument
// shell-quoted where needed. A caller declared through a variable shows
// only `--principal-env <NAME>`, never its value; a CallerLiteral value
// is shown, as it is on argv (it is never a secret, SR-15.2).
func CLIQueryCommandLine(stateDir string, req SurfaceRequest) string {
	args := buildCLIArgs(stateDir, req)
	parts := make([]string, 0, len(args)+1)
	parts = append(parts, "recall")
	for _, a := range args {
		parts = append(parts, shellQuote(a))
	}
	return strings.Join(parts, " ")
}

// shellBare matches an argument a POSIX shell takes as one word unquoted.
var shellBare = regexp.MustCompile(`^[A-Za-z0-9_./:=@%+,-]+$`)

// shellQuote returns s as one POSIX shell word.
func shellQuote(s string) string {
	if shellBare.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
