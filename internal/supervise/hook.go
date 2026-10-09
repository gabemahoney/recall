package supervise

// Link-time test-build hook (SR-18.4).
//
// Process-level supervisor tests run `recall supervise run` against a fake
// child instead of a real `recall serve`. The substitution is a link-time
// value that only test builds set; production builds (`go build`,
// `make install`) leave it empty, so a production binary always launches
// its own executable and runs the real nvidia-smi, and has no way to
// redirect either: no environment variable, no config key, no flag.
//
// A test build sets the values with -ldflags -X, naming the variables by
// the exported symbol constants below:
//
//	go build -ldflags "-X '<ChildBinaryLinkSymbol>=/abs/path/to/fake' \
//	                   -X '<NvidiaSMILinkSymbol>=/abs/path/to/fake-nvidia-smi' \
//	                   -X '<StopGraceLinkSymbol>=2s'" ./cmd/recall
//
//   - ChildBinaryLinkSymbol: absolute path of the executable launched in
//     place of recall's own executable, which only serve runs. The argv
//     after the program name is unchanged
//     (serve --state-dir <dir> --mcp-port <port>). The sidecars are not
//     affected: they always run the configured embedder.binary and
//     chunker.binary, so a test points those keys at its fakes.
//   - NvidiaSMILinkSymbol: absolute path of the program run as
//     `<path> -L` in place of nvidia-smi for the embedder's and the
//     chunker's device listings (NvidiaSMIProgram, device.go). It inherits
//     the supervisor's environment and its standard output is parsed as
//     `nvidia-smi -L` output, so a stand-in can choose its listing from a
//     variable the test sets in the supervisor's environment. A test build
//     that leaves it empty runs the real nvidia-smi, so every test build
//     sets it.
//   - StopGraceLinkSymbol: a Go duration replacing DefaultStopGrace, so
//     the SIGTERM-to-SIGKILL escalation is testable without waiting the
//     production grace. Empty or unparsable means DefaultStopGrace.

import "time"

// Fully qualified symbol names for -ldflags -X.
const (
	ChildBinaryLinkSymbol = "github.com/gabemahoney/recall/internal/supervise.testBuildChildBinary"
	StopGraceLinkSymbol   = "github.com/gabemahoney/recall/internal/supervise.testBuildStopGrace"
	NvidiaSMILinkSymbol   = "github.com/gabemahoney/recall/internal/supervise.testBuildNvidiaSMI"
)

// testBuildChildBinary is set only by test builds (ChildBinaryLinkSymbol).
var testBuildChildBinary string

// testBuildStopGrace is set only by test builds (StopGraceLinkSymbol).
var testBuildStopGrace string

// testBuildNvidiaSMI is set only by test builds (NvidiaSMILinkSymbol).
var testBuildNvidiaSMI string

// DefaultStopGrace is how long a stopped child gets between SIGTERM and
// SIGKILL. It exceeds serve's own bounded drain (30 s), so a serve that
// drains normally is never cut short.
const DefaultStopGrace = 35 * time.Second

// stopGrace returns the effective stop grace.
func stopGrace() time.Duration {
	if testBuildStopGrace != "" {
		if d, err := time.ParseDuration(testBuildStopGrace); err == nil && d > 0 {
			return d
		}
	}
	return DefaultStopGrace
}

// childExecutable returns the executable to launch for serve: the
// test-build substitute when set, else self (recall's own executable).
func childExecutable(self string) string {
	if testBuildChildBinary != "" {
		return testBuildChildBinary
	}
	return self
}
