package testkit

// Tests: repo-wide gofmt cleanliness meta-lint (Bug b.vor).
//
// The load-bearing defect in b.vor was not the whitespace itself but that
// NOTHING in the repo's standard verification path
// (`go build ./... && go vet ./... && go test ./...`) caught repo-wide
// gofmt drift: `go vet` does not check formatting, and each bee's own
// formatting check was scoped to the files that bee touched, so repo-wide
// drift was invisible by construction and accumulated silently across
// merges. The Makefile `fmt-check` target closes the CI/local hole; this
// test closes the `go test ./...` hole, so untagged `go test ./...` fails
// the moment ANY committed Go file under the module root is unformatted,
// naming the offenders.
//
// Design:
//
//   - Module root is discovered by scanning up from runtime.Caller for
//     go.mod (via the shared moduleRoot helper in lint_test.go) — no
//     hardcoded relative paths, so the check keeps working if this
//     package moves.
//   - Enforcement shells out to `gofmt -l <root>`: gofmt ships with the Go
//     toolchain, so it is always present wherever `go test` runs, and it
//     is the exact same signal the Makefile fmt-check target reads — the
//     two agree by construction and cannot diverge. gofmt is located by
//     running `go env GOROOT` (locating `go` on PATH) and joining
//     `bin/gofmt`; if that lookup fails, the test falls back to resolving
//     `gofmt` on PATH, so it does not silently depend on PATH configuration
//     yet still works when the toolchain layout is nonstandard. Shelling
//     out to `go env GOROOT` is deliberate: `runtime.GOROOT()` is
//     deprecated as of Go 1.24 (this module is go 1.26.1) and can return a
//     stale compile-time path.
//   - Untagged (no build tag), fast, and deterministic: one gofmt process
//     over the tree, output sorted for stable failure messages.
//
// Test-cache caveat: Go's test cache can serve a cached PASS for this
// package when gofmt drift lands in a file that the testkit package does
// not itself compile — the gofmt subprocess reads those files, but those
// reads are invisible to the build/test cache, so a cached result can go
// stale. Fresh checkouts, CI runs, and `-count=1` always re-execute and
// catch such drift; `make fmt-check` is the always-fresh standalone gate.
//
// This test doubles as the regression test for b.vor: it fails (naming the
// file) when any committed Go file is not gofmt-clean, and passes on a
// clean tree.

import (
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// TestGofmtCleanRepoWide fails if any Go file under the module root is not
// gofmt-clean. If it fails: run `gofmt -w .` from the repo root to fix the
// named files, then re-run.
func TestGofmtCleanRepoWide(t *testing.T) {
	root := moduleRoot(t)
	gofmt := gofmtPath(t)

	// `gofmt -l <root>` prints one path per line for each file whose
	// formatting differs from canonical; it prints nothing and exits zero
	// when the tree is clean. Non-zero exit means gofmt itself failed
	// (e.g. a syntax error), which is also a defect worth surfacing.
	out, err := exec.Command(gofmt, "-l", root).CombinedOutput()
	if err != nil {
		t.Fatalf("running `gofmt -l %s`: %v\noutput:\n%s", root, err, out)
	}

	offenders := splitNonEmptyLines(string(out))
	if len(offenders) == 0 {
		return
	}

	// Report module-relative paths for readability; fall back to the
	// absolute path gofmt emitted if the relativization fails.
	rel := make([]string, 0, len(offenders))
	for _, p := range offenders {
		if r, e := filepath.Rel(root, strings.TrimSpace(p)); e == nil {
			rel = append(rel, r)
		} else {
			rel = append(rel, strings.TrimSpace(p))
		}
	}
	sort.Strings(rel)
	t.Fatalf("repo-wide gofmt drift: %d Go file(s) are not gofmt-clean:\n  %s\n"+
		"Fix: run `gofmt -w .` from the repo root, then re-run.",
		len(rel), strings.Join(rel, "\n  "))
}

// gofmtPath returns the path to the gofmt binary. It prefers
// <GOROOT>/bin/gofmt, where GOROOT is discovered by running `go env GOROOT`
// (gofmt is always co-located with the toolchain that runs the test). It
// resolves GOROOT this way rather than via runtime.GOROOT(), which is
// deprecated as of Go 1.24 and can return a stale compile-time path. If the
// `go env GOROOT` lookup or the resulting candidate fails, it falls back to
// resolving "gofmt" on PATH, so the test does not silently depend on PATH
// configuration.
func gofmtPath(t *testing.T) string {
	t.Helper()
	if goroot := goEnvGOROOT(); goroot != "" {
		candidate := filepath.Join(goroot, "bin", "gofmt")
		if p, err := exec.LookPath(candidate); err == nil {
			return p
		}
	}
	p, err := exec.LookPath("gofmt")
	if err != nil {
		t.Fatalf("locating gofmt: not found under GOROOT/bin or on PATH: %v", err)
	}
	return p
}

// goEnvGOROOT returns the toolchain's GOROOT by running `go env GOROOT`,
// locating the `go` binary on PATH. It returns "" (rather than failing) if
// `go` cannot be found or the command errors, letting gofmtPath fall back
// to a plain PATH lookup for gofmt.
func goEnvGOROOT() string {
	goBin, err := exec.LookPath("go")
	if err != nil {
		return ""
	}
	out, err := exec.Command(goBin, "env", "GOROOT").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// splitNonEmptyLines splits s on newlines and drops blank lines, so
// gofmt's trailing newline does not produce a phantom empty offender.
func splitNonEmptyLines(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}
