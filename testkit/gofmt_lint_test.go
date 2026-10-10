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
//
// TestFmtCheckMakeTarget (Bug b.qx5) exercises the Makefile `fmt-check`
// gate itself, running `make -f <repo>/Makefile fmt-check` against
// throwaway trees in t.TempDir(). The deliberately broken Go sources are
// string literals written outside the repo at runtime — never committed,
// so they cannot trip the repo-wide checks above.

import (
	"errors"
	"os"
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

// TestFmtCheckMakeTarget is the regression test for b.qx5: `make fmt-check`
// read only gofmt's stdout, so a file that does not parse (gofmt writes the
// parse error to stderr and exits 2) or a missing gofmt binary (shell exit
// 127) passed the gate with exit 0. The gate must fail on any gofmt stderr
// output or non-zero exit, so a stub gofmt that writes only to stderr and
// exits 0 must fail too. Each case runs the real Makefile recipe in its own
// temp dir holding a single Go file.
func TestFmtCheckMakeTarget(t *testing.T) {
	makeBin, err := exec.LookPath("make")
	if err != nil {
		t.Skipf("b.qx5: make not on PATH, cannot exercise the fmt-check target: %v", err)
	}
	makefile := filepath.Join(moduleRoot(t), "Makefile")
	// os.Stat is recorded by the go test cache, so editing the Makefile
	// invalidates a cached result of this test.
	if _, err := os.Stat(makefile); err != nil {
		t.Fatalf("stat Makefile: %v", err)
	}

	// The recipe resolves `gofmt` on PATH: put the toolchain's gofmt first.
	withGofmt := filepath.Dir(gofmtPath(t)) + string(os.PathListSeparator) + os.Getenv("PATH")
	// A PATH holding only `sed` (the recipe's one other external command),
	// so `gofmt` is not found and the shell exits 127.
	sed, err := exec.LookPath("sed")
	if err != nil {
		t.Fatalf("locating sed (used by the fmt-check recipe): %v", err)
	}
	noGofmt := t.TempDir()
	if err := os.Symlink(sed, filepath.Join(noGofmt, "sed")); err != nil {
		t.Fatalf("symlink sed: %v", err)
	}
	// A stub `gofmt` that writes only to stderr and exits 0: the gate must
	// still fail, which holds only while the recipe captures stderr (`2>&1`).
	stderrGofmt := t.TempDir()
	if err := os.Symlink(sed, filepath.Join(stderrGofmt, "sed")); err != nil {
		t.Fatalf("symlink sed: %v", err)
	}
	stub := "#!/bin/sh\necho \"stub: warning\" >&2\nexit 0\n"
	if err := WriteExecutable(filepath.Join(stderrGofmt, "gofmt"), []byte(stub), 0o755); err != nil {
		t.Fatalf("writing stub gofmt: %v", err)
	}

	const clean = "package p\n\nfunc f() {}\n"
	cases := []struct {
		name     string
		src      string
		path     string
		wantFail bool
		wantOut  string // stable substring the output must contain
	}{
		{"unparseable file fails and surfaces the parse error", "package p\n\nfunc broken( {\n", withGofmt, true, "x.go:3:"},
		{"parseable but unformatted file fails naming it", "package p\nfunc  f( ) {}\n", withGofmt, true, "x.go"},
		{"missing gofmt fails instead of passing vacuously", clean, noGofmt, true, "not found"},
		{"gofmt stderr output fails even on exit 0", clean, stderrGofmt, true, "stub: warning"},
		{"gofmt-clean tree passes", clean, withGofmt, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "x.go"), []byte(tc.src), 0o644); err != nil {
				t.Fatalf("writing x.go: %v", err)
			}
			cmd := exec.Command(makeBin, "-C", dir, "-f", makefile, "fmt-check")
			// Clear MAKEFLAGS so an enclosing make (e.g. `make -i`) cannot
			// change how the sub-make treats recipe failures.
			cmd.Env = append(os.Environ(), "PATH="+tc.path, "MAKEFLAGS=")
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if err != nil && !errors.As(err, &exitErr) {
				t.Fatalf("running make: %v", err)
			}
			if failed := err != nil; failed != tc.wantFail {
				t.Fatalf("make fmt-check failed=%v, want %v (%v); output:\n%s", failed, tc.wantFail, err, out)
			}
			if !strings.Contains(string(out), tc.wantOut) {
				t.Errorf("make fmt-check output lacks %q; output:\n%s", tc.wantOut, out)
			}
		})
	}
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
