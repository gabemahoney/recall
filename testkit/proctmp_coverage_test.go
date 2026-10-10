package testkit

// Tests: every recall test binary links testkit/proctmp (b.hwb).
//
// proctmp gives a test process a private temp dir that the next recall
// test process reaps once it is gone, however it ended: a `go test
// -timeout` panic or a kill skips every t.TempDir cleanup, and on a host
// whose $TMPDIR has no reaper those dirs stayed for good (b.hwb). It
// works only in a test binary that links it, through testkit or a blank
// import. A new test package that does neither is a silent gap: its
// aborted runs leak into $TMPDIR again. This file closes that gap
// mechanically, on every untagged `go test ./...`:
//
//   - TestProctmp_EveryTestPackageLinksIt walks the module (root from
//     moduleRoot, lint_test.go) and, in every directory holding a
//     _test.go file, requires one with no build constraint whose imports
//     (go/parser, ImportsOnly) include testkit or testkit/proctmp. A
//     tagged file does not count: the untagged build would not link it.
//     The import must be direct; a package linked only through some other
//     import is not counted, so a change to that import cannot silently
//     uncover it. testkit (whose tests link testkit itself) and
//     testkit/proctmp are exempt.
//   - TestProctmp_LinkedOnlyIntoTests pins the other side. testkit's own
//     untagged non-test files must import proctmp (that is what covers
//     every package importing testkit), no other non-test file in the
//     module may import proctmp, and no program (package main) may link
//     testkit or proctmp: linked into a binary that is not a test, proctmp
//     would point that binary's TMPDIR at a dir the next recall test
//     process reaps. Linking is checked transitively, over the import
//     graph of the module's non-test files (tagged ones included, since a
//     build with their tags links them): a program fails if any chain of
//     the module's packages leads from it to testkit or proctmp, and the
//     failure names the chain. A non-test package that imports testkit
//     but that no program links (a helper only tests import) passes. A
//     rule on direct imports alone, even "no non-test file outside testkit/
//     imports testkit", would miss a chain through a testkit subpackage
//     that testkit itself does not import (so it may import testkit
//     without a cycle), such as testkit/audit: test/eval/harness importing
//     it would put proctmp in the eval binaries. Verified on a scratch copy
//     of the module: a non-test file importing testkit added to
//     test/eval/harness, and separately harness -> testkit/audit ->
//     testkit, each failed this test with the chain from test/eval/cmd/eval
//     and test/eval/cmd/loadstate; the previous direct-import check passed
//     both.
//
// Directories go test ./... ignores (names starting with "." or "_",
// testdata) and vendor trees are skipped.

import (
	"go/build/constraint"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	modulePath        = "github.com/gabemahoney/recall"
	testkitImportPath = modulePath + "/testkit"
	proctmpImportPath = testkitImportPath + "/proctmp"
)

// goFileInfo is what the proctmp guards need to know about one Go file.
type goFileInfo struct {
	path    string // absolute
	dir     string // absolute
	test    bool   // a _test.go file
	tagged  bool   // has a //go:build (or legacy +build) constraint
	pkgName string
	imports map[string]bool
}

// scanModuleGoFiles parses the package clause, build constraints and
// imports of every Go file in the module that go test ./... would see.
func scanModuleGoFiles(t *testing.T, root string) []goFileInfo {
	t.Helper()
	var files []goFileInfo
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly|parser.ParseComments)
		if err != nil {
			return err
		}
		info := goFileInfo{
			path:    path,
			dir:     filepath.Dir(path),
			test:    strings.HasSuffix(name, "_test.go"),
			pkgName: f.Name.Name,
			imports: map[string]bool{},
		}
		for _, cg := range f.Comments {
			if cg.Pos() >= f.Package {
				break
			}
			for _, c := range cg.List {
				if constraint.IsGoBuild(c.Text) || constraint.IsPlusBuild(c.Text) {
					info.tagged = true
				}
			}
		}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				return err
			}
			info.imports[p] = true
		}
		files = append(files, info)
		return nil
	})
	if err != nil {
		t.Fatalf("scan Go files under %s: %v", root, err)
	}
	if len(files) == 0 {
		t.Fatalf("found no Go files under %s; the guard would pass vacuously", root)
	}
	return files
}

func relTo(root, path string) string {
	if rel, err := filepath.Rel(root, path); err == nil {
		return rel
	}
	return path
}

func TestProctmp_EveryTestPackageLinksIt(t *testing.T) {
	root := moduleRoot(t)
	exempt := map[string]bool{
		filepath.Join(root, "testkit"):            true,
		filepath.Join(root, "testkit", "proctmp"): true,
	}
	hasTests := map[string]bool{}
	covered := map[string]bool{}
	for _, f := range scanModuleGoFiles(t, root) {
		if !f.test {
			continue
		}
		hasTests[f.dir] = true
		if !f.tagged && (f.imports[testkitImportPath] || f.imports[proctmpImportPath]) {
			covered[f.dir] = true
		}
	}
	var uncovered []string
	for dir := range hasTests {
		if !exempt[dir] && !covered[dir] {
			uncovered = append(uncovered, relTo(root, dir))
		}
	}
	if len(hasTests) < 2 {
		t.Fatalf("found test files in %d dirs under %s; the guard would pass vacuously", len(hasTests), root)
	}
	if len(uncovered) > 0 {
		sort.Strings(uncovered)
		t.Fatalf("%d test package dir(s) do not link testkit/proctmp, so a killed or timed-out run of their tests leaks its t.TempDir()s into $TMPDIR (b.hwb):\n  %s\n"+
			"Fix: in one _test.go file of each, with no //go:build line, import %q or add the blank import _ %q.",
			len(uncovered), strings.Join(uncovered, "\n  "), testkitImportPath, proctmpImportPath)
	}
}

func TestProctmp_LinkedOnlyIntoTests(t *testing.T) {
	root := moduleRoot(t)
	testkitDir := filepath.Join(root, "testkit")
	testkitImportsIt := false
	var offenders []string
	// The module's import graph from non-test files, tagged ones included (a
	// build with their tags links them): the module packages each importable
	// package imports, and those each program (package main) imports.
	pkgDeps, progDeps := map[string][]string{}, map[string][]string{}
	for _, f := range scanModuleGoFiles(t, root) {
		if f.test {
			continue
		}
		deps := pkgDeps
		if f.pkgName == "main" {
			deps = progDeps
		}
		var mod []string
		for imp := range f.imports {
			if imp == modulePath || strings.HasPrefix(imp, modulePath+"/") {
				mod = append(mod, imp)
			}
		}
		sort.Strings(mod) // a stable chain in the failure message
		p := moduleImportPath(root, f.dir)
		deps[p] = append(deps[p], mod...)
		if f.dir == testkitDir {
			if !f.tagged && f.imports[proctmpImportPath] {
				testkitImportsIt = true
			}
			continue
		}
		if f.imports[proctmpImportPath] {
			offenders = append(offenders, relTo(root, f.path)+" imports "+proctmpImportPath)
		}
	}
	if !testkitImportsIt {
		t.Errorf("no untagged non-test file of package testkit imports %q; every test package that relies on testkit for it is uncovered (b.hwb)", proctmpImportPath)
	}
	if len(progDeps) == 0 {
		t.Fatalf("found no package main under %s; the program check would pass vacuously", root)
	}
	for prog, direct := range progDeps {
		// Breadth first from the program. via[p] is the package that first
		// reached p, so the chain to testkit or proctmp reads back through it.
		via := map[string]string{prog: ""}
		queue := []string{}
		reach := func(from string, imps []string) {
			for _, imp := range imps {
				if _, seen := via[imp]; !seen {
					via[imp] = from
					queue = append(queue, imp)
				}
			}
		}
		reach(prog, direct)
		for len(queue) > 0 {
			p := queue[0]
			queue = queue[1:]
			if p == testkitImportPath || p == proctmpImportPath {
				var chain []string
				for q := p; q != ""; q = via[q] {
					chain = append([]string{strings.TrimPrefix(q, modulePath+"/")}, chain...)
				}
				offenders = append(offenders, chain[0]+" (package main) links "+chain[len(chain)-1]+": "+strings.Join(chain, " -> "))
				break
			}
			reach(p, pkgDeps[p])
		}
	}
	if len(offenders) > 0 {
		sort.Strings(offenders)
		t.Errorf("proctmp is linked outside test code; it would point that program's TMPDIR at a dir the next recall test process reaps (b.hwb):\n  %s\n"+
			"Fix: import %q only from package testkit and _test.go files, and let no program (package main) link %q, directly or through another package of the module.",
			strings.Join(offenders, "\n  "), proctmpImportPath, testkitImportPath)
	}
}

// moduleImportPath returns the import path of the package in dir, a
// directory of the module rooted at root.
func moduleImportPath(root, dir string) string {
	rel := filepath.ToSlash(relTo(root, dir))
	if rel == "." {
		return modulePath
	}
	return modulePath + "/" + rel
}
